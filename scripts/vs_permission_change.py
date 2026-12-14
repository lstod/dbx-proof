"""Q3: a permission change reaches the index without new embeddings (evidence/vs-permission-change.json).

Three steps, each with the index's indexed_row_count, triggered_update_status.last_processed_commit_version
and the sync pipeline's update ids recorded before and after:

  (a) membership: test user U joins group J and leaves group L. Only U's rows in permission_set_members change
      (recomputed from raas's group graph in source/directory.json). U's questions are re-run with the new
      sets. Nothing in chunks changes and no sync is triggered.
  (b) one triggered sync with no source change.
  (c) document ACL: every chunk of one document D gets a new permission_set_id (a new set), vectors untouched;
      one triggered sync; row count unchanged, the synced vectors of D's chunks identical, and a filtered query
      by the old and the new set shows D moving.

Selection rule, fixed before step (a): U is the asker of the first permission_denied question (by id) whose
gold document's set is granted directly to a group U is not in; J is the smallest such group (fewest direct
members, then id); L is the smallest group U is a direct member of whose loss removes at least one set. D is
the gold document of U's denied question.

    uv run python -m scripts.vs_permission_change
"""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
import yaml
from databricks.sdk.errors.platform import InternalError

from dbx.ws import client, sql
from scripts.vs_eval import INDEX, K, embed_questions

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data" / "raas"
RAAS = Path(__file__).resolve().parents[2].joinpath("raas-wt/r3-a")
SRC = "dbx_proof.raas"


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def index_state() -> dict:
    w = client()
    raw = w.api_client.do("GET", f"/api/2.0/vector-search/indexes/{INDEX}")
    st = raw["status"]
    pid = raw["delta_sync_index_spec"]["pipeline_id"]
    updates = [{"update_id": u.update_id, "state": str(u.state.value if u.state else None),
                "created_ms": u.creation_time} for u in (w.pipelines.list_updates(pid).updates or [])]
    chunks_version = int(sql(f"describe history {SRC}.chunks limit 1")[0][0])
    members_version = int(sql(f"describe history {SRC}.permission_set_members limit 1")[0][0])
    return {"at": now(), "indexed_row_count": st.get("indexed_row_count"), "detailed_state": st.get("detailed_state"),
            "last_processed_commit_version": (st.get("triggered_update_status") or {}).get("last_processed_commit_version"),
            "pipeline_update_ids": sorted(u["update_id"] for u in updates), "updates": updates,
            "chunks_delta_version": chunks_version, "permission_set_members_delta_version": members_version}


def update_rows(update_id: str, pid: str) -> dict:
    rows = sql(f"select details:flow_progress.metrics.num_output_rows, details:flow_progress.status "
               f"from event_log('{pid}') where origin.update_id = '{update_id}' and event_type = 'flow_progress'")
    out = [int(r[0]) for r in rows if r[0] is not None]
    return {"num_output_rows_reported": out, "flow_statuses": sorted({r[1] for r in rows if r[1]})}


def sync_and_wait(before: dict) -> dict:
    w = client()
    w.vector_search_indexes.sync_index(INDEX)
    t0 = time.monotonic()
    while True:
        time.sleep(10)
        st = index_state()
        new = set(st["pipeline_update_ids"]) - set(before["pipeline_update_ids"])
        done = [u for u in st["updates"] if u["update_id"] in new and u["state"] in ("COMPLETED", "FAILED", "CANCELED")]
        if new and done and st["detailed_state"] in ("ONLINE", "ONLINE_NO_PENDING_UPDATE"):
            st["sync_seconds"] = round(time.monotonic() - t0, 1)
            return st
        if time.monotonic() - t0 > 600:
            st["sync_seconds"] = None
            st["timeout"] = True
            return st


def effective(user: str, groups: dict[str, set[str]]) -> set[str]:
    out, frontier = {user}, {user}
    while frontier:
        nxt = {g for g, members in groups.items() if members & frontier} - out
        out |= nxt
        frontier = nxt
    return out


def query(vec, sets: list[int], columns=("chunk_id", "doc_id", "permission_set_id"), doc: str | None = None):
    w = client()
    filt = {"permission_set_id": sets, "superseded": False}
    if doc:
        filt["doc_id"] = doc
    for attempt in range(5):
        try:
            res = w.vector_search_indexes.query_index(INDEX, columns=list(columns), query_vector=[float(x) for x in vec],
                                                      num_results=K if not doc else 50, filters_json=json.dumps(filt))
            break
        except InternalError:
            if attempt == 4:
                raise
            time.sleep(5 * (attempt + 1))
    cols = [c.name for c in res.manifest.columns]
    return [dict(zip(cols, r)) for r in (res.result.data_array or [])]


def main() -> None:
    w = client()
    pid = w.vector_search_indexes.get_index(INDEX).delta_sync_index_spec.pipeline_id
    directory = json.loads((RAAS / "source" / "directory.json").read_text())
    groups = {g["id"]: set(g["members"]) for g in directory["groups"]}
    sets = {int(r[0]): set(json.loads(r[1])) for r in sql(f"select permission_set_id, to_json(acl) from {SRC}.permission_sets")}
    members = {}
    for sid, u in sql(f"select permission_set_id, user_id from {SRC}.permission_set_members"):
        members.setdefault(u, set()).add(int(sid))
    questions = yaml.safe_load((RAAS / "eval" / "questions.yaml").read_text())
    qvecs = dict(zip([q["id"] for q in questions], embed_questions(questions)))
    doc_set = {r[0]: int(r[1]) for r in sql(f"select doc_id, min(permission_set_id) from {SRC}.chunks group by doc_id")}

    def sets_for(principals: set[str]) -> set[int]:
        return {sid for sid, acl in sets.items() if acl & principals}

    # Sanity: the graph reproduces the loaded table for every user.
    mismatch = [u for u in members if sets_for(effective(u, groups)) != members[u]]

    chosen = None
    for q in sorted((q for q in questions if q["category"] == "permission_denied"), key=lambda q: q["id"]):
        u, gold = q["asker"], q["gold_docs"][0]
        eff = effective(u, groups)
        cands = sorted((len(m), g) for g, m in groups.items() if g not in eff and g in sets[doc_set[gold]])
        if cands:
            chosen = (q, u, cands[0][1], gold)
            break
    q_denied, U, J, D = chosen
    eff_before = effective(U, groups)
    direct = sorted((len(m), g) for g, m in groups.items() if U in m)
    L = None
    for _, g in direct:
        g2 = {k: (v - {U}) if k == g else v for k, v in groups.items()}
        if sets_for(effective(U, g2)) < sets_for(eff_before):
            L = g
            break
    new_groups = {k: set(v) for k, v in groups.items()}
    new_groups[J].add(U)
    if L:
        new_groups[L].discard(U)
    before_sets, after_sets = sorted(members[U]), sorted(sets_for(effective(U, new_groups)))
    user_qs = [q for q in questions if q["asker"] == U]
    out = {"rule": __doc__.split("Selection rule, fixed before step (a): ")[1].split("\n\n")[0].replace("\n", " "),
           "graph_reproduces_loaded_membership": not mismatch, "user": U, "joins": J, "leaves": L,
           "denied_question": q_denied["id"], "document_D": D, "steps": []}

    # (a) membership only
    s0 = index_state()
    res_before = {q["id"]: [h["chunk_id"] for h in query(qvecs[q["id"]], before_sets)] for q in user_qs}
    gold_before = {q["id"]: sorted({h["doc_id"] for h in query(qvecs[q["id"]], before_sets)} & set(q["gold_docs"]))
                   for q in user_qs}
    sql(f"delete from {SRC}.permission_set_members where user_id = '{U}'")
    sql(f"insert into {SRC}.permission_set_members (permission_set_id, user_id) values " + ",".join(f"({s}, '{U}')" for s in after_sets))
    loaded_after = sorted(int(r[0]) for r in sql(f"select permission_set_id from {SRC}.permission_set_members "
                                                 f"where user_id = '{U}'"))
    res_after = {q["id"]: [h["chunk_id"] for h in query(qvecs[q["id"]], loaded_after)] for q in user_qs}
    gold_after = {q["id"]: sorted({h["doc_id"] for h in query(qvecs[q["id"]], loaded_after)} & set(q["gold_docs"]))
                  for q in user_qs}
    s1 = index_state()
    out["steps"].append({
        "step": "a_membership", "sets_before": before_sets, "sets_after": loaded_after,
        "gained": sorted(set(loaded_after) - set(before_sets)), "lost": sorted(set(before_sets) - set(loaded_after)),
        "results_changed": {k: res_before[k] != res_after[k] for k in res_before},
        "gold_returned_before": gold_before, "gold_returned_after": gold_after,
        "row_count_before": s0["indexed_row_count"], "row_count_after": s1["indexed_row_count"],
        "version_before": s0["last_processed_commit_version"], "version_after": s1["last_processed_commit_version"],
        "chunks_delta_version_before": s0["chunks_delta_version"], "chunks_delta_version_after": s1["chunks_delta_version"],
        "members_delta_version_before": s0["permission_set_members_delta_version"],
        "members_delta_version_after": s1["permission_set_members_delta_version"],
        "new_update_ids": sorted(set(s1["pipeline_update_ids"]) - set(s0["pipeline_update_ids"])),
        "embeddings_computed": 0})

    # (b) a triggered sync with no change to chunks
    s2 = sync_and_wait(s1)
    new_b = sorted(set(s2["pipeline_update_ids"]) - set(s1["pipeline_update_ids"]))
    out["steps"].append({
        "step": "b_noop_sync", "row_count_before": s1["indexed_row_count"], "row_count_after": s2["indexed_row_count"],
        "version_before": s1["last_processed_commit_version"], "version_after": s2["last_processed_commit_version"],
        "new_update_ids": new_b, "update_metrics": {u: update_rows(u, pid) for u in new_b},
        "sync_seconds": s2.get("sync_seconds")})

    # (c) one document's ACL changes: new set, same vectors, one sync
    d_chunks = [r[0] for r in sql(f"select chunk_id from {SRC}.chunks where doc_id = '{D}' order by chunk_id")]
    old_set = doc_set[D]
    new_set = max(sets) + 1
    new_acl = sorted(sets[old_set] | {U})
    vec_q = qvecs[q_denied["id"]]
    emb_before = {h["chunk_id"]: h["embedding"] for h in query(vec_q, [old_set], ("chunk_id", "embedding"), doc=D)}
    sql(f"insert into {SRC}.permission_sets (permission_set_id, acl) select {new_set}, array({','.join(repr(a) for a in new_acl)})")
    new_members = [u["id"] for u in directory["users"] if set(new_acl) & effective(u["id"], new_groups)]
    sql(f"insert into {SRC}.permission_set_members (permission_set_id, user_id) values " + ",".join(f"({new_set}, '{u}')" for u in new_members))
    sql(f"update {SRC}.chunks set permission_set_id = {new_set} where doc_id = '{D}'")
    s3 = index_state()
    s4 = sync_and_wait(s3)
    new_c = sorted(set(s4["pipeline_update_ids"]) - set(s3["pipeline_update_ids"]))
    by_old = query(vec_q, [old_set], ("chunk_id", "doc_id"), doc=D)
    by_new = query(vec_q, [new_set], ("chunk_id", "doc_id", "embedding"), doc=D)
    emb_after = {h["chunk_id"]: h["embedding"] for h in by_new}
    same = (set(emb_before) == set(emb_after) == set(d_chunks)
            and all(np.allclose(json.loads(emb_before[c]) if isinstance(emb_before[c], str) else emb_before[c],
                                json.loads(emb_after[c]) if isinstance(emb_after[c], str) else emb_after[c],
                                atol=0, rtol=0) for c in d_chunks))
    out["steps"].append({
        "step": "c_document_acl", "document": D, "chunks": len(d_chunks), "old_set": old_set, "new_set": new_set,
        "new_set_acl_added": U, "row_count_before": s3["indexed_row_count"], "row_count_after": s4["indexed_row_count"],
        "version_before": s3["last_processed_commit_version"], "version_after": s4["last_processed_commit_version"],
        "chunks_delta_version_before": s3["chunks_delta_version"], "chunks_delta_version_after": s4["chunks_delta_version"],
        "new_update_ids": new_c, "update_metrics": {u: update_rows(u, pid) for u in new_c},
        "sync_seconds": s4.get("sync_seconds"),
        "query_old_set_returns_D_chunks_after": len(by_old), "query_new_set_returns_D_chunks_after": len(by_new),
        "synced_vectors_identical_before_after": same, "embeddings_computed": 0})
    (ROOT / "evidence" / "vs-permission-change.json").write_text(json.dumps(out, indent=2, default=str) + "\n")
    print(json.dumps(out, indent=2, default=str)[:4000])


if __name__ == "__main__":
    main()
