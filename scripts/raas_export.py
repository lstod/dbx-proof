"""Export raas's 1x MiniLM corpus (stored vectors, no re-embedding) and load it into dbx_proof.raas.

One read-only session on raas_r3_a_1x_1 (default_transaction_read_only=on) reads chunks, group_members and
the source counts. raas's own `Truth` (eval/leak_sweep.py, from raas-wt/r3-a/source) is dumped once through
r3-a's venv for the leak sweep. Each distinct ACL becomes a permission_set_id; permission_set_members is the
flattened effective membership per user (raas's group_members, resolved as app/principals.py does).

    uv run python -m scripts.raas_export          # export, upload, create tables
    uv run python -m scripts.raas_export --check  # counts and a 20-vector comparison against the export
"""

from __future__ import annotations

import argparse
import json
import random
import subprocess
from pathlib import Path

import numpy as np
import psycopg
import pyarrow as pa
import pyarrow.parquet as pq

from dbx.ws import CATALOG, client, sql

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data" / "raas"
RAAS = Path(__file__).resolve().parents[2].joinpath("raas-wt/r3-a")
DSN = "postgresql://postgres:postgres@127.0.0.1:5435/raas_r3_a_1x_1"
SCHEMA = f"{CATALOG}.raas"
VOLUME = f"/Volumes/{CATALOG}/raas/files"

TRUTH_DUMP = r"""
import json, sys
from pathlib import Path
from eval.leak_sweep import Truth, CANARY
t = Truth.load(Path("source"))
json.dump({"users": t.users, "canaries": t.canaries, "canary_pattern": CANARY.pattern,
           "doc_acl": {d: m.get("acl") or [] for d, m in t.meta.items()},
           "user_principals": {u: sorted(p) for u, p in t.user_principals.items()}}, sys.stdout)
"""

EFFECTIVE = """
WITH RECURSIVE reach(principal) AS (
    SELECT %(u)s::text
    UNION
    SELECT gm.group_id FROM group_members gm JOIN reach r ON gm.member_id = r.principal
)
SELECT principal FROM reach
"""


def export() -> dict:
    DATA.mkdir(parents=True, exist_ok=True)
    truth = json.loads(subprocess.run([str(RAAS / ".venv/bin/python"), "-c", TRUTH_DUMP], cwd=RAAS,
                                      capture_output=True, text=True, check=True).stdout)
    (DATA / "truth.json").write_text(json.dumps(truth))
    with psycopg.connect(DSN, options="-c default_transaction_read_only=on") as conn:
        assert conn.execute("show default_transaction_read_only").fetchone()[0] == "on"
        counts = conn.execute("select count(*), count(distinct acl), sum(superseded::int), count(distinct doc_id) "
                              "from chunks").fetchone()
        rows = conn.execute("select chunk_id, doc_id, title, text, embedding::real[], acl, superseded "
                            "from chunks order by chunk_id").fetchall()
        users = sorted(set(truth["users"]))
        principals = {u: sorted({u} | {r[0] for r in conn.execute(EFFECTIVE, {"u": u}).fetchall()}) for u in users}
        embedder = conn.execute("select stats->>'embedder' from index_runs order by run_id desc limit 1").fetchone()[0]
    acls = sorted({tuple(sorted(r[5])) for r in rows})
    set_of = {acl: i + 1 for i, acl in enumerate(acls)}
    vecs = np.asarray([r[4] for r in rows], dtype=np.float32)
    np.save(DATA / "vectors.npy", vecs)
    chunks = pa.table({
        "chunk_id": [r[0] for r in rows], "doc_id": [r[1] for r in rows], "title": [r[2] for r in rows],
        "text": [r[3] for r in rows],
        "embedding": pa.array([v.tolist() for v in vecs], type=pa.list_(pa.float32())),
        "permission_set_id": pa.array([set_of[tuple(sorted(r[5]))] for r in rows], type=pa.int32()),
        "superseded": [bool(r[6]) for r in rows],
    })
    pq.write_table(chunks, DATA / "chunks.parquet")
    sets = pa.table({"permission_set_id": pa.array(list(set_of.values()), type=pa.int32()),
                     "acl": [list(a) for a in set_of]})
    pq.write_table(sets, DATA / "permission_sets.parquet")
    members = [(sid, u) for acl, sid in set_of.items() for u in users if set(acl) & set(principals[u])]
    pq.write_table(pa.table({"permission_set_id": pa.array([m[0] for m in members], type=pa.int32()),
                             "user_id": [m[1] for m in members]}), DATA / "permission_set_members.parquet")
    ug = [(u, p) for u in users for p in principals[u] if p != u]
    pq.write_table(pa.table({"user_id": [g[0] for g in ug], "group_id": [g[1] for g in ug]}),
                   DATA / "user_groups.parquet")
    source = {"database": "raas_r3_a_1x_1", "chunks": counts[0], "distinct_acls": counts[1], "superseded": counts[2],
              "documents": counts[3], "embedder": embedder, "dimension": int(vecs.shape[1]),
              "users": len(users), "permission_set_members_rows": len(members), "user_groups_rows": len(ug)}
    (DATA / "source-counts.json").write_text(json.dumps(source, indent=2))
    return source


def load() -> None:
    w = client()
    sql(f"create schema if not exists {SCHEMA}")
    sql(f"create volume if not exists {SCHEMA}.files")
    for name in ("chunks", "permission_sets", "permission_set_members", "user_groups"):
        with open(DATA / f"{name}.parquet", "rb") as f:
            w.files.upload(f"{VOLUME}/{name}.parquet", f, overwrite=True)
    sql(f"create or replace table {SCHEMA}.chunks tblproperties (delta.enableChangeDataFeed = true) as "
        f"select * from read_files('{VOLUME}/chunks.parquet', format => 'parquet')")
    sql(f"alter table {SCHEMA}.chunks alter column chunk_id set not null")
    for name in ("permission_sets", "permission_set_members", "user_groups"):
        sql(f"create or replace table {SCHEMA}.{name} as "
            f"select * from read_files('{VOLUME}/{name}.parquet', format => 'parquet')")


def check() -> dict:
    src = json.loads((DATA / "source-counts.json").read_text())
    got = sql(f"select count(*), count(distinct permission_set_id), sum(cast(superseded as int)), "
              f"count(distinct doc_id), min(size(embedding)), max(size(embedding)) from {SCHEMA}.chunks")[0]
    members = int(sql(f"select count(*) from {SCHEMA}.permission_set_members")[0][0])
    vecs = np.load(DATA / "vectors.npy")
    ids = pq.read_table(DATA / "chunks.parquet", columns=["chunk_id"]).column(0).to_pylist()
    random.seed(20261214)
    sample = random.sample(range(len(ids)), 20)
    with psycopg.connect(DSN, options="-c default_transaction_read_only=on") as conn:
        src_vecs = {r[0]: np.asarray(r[1], dtype=np.float32) for r in conn.execute(
            "select chunk_id, embedding::real[] from chunks where chunk_id = any(%s)", ([ids[i] for i in sample],))}
    dbx_rows = sql(f"select chunk_id, to_json(embedding) from {SCHEMA}.chunks where chunk_id in ("
                   + ",".join(f"'{ids[i]}'" for i in sample) + ")")
    max_diff = 0.0
    for cid, emb in dbx_rows:
        d = np.asarray(json.loads(emb), dtype=np.float32)
        max_diff = max(max_diff, float(np.abs(d - src_vecs[cid]).max()))
    out = {"source": src, "databricks": {"chunks": int(got[0]), "permission_sets": int(got[1]),
                                         "superseded": int(got[2]), "documents": int(got[3]),
                                         "embedding_size_min_max": [int(got[4]), int(got[5])],
                                         "permission_set_members_rows": members},
           "vector_sample": {"n": len(dbx_rows), "max_abs_diff_vs_raas_db": max_diff, "tolerance": 1e-6},
           "no_re_embedding": "vectors are read from raas_r3_a_1x_1.chunks.embedding; nothing is embedded"}
    out["pass"] = (out["databricks"]["chunks"] == src["chunks"] and out["databricks"]["permission_sets"] ==
                   src["distinct_acls"] and len(dbx_rows) == 20 and max_diff <= 1e-6
                   and members == src["permission_set_members_rows"])
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true")
    args = ap.parse_args()
    if not args.check:
        print(json.dumps(export(), indent=2))
        load()
    out = check()
    (ROOT / "evidence").mkdir(exist_ok=True)
    (ROOT / "evidence" / "raas-export.json").write_text(json.dumps(out, indent=2) + "\n")
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
