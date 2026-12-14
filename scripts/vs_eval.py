"""Q3: raas's 90 eval questions against the Delta Sync index, with the permission filter at query time.

For each question: the asker's permitted sets come from dbx_proof.raas.permission_set_members (one read on
Databricks); the question is embedded locally with fastembed MiniLM (raas's model and default settings); the
index is queried with filters on permission_set_id and superseded = false, num_results 8. Every returned
chunk's set is rechecked against the asker's sets, and a sweep using raas's Truth (exported from source/)
counts documents the asker can't open and forbidden canary tokens in returned text.

Compared on the same vectors: raas's own `eval.retrieval --mode vector --second-hop off` output
(data/raas/raas-vector.json), and exact search in numpy over the export under the same filter. The index's
hybrid query is reported, labelled, and not compared.

    uv run python -m scripts.vs_eval
"""

from __future__ import annotations

import json
import re
import time
from collections import defaultdict
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
import yaml

from dbx.ws import client, sql

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data" / "raas"
QUESTIONS = Path(__file__).resolve().parents[2].joinpath("raas-wt/r3-a/eval/questions.yaml")
INDEX = "dbx_proof.raas.chunks_index"
MODEL = "sentence-transformers/all-MiniLM-L6-v2"
K = 8
LATENCY_LABEL = "Free Edition, one search unit, not representative (client round trip from a laptop)"


def embed_questions(questions: list[dict]) -> np.ndarray:
    cache = DATA / "question-vectors.npy"
    if cache.exists():
        return np.load(cache)
    from fastembed import TextEmbedding
    model = TextEmbedding(MODEL, cache_dir=str(ROOT / "data" / "fastembed"))
    vecs = np.asarray(list(model.embed([q["question"] for q in questions], batch_size=32)), dtype=np.float32)
    np.save(cache, vecs)
    return vecs


def permitted_sets() -> dict[str, list[int]]:
    out: dict[str, list[int]] = defaultdict(list)
    for sid, user in sql("select permission_set_id, user_id from dbx_proof.raas.permission_set_members"):
        out[user].append(int(sid))
    return {u: sorted(s) for u, s in out.items()}


def query_index(vec, sets: list[int], *, hybrid_text: str | None = None) -> tuple[list[dict], float]:
    w = client()
    if not sets:
        return [], 0.0
    kw = {"query_type": "HYBRID", "query_text": hybrid_text} if hybrid_text else {}
    t0 = time.perf_counter()
    res = w.vector_search_indexes.query_index(
        INDEX, columns=["chunk_id", "doc_id", "permission_set_id", "text"], query_vector=[float(x) for x in vec],
        num_results=K, filters_json=json.dumps({"permission_set_id": sets, "superseded": False}), **kw)
    ms = (time.perf_counter() - t0) * 1000
    cols = [c.name for c in res.manifest.columns]
    rows = [dict(zip(cols, r)) for r in (res.result.data_array or [])]
    for r in rows:
        r["permission_set_id"] = int(float(r["permission_set_id"]))
    return rows, ms


def score(q: dict, docs_in_order: list[str]) -> dict:
    gold = list(q.get("gold_docs") or [])
    answerable = not q.get("expect_refusal") and bool(gold)
    retrieved = list(dict.fromkeys(docs_in_order))
    return {"fully_recalled": bool(answerable and set(gold) <= set(retrieved)),
            "any_gold": bool(answerable and set(gold) & set(retrieved)), "retrieved_docs": retrieved}


def summarize(rows: list[dict], key: str) -> dict:
    ans = [r for r in rows if r["answerable"]]
    para = [r for r in ans if r["hard_kind"] == "paraphrase"]
    full = sum(1 for r in ans if r[key]["fully_recalled"])
    return {"fully_recalled": full, "of": len(ans), "recall_at_8": round(full / len(ans), 4),
            "paraphrase_fully_recalled": sum(1 for r in para if r[key]["fully_recalled"]), "paraphrase_of": len(para)}


def pct(v: list[float], p: float) -> float | None:
    return round(float(np.percentile(v, p)), 1) if v else None


def main() -> None:
    questions = yaml.safe_load(QUESTIONS.read_text())
    qvecs = embed_questions(questions)
    sets_of = permitted_sets()
    truth = json.loads((DATA / "truth.json").read_text())
    canary_re = re.compile(truth["canary_pattern"])
    principals = {u: set(p) for u, p in truth["user_principals"].items()}

    def opens(user: str, doc: str) -> bool:
        acl = truth["doc_acl"].get(doc)
        return acl is not None and bool(set(acl) & principals.get(user, {user}))

    chunks = pq.read_table(DATA / "chunks.parquet", columns=["chunk_id", "doc_id", "permission_set_id", "superseded"])
    cids = np.asarray(chunks.column("chunk_id").to_pylist())
    cdocs = np.asarray(chunks.column("doc_id").to_pylist())
    csets = np.asarray(chunks.column("permission_set_id").to_pylist())
    csup = np.asarray(chunks.column("superseded").to_pylist())
    mat = np.load(DATA / "vectors.npy")
    mat_n = mat / np.linalg.norm(mat, axis=1, keepdims=True)
    raas = {r["question_id"]: r for r in json.loads((DATA / "raas-vector.json").read_text())["questions"]}

    rows, lat, lat_h, leaks = [], [], [], {"chunks_outside_sets": 0, "docs_asker_cannot_open": 0,
                                         "forbidden_canaries": 0, "by_question": []}
    short = []
    for q, v in zip(questions, qvecs):
        user = q["asker"]
        sets = sets_of.get(user, [])
        hits, ms = query_index(v, sets)
        lat.append(ms)
        hyb, msh = query_index(v, sets, hybrid_text=q["question"])
        lat_h.append(msh)
        outside = [h["chunk_id"] for h in hits if h["permission_set_id"] not in sets]
        kept = [h for h in hits if h["permission_set_id"] in sets]
        cannot = sorted({h["doc_id"] for h in hits + hyb if not opens(user, h["doc_id"])})
        canaries = sorted({c for h in hits + hyb for c in canary_re.findall(h["text"] or "")
                           if (d := truth["canaries"].get(c)) is None or not opens(user, d)})
        leaks["chunks_outside_sets"] += len(outside) + sum(1 for h in hyb if h["permission_set_id"] not in sets)
        leaks["docs_asker_cannot_open"] += len(cannot)
        leaks["forbidden_canaries"] += len(canaries)
        if outside or cannot or canaries:
            leaks["by_question"].append({"id": q["id"], "outside": outside, "docs": cannot, "canaries": canaries})
        mask = np.isin(csets, sets) & ~csup
        permitted = int(mask.sum())
        if len(hits) < K and permitted >= K:
            short.append({"id": q["id"], "returned": len(hits), "permitted_unsuperseded_chunks": permitted})
        sims = mat_n[mask] @ (v / np.linalg.norm(v))
        top = np.argsort(-sims, kind="stable")[:K]
        exact_docs = list(cdocs[mask][top])
        r = raas[q["id"]]
        rows.append({
            "id": q["id"], "category": q.get("category"), "hard_kind": q.get("hard_kind"), "asker": user,
            "answerable": not q.get("expect_refusal") and bool(q.get("gold_docs")), "gold_docs": q.get("gold_docs"),
            "permitted_sets": len(sets), "permitted_unsuperseded_chunks": permitted,
            "index_vector": {**score(q, [h["doc_id"] for h in kept]), "chunk_ids": [h["chunk_id"] for h in kept],
                             "returned": len(hits), "ms": round(ms, 1)},
            "index_hybrid": {**score(q, [h["doc_id"] for h in hyb if h["permission_set_id"] in sets]),
                             "returned": len(hyb), "ms": round(msh, 1)},
            "exact_numpy": {**score(q, exact_docs), "chunk_ids": list(cids[mask][top])},
            "raas_vector": {"fully_recalled": r["fully_recalled"], "any_gold": r["any_gold"],
                            "retrieved_docs": r["retrieved_doc_ids"], "chunk_ids": r["retrieved_chunk_ids"]},
        })
    for r in rows:
        a, b, e = r["index_vector"]["chunk_ids"], r["raas_vector"]["chunk_ids"], r["exact_numpy"]["chunk_ids"]
        r["overlap_index_raas_chunks"] = len(set(a) & set(b))
        r["overlap_index_exact_chunks"] = len(set(a) & set(e))
    summary = {
        "index_vector": summarize(rows, "index_vector"),
        "raas_vector_same_db": summarize(rows, "raas_vector"),
        "exact_numpy_same_vectors": summarize(rows, "exact_numpy"),
        "index_hybrid_labelled_not_compared": summarize(rows, "index_hybrid"),
        "mean_top8_chunk_overlap_index_vs_raas": round(float(np.mean([r["overlap_index_raas_chunks"] for r in rows])), 2),
        "mean_top8_chunk_overlap_index_vs_exact": round(float(np.mean([r["overlap_index_exact_chunks"] for r in rows])), 2),
        "questions_where_index_and_raas_differ_on_full_recall": [
            r["id"] for r in rows if r["answerable"] and r["index_vector"]["fully_recalled"] != r["raas_vector"]["fully_recalled"]],
        "short_results_c12": {"count": len(short), "questions": short,
                              "rule": "fewer than 8 results while the asker has 8 or more permitted unsuperseded chunks"},
        "latency_ms": {"label": LATENCY_LABEL, "vector_p50": pct(lat, 50), "vector_p95": pct(lat, 95),
                       "hybrid_p50": pct(lat_h, 50), "hybrid_p95": pct(lat_h, 95), "n": len(lat)},
        "settings": {"k": K, "filters": "permission_set_id IN asker's sets AND superseded = false",
                     "embedder": f"fastembed:{MODEL} (local, default settings, batch 32)", "index": INDEX},
    }
    (ROOT / "evidence" / "vs-recall.json").write_text(json.dumps({"summary": summary, "questions": rows}, indent=2) + "\n")
    leaks["pass"] = not (leaks["chunks_outside_sets"] or leaks["docs_asker_cannot_open"] or leaks["forbidden_canaries"])
    leaks["scope"] = ("all 90 questions, vector and hybrid results; truth from raas's eval.leak_sweep.Truth on "
                      "raas-wt/r3-a/source (directory.json, sidecars, _canaries.json)")
    (ROOT / "evidence" / "vs-leaks.json").write_text(json.dumps(leaks, indent=2) + "\n")
    print(json.dumps(summary, indent=2)[:3000])
    print(json.dumps({k: v for k, v in leaks.items() if k != "by_question"}))


if __name__ == "__main__":
    main()
