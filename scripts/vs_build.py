"""Build the Delta Sync index on dbx_proof.raas.chunks and record its status (evidence/vs-index.json).

    uv run python -m scripts.vs_build           # create the index if missing, then record status
    uv run python -m scripts.vs_build --status  # record status only
    uv run python -m scripts.vs_build --probe-c9  # can an index be built from a row-filtered table, and what does it return?
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from databricks.sdk.service.vectorsearch import (DeltaSyncVectorIndexSpecRequest, EmbeddingVectorColumn,
                                                 PipelineType, VectorIndexType)

from dbx.ws import CATALOG, client, sql

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "evidence" / "vs-index.json"
ENDPOINT = "dbx-proof-vs"
INDEX = f"{CATALOG}.raas.chunks_index"
SOURCE = f"{CATALOG}.raas.chunks"


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def status(name: str = INDEX) -> dict:
    w = client()
    idx = w.vector_search_indexes.get_index(name)
    st = idx.status
    d = idx.as_dict()
    spec = d.get("delta_sync_index_spec", {})
    return {"checked_at": now(), "name": name, "ready": st.ready, "indexed_row_count": st.indexed_row_count,
            "message": (st.message or "")[:500], "pipeline_id": spec.get("pipeline_id"),
            "pipeline_type": spec.get("pipeline_type"), "status_raw": d.get("status")}


def create() -> None:
    w = client()
    try:
        w.vector_search_indexes.get_index(INDEX)
        return
    except Exception:
        pass
    w.vector_search_indexes.create_index(
        name=INDEX, endpoint_name=ENDPOINT, primary_key="chunk_id", index_type=VectorIndexType.DELTA_SYNC,
        delta_sync_index_spec=DeltaSyncVectorIndexSpecRequest(
            source_table=SOURCE, pipeline_type=PipelineType.TRIGGERED,
            embedding_vector_columns=[EmbeddingVectorColumn(name="embedding", embedding_dimension=384)],
            columns_to_sync=["chunk_id", "doc_id", "title", "text", "embedding", "permission_set_id", "superseded"]))


def probe_c9() -> dict:
    """C9: a row filter on the source table. Is the index buildable, and does it hold the filtered-out rows?"""
    w = client()
    t = f"{CATALOG}.probe.vs_rf"
    idx_name = f"{CATALOG}.probe.vs_rf_index"
    out: dict = {"checked_at": now(), "source": t}
    if not sql(f"show tables in {CATALOG}.probe like 'vs_rf'"):
        sql(f"create table {t} tblproperties (delta.enableChangeDataFeed = true) as "
            f"select * from {CATALOG}.probe.vs_t")
        sql(f"create or replace function {CATALOG}.probe.f_rf(ps int) returns boolean return ps = 0")
        sql(f"alter table {t} set row filter {CATALOG}.probe.f_rf on (permission_set_id)")
    out["rows_visible_to_owner_through_filter"] = int(sql(f"select count(*) from {t}")[0][0])
    try:
        w.vector_search_indexes.get_index(idx_name)
    except Exception:
        try:
            w.vector_search_indexes.create_index(
                name=idx_name, endpoint_name=ENDPOINT, primary_key="id", index_type=VectorIndexType.DELTA_SYNC,
                delta_sync_index_spec=DeltaSyncVectorIndexSpecRequest(
                    source_table=t, pipeline_type=PipelineType.TRIGGERED,
                    embedding_vector_columns=[EmbeddingVectorColumn(name="emb", embedding_dimension=8)],
                    columns_to_sync=["id", "permission_set_id", "text", "emb"]))
            out["create_index"] = "accepted"
        except Exception as exc:
            out["create_index"] = f"refused: {type(exc).__name__}: {exc}"[:600]
            return out
    st = status(idx_name)
    out["index_status"] = {k: st[k] for k in ("ready", "indexed_row_count", "message")}
    if st["ready"]:
        res = w.vector_search_indexes.query_index(idx_name, columns=["id", "permission_set_id"],
                                                  query_vector=[0.5] * 8, num_results=10)
        out["query_rows"] = len(res.result.data_array or [])
        out["query_permission_set_ids"] = sorted({int(float(r[1])) for r in res.result.data_array or []})
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--probe-c9", action="store_true")
    ap.add_argument("--wait", type=int, default=0, help="poll up to N minutes for ready")
    args = ap.parse_args()
    if args.probe_c9:
        out = probe_c9()
        (ROOT / "evidence" / "vs-c9-probe.json").write_text(json.dumps(out, indent=2) + "\n")
        print(json.dumps(out, indent=2))
        return
    if not args.status:
        create()
    created = json.loads(OUT.read_text()) if OUT.exists() else {"requested_at": now()}
    deadline = time.monotonic() + args.wait * 60
    st = status()
    while not st["ready"] and time.monotonic() < deadline:
        time.sleep(30)
        st = status()
    created["latest"] = st
    if st["ready"] and "ready_seen_at" not in created:
        created["ready_seen_at"] = st["checked_at"]
    OUT.write_text(json.dumps(created, indent=2, default=str) + "\n")
    print(json.dumps(st, indent=2, default=str)[:1500])


if __name__ == "__main__":
    main()
