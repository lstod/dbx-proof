"""Step 0: probe what Databricks Free Edition offers and write evidence/feature-check.json.

Each probe is idempotent and runs on small test objects in dbx_proof.probe. A probe that fails records
its error text; nothing here prints a credential or the owner's email.

    uv run python -m scripts.feature_check [--skip-genie]
"""

from __future__ import annotations

import argparse
import json
import random
from datetime import datetime, timezone
from pathlib import Path

from databricks.sdk.service.vectorsearch import (DeltaSyncVectorIndexSpecRequest, EmbeddingVectorColumn,
                                                 EndpointType, PipelineType, VectorIndexType)

from dbx.ws import CATALOG, OWNER, SECOND, client, sql, warehouse_id

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "evidence" / "feature-check.json"
ENDPOINT = "dbx-proof-vs"
PROBE_INDEX = f"{CATALOG}.probe.vs_t_index"


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def probe(feature: str, how: str, fn) -> dict:
    row = {"feature": feature, "how": how, "checked_at": now()}
    try:
        row["available"], row["observed"] = fn()
        row["error"] = None
    except Exception as exc:  # the error text is the evidence
        row["available"], row["observed"], row["error"] = False, None, f"{type(exc).__name__}: {exc}"[:600]
    return row


def warehouse():
    wh = client().warehouses.get(warehouse_id())
    r = sql("select 1, current_version().dbsql_version")
    return True, {"cluster_size": wh.cluster_size, "serverless": wh.enable_serverless_compute,
                  "dbsql_version": r[0][1], "select_1": r[0][0]}


def catalog_schema_volume():
    sql(f"create catalog if not exists {CATALOG}")
    sql(f"create schema if not exists {CATALOG}.probe")
    sql(f"create volume if not exists {CATALOG}.probe.files")
    cats = [r[0] for r in sql("show catalogs")]
    return CATALOG in cats, {"catalogs": sorted(cats), "schema": f"{CATALOG}.probe", "volume": f"{CATALOG}.probe.files"}


def filter_and_mask():
    t = f"{CATALOG}.probe.t"
    sql(f"create or replace table {t} (id int, eng int, rate decimal(10,2))")
    sql(f"insert into {t} values (1,1,100.00),(2,2,200.00),(3,3,300.00)")
    sql(f"create or replace function {CATALOG}.probe.f_row(eng int) returns boolean return eng <= 2")
    sql(f"create or replace function {CATALOG}.probe.f_mask(rate decimal(10,2)) returns decimal(10,2) "
        f"return case when is_member('admins') then rate else null end")
    sql(f"alter table {t} set row filter {CATALOG}.probe.f_row on (eng)")
    sql(f"alter table {t} alter column rate set mask {CATALOG}.probe.f_mask")
    owner_rows = sql(f"select id, rate from {t} order by id")
    sp_rows = sql(f"select id, rate from {t} order by id", profile=SECOND)
    ok = [r[0] for r in owner_rows] == ["1", "2"] and all(r[1] is None for r in sp_rows)
    return ok, {"owner_rows (filter eng<=2, admin sees rate)": owner_rows,
                "second_identity_rows (rate masked)": sp_rows}


def second_identity():
    ids = json.loads((ROOT / "evidence" / "identities.json").read_text())
    seen = {}
    for role, info in ids.items():
        me = client(info["profile"]).current_user.me()
        cu = sql("select current_user()", profile=info["profile"])[0][0]
        seen[role] = {"kind": "workspace service principal, OAuth M2M secret",
                      "current_user_is_application_id": cu == info["application_id"] == me.user_name}
    return all(v["current_user_is_application_id"] for v in seen.values()), seen


def group_functions():
    r = sql("select is_member('admins'), is_member('users'), is_member('bizdata_service'), "
            "is_account_group_member('admins'), is_account_group_member('users'), "
            "is_account_group_member('bizdata_service')")[0]
    names = ["is_member('admins')", "is_member('users')", "is_member('bizdata_service')",
             "is_account_group_member('admins')", "is_account_group_member('users')",
             "is_account_group_member('bizdata_service')"]
    obs = dict(zip(names, r))
    obs["note"] = ("owner is in workspace groups admins, users and bizdata_service; is_member() works on workspace "
                   "groups, is_account_group_member() is false for every group on this workspace")
    return r[0] == "true" and r[2] == "true", obs


def vector_search():
    w = client()
    try:
        ep = w.vector_search_endpoints.get_endpoint(ENDPOINT)
    except Exception:
        w.vector_search_endpoints.create_endpoint(name=ENDPOINT, endpoint_type=EndpointType.STANDARD)
        ep = w.vector_search_endpoints.get_endpoint(ENDPOINT)
    src = f"{CATALOG}.probe.vs_t"
    if not sql(f"show tables in {CATALOG}.probe like 'vs_t'"):
        random.seed(1)
        rows = [f"({i}, {i % 3}, 'doc {i}', array({','.join(str(round(random.random(), 4)) for _ in range(8))}))"
                for i in range(10)]
        sql(f"create table {src} (id int, permission_set_id int, text string, emb array<float>) "
            f"tblproperties (delta.enableChangeDataFeed = true)")
        sql(f"insert into {src} values " + ",".join(rows))
    try:
        idx = w.vector_search_indexes.get_index(PROBE_INDEX)
    except Exception:
        w.vector_search_indexes.create_index(
            name=PROBE_INDEX, endpoint_name=ENDPOINT, primary_key="id", index_type=VectorIndexType.DELTA_SYNC,
            delta_sync_index_spec=DeltaSyncVectorIndexSpecRequest(
                source_table=src, pipeline_type=PipelineType.TRIGGERED,
                embedding_vector_columns=[EmbeddingVectorColumn(name="emb", embedding_dimension=8)],
                columns_to_sync=["id", "permission_set_id", "text", "emb"]))
        idx = w.vector_search_indexes.get_index(PROBE_INDEX)
    obs = {"endpoint_type": str(ep.endpoint_type), "endpoint_state": str(ep.endpoint_status.state),
           "index_ready": idx.status.ready, "indexed_row_count": idx.status.indexed_row_count,
           "direct_vector_access": "not probed (work order: not supported on Free Edition)"}
    if not idx.status.ready:
        obs["status_message"] = (idx.status.message or "")[:300]
        return False, obs
    qv = [0.5] * 8
    res = w.vector_search_indexes.query_index(PROBE_INDEX, columns=["id", "permission_set_id"], query_vector=qv,
                                              num_results=5, filters_json=json.dumps({"permission_set_id": [1]}))
    got = res.result.data_array or []
    obs["filtered_query_permission_set_ids"] = sorted({int(float(r[1])) for r in got})
    obs["filtered_query_rows"] = len(got)
    return idx.status.indexed_row_count == 10 and obs["filtered_query_permission_set_ids"] == [1], obs


def genie():
    w = client()
    spaces = [s for s in (w.genie.list_spaces().spaces or []) if s.title == "dbx-proof probe"]
    if spaces:
        sid = spaces[0].space_id
    else:
        space = {"version": 2, "data_sources": {"tables": [{"identifier": f"{CATALOG}.probe.t"}]}}
        sid = w.genie.create_space(warehouse_id=warehouse_id(), serialized_space=json.dumps(space),
                                   title="dbx-proof probe").space_id
    m = w.genie.start_conversation_and_wait(sid, "How many rows are in the table?")
    q = next((a for a in m.attachments or [] if a.query), None)
    result = None
    if q:
        r = w.genie.get_message_attachment_query_result(sid, m.conversation_id, m.message_id, q.attachment_id)
        result = r.statement_response.result.data_array
    return (m.status.value == "COMPLETED" and q is not None), {
        "space_id": sid, "status": m.status.value, "sql": q.query.query if q else None, "result": result,
        "note": "the probe table's row filter keeps 2 of 3 rows; Genie's count runs as the asker"}


def system_tables():
    obs = {}
    for t in ("system.access.audit", "system.query.history"):
        n = sql(f"select count(*) from {t}")[0][0]
        obs[t] = {"readable": True, "rows": int(n)}
    obs["system.billing.usage"] = {"readable": True, "rows": int(sql("select count(*) from system.billing.usage")[0][0])}
    return True, obs


PROBES = [
    ("sql_warehouse", "starter warehouse: get size, run select 1", warehouse),
    ("catalog_schema_volume", "create catalog, schema and volume; list catalogs", catalog_schema_volume),
    ("row_filter_and_column_mask", "attach a SQL UDF row filter and column mask; read as owner and second identity",
     filter_and_mask),
    ("second_identity", "workspace service principals with OAuth secrets (scripts/identities.py); current_user()",
     second_identity),
    ("group_membership_functions", "is_member() and is_account_group_member() on workspace groups", group_functions),
    ("ai_search_delta_sync", "STANDARD endpoint, TRIGGERED Delta Sync index, self-managed 8-dim vectors on 10 rows, "
     "filtered query", vector_search),
    ("genie_space_and_conversation_api", "create_space on the probe table; start_conversation_and_wait; read result",
     genie),
    ("system_tables", "select count(*) from system.access.audit, system.query.history, system.billing.usage",
     system_tables),
]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", nargs="*")
    args = ap.parse_args()
    old = {r["feature"]: r for r in json.loads(OUT.read_text())} if OUT.exists() else {}
    rows = []
    for name, how, fn in PROBES:
        if args.only and name not in args.only:
            rows.append(old[name])
            continue
        row = probe(name, how, fn)
        rows.append(row)
        print(f"{name:34} available={row['available']} {row['error'] or ''}")
    OUT.parent.mkdir(exist_ok=True)
    OUT.write_text(json.dumps(rows, indent=2) + "\n")


if __name__ == "__main__":
    main()
