"""Q4 claims C3 and C4, and the nested-filter rule (AC-7).

C3: a view over time_entries, owned by the owner and granted to the partner service principal, read as the
partner. Does the row filter on the table under the view still apply to the partner?

Nested filters: a probe table whose row filter function reads another probe table that has its own row filter.
Is the attach refused, or the read, and with what error?

C4: the row filter's per-query cost on Free Edition. The same aggregate over time_entries run five times each,
result cache off, by: the owner on an unfiltered copy, the owner on the filtered table (bizdata_service, so the
filter takes its is_member() branch), and the partner on the filtered table (the lookup branch). Durations are
client wall time plus, where it has landed, system.query.history total_duration_ms for the same statement ids.

    uv run python -m scripts.uc_claims
"""

from __future__ import annotations

import json
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path

from databricks import sql as dbsql
from databricks.sdk.core import Config

from dbx.ws import SqlError, sql, warehouse_id

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = "dbx_proof.bizdata"
PROBE = "dbx_proof.probe"
VIEW = f"{SCHEMA}.v_time_entries_claims"
COPY = f"{PROBE}.time_entries_unfiltered"
PROFILES = {"owner": "liam-free", "partner": "liam-free-sp"}
RUNS = 5
AGG = "select count(*), sum(hours) from {t}"


def now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def ids() -> dict:
    return json.loads((ROOT / "evidence" / "uc-identities.json").read_text())


def connect(role: str):
    cfg = Config(profile=PROFILES[role])
    return dbsql.connect(server_hostname=cfg.host.replace("https://", ""),
                         http_path=f"/sql/1.0/warehouses/{warehouse_id()}",
                         credentials_provider=lambda: cfg.authenticate,
                         session_configuration={"use_cached_result": "false"})


def c3_view() -> dict:
    partner = ids()["partner"]["identity"]
    sql(f"create or replace view {VIEW} comment 'uc_claims C3 test view' as select * from {SCHEMA}.time_entries")
    sql(f"grant select on table {VIEW} to `{partner}`")
    q_view = AGG.format(t=VIEW)
    q_table = AGG.format(t=f"{SCHEMA}.time_entries")
    out = {"view": VIEW, "granted_to": "partner service principal (SELECT on the view only)"}
    out["owner_table"] = sql(q_table)[0]
    out["partner_table"] = sql(q_table, profile=PROFILES["partner"])[0]
    try:
        out["partner_view"] = sql(q_view, profile=PROFILES["partner"])[0]
        out["partner_view_error"] = None
    except SqlError as exc:
        out["partner_view"] = None
        out["partner_view_error"] = str(exc)[:400]
    out["view_bypasses_filter"] = (out["partner_view"] is not None
                                   and out["partner_view"] != out["partner_table"])
    out["filter_applies_through_view"] = out["partner_view"] == out["partner_table"]
    return out


def nested() -> dict:
    outer, inner = f"{PROBE}.nf_outer", f"{PROBE}.nf_inner"
    sql(f"create or replace table {inner} as select id, id % 2 = 0 as allowed from range(10)")
    sql(f"create or replace function {PROBE}.nf_inner_rf(a boolean) returns boolean return a")
    sql(f"alter table {inner} set row filter {PROBE}.nf_inner_rf on (allowed)")
    sql(f"create or replace table {outer} as select id from range(10)")
    sql(f"create or replace function {PROBE}.nf_outer_rf(i bigint) returns boolean "
        f"return exists (select 1 from {inner} n where n.id = i)")
    out = {"inner": f"{inner} (row filter keeps even ids)", "outer": f"{outer} (row filter reads {inner})"}
    try:
        sql(f"alter table {outer} set row filter {PROBE}.nf_outer_rf on (id)")
        out["attach"] = "accepted"
    except SqlError as exc:
        out["attach"] = f"refused: {str(exc)[:400]}"
        return out
    try:
        rows = sql(f"select id from {outer} order by id")
        out["read"] = "returned rows"
        out["ids_returned"] = [int(r[0]) for r in rows]
        out["sees_inner_filtered"] = out["ids_returned"] == [0, 2, 4, 6, 8]
    except SqlError as exc:
        out["read"] = f"refused: {str(exc)[:400]}"
    return out


def timed(role: str, table: str) -> list[dict]:
    runs = []
    with connect(role) as conn:
        with conn.cursor() as cur:
            cur.execute("select 1")
            cur.fetchall()
            for _ in range(RUNS):
                t0 = time.perf_counter()
                cur.execute(AGG.format(t=table))
                row = cur.fetchall()[0]
                runs.append({"wall_ms": round((time.perf_counter() - t0) * 1000, 1), "query_id": cur.query_id,
                             "result": [str(v) for v in row]})
    return runs


def history(query_ids: list[str]) -> dict:
    quoted = ",".join(f"'{q}'" for q in query_ids)
    rows = sql(f"select statement_id, total_duration_ms, execution_duration_ms, from_result_cache "
               f"from system.query.history where statement_id in ({quoted})")
    return {r[0]: {"total_duration_ms": int(r[1]) if r[1] else None,
                   "execution_duration_ms": int(r[2]) if r[2] else None, "from_result_cache": r[3]} for r in rows}


def c4_cost() -> dict:
    sql(f"create or replace table {COPY} as select * from read_files("
        f"'/Volumes/dbx_proof/bizdata/files/time_entries.parquet', format => 'parquet')")
    cases = {"owner_unfiltered_copy": ("owner", COPY),
             "owner_filtered_service_branch": ("owner", f"{SCHEMA}.time_entries"),
             "partner_filtered_lookup_branch": ("partner", f"{SCHEMA}.time_entries")}
    out = {"query": AGG.format(t="<table>"), "rows_in_table": 40000, "runs_each": RUNS, "result_cache": "off",
           "warehouse": "Serverless Starter Warehouse (2X-Small)", "cases": {}}
    for name, (role, table) in cases.items():
        runs = timed(role, table)
        out["cases"][name] = {"role": role, "table": table, "runs": runs,
                              "median_wall_ms": statistics.median(r["wall_ms"] for r in runs)}
    all_ids = [r["query_id"] for c in out["cases"].values() for r in c["runs"]]
    hist = {}
    for _ in range(18):
        hist = history(all_ids)
        if len(hist) == len(all_ids):
            break
        time.sleep(20)
    out["query_history_rows_found"] = f"{len(hist)} of {len(all_ids)}"
    for c in out["cases"].values():
        durs = []
        for r in c["runs"]:
            h = hist.get(r["query_id"])
            r["history"] = h
            if h and h["total_duration_ms"] is not None:
                durs.append(h["total_duration_ms"])
        c["median_total_duration_ms"] = statistics.median(durs) if durs else None
    return out


def main() -> None:
    out = {"checked_at": now()}
    out["c3_view_over_filtered_table"] = c3_view()
    out["nested_filters"] = nested()
    out["c4_filter_cost"] = c4_cost()
    out["finished_at"] = now()
    (ROOT / "evidence" / "uc-claims.json").write_text(json.dumps(out, indent=2) + "\n")
    print(json.dumps({k: v for k, v in out.items() if k != "c4_filter_cost"}, indent=2))
    for name, c in out["c4_filter_cost"]["cases"].items():
        print(name, c["median_wall_ms"], c["median_total_duration_ms"], c["runs"][0]["result"])
    print("history", out["c4_filter_cost"]["query_history_rows_found"])


if __name__ == "__main__":
    main()
