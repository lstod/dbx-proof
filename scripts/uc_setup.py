"""Load BizData into dbx_proof.bizdata and attach the caller check (sql/uc_filters.sql).

Delta tables come from the Parquet that scripts/bizdata_export.py wrote. principal_identity maps each
Databricks identity to a BizData sub: the owner (written from current_user() in SQL, so the email never passes
through this repo) to bizdata-checks, the partner service principal to a partner who leads engagements, the
consultant service principal to a consultant who leads none. The no-caller service principal is not mapped.

Grants follow the spec's Privileges constraint: the three service principals get USE CATALOG, USE SCHEMA on
bizdata, and SELECT on the seven scoped tables, nothing else.

    uv run python -m scripts.uc_setup          # load, map, attach filters and masks, grant
    uv run python -m scripts.uc_setup --check  # list tables, filters, masks and grants
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import psycopg

from dbx.ws import client, sql

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data" / "bizdata"
SCHEMA = "dbx_proof.bizdata"
VOLUME = "/Volumes/dbx_proof/bizdata/files"
SCOPED = ["engagement_access", "engagements", "time_entries", "invoices", "sow_line_items", "clients", "people"]
LOADED = SCOPED + ["principal_map"]
OWNER_DSN = "postgresql://bizdata:bizdata@localhost:5433/bizdata_dbx"


def pick_subs() -> dict:
    """Partner: the lowest-id partner who leads at least one engagement. Consultant: the consultant on the most
    engagements who leads none (lowest id on a tie)."""
    with psycopg.connect(OWNER_DSN) as conn:
        partner = conn.execute(
            "select m.sub from people p join principal_map m on m.person_id = p.id "
            "where p.role = 'partner' and exists (select 1 from engagement_access ea "
            "where ea.person_id = p.id and ea.role = 'lead') order by p.id limit 1").fetchone()[0]
        consultant = conn.execute(
            "select m.sub from people p join principal_map m on m.person_id = p.id "
            "join engagement_access ea on ea.person_id = p.id where p.role = 'consultant' "
            "group by m.sub, p.id having count(*) filter (where ea.role = 'lead') = 0 "
            "order by count(*) desc, p.id limit 1").fetchone()[0]
    return {"owner": "bizdata-checks", "partner": partner, "consultant": consultant, "nocaller": None}


def statements(path: Path) -> list[str]:
    text = "\n".join(l for l in path.read_text().splitlines() if not l.lstrip().startswith("--"))
    return [s.strip() for s in text.split(";\n") if s.strip().rstrip(";")]


def setup() -> dict:
    w = client()
    ids = json.loads((ROOT / "evidence" / "identities.json").read_text())
    subs = pick_subs()
    sql(f"create schema if not exists {SCHEMA}")
    sql(f"create volume if not exists {SCHEMA}.files")
    for t in LOADED:
        with open(DATA / f"{t}.parquet", "rb") as f:
            w.files.upload(f"{VOLUME}/{t}.parquet", f, overwrite=True)
        sql(f"create or replace table {SCHEMA}.{t} as select * from read_files('{VOLUME}/{t}.parquet', "
            f"format => 'parquet')")
    sql(f"create or replace table {SCHEMA}.principal_identity (identity string not null, sub string not null) "
        f"comment 'Databricks identity (current_user()) to BizData principal_map.sub'")
    sql(f"insert into {SCHEMA}.principal_identity select current_user(), 'bizdata-checks'")
    for role in ("partner", "consultant"):
        sql(f"insert into {SCHEMA}.principal_identity values ('{ids[role]['application_id']}', '{subs[role]}')")
    for stmt in statements(ROOT / "sql" / "uc_filters.sql"):
        sql(stmt)
    for role in ("partner", "consultant", "nocaller"):
        app = ids[role]["application_id"]
        sql(f"grant use catalog on catalog dbx_proof to `{app}`")
        sql(f"grant use schema on schema {SCHEMA} to `{app}`")
        for t in SCOPED:
            sql(f"grant select on table {SCHEMA}.{t} to `{app}`")
    mapping = {role: {"sub": subs[role], "identity": ("owner (current_user(), redacted)" if role == "owner"
                                                      else ids[role]["application_id"] if role != "nocaller"
                                                      else f"{ids[role]['application_id']} (not mapped)")}
               for role in subs}
    (ROOT / "evidence" / "uc-identities.json").write_text(json.dumps(mapping, indent=2) + "\n")
    return mapping


def check() -> dict:
    out = {"tables": {}, "grants": {}}
    for t in LOADED + ["principal_identity"]:
        n = sql(f"select count(*) from {SCHEMA}.{t}")[0][0]
        out["tables"][t] = {"rows_seen_by_owner": int(n)}
    rf = sql("select table_name, filter_name from dbx_proof.information_schema.row_filters "
             "where table_schema = 'bizdata'")
    cm = sql("select table_name, column_name, mask_name from dbx_proof.information_schema.column_masks "
             "where table_schema = 'bizdata'")
    for t, f in rf:
        out["tables"].setdefault(t, {})["row_filter"] = f
    for t, c, m in cm:
        out["tables"].setdefault(t, {}).setdefault("masks", {})[c] = m
    ids = json.loads((ROOT / "evidence" / "identities.json").read_text())
    for role, info in ids.items():
        app = info["application_id"]
        g = sql(f"select 'catalog', privilege_type, catalog_name from dbx_proof.information_schema.catalog_privileges "
                f"where grantee = '{app}' union all "
                f"select 'schema', privilege_type, schema_name from dbx_proof.information_schema.schema_privileges "
                f"where grantee = '{app}' union all "
                f"select 'table', privilege_type, table_schema || '.' || table_name "
                f"from dbx_proof.information_schema.table_privileges where grantee = '{app}' union all "
                f"select 'routine', privilege_type, specific_schema || '.' || specific_name "
                f"from dbx_proof.information_schema.routine_privileges where grantee = '{app}'")
        out["grants"][role] = sorted(" ".join(r) for r in g)
    out["pass"] = (all("row_filter" in out["tables"][t] for t in SCOPED)
                   and set(out["tables"]["people"].get("masks", {})) == {"cost_rate", "bill_rate"}
                   and not any("bizdata.principal" in g or "MODIFY" in g or "ALL" in g
                               for gs in out["grants"].values() for g in gs))
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true")
    args = ap.parse_args()
    if not args.check:
        print(json.dumps(setup(), indent=2))
    out = check()
    (ROOT / "evidence" / "uc-setup.json").write_text(json.dumps(out, indent=2) + "\n")
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
