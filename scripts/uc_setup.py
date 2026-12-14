"""Load BizData into dbx_proof.bizdata and attach the caller check (sql/uc_filters.sql).

Delta tables come from the Parquet that scripts/bizdata_export.py wrote. principal_identity maps each
Databricks identity to a BizData sub: the owner (written from current_user() in SQL, so the email never passes
through this repo) to bizdata-checks, the partner service principal to a partner who leads engagements, the
consultant service principal to a consultant who leads none. The no-caller service principal is not mapped.

Grants follow the spec's Privileges constraint: the three service principals get USE CATALOG, USE SCHEMA on
bizdata, and SELECT on the seven scoped tables, nothing else. The partner also gets SELECT on the C3 test view
(scripts/uc_claims.py). --check fails on any grant outside that set; --revoke-strays revokes those grants.

    uv run python -m scripts.uc_setup                 # load, map, attach filters and masks, grant
    uv run python -m scripts.uc_setup --check         # list tables, filters, masks and grants
    uv run python -m scripts.uc_setup --revoke-strays # revoke grants outside the expected set, then check
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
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


def expected_grants(role: str) -> set[str]:
    want = {"catalog USE_CATALOG dbx_proof", "schema USE_SCHEMA bizdata"}
    want |= {f"table SELECT bizdata.{t}" for t in SCOPED}
    if role == "partner":
        want.add("table SELECT bizdata.v_time_entries_claims")
    return want


def grants_of(app: str) -> list[str]:
    g = sql(f"select 'catalog', privilege_type, catalog_name from dbx_proof.information_schema.catalog_privileges "
            f"where grantee = '{app}' union all "
            f"select 'schema', privilege_type, schema_name from dbx_proof.information_schema.schema_privileges "
            f"where grantee = '{app}' union all "
            f"select 'table', privilege_type, table_schema || '.' || table_name "
            f"from dbx_proof.information_schema.table_privileges where grantee = '{app}' union all "
            f"select 'routine', privilege_type, specific_schema || '.' || specific_name "
            f"from dbx_proof.information_schema.routine_privileges where grantee = '{app}'")
    return sorted(" ".join(r) for r in g)


def revoke_strays() -> dict:
    """Revoke every grant a service principal holds in dbx_proof outside expected_grants(). Drops nothing."""
    ids = json.loads((ROOT / "evidence" / "identities.json").read_text())
    kinds = {"catalog": "catalog", "schema": "schema", "table": "table", "routine": "function"}
    revoked = []
    for role, info in ids.items():
        app = info["application_id"]
        for g in grants_of(app):
            if g in expected_grants(role):
                continue
            kind, priv, obj = g.split(" ", 2)
            full = obj if kind == "catalog" else f"dbx_proof.{obj}"
            try:
                sql(f"revoke {priv.replace('_', ' ')} on {kinds[kind]} {full} from `{app}`")
                err = None
            except Exception as e:
                err = str(e).splitlines()[0][:200]
            revoked.append({"role": role, "grant": g, "error": err,
                            "revoked_at": datetime.now(timezone.utc).isoformat(timespec="seconds")})
    return {"revoked": revoked}


def partner_reads_copy() -> dict:
    """The C4 cost copy (dbx_proof.probe.time_entries_unfiltered) must be owner-only."""
    try:
        n = sql("select count(*) from dbx_proof.probe.time_entries_unfiltered", profile="liam-free-sp")[0][0]
        return {"readable": True, "rows": int(n)}
    except Exception as e:
        msg = str(e)
        return {"readable": False, "error_class": msg.split("]")[0].lstrip("[") if "]" in msg else msg[:80]}


def partner_probe_history() -> dict:
    """Every statement the partner ran that names dbx_proof.probe, as far as system.query.history has caught up."""
    app = json.loads((ROOT / "evidence" / "identities.json").read_text())["partner"]["application_id"]
    covered = sql("select max(start_time) from system.query.history")[0][0]
    rows = sql(f"select start_time, execution_status, statement_text from system.query.history "
               f"where executed_by = '{app}' and lower(statement_text) like '%probe%' order by start_time")
    return {"history_covers_until": covered,
            "statements": [{"at": r[0], "status": r[1], "statement": r[2][:200],
                            "reads_unfiltered_copy": "time_entries_unfiltered" in r[2]} for r in rows]}


def check() -> dict:
    out = {"tables": {}, "grants": {}, "unexpected_grants": {}}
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
        out["grants"][role] = grants_of(info["application_id"])
        extra = sorted(set(out["grants"][role]) - expected_grants(role))
        missing = sorted(expected_grants(role) - set(out["grants"][role]))
        if extra or missing:
            out["unexpected_grants"][role] = {"extra": extra, "missing": missing}
    out["pass"] = (all("row_filter" in out["tables"][t] for t in SCOPED)
                   and set(out["tables"]["people"].get("masks", {})) == {"cost_rate", "bill_rate"}
                   and not out["unexpected_grants"])
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true")
    mode.add_argument("--revoke-strays", action="store_true")
    mode.add_argument("--partner-history", action="store_true")
    args = ap.parse_args()
    if args.partner_history:
        path = ROOT / "evidence" / "uc-grants-fix.json"
        fix = json.loads(path.read_text())
        fix["partner_probe_history"] = partner_probe_history()
        path.write_text(json.dumps(fix, indent=2) + "\n")
        print(json.dumps(fix["partner_probe_history"], indent=2))
        return
    if args.revoke_strays:
        now = lambda: datetime.now(timezone.utc).isoformat(timespec="seconds")
        before = check()
        fix = {"before": {"at": now(), "pass": before["pass"], "unexpected_grants": before["unexpected_grants"],
                          "partner_reads_unfiltered_copy": partner_reads_copy()}}
        fix.update(revoke_strays())
        fix["after_partner_reads_unfiltered_copy"] = {"at": now(), **partner_reads_copy()}
        (ROOT / "evidence" / "uc-grants-fix.json").write_text(json.dumps(fix, indent=2) + "\n")
        print(json.dumps(fix, indent=2))
    elif not args.check:
        print(json.dumps(setup(), indent=2))
    out = check()
    (ROOT / "evidence" / "uc-setup.json").write_text(json.dumps(out, indent=2) + "\n")
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
