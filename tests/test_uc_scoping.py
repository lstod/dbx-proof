"""BizData's caller check in Unity Catalog, against BizData's Postgres, as each identity.

Run against the live workspace and the local bizdata_dbx database:

    uv run pytest tests/test_uc_scoping.py -v
"""

from __future__ import annotations

from decimal import Decimal

import pytest

from conftest import (IDENTITIES, PROFILES, SCHEMA, SCOPED, api_hash, connector, connector_hash, owner_query,
                      pg_hash, write_evidence)
from dbx.ws import SqlError, sql

MAPPED = ["owner", "partner", "consultant"]
PARITY: dict = {}


@pytest.mark.parametrize("role", MAPPED)
def test_parity(role):
    sub = IDENTITIES[role]["sub"]
    rows = {}
    for table in SCOPED:
        ph, pn = pg_hash(sub, table)
        dh, dn = api_hash(role, table)
        rows[table] = {"postgres_rows": pn, "databricks_rows": dn, "postgres_sha256": ph, "databricks_sha256": dh,
                       "match": ph == dh, "compared": "all columns" if table != "people" else
                       "all columns except cost_rate and bill_rate (masked; see uc-masks.json)"}
    PARITY[role] = {"sub": sub, "tables": rows}
    write_evidence("uc-parity.json", {"rule": "spec §4 row-set hash (dbx/rowhash.py), both sides", "identities": PARITY})
    assert all(r["match"] for r in rows.values()), {t: r for t, r in rows.items() if not r["match"]}


def test_no_caller():
    out = {"identity": IDENTITIES["nocaller"]["identity"], "tables": {}}
    for table in SCOPED:
        rows = sql(f"select * from {SCHEMA}.{table}", profile=PROFILES["nocaller"])  # raises unless SUCCEEDED
        out["tables"][table] = {"statement": "SUCCEEDED", "rows": len(rows)}
    partner_app = IDENTITIES["partner"]["identity"]
    with pytest.raises(SqlError) as err:
        sql(f"insert into {SCHEMA}.principal_identity values ('{partner_app}', 'bizdata-checks')",
            profile=PROFILES["partner"])
    out["partner_inserts_own_mapping_as_bizdata_checks"] = str(err.value)[:300]
    write_evidence("uc-no-caller.json", out)
    assert all(t["rows"] == 0 for t in out["tables"].values())
    assert "PERMISSION" in str(err.value).upper() or "PRIVILEGE" in str(err.value).upper()


def expected_rates(sub: str) -> dict[int, bool]:
    """person id -> whether this caller should see real rates, from Postgres engagement_access."""
    me = owner_query("select person_id, kind from principal_map where sub = %s", (sub,))[0]
    pid, kind = me
    visible = owner_query(
        "select distinct te.person_id from time_entries te join engagement_access ea "
        "on ea.engagement_id = te.engagement_id where ea.person_id = %s", (pid,))
    visible = {r[0] for r in visible} | ({pid} if pid > 0 else set())
    led = {r[0] for r in owner_query(
        "select distinct te.person_id from time_entries te join engagement_access ea "
        "on ea.engagement_id = te.engagement_id where ea.person_id = %s and ea.role = 'lead'", (pid,))}
    return {p: (kind == "service" or p == pid or p in led) for p in visible}


def test_masks():
    out = {"rule": "real cost_rate and bill_rate only for bizdata_service, the person, or a lead on an engagement "
                   "the person filed time on; an addition to BizData, which hides whole people rows instead",
           "identities": {}}
    real = {int(r[0]): (Decimal(r[1]), Decimal(r[2])) for r in owner_query("select id, cost_rate, bill_rate from people")}
    ok = True
    for role in MAPPED:
        exp = expected_rates(IDENTITIES[role]["sub"])
        got = sql(f"select id, cost_rate, bill_rate from {SCHEMA}.people", profile=PROFILES[role])
        wrong = []
        for pid, cost, bill in got:
            pid = int(pid)
            if exp.get(pid):
                good = cost is not None and (Decimal(cost), Decimal(bill)) == real[pid]
            else:
                good = cost is None and bill is None
            if not good:
                wrong.append(pid)
        out["identities"][role] = {"people_rows": len(got), "real_rates": sum(1 for r in got if r[1] is not None),
                                   "masked": sum(1 for r in got if r[1] is None),
                                   "expected_real": sum(exp.values()), "mismatches": wrong}
        ok = ok and not wrong and len(got) == len(exp)
    write_evidence("uc-masks.json", out)
    assert ok, out
    assert out["identities"]["consultant"]["masked"] > 0 and out["identities"]["partner"]["real_rates"] > 0


def test_agent_path():
    """The same query through databricks-sql-connector as each identity returns that identity's rows."""
    out = {"client": "databricks-sql-connector, one connection per identity (OAuth M2M for service principals)",
           "note": "service principals stand in for an agent acting as a user; the on-behalf-of user token of a "
                   "Databricks App is not tested on Free Edition", "identities": {}}
    owner_hashes = {t: api_hash("owner", t)[0] for t in SCOPED}
    ok = True
    for role in MAPPED + ["nocaller"]:
        conn = connector(role)
        try:
            res = {}
            for table in SCOPED:
                h, n = connector_hash(conn, table)
                expected = api_hash(role, table)[0]
                res[table] = {"rows": n, "matches_identity": h == expected,
                              "equals_owner_rows": h == owner_hashes[table]}
                ok = ok and h == expected and (role == "owner" or h != owner_hashes[table])
        finally:
            conn.close()
        out["identities"][role] = res
    write_evidence("uc-agent-path.json", out)
    assert ok, out
