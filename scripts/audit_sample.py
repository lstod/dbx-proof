"""Run sql/audit.sql for the run window and keep the redacted output (AC-8, claims C5 and C6).

Every value equal to the owner's current_user() becomes "owner"; each service principal's application id becomes
its role; any other email-shaped value becomes "<email>". A query that returns nothing is kept as
"not populated in the run window" with the time checked. Each run is kept under its own check time, so the
re-run before the handoff doesn't overwrite the first.

    uv run python -m scripts.audit_sample
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path

from databricks.sdk.service.sql import StatementParameterListItem

from dbx.ws import SqlError, sql

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "evidence" / "audit-sample.json"
SINCE = "2026-12-14T16:58:00Z"
EMAIL = re.compile(r"[\w.+-]+@[\w-]+(\.[\w-]+)+")


def queries() -> list[tuple[str, str]]:
    text = (ROOT / "sql" / "audit.sql").read_text()
    out = []
    for block in text.split("-- name: ")[1:]:
        name, body = block.split("\n", 1)
        out.append((name.strip(), body.strip().rstrip(";")))
    return out


def redactor():
    owner = sql("select current_user()")[0][0]
    ids = json.loads((ROOT / "evidence" / "uc-identities.json").read_text())
    roles = {owner: "owner"}
    for role, v in ids.items():
        if role != "owner":
            roles[v["identity"].split(" ")[0]] = f"{role} service principal"

    def red(v):
        if isinstance(v, str):
            for k, r in roles.items():
                v = v.replace(k, r)
            return EMAIL.sub("<email>", v)
        return v
    return red


def main() -> None:
    red = redactor()
    checked = datetime.now(timezone.utc).isoformat(timespec="seconds")
    run = {"checked_at": checked, "since": SINCE, "queries": {}}
    params = [StatementParameterListItem(name="since", value=SINCE, type="TIMESTAMP")]
    for name, q in queries():
        try:
            rows = sql(q, params=params)
            rows = [[red(v) for v in r] for r in rows]
            run["queries"][name] = {"rows": len(rows), "sample": rows[:25]} if rows else {
                "rows": 0, "status": "not populated in the run window", "checked_at": checked}
        except SqlError as exc:
            run["queries"][name] = {"error": red(str(exc))[:500]}
    actions = run["queries"].get("audit_bizdata_actions_and_keys", {}).get("sample", [])
    run["action_names_seen_for_bizdata"] = sorted({r[0] for r in actions})
    hist = run["queries"].get("query_history_clients", {}).get("sample", [])
    run["client_applications_seen"] = sorted({str(r[2]) for r in hist})
    prior = json.loads(OUT.read_text()) if OUT.exists() else {"runs": []}
    prior["runs"].append(run)
    OUT.write_text(json.dumps(prior, indent=2, default=str) + "\n")
    print(json.dumps({k: (v if k != "queries" else {n: {kk: vv for kk, vv in d.items() if kk != "sample"}
                                                    for n, d in v.items()}) for k, v in run.items()}, indent=2))


if __name__ == "__main__":
    main()
