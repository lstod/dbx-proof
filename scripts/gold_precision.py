"""AC-15 under spec §4's strict encoding, read-only (writes evidence/gold-precision.json).

gold_build --check hashes both sides at the export's scale, which caps unscaled Postgres numerics at 18 places.
§4 renders an unscaled numeric normalized, trailing zeros stripped, with no cap. This re-reads each view live
as bizdata-checks and each gold table, hashes both the §4 way, and measures what the cap rounded: the count and
the largest absolute difference between a Postgres value and its 18-place copy. The gold tables are not
rebuilt: the Genie gate ran on them and the pre-registration records their Delta versions.

    uv run python -m scripts.gold_precision
"""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

from dbx.rowhash import render, render_dbx, rowset_hash
from dbx.ws import sql
from scripts.bizdata_export import read
from scripts.gold_build import SCHEMA, VIEWS, manifest

ROOT = Path(__file__).resolve().parent.parent
GATE_TOLERANCE = Decimal("0.005")


def strict_scale(m: dict) -> int | None:
    return m["scale"] if m["pg_type"] == "numeric" else m["scale_used"]


def one(v: str, meta: list[dict]) -> dict:
    _, rows = read(v, "bizdata-checks")
    pg = rowset_hash([[render(x, strict_scale(m)) for x, m in zip(r, meta)] for r in rows])
    types = {r[0]: r[1] for r in sql(f"describe table {SCHEMA}.{v}") if r[0] and not r[0].startswith("#")}
    names = [m["name"] for m in meta]
    drows = sql(f"select {', '.join(names)} from {SCHEMA}.{v}")
    db = rowset_hash([[render_dbx(x, types[m["name"]], strict_scale(m)) for x, m in zip(r, meta)] for r in drows])
    rounded, max_err, over_tol = 0, Decimal(0), 0
    for i, m in enumerate(meta):
        if m["pg_type"] != "numeric" or m["scale"] is not None:
            continue
        q = Decimal(1).scaleb(-m["scale_used"])
        for r in rows:
            x = r[i]
            if x is None:
                continue
            err = abs(x - x.quantize(q))
            if err:
                rounded += 1
                max_err = max(max_err, err)
                over_tol += err >= GATE_TOLERANCE
    rescued = int(sql(f"select count(*) from {SCHEMA}.{v} where _rescued_data is not null")[0][0])
    return {"postgres_rows": pg[1], "databricks_rows": db[1], "postgres_sha256_strict": pg[0],
            "databricks_sha256_strict": db[0], "match_strict": pg == db, "values_rounded": rounded,
            "max_abs_rounding_error": format(max_err, "e") if max_err else "0",
            "values_over_half_cent": over_tol, "rows_with_rescued_data": rescued}


def main() -> None:
    man = manifest()
    out = {"rule": "spec §4 strict: unscaled numeric normalized, trailing zeros stripped, no 18-place cap",
           "tables": {v: one(v, man[v]["columns"]) for v in VIEWS}}
    out["all_match_strict"] = all(t["match_strict"] for t in out["tables"].values())
    out["values_rounded_total"] = sum(t["values_rounded"] for t in out["tables"].values())
    (ROOT / "evidence" / "gold-precision.json").write_text(json.dumps(out, indent=2) + "\n")
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
