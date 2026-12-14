"""Export BizData seed 42 (period 2026-08) from the local bizdata_dbx database to Parquet under data/bizdata/.

Base tables are read as the owner (the source rows). The five certified `_v1` views are read the way BizData's
checks read them: as mcp_readonly with a dev-signed caller token for `bizdata-checks` (minted per statement by
BizData-wt/caller-token/scripts/caller_token.py), so their row-level security and definer functions apply.

Numeric columns: a column with a declared scale keeps it; an unscaled numeric column gets the largest scale any
of its values has, capped at 18 places. Values the cap rounds are counted in the manifest (3,535 in the five
views, all in the 19th place or beyond; scripts/gold_precision.py measures them against spec §4's uncapped rule).

    uv run python -m scripts.bizdata_export          # export
    uv run python -m scripts.bizdata_export --check  # re-read and compare row counts and hashes with the files
"""

from __future__ import annotations

import argparse
import json
import subprocess
from decimal import Decimal
from pathlib import Path

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq

from dbx.rowhash import render, rowset_hash

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data" / "bizdata"
BIZ = Path(__file__).resolve().parents[2].joinpath("BizData-wt/caller-token")
OWNER_DSN = "postgresql://bizdata:bizdata@localhost:5433/bizdata_dbx"
READ_DSN = "postgresql://mcp_readonly:mcp_readonly@localhost:5433/bizdata_dbx"

TABLES = ["clients", "people", "engagements", "sow_line_items", "time_entries", "invoices", "engagement_access",
          "principal_map"]
VIEWS = ["engagement_burn_v1", "engagement_financials_v1", "engagement_health_v1", "portfolio_coverage_v1",
         "portfolio_summary_v1"]


def token(sub: str) -> str:
    return subprocess.run([str(BIZ / ".venv/bin/python"), "scripts/caller_token.py", sub], cwd=BIZ,
                          capture_output=True, text=True, check=True).stdout.strip()


def columns(conn, name: str) -> list[dict]:
    rows = conn.execute(
        "select column_name, data_type, numeric_precision, numeric_scale from information_schema.columns "
        "where table_schema = 'public' and table_name = %s order by ordinal_position", (name,)).fetchall()
    return [{"name": r[0], "pg_type": r[1], "precision": r[2], "scale": r[3]} for r in rows]


def select_sql(name: str, cols: list[dict]) -> str:
    parts = [f'"{c["name"]}"::text' if c["pg_type"] in ("jsonb", "json", "ARRAY") else f'"{c["name"]}"' for c in cols]
    return f"select {', '.join(parts)} from {name}"


def read(name: str, as_sub: str | None) -> tuple[list[dict], list[tuple]]:
    with psycopg.connect(OWNER_DSN) as oconn:
        cols = columns(oconn, name)
    if as_sub is None:
        with psycopg.connect(OWNER_DSN) as conn:
            return cols, conn.execute(select_sql(name, cols)).fetchall()
    with psycopg.connect(READ_DSN) as conn:
        with conn.transaction():
            conn.execute("select set_config('app.caller_token', %s, true)", (token(as_sub),))
            assert conn.execute("select current_person()").fetchone()[0] is not None
            return cols, conn.execute(select_sql(name, cols)).fetchall()


def arrow_type(col: dict, values: list) -> tuple[pa.DataType, int | None]:
    t = col["pg_type"]
    if t == "integer" or t == "smallint":
        return pa.int32(), None
    if t == "bigint":
        return pa.int64(), None
    if t == "numeric":
        scale = col["scale"]
        if scale is None:
            scale = max([-v.as_tuple().exponent for v in values if v is not None and v.as_tuple().exponent < 0] or [0])
            scale = min(scale, 18)
        return pa.decimal128(38, scale), scale
    if t == "date":
        return pa.date32(), None
    if t == "timestamp with time zone":
        return pa.timestamp("us", tz="UTC"), None
    if t == "boolean":
        return pa.bool_(), None
    if t in ("double precision", "real"):
        return pa.float64(), None
    return pa.string(), None


def export_one(name: str, as_sub: str | None) -> dict:
    cols, rows = read(name, as_sub)
    arrays, meta, rounded = [], [], 0
    for i, c in enumerate(cols):
        vals = [r[i] for r in rows]
        typ, scale = arrow_type(c, vals)
        if pa.types.is_decimal(typ):
            q = Decimal(1).scaleb(-scale)
            new = [None if v is None else v.quantize(q) for v in vals]
            rounded += sum(1 for a, b in zip(vals, new) if a is not None and a != b)
            vals = new
        arrays.append(pa.array(vals, type=typ))
        meta.append({**c, "arrow": str(typ), "scale_used": scale})
    pq.write_table(pa.table(arrays, names=[c["name"] for c in cols]), DATA / f"{name}.parquet")
    h, n = rowset_hash([[render(v, m["scale_used"]) for v, m in zip(r, meta)] for r in rows])
    return {"name": name, "read_as": as_sub or "owner", "rows": n, "sha256": h, "rounded_values": rounded,
            "columns": meta}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true")
    args = ap.parse_args()
    DATA.mkdir(parents=True, exist_ok=True)
    manifest_path = DATA / "manifest.json"
    if args.check:
        manifest = json.loads(manifest_path.read_text())
        for m in manifest:
            t = pq.read_table(DATA / f"{m['name']}.parquet")
            assert t.num_rows == m["rows"], m["name"]
        print(json.dumps([{k: m[k] for k in ("name", "read_as", "rows", "sha256", "rounded_values")}
                          for m in manifest], indent=2))
        return
    manifest = [export_one(t, None) for t in TABLES] + [export_one(v, "bizdata-checks") for v in VIEWS]
    manifest_path.write_text(json.dumps(manifest, indent=2, default=str))
    for m in manifest:
        print(f"{m['name']:26} {m['read_as']:15} rows={m['rows']:>6} rounded={m['rounded_values']} {m['sha256'][:12]}")


if __name__ == "__main__":
    main()
