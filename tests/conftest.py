"""Shared readers for the Unity Catalog scoping tests: Postgres as a BizData sub, Databricks as a profile."""

from __future__ import annotations

import json
import subprocess
from decimal import Decimal
from functools import cache
from pathlib import Path

import psycopg
from databricks import sql as dbsql
from databricks.sdk.core import Config

from dbx.rowhash import render, rowset_hash
from dbx.ws import sql, warehouse_id

ROOT = Path(__file__).resolve().parent.parent
BIZ = Path(__file__).resolve().parents[2].joinpath("BizData-wt/caller-token")
READ_DSN = "postgresql://mcp_readonly:mcp_readonly@localhost:5433/bizdata_dbx"
OWNER_DSN = "postgresql://bizdata:bizdata@localhost:5433/bizdata_dbx"
SCHEMA = "dbx_proof.bizdata"
SCOPED = ["engagement_access", "engagements", "time_entries", "invoices", "sow_line_items", "clients", "people"]
RATE_COLUMNS = {"cost_rate", "bill_rate"}

IDENTITIES = json.loads((ROOT / "evidence" / "uc-identities.json").read_text())
PROFILES = {"owner": "liam-free", "partner": "liam-free-sp", "consultant": "liam-free-sp-consultant",
            "nocaller": "liam-free-sp-nocaller"}
MANIFEST = {m["name"]: m for m in json.loads((ROOT / "data" / "bizdata" / "manifest.json").read_text())}


def compared_columns(table: str) -> list[dict]:
    """people is compared without its rates (the masks are tested on their own)."""
    return [c for c in MANIFEST[table]["columns"] if not (table == "people" and c["name"] in RATE_COLUMNS)]


def token(sub: str) -> str:
    return subprocess.run([str(BIZ / ".venv/bin/python"), "scripts/caller_token.py", sub], cwd=BIZ,
                          capture_output=True, text=True, check=True).stdout.strip()


@cache
def pg_rows(sub: str, table: str, cols: tuple[str, ...]) -> tuple:
    with psycopg.connect(READ_DSN) as conn:
        with conn.transaction():
            conn.execute("select set_config('app.caller_token', %s, true)", (token(sub),))
            rows = conn.execute(f"select {', '.join(cols)} from {table}").fetchall()
    return tuple(rows)


def render_pg(table: str, rows) -> list[list[str]]:
    meta = compared_columns(table)
    return [[render(v, m["scale_used"]) for v, m in zip(r, meta)] for r in rows]


def render_api(table: str, rows) -> list[list[str]]:
    """Statement API JSON_ARRAY strings, rendered by the column's Postgres type."""
    meta = compared_columns(table)
    out = []
    for r in rows:
        line = []
        for v, m in zip(r, meta):
            if v is None:
                line.append(render(None))
            elif m["pg_type"] == "numeric":
                line.append(render(Decimal(v), m["scale_used"]))
            elif m["pg_type"].startswith("timestamp"):
                from datetime import datetime
                line.append(render(datetime.fromisoformat(v.replace("Z", "+00:00"))))
            elif m["pg_type"] == "boolean":
                line.append("true" if v in ("true", "True", "1") else "false")
            else:
                line.append(v)
        out.append(line)
    return out


def pg_hash(sub: str, table: str) -> tuple[str, int]:
    cols = tuple(c["name"] for c in compared_columns(table))
    return rowset_hash(render_pg(table, pg_rows(sub, table, cols)))


@cache
def api_rows(role: str, table: str) -> tuple:
    cols = ", ".join(c["name"] for c in compared_columns(table))
    return tuple(tuple(r) for r in sql(f"select {cols} from {SCHEMA}.{table}", profile=PROFILES[role]))


def api_hash(role: str, table: str) -> tuple[str, int]:
    return rowset_hash(render_api(table, api_rows(role, table)))


def connector(role: str):
    cfg = Config(profile=PROFILES[role])
    return dbsql.connect(server_hostname=cfg.host.replace("https://", ""),
                         http_path=f"/sql/1.0/warehouses/{warehouse_id()}",
                         credentials_provider=lambda: cfg.authenticate)


def connector_hash(conn, table: str) -> tuple[str, int]:
    cols = ", ".join(c["name"] for c in compared_columns(table))
    with conn.cursor() as cur:
        cur.execute(f"select {cols} from {SCHEMA}.{table}")
        rows = cur.fetchall()
    return rowset_hash(render_pg(table, [tuple(r) for r in rows]))


def write_evidence(name: str, data) -> None:
    (ROOT / "evidence" / name).write_text(json.dumps(data, indent=2, default=str) + "\n")


@cache
def owner_query(q: str, params: tuple = ()) -> tuple:
    with psycopg.connect(OWNER_DSN) as conn:
        return tuple(conn.execute(q, params).fetchall())
