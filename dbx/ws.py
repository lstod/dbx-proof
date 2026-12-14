"""Workspace access shared by the scripts and tests.

Credentials come only from ~/.databrickscfg profiles; nothing here reads or prints a token.
"""

from __future__ import annotations

import os
import time
from functools import cache

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import Disposition, Format, StatementState

OWNER = os.environ.get("DBX_PROFILE", "liam-free")
SECOND = os.environ.get("DBX_SECOND_PROFILE", "liam-free-sp")
CATALOG = os.environ.get("DBX_CATALOG", "dbx_proof")
WAREHOUSE_NAME = "Serverless Starter Warehouse"


@cache
def client(profile: str = OWNER) -> WorkspaceClient:
    return WorkspaceClient(profile=profile)


@cache
def warehouse_id() -> str:
    for wh in client().warehouses.list():
        if wh.name == WAREHOUSE_NAME:
            return wh.id
    raise RuntimeError("no starter warehouse")


class SqlError(RuntimeError):
    pass


def sql(statement: str, profile: str = OWNER, params: list | None = None, timeout: float = 600) -> list[list]:
    """Run one statement on the starter warehouse as the given profile and return all rows."""
    w = client(profile)
    resp = w.statement_execution.execute_statement(
        statement=statement,
        warehouse_id=warehouse_id(),
        wait_timeout="50s",
        disposition=Disposition.INLINE,
        format=Format.JSON_ARRAY,
        parameters=params,
    )
    deadline = time.monotonic() + timeout
    while resp.status.state in (StatementState.PENDING, StatementState.RUNNING):
        if time.monotonic() > deadline:
            w.statement_execution.cancel_execution(resp.statement_id)
            raise SqlError(f"timeout: {statement[:80]}")
        time.sleep(2)
        resp = w.statement_execution.get_statement(resp.statement_id)
    if resp.status.state != StatementState.SUCCEEDED:
        err = resp.status.error
        raise SqlError(f"{err.error_code if err else ''}: {err.message if err else resp.status.state}")
    rows = list(resp.result.data_array or []) if resp.result else []
    chunk = resp.result.next_chunk_index if resp.result else None
    while chunk is not None:
        part = w.statement_execution.get_statement_result_chunk_n(resp.statement_id, chunk)
        rows.extend(part.data_array or [])
        chunk = part.next_chunk_index
    return rows


def columns(statement_rows_profile: str, table: str) -> list[str]:
    rows = sql(f"describe table {table}", profile=statement_rows_profile)
    out = []
    for name, *_ in rows:
        if not name or name.startswith("#"):
            break
        out.append(name)
    return out
