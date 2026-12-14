"""The one row-set encoding both sides of a parity check are hashed with (spec §4, "Row-set hash").

Values arrive as Python objects from psycopg or as strings from the Databricks statement API; both are
rendered to the same text before hashing.
"""

from __future__ import annotations

import hashlib
from datetime import date, datetime, timezone
from decimal import Decimal


def render(value, scale: int | None = None) -> str:
    if value is None:
        return "\\N"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, int):
        return str(value)
    if isinstance(value, (Decimal, float)):
        d = Decimal(str(value))
        if scale is not None:
            return f"{d:.{scale}f}"
        s = format(d.normalize(), "f")
        return s
    return str(value)


def render_dbx(value: str | None, type_name: str, scale: int | None = None) -> str:
    """A value from the statement API's JSON_ARRAY format (strings), given its Databricks type."""
    if value is None:
        return "\\N"
    t = type_name.lower()
    if t.startswith("decimal"):
        return render(Decimal(value), scale)
    if t in ("double", "float"):
        return render(Decimal(value), scale)
    if t.startswith("timestamp"):
        v = value.replace("Z", "+00:00")
        dt = datetime.fromisoformat(v)
        return render(dt)
    if t == "boolean":
        return "true" if value in ("true", "True", "1") else "false"
    return value


def rowset_hash(rows: list[list[str]]) -> tuple[str, int]:
    lines = sorted("\t".join(r) for r in rows)
    data = "\n".join(lines).encode("utf-8")
    return hashlib.sha256(data).hexdigest(), len(lines)
