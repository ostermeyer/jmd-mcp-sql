# SPDX-License-Identifier: Apache-2.0
"""Share paging, counting, and diagnostics across relational reads."""

from __future__ import annotations

import time
from typing import Any

from jmd import serialize

from ._context import TranslatorContext
from ._debug import DebugInfo
from ._errors import RequestError
from ._parsing import integer_control
from ._query_results import _paginated_jmd, _row_to_jmd, _rows_to_jmd
from ._sql import _quote_identifier


def count_requested(frontmatter: dict[str, Any]) -> bool:
    """Read the boolean count control consistently across query paths."""
    value = frontmatter.get("count", False)
    if not isinstance(value, bool):
        raise RequestError(
            "count must be true or false.",
            code="invalid_control",
            field="count",
        )
    return value


def order_by(raw: object, columns: dict[str, str | None]) -> str:
    """Resolve a sort list to SQL without changing invalid directions."""
    parts: list[str] = []
    for item in str(raw).split(","):
        term = item.strip()
        if not term:
            continue
        # Prefer the complete name, allowing columns whose name has spaces.
        name = term
        direction = "ASC"
        if name not in columns:
            tokens = term.rsplit(None, 1)
            if len(tokens) == 2 and tokens[1].upper() in {"ASC", "DESC"}:
                name, direction = tokens[0], tokens[1].upper()
        if name not in columns or columns[name] is None:
            raise RequestError(
                f"Unknown or ambiguous sort column '{term}'.",
                field="sort",
                suggestion="Use an available column with optional asc or desc.",
                available=sorted(name for name, ref in columns.items() if ref),
            )
        parts.append(f"{columns[name]} {direction}")
    return " ORDER BY " + ", ".join(parts) if parts else ""


def result_namespace(columns: set[str]) -> dict[str, str | None]:
    """Quote result names for shared sorting and expression validation."""
    return {name: _quote_identifier(name) for name in columns}


def execute_read(
    ctx: TranslatorContext,
    sql: str,
    params: list[Any],
    label: str,
    frontmatter: dict[str, Any],
    debug: DebugInfo,
    *,
    count_only: bool = False,
    exact: bool = False,
    projection: list[str] | None = None,
) -> str:
    """Execute a prepared read and serialize its established response shape.

    Args:
        ctx: Connection and schema context.
        sql: Complete SELECT without paging.
        params: Values bound to the SELECT.
        label: Result document label.
        frontmatter: Parsed controls.
        debug: Collector shared with query compilation.
        count_only: Return the number of result rows without fetching them.
        exact: Preserve the data-read single-row and not-found contract.
        projection: Optional projection of already validated aggregate names.

    Returns:
        Serialized JMD result; the caller adds diagnostics and ignored keys.
    """
    started = time.perf_counter()
    count_sql = f"SELECT COUNT(*) FROM ({sql})"
    if count_only:
        total = ctx.conn.execute(count_sql, params).fetchone()[0]
        _record_execution(ctx, debug, count_sql, params, started)
        return serialize({}, label=label, frontmatter={"count": total})

    size = (
        integer_control(frontmatter["page-size"], "page-size")
        if "page-size" in frontmatter else 0
    )
    page = 1
    total = 0
    executed_sql = sql
    if size > 0:
        page = max(1, integer_control(frontmatter.get("page", 1), "page"))
        total = ctx.conn.execute(count_sql, params).fetchone()[0]
        offset = (page - 1) * size
        executed_sql += f" LIMIT {size} OFFSET {offset}"
        if debug.wants("resolved"):
            debug.resolved.extend([
                ("page-size", f"LIMIT {size}"), ("page", f"OFFSET {offset}")
            ])
    rows = ctx.fetchall(executed_sql, params)
    if projection:
        rows = [{name: row[name] for name in projection} for row in rows]
    _record_execution(ctx, debug, executed_sql, params, started)
    if size > 0:
        return _paginated_jmd(rows, label, total, page, size)
    if exact and not rows:
        error = RequestError(
            f"No records found in {label}", code="not_found", status=404
        )
        return serialize(error.payload(), label="Error")
    if exact and len(rows) == 1:
        return _row_to_jmd(rows[0], label)
    return _rows_to_jmd(rows, label)


def _record_execution(
    ctx: TranslatorContext,
    debug: DebugInfo,
    sql: str,
    params: list[Any],
    started: float,
) -> None:
    """Record the statement actually executed in every read path."""
    if not debug.active:
        return
    debug.sql = sql
    debug.timing_ms = (time.perf_counter() - started) * 1000
    if debug.wants("plan"):
        debug.plan = ctx.explain(sql, params)
