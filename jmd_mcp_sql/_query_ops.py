# SPDX-License-Identifier: Apache-2.0
"""Dispatch queries and execute simple filtered reads."""

from __future__ import annotations

import time

from jmd import JMDQueryParser, serialize

from ._context import TranslatorContext
from ._debug import (
    _check_frontmatter,
    _parse_debug,
    _prepend_debug,
    _prepend_ignored_keys,
)
from ._errors import RequestError
from ._filters import build_where_from_fields
from ._parsing import integer_control, parse_input
from ._query_aggregates import _aggregate
from ._query_joins import _query_with_joins
from ._query_parser import (
    _AGG_FUNCS,
    _parse_join_specs,
    _parse_select_cols,
)
from ._query_results import _paginated_jmd, _rows_to_jmd
from ._sql import _quote_identifier

# Frontmatter keys recognised in query-mode read documents.
_KNOWN_FM_READ_QUERY: frozenset[str] = frozenset(
    {
        "select",
        "join",
        "sum",
        "avg",
        "min",
        "max",
        "count",
        "group",
        "having",
        "sort",
        "page-size",
        "page",
        "debug",
    }
)


def _query(ctx: TranslatorContext, jmd_source: str) -> str:
    """Execute a QBE query document (#?) with optional pagination.

    Also handles aggregation mode when frontmatter contains group/agg
    keys, and cross-table joins when ``join:`` is present.

    Frontmatter keys control the execution mode:

    - ``join``: cross-table JOIN — dispatches to
      :meth:`_query_with_joins`.
    - ``count`` (bare): return only the row count, no data.
    - ``size`` / ``page``: paginate the result set.
    - ``group``, ``sum``, ``avg``, ``min``, ``max``: aggregate mode —
      dispatches to :meth:`_aggregate`.
    - ``select``: restrict returned columns.
    """
    query_parser = JMDQueryParser()
    doc = parse_input(query_parser.parse, jmd_source)
    fm = query_parser.frontmatter
    dbg = _parse_debug(fm)
    ignored = _check_frontmatter(fm, _KNOWN_FM_READ_QUERY, "observable")
    table = ctx.resolve_or_error(doc.label)
    if dbg.wants("table"):
        dbg.table = table.name

    # Translate each QueryField into a SQL WHERE fragment.
    table_cols = {c.name for c in table.columns}
    where, params = build_where_from_fields(
        ctx, doc.fields, table_cols, dbg=dbg
    )

    # JOIN mode.
    if "join" in fm:
        join_specs = _parse_join_specs(str(fm["join"]))
        return _prepend_debug(
            _prepend_ignored_keys(
                _query_with_joins(
                    ctx,
                    table,
                    doc.label,
                    doc.fields,
                    fm,
                    join_specs,
                ),
                ignored,
            ),
            dbg,
        )

    # Aggregation mode.
    if "group" in fm or any(k in fm for k in _AGG_FUNCS):
        return _prepend_debug(
            _prepend_ignored_keys(
                _aggregate(ctx, table, doc.label, where, params, fm),
                ignored,
            ),
            dbg,
        )

    # Apply select: column projection if requested.
    select_clause = "*"
    if "select" in fm:
        sel_cols = _parse_select_cols(str(fm["select"]))
        if sel_cols:
            for col in sel_cols:
                if col not in table_cols:
                    available = ", ".join(sorted(table_cols))
                    raise RequestError(
                        f"Unknown column '{col}'"
                        " in 'select'. "
                        f"Available: {available}"
                    )
            select_clause = ", ".join(_quote_identifier(c) for c in sel_cols)

    base_sql = f"SELECT {select_clause} FROM {_quote_identifier(table.name)}"
    count_sql = f"SELECT COUNT(*) FROM {_quote_identifier(table.name)}"
    if where:
        base_sql += f" WHERE {where}"
        count_sql += f" WHERE {where}"

    # Collect resolved frontmatter→SQL mappings.
    if dbg.wants("resolved"):
        if "select" in fm:
            dbg.resolved.append(("select", select_clause))
        if where:
            dbg.resolved.append(("where", f"WHERE {where}"))

    # count (bare key without group).
    if "count" in fm:
        t0 = time.perf_counter()
        total = ctx.conn.execute(count_sql, params).fetchone()[0]
        if dbg.active:
            dbg.timing_ms = (time.perf_counter() - t0) * 1000
            dbg.sql = count_sql
        resp = f"count: {total}\n\n" + serialize({}, label=doc.label)
        return _prepend_debug(_prepend_ignored_keys(resp, ignored), dbg)

    # sort: ORDER BY.
    if "sort" in fm:
        order_parts: list[str] = []
        for item in str(fm["sort"]).split(","):
            parts = item.strip().split()
            if not parts:
                continue
            col = parts[0]
            if col not in table_cols:
                available = ", ".join(sorted(table_cols))
                raise RequestError(
                    f"Unknown column '{col}' in 'sort'. Available: {available}"
                )
            direction = (
                parts[1].upper()
                if len(parts) > 1 and parts[1].upper() in ("ASC", "DESC")
                else "ASC"
            )
            order_parts.append(f"{_quote_identifier(col)} {direction}")
        if order_parts:
            order_sql = ", ".join(order_parts)
            base_sql += " ORDER BY " + order_sql
            if dbg.wants("resolved"):
                dbg.resolved.append(("sort", f"ORDER BY {order_sql}"))

    page_size = (
        integer_control(fm["page-size"], "page-size")
        if "page-size" in fm
        else 0
    )
    if page_size > 0:
        pg = max(1, integer_control(fm.get("page", 1), "page"))
        total = ctx.conn.execute(count_sql, params).fetchone()[0]
        pg_offset = (pg - 1) * page_size
        exec_sql = base_sql + f" LIMIT {page_size}" + f" OFFSET {pg_offset}"
        if dbg.wants("resolved"):
            dbg.resolved.append(("page-size", f"LIMIT {page_size}"))
            dbg.resolved.append(("page", f"OFFSET {pg_offset}"))
        t0 = time.perf_counter()
        rows = ctx.fetchall(exec_sql, params)
        if dbg.active:
            dbg.timing_ms = (time.perf_counter() - t0) * 1000
            dbg.sql = exec_sql
            if dbg.wants("plan"):
                dbg.plan = ctx.explain(exec_sql, params)
        return _prepend_debug(
            _prepend_ignored_keys(
                _paginated_jmd(
                    ctx,
                    rows,
                    doc.label,
                    total,
                    pg,
                    page_size,
                ),
                ignored,
            ),
            dbg,
        )

    t0 = time.perf_counter()
    rows = ctx.fetchall(base_sql, params)
    if dbg.active:
        dbg.timing_ms = (time.perf_counter() - t0) * 1000
        dbg.sql = base_sql
        if dbg.wants("plan"):
            dbg.plan = ctx.explain(base_sql, params)
    return _prepend_debug(
        _prepend_ignored_keys(_rows_to_jmd(rows, doc.label), ignored),
        dbg,
    )
