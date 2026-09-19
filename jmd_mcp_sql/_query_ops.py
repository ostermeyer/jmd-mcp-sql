# SPDX-License-Identifier: Apache-2.0
"""Dispatch queries and execute simple filtered reads."""

from __future__ import annotations

from ._columns import column_namespace, selected_columns
from ._context import TranslatorContext
from ._controls import accepted_controls
from ._debug import (
    _check_frontmatter,
    _parse_debug,
    _prepend_debug,
    _prepend_ignored_keys,
)
from ._errors import RequestError
from ._filters import build_where_from_fields
from ._query_aggregates import _aggregate
from ._query_input import parse_query
from ._query_joins import _query_with_joins
from ._query_parser import (
    _AGG_FUNCS,
    _parse_join_specs,
)
from ._query_projection import query_projection
from ._read_execution import (
    count_requested,
    execute_read,
    order_by,
    result_namespace,
)
from ._sql import _quote_identifier

_KNOWN_FM_READ_QUERY = accepted_controls("read", "query")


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
    doc, fm = parse_query(jmd_source)
    dbg = _parse_debug(fm)
    ignored = _check_frontmatter(fm, _KNOWN_FM_READ_QUERY, "observable")
    projection = query_projection(doc.fields, fm)
    table = ctx.resolve_or_error(doc.label)
    if dbg.wants("table"):
        dbg.table = table.name

    if "having" in fm and not (
        "group" in fm or any(key in fm for key in _AGG_FUNCS)
    ):
        raise RequestError(
            "having requires grouping or aggregate results.",
            code="invalid_control", field="having",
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
                    dbg,
                    projection,
                ),
                ignored,
            ),
            dbg,
        )

    # Translate each QueryField into a SQL WHERE fragment.
    table_cols = {c.name for c in table.columns}
    where, params = build_where_from_fields(
        ctx, doc.fields, table_cols, dbg=dbg
    )

    # Aggregation mode.
    if "group" in fm or any(k in fm for k in _AGG_FUNCS):
        return _prepend_debug(
            _prepend_ignored_keys(
                _aggregate(
                    ctx, table, doc.label, where, params, fm, dbg, projection
                ),
                ignored,
            ),
            dbg,
        )

    namespace = column_namespace(c.name for c in table.columns)
    select_clause = selected_columns(projection.resolve(namespace), namespace)

    base_sql = f"SELECT {select_clause} FROM {_quote_identifier(table.name)}"
    if where:
        base_sql += f" WHERE {where}"

    # Collect resolved frontmatter→SQL mappings.
    if dbg.wants("resolved"):
        if "select" in fm:
            dbg.resolved.append(("select", select_clause))
        if where:
            dbg.resolved.append(("where", f"WHERE {where}"))

    if "sort" in fm:
        ordering = order_by(fm["sort"], result_namespace(table_cols))
        base_sql += ordering
        if dbg.wants("resolved"):
            dbg.resolved.append(("sort", ordering.strip()))

    response = execute_read(
        ctx, base_sql, params, doc.label, fm, dbg,
        count_only=count_requested(fm),
    )
    return _prepend_debug(_prepend_ignored_keys(response, ignored), dbg)
