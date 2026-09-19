# SPDX-License-Identifier: Apache-2.0
"""Compile grouped reads through one source and result namespace."""

from __future__ import annotations

from typing import Any

from ._columns import (
    Namespace,
    column_namespace,
    control_terms,
    resolve_column,
    selected_columns,
)
from ._context import TranslatorContext
from ._debug import DebugInfo
from ._errors import RequestError
from ._expressions import arithmetic
from ._having import having
from ._query_parser import _AGG_FUNCS, _parse_agg_expr
from ._query_projection import Projection
from ._read_execution import count_requested, execute_read, order_by
from ._sql import _quote_identifier
from .schema import TableInfo


def _aggregate(
    ctx: TranslatorContext,
    table: TableInfo,
    label: str,
    where: str,
    where_params: list[Any],
    fm: dict[str, Any],
    dbg: DebugInfo,
    projection: Projection,
) -> str:
    """Aggregate one table through the same compiler used by joined reads."""
    return _aggregate_join(
        ctx, label, _quote_identifier(table.name), where, where_params,
        fm, column_namespace(c.name for c in table.columns), dbg, projection,
        expressions=False,
    )


def _aggregate_join(
    ctx: TranslatorContext,
    label: str,
    from_clause: str,
    where: str,
    where_params: list[Any],
    fm: dict[str, Any],
    namespace: Namespace,
    dbg: DebugInfo,
    projection: Projection,
    *,
    expressions: bool = True,
) -> str:
    """Build a grouped SELECT with validated result names and predicates."""
    results: Namespace = {}
    groups: list[str] = []

    def add_result(name: str, sql: str) -> None:
        if any(name.lower() == existing.lower() for existing in results):
            raise RequestError(
                f"Duplicate result column '{name}'.",
                code="duplicate_result_column", field=name,
            )
        results[name] = sql

    if "group" in fm:
        for name in control_terms(fm["group"], "group"):
            reference = resolve_column(name, namespace, "group")
            groups.append(reference)
            add_result(name, reference)
    counted = count_requested(fm)
    if counted:
        add_result("count", "COUNT(*)")
    for func in _AGG_FUNCS:
        if func not in fm:
            continue
        for raw in control_terms(fm[func], func):
            expr, alias = (
                (raw, None) if raw in namespace else _parse_agg_expr(raw)
            )
            reference = (
                arithmetic(expr, namespace) if expressions
                else resolve_column(expr, namespace, func)
            )
            add_result(
                alias or f"{func}_{expr}", f"{func.upper()}({reference})"
            )
    if not results:
        raise RequestError(
            "An aggregate query needs a group or an aggregate result.",
            code="invalid_control",
        )

    sql = f"SELECT {selected_columns([], results)} FROM {from_clause}"
    if where:
        sql += f" WHERE {where}"
    if groups:
        sql += " GROUP BY " + ", ".join(groups)
    params = list(where_params)
    if "having" in fm:
        predicate, bound = having(fm["having"], results)
        sql += " HAVING " + predicate
        params.extend(bound)
    output = column_namespace(results)
    # Validate projection even when the filtered result set will be empty.
    projected = projection.resolve(output)
    selected_columns(projected, output)
    if "sort" in fm:
        sql += order_by(fm["sort"], output)
    return execute_read(
        ctx, sql, params, label, fm, dbg, projection=projected,
    )
