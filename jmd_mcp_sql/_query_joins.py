# SPDX-License-Identifier: Apache-2.0
"""Execute and validate joined-table reads."""

from __future__ import annotations

from typing import Any

from ._context import TranslatorContext
from ._debug import DebugInfo
from ._errors import RequestError
from ._filters import build_where_from_fields
from ._query_aggregates import _aggregate_join
from ._query_namespace import _build_col_namespace
from ._query_parser import (
    _AGG_FUNCS,
    JoinSpec,
)
from ._read_execution import count_requested, execute_read, order_by
from ._sql import _quote_identifier
from .schema import TableInfo


def _query_with_joins(
    ctx: TranslatorContext,
    table: TableInfo,
    label: str,
    fields: list[Any],
    fm: dict[str, Any],
    join_specs: list[JoinSpec],
    dbg: DebugInfo,
    projection: list[str],
) -> str:
    """Execute a QBE query that spans multiple tables via JOIN clauses.

    Resolves each :class:`JoinSpec`, assigns SQL table aliases, builds
    the column namespace, and delegates to either
    :meth:`_aggregate_join` (when aggregation keys are present) or a
    plain SELECT (otherwise).

    Args:
        ctx: Translator context.
        table: TableInfo for the primary (left-hand) table.
        label: Document label for the JMD result.
        fields: Parsed query fields from JMDQueryParser.
        fm: Parsed frontmatter dict (must contain ``join``).
        join_specs: Parsed join specifications.
        dbg: Collector shared with the enclosing query.
        projection: Requested result columns, or all columns if empty.

    Returns:
        A JMD document string with the query result.

    Raises:
        ValueError: If a join target is unknown, the join column is
            missing in one of the tables, or a filter column is
            ambiguous.
    """
    # Resolve each join spec to a TableInfo and validate the join col.
    join_infos: list[tuple[TableInfo, JoinSpec]] = []
    for spec in join_specs:
        joined_table = ctx.schema.resolve(spec.table)
        if joined_table is None:
            available = ", ".join(ctx.schema.tables().keys())
            raise RequestError(
                f"Unknown table '{spec.table}' in join. Available: {available}"
            )
        main_cols = {c.name for c in table.columns}
        joined_cols = {c.name for c in joined_table.columns}
        if spec.on_col not in main_cols:
            raise RequestError(
                f"Join column '{spec.on_col}' not found in "
                f"table '{table.name}'."
            )
        if spec.on_col not in joined_cols:
            raise RequestError(
                f"Join column '{spec.on_col}' not found in "
                f"table '{spec.table}'."
            )
        join_infos.append((joined_table, spec))

    main_alias = "t0"
    join_aliases = [f"t{i + 1}" for i in range(len(join_infos))]

    namespace = _build_col_namespace(
        ctx, table, main_alias, join_infos, join_aliases
    )
    all_cols = set(namespace.keys())

    where, params = build_where_from_fields(
        ctx, fields, all_cols, col_namespace=namespace, dbg=dbg
    )

    # Build the FROM … JOIN … clause.
    from_clause = f"{_quote_identifier(table.name)} {main_alias}"
    for (joined_table, spec), alias in zip(
        join_infos, join_aliases, strict=True
    ):
        on_main = f"{main_alias}.{_quote_identifier(spec.on_col)}"
        on_joined = f"{alias}.{_quote_identifier(spec.on_col)}"
        from_clause += (
            f" JOIN {_quote_identifier(joined_table.name)} {alias}"
            f" ON {on_main} = {on_joined}"
        )

    # Aggregation mode.
    if "group" in fm or any(k in fm for k in _AGG_FUNCS):
        return _aggregate_join(
            ctx, label, from_clause, where, params, fm, namespace, dbg,
            projection,
        )

    # Plain SELECT mode.
    select_clause = "*"
    if projection:
        for col in projection:
            if col not in namespace or namespace[col] is None:
                raise RequestError(
                    f"Unknown or ambiguous column '{col}' in projection.",
                    suggestion="Select unambiguous columns or query"
                    " the tables separately.",
                    available=sorted(
                        name for name, ref in namespace.items() if ref
                    ),
                )
        select_clause = ", ".join(
            f"{namespace[c]} AS {_quote_identifier(c)}" for c in projection
        )

    base_sql = f"SELECT {select_clause} FROM {from_clause}"
    if where:
        base_sql += f" WHERE {where}"

    if "sort" in fm:
        base_sql += order_by(fm["sort"], namespace)
    return execute_read(
        ctx, base_sql, params, label, fm, dbg,
        count_only=count_requested(fm),
    )
