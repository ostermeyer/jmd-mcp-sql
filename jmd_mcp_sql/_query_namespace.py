# SPDX-License-Identifier: Apache-2.0
"""Resolve columns across joined tables."""

from __future__ import annotations

from ._context import TranslatorContext
from ._query_parser import JoinSpec
from ._sql import _quote_identifier
from .schema import TableInfo


def _build_col_namespace(
    ctx: TranslatorContext,
    main_table: TableInfo,
    main_alias: str,
    join_infos: list[tuple[TableInfo, JoinSpec]],
    join_aliases: list[str],
) -> dict[str, str | None]:
    """Build a column → qualified-reference mapping for a JOIN query.

    Maps each column name visible in the joined query to a qualified
    SQL reference like ``t0."OrderID"``.  Columns that appear in more
    than one table (excluding equi-join keys, which are resolved to
    the main table) map to ``None`` to signal ambiguity.

    Join keys are always resolved to the main table so that WHERE
    clause fragments generated from QBE filters reference a single
    definitive source.

    Args:
        ctx: Translator context.
        main_table: TableInfo for the primary (left-hand) table.
        main_alias: SQL alias assigned to the primary table (``"t0"``).
        join_infos: List of ``(TableInfo, JoinSpec)`` pairs, one per
            JOIN clause.
        join_aliases: SQL aliases for joined tables (``"t1"``, …).

    Returns:
        Dict mapping column name → qualified SQL reference, or
        ``None`` for genuinely ambiguous columns.
    """
    join_keys = {spec.on_col for _, spec in join_infos}

    # Map each column name to the list of aliases that own it.
    col_alias_map: dict[str, list[str]] = {}
    for col in main_table.columns:
        col_alias_map.setdefault(col.name, []).append(main_alias)
    for (joined_table, _spec), alias in zip(
        join_infos, join_aliases, strict=True
    ):
        for col in joined_table.columns:
            col_alias_map.setdefault(col.name, []).append(alias)

    namespace: dict[str, str | None] = {}
    for col_name, aliases in col_alias_map.items():
        if col_name in join_keys:
            # Join keys are unambiguously resolved to the main table.
            namespace[col_name] = f"{main_alias}.{_quote_identifier(col_name)}"
        elif len(aliases) == 1:
            namespace[col_name] = f"{aliases[0]}.{_quote_identifier(col_name)}"
        else:
            namespace[col_name] = None  # Genuinely ambiguous.
    return namespace
