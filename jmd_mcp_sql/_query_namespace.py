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
    """Coalesce a shared name only when every occurrence is an equijoin key.

    A key used by one join can also occur as ordinary data in another
    joined table. That occurrence is not constrained equal to the base key
    and must keep the name ambiguous.
    """
    owners: dict[str, list[tuple[str, bool]]] = {}
    for col in main_table.columns:
        owners[col.name] = [(main_alias, True)]
    for (table, spec), alias in zip(join_infos, join_aliases, strict=True):
        for col in table.columns:
            owners.setdefault(col.name, []).append(
                (alias, col.name == spec.on_col)
            )
    namespace: dict[str, str | None] = {}
    for name, sources in owners.items():
        if len(sources) == 1:
            namespace[name] = f"{sources[0][0]}.{_quote_identifier(name)}"
        elif (
            sources[0][0] == main_alias
            and all(is_join_key for _, is_join_key in sources)
        ):
            namespace[name] = f"{main_alias}.{_quote_identifier(name)}"
        else:
            namespace[name] = None
    return namespace
