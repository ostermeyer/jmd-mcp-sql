# SPDX-License-Identifier: Apache-2.0
"""Parse query projection, join, and aggregate frontmatter terms.

Arithmetic compilation and HAVING validation live in their dedicated modules.
This module also hosts the SQLite REGEXP callback for validated Python
full-match patterns supplied through the ``~re:`` QBE operator.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

from ._columns import control_terms
from ._errors import RequestError

# Aggregate function names recognised in query frontmatter.
_AGG_FUNCS: tuple[str, ...] = ("sum", "avg", "min", "max")


@dataclass
class JoinSpec:
    """Parsed representation of a single JOIN clause from frontmatter.

    Attributes:
        table: Table name as written (may contain spaces).
        on_col: Equi-join column name (must exist in both tables).
    """

    table: str
    on_col: str


def _parse_select_cols(raw: str) -> list[str]:
    """Parse a comma-separated list of column names from a select: value.

    Args:
        raw: Raw string value from the ``select:`` frontmatter key,
            e.g. ``"OrderID, EmployeeID"``.

    Returns:
        List of stripped, non-empty column name strings.
    """
    return control_terms(raw, "select")


def _parse_join_specs(raw: str) -> list[JoinSpec]:
    """Parse a comma-separated list of join specifications.

    Each segment must be of the form ``<TableName> on <ColumnName>``.
    Multiple joins can be expressed as a single comma-separated value
    for the ``join:`` frontmatter key.

    Args:
        raw: Raw string value from the ``join:`` frontmatter key,
            e.g. ``"Order Details on OrderID, Employees on EmployeeID"``.

    Returns:
        List of :class:`JoinSpec` instances, one per join.

    Raises:
        ValueError: If any segment does not match
            ``<TableName> on <ColumnName>``.
    """
    specs: list[JoinSpec] = []
    for part in control_terms(raw, "join"):
        halves = re.split(r"\s+on\s+", part, maxsplit=1, flags=re.IGNORECASE)
        if len(halves) != 2 or not all(p.strip() for p in halves):
            raise RequestError(
                f"Invalid join spec {part!r}. "
                f"Expected '<TableName> on <ColumnName>'"
            )
        specs.append(
            JoinSpec(table=halves[0].strip(), on_col=halves[1].strip())
        )
    return specs


def _parse_agg_expr(raw: str) -> tuple[str, str | None]:
    """Parse an aggregate expression with an optional alias.

    Finds the last `` as `` (case-insensitive) in *raw* to split the
    expression from its alias.

    Args:
        raw: Expression string, e.g. ``"UnitPrice * Quantity as revenue"``.

    Returns:
        A tuple ``(expr, alias)`` where *alias* is ``None`` if no
        ``AS`` clause was found.

    Raises:
        ValueError: If the expression or alias is empty.
    """
    idx = raw.lower().rfind(" as ")
    if idx != -1:
        expr = raw[:idx].strip()
        alias = raw[idx + 4 :].strip()
        if not alias or not expr:
            raise RequestError(
                f"Invalid alias {alias!r} in expression {raw!r}. "
                "Expressions and aliases must be nonempty."
            )
        return (expr, alias)
    return (raw.strip(), None)


def _regexp(pattern: str, value: Any) -> bool | None:
    """SQLite user-defined function that implements the REGEXP operator.

    SQLite ships without a REGEXP implementation; the operator exists in
    the grammar but raises an error unless a function named ``regexp`` is
    registered on the connection.  We register this function in
    SQLTranslator.__init__ so that regex QBE filters work out of the box.

    Args:
        pattern: The regular expression pattern.
        value: The column value to test against the pattern.

    Returns:
        True if the full value matches the pattern, False otherwise.
        Returns None for NULL values, preserving SQL three-valued logic.
    """
    if value is None:
        return None
    # Patterns are compiled and validated before executing the statement.
    return bool(re.fullmatch(pattern, str(value)))
