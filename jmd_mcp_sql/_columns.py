# SPDX-License-Identifier: Apache-2.0
"""Resolve every query column against an explicit SQL namespace."""

from __future__ import annotations

from collections.abc import Iterable

from ._errors import RequestError
from ._sql import _quote_identifier

Namespace = dict[str, str | None]


def column_namespace(names: Iterable[str]) -> Namespace:
    """Map source or result names to safely quoted SQL references."""
    return {name: _quote_identifier(name) for name in names}


def resolve_column(name: str, columns: Namespace, context: str) -> str:
    """Resolve one known, unambiguous name or provide corrective context."""
    if name not in columns or columns[name] is None:
        ambiguous = name in columns
        raise RequestError(
            f"{'Ambiguous' if ambiguous else 'Unknown'} column '{name}'"
            f" in {context}.",
            code="ambiguous_column" if ambiguous else "unknown_column",
            field=name,
            context=context,
            available=sorted(k for k, v in columns.items() if v is not None),
            suggestion="Use an available unambiguous column, or query"
            " related tables separately.",
        )
    reference = columns[name]
    assert reference is not None
    return reference


def selected_columns(names: list[str], columns: Namespace) -> str:
    """Construct a projection without duplicate or ambiguous output names."""
    selected = names or list(columns)
    seen: set[str] = set()
    parts: list[str] = []
    for name in selected:
        reference = resolve_column(name, columns, "projection")
        if name in seen:
            raise RequestError(
                f"Duplicate result column '{name}'.",
                code="duplicate_result_column", field=name,
            )
        seen.add(name)
        parts.append(f"{reference} AS {_quote_identifier(name)}")
    return ", ".join(parts)


def control_terms(raw: object, field: str) -> list[str]:
    """Require a nonempty comma-separated list instead of dropping entries."""
    if not isinstance(raw, str) or not raw.strip():
        raise RequestError(
            "The control requires a nonempty string.",
            code="invalid_control", field=field,
        )
    terms = [term.strip() for term in raw.split(",")]
    if not all(terms):
        raise RequestError(
            "The control contains an empty list entry.",
            code="invalid_control", field=field,
        )
    return terms
