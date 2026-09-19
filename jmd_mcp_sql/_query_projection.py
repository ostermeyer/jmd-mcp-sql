# SPDX-License-Identifier: Apache-2.0
"""Resolve QBE projection once for every relational read path."""

from __future__ import annotations

from typing import Any

from jmd._query import QueryField

from ._errors import RequestError
from ._query_parser import _parse_select_cols


def query_projection(
    fields: list[Any], frontmatter: dict[str, Any]
) -> list[str]:
    """Select explicit output fields without treating them as predicates.

    Nested QBE scopes need a relationship mapping, which this flat SQL
    interface does not provide. Reject them rather than dropping predicates.
    """
    projected: list[str] = []
    all_fields = False
    for field in fields:
        if not isinstance(field, QueryField):
            raise RequestError(
                "Nested QBE scopes are not supported for relational tables.",
                code="unsupported_query",
                suggestion="Query related tables separately using their keys.",
            )
        if field.condition.op == "?:":
            all_fields = True
        elif field.condition.op == "?":
            projected.append(field.key)
    if "select" in frontmatter:
        selected = _parse_select_cols(str(frontmatter["select"]))
        if (projected or all_fields) and (
            all_fields or set(selected) != set(projected)
        ):
            raise RequestError(
                "select and QBE projection specify different output fields.",
                code="conflicting_projection",
                suggestion="Use either select or field: ? for projection.",
            )
        return selected
    return [] if all_fields else list(dict.fromkeys(projected))
