# SPDX-License-Identifier: Apache-2.0
"""Apply the library's QBE dialect to a strictly parsed JMD envelope."""

from __future__ import annotations

from typing import Any

from jmd import JMDParser
from jmd._query import Condition, JMDQuery, QueryField, _parse_condition
from jmd._scalars import serialize_scalar

from ._errors import RequestError
from ._parsing import parse_input
from ._query_ranges import range_condition


def parse_query(source: str) -> tuple[JMDQuery, dict[str, Any]]:
    """Parse structure once, then interpret every scalar field as a predicate.

    The specialized query parser has a separate, less strict structural
    parser. Use the general parser for keys, scalar types, frontmatter and
    document boundaries; retain the library's own condition dialect.
    """
    envelope = parse_input(JMDParser().parse, source)
    if envelope.mode != "query" or not isinstance(envelope.value, dict):
        raise RequestError(
            "QBE requires a #? Table object document.",
            code="invalid_document",
        )
    fields: list[QueryField] = []
    for name, value in envelope.value.items():
        if isinstance(value, (dict, list)):
            raise RequestError(
                "Nested QBE scopes are not supported for relational tables.",
                code="unsupported_query", field=name,
                suggestion="Query related tables separately using their keys.",
            )
        condition = (
            range_condition(value, name) if isinstance(value, str) else None
        )
        if condition is None:
            condition = (
                Condition("?:", []) if name == "?" and value == "?"
                else _parse_condition(serialize_scalar(value))
            )
        fields.append(QueryField(name, condition))
    return JMDQuery(envelope.label, fields), envelope.frontmatter
