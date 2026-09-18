# SPDX-License-Identifier: Apache-2.0
"""Adapt current JMD parsing without exposing library exception messages."""

from __future__ import annotations

from collections.abc import Callable
from typing import TypeVar

from jmd import Envelope, JMDParser, JMDSchema, JMDSchemaParser, serialize
from jmd._parser_common import JMDParseError

from ._errors import RequestError

_T = TypeVar("_T")


def parse_input(parser: Callable[[str], _T], source: str) -> _T:
    """Preserve structured parse diagnostics and sanitize legacy refusals."""
    try:
        return parser(source)
    except JMDParseError:
        raise
    except ValueError as exc:
        raise RequestError(
            "The document is not valid for this JMD parser.",
            code="invalid_document",
        ) from exc


def table_schema(source: str) -> JMDSchema:
    """Parse column declarations separately from SQL-specific data sections.

    Constraints and inline DDL objects are generic JMD values, not typed
    schema-array declarations. The specialized parser receives only column
    expressions; the caller retains the original generic section values.
    """
    envelope = parse_input(JMDParser().parse, source)
    if not isinstance(envelope.value, dict):
        raise RequestError(
            "A table schema requires an object document.",
            code="invalid_document",
        )
    columns = {
        key: value
        for key, value in envelope.value.items()
        if not isinstance(value, (dict, list)) and key != "using"
    }
    document = serialize(
        Envelope(mode="schema", label=envelope.label, value=columns)
    )
    return parse_input(JMDSchemaParser().parse, document)


def integer_control(value: object, field: str) -> int:
    """Translate failed legacy integer conversion into a structured refusal.

    Successful conversion semantics are retained for this error-boundary slice;
    strict control types and bounds belong to the subsequent contract decision.
    """
    try:
        if not isinstance(value, (str, int, float)):
            raise TypeError
        return int(value)
    except (ValueError, TypeError, OverflowError) as exc:
        raise RequestError(
            "The control must contain an integer.",
            code="invalid_control",
            field=field,
        ) from exc
