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
    data = envelope.value
    constraints = data.get("constraints", {})
    if not isinstance(constraints, dict):
        raise RequestError(
            "Table constraints require a ## constraints object scope.",
            code="invalid_schema", field="constraints",
        )
    constraint_names = {"primary-key", "unique", "check", "references"}
    for key in constraints:
        if key not in constraint_names:
            raise RequestError(
                "Unknown table constraint.",
                code="invalid_schema", field=key,
                suggestion="Declare columns under ## columns.",
            )
    metadata = {"columns", "constraints", "using", "unindexed", "options",
                "Index", "Trigger"}
    for key in data:
        if key not in metadata:
            location = (
                "## constraints" if key in constraint_names else "## columns"
            )
            raise RequestError(
                "The field is outside its table schema scope.",
                code="misplaced_field", field=key,
                suggestion=f"Place '{key}' under {location}.",
            )
    columns = data.get("columns")
    if not isinstance(columns, dict) or not columns:
        raise RequestError(
            "A table schema requires column declarations under ## columns.",
            code="invalid_schema", field="columns",
        )
    for key, value in columns.items():
        if not isinstance(value, str):
            raise RequestError(
                "A column declaration must be a JMD type expression.",
                code="invalid_schema", field=key,
            )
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
