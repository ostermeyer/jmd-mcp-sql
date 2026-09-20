# SPDX-License-Identifier: Apache-2.0
"""Recognize SQL range predicates inside a decoded JMD query scalar."""

from __future__ import annotations

import re

from jmd._query import Condition
from jmd._scalars import parse_scalar

from ._errors import RequestError

_BETWEEN = re.compile(r"^(NOT\s+)?BETWEEN\b", re.IGNORECASE)
_COMPARISON = re.compile(r"^(>=|<=|>|<)\s*(.*)$", re.DOTALL)
# Quoted JMD operands consume their entire content before connector matching.
_CONNECTOR = re.compile(r'"(?:\\.|[^"\\])*"|(?<!\S)(AND|OR)(?!\S)|"',
                        re.IGNORECASE)


def range_condition(expression: str, field: str) -> Condition | None:
    """Return a range tree, or leave an ordinary predicate to the library.

    JMD quotes encode the outer scalar; only quotes *inside* that decoded
    scalar delimit operands. SQL keywords are case-insensitive. No operand
    is evaluated as SQL, a column reference, or a date expression.
    """
    raw = expression.strip()
    if raw.startswith("!"):
        inner = range_condition(raw[1:], field)
        return Condition("!", [inner]) if inner is not None else None
    between = _BETWEEN.match(raw)
    comparison = _COMPARISON.match(raw)
    if between is None and comparison is None:
        return None
    body = raw[between.end():].strip() if between else raw
    tokens = list(_CONNECTOR.finditer(body))
    connectors = [token for token in tokens if token.group(1)]
    if between is None and not connectors:
        return None
    if (
        any(token.group() == '"' for token in tokens)
        or any(token.group(1).upper() != "AND" for token in connectors)
        or not connectors
    ):
        raise _invalid_range(field)
    parts: list[str] = []
    start = 0
    for token in connectors:
        parts.append(body[start:token.start()].strip())
        start = token.end()
    parts.append(body[start:].strip())
    if between:
        if len(parts) != 2:
            raise _invalid_range(field)
        condition = Condition(
            "BETWEEN", [_operand(part, field) for part in parts]
        )
        return (
            Condition("!", [condition]) if between.group(1) else condition
        )
    bounds: list[Condition] = []
    for part in parts:
        match = _COMPARISON.fullmatch(part)
        if match is None:
            raise _invalid_range(field)
        bounds.append(Condition(
            match.group(1), [_operand(match.group(2).strip(), field)]
        ))
    return Condition("range", bounds)


def _operand(raw: str, field: str) -> object:
    """Decode a complete JMD scalar endpoint with structured diagnostics."""
    if not raw or raw.startswith((">", "<", "=", "!")):
        raise _invalid_range(field)
    if raw.startswith('"'):
        if not re.fullmatch(r'"(?:\\.|[^"\\])*"', raw, re.DOTALL):
            raise _invalid_range(field)
    elif '"' in raw:
        raise _invalid_range(field)
    try:
        return parse_scalar(raw)
    except ValueError as exc:
        raise _invalid_range(field) from exc


def _invalid_range(field: str) -> RequestError:
    """Explain the supported predicate forms without exception text."""
    return RequestError(
        "Invalid range predicate.",
        code="invalid_predicate", field=field,
        suggestion=(
            "Use BETWEEN lower AND upper or >=lower AND <upper. "
            "Bounds are JMD scalars; quote operands containing AND or OR."
        ),
    )
