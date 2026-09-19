# SPDX-License-Identifier: Apache-2.0
"""Validate HAVING predicates against the actual aggregate expressions."""

from __future__ import annotations

import re
from typing import Any

from jmd._query import Condition
from jmd._scalars import parse_scalar

from ._columns import Namespace, control_terms, resolve_column
from ._errors import RequestError
from ._filters import _condition_to_sql


def having(raw: object, results: Namespace) -> tuple[str, list[Any]]:
    """Compile every comparison or reject the request before SQL execution."""
    clauses: list[str] = []
    params: list[Any] = []
    for term in control_terms(raw, "having"):
        # Prefer a complete known name; it may itself contain an operator.
        match = None
        for name in sorted(results, key=len, reverse=True):
            match = re.fullmatch(
                re.escape(name) + r"\s*(>=|<=|>|<|=)\s*(.+)", term
            )
            if match is not None:
                operator, operand = match.groups()
                break
        else:
            match = re.fullmatch(r"(.+?)\s*(>=|<=|>|<|=)\s*(.+)", term)
            if match is not None:
                name, operator, operand = match.groups()
        if match is None:
            raise RequestError(
                "having requires result-column comparison value.",
                code="invalid_control", field="having",
            )
        reference = resolve_column(name.strip(), results, "having")
        if operand[0] in "<>=":
            raise RequestError(
                "Invalid comparison operator in having.",
                code="invalid_control", field="having",
            )
        value = parse_scalar(operand.strip())
        clause, bound = _condition_to_sql(
            name.strip(), Condition(operator, [value]), reference
        )
        clauses.append(clause)
        params.extend(bound)
    return " AND ".join(clauses), params
