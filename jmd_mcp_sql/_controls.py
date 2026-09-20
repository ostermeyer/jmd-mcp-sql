# SPDX-License-Identifier: Apache-2.0
"""Shared control vocabulary for request validation and server discovery."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Control:
    """Describe a frontmatter field and the operation modes accepting it."""

    key: str
    value_type: str
    scopes: tuple[str, ...]
    effect: str


_READ = ("read.data", "read.query")
_QUERY = ("read.query",)
_CONTROLS = (
    Control("page-size", "integer", _READ,
            "Positive values paginate; absent or nonpositive is unbounded."),
    Control("page", "integer", _READ,
            "1-based page; values below 1 clamp to 1; requires page-size."),
    Control("count", "boolean", _READ,
            "true returns count only; with aggregates adds COUNT(*) per group;"
            " false disables count."),
    Control("select", "string", _READ,
            "Comma-separated output columns; with aggregates use result"
            " aliases. Unknown or ambiguous columns are refused."),
    Control("sort", "string", _QUERY,
            "Comma-separated column [asc|desc]; asc is the default."
            " Use a unique sort key for stable paging."),
    Control("join", "string", _QUERY,
            "Comma-separated Table on Column; inner equality joins, each"
            " against the base table on a shared column name."),
    Control("group", "string", _QUERY, "Comma-separated grouping columns."),
    *(Control(func, "string", _QUERY,
              "Comma-separated columns with optional as alias;"
              " default output name is " + func + "_Column."
              " Single-table and joined aggregates accept the same"
              " arithmetic: + - * /, parentheses and unary signs.")
      for func in ("sum", "avg", "min", "max")),
    Control("having", "string", _QUERY,
            "Comma-separated comparisons of aggregate result names,"
            " e.g. count > 5. Names must resolve to aggregate results; all"
            " comparisons are validated before execution."),
    Control("debug", "boolean|string",
            (*_READ, "write.data", "delete.delete"),
            "true enables all; or sql, timing, table, plan, filters, resolved,"
            " coercions. Channel availability depends on the operation."),
    Control("action", "string", ("write.data", "write.schema"),
            "rebuild applies only to existing table schemas. Data writes"
            " currently accept this key without changing INSERT OR REPLACE."),
    Control("confirm", "string", ("delete.delete", "delete.schema"),
            "Schema drops require drop-table, drop-index, drop-trigger or"
            " drop-view. Record deletion does not require this control."),
)


def accepted_controls(operation: str, mode: str) -> frozenset[str]:
    """Return the vocabulary used by validation for one operation mode."""
    scope = f"{operation}.{mode}"
    return frozenset(c.key for c in _CONTROLS if scope in c.scopes)


def capability_controls() -> list[dict[str, object]]:
    """Render the same vocabulary as inspectable JMD data."""
    return [
        {
            "key": c.key,
            "type": c.value_type,
            "placement": "frontmatter",
            "scopes": list(c.scopes),
            "effect": c.effect,
        }
        for c in _CONTROLS
    ]
