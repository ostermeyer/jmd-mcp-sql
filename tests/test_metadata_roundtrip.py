# SPDX-License-Identifier: Apache-2.0
"""Metadata must preserve arbitrary names and multiline diagnostic values."""

from __future__ import annotations

from jmd import Envelope, JMDParser, serialize

from jmd_mcp_sql._debug import (
    DebugInfo,
    _prepend_debug,
    _prepend_ignored_keys,
)


def test_debug_metadata_roundtrip() -> None:
    """Diagnostic values preserve embedded newlines and quotes."""
    key = 'a: "b"'
    debug = DebugInfo(
        requested=frozenset({"sql", "plan", "table", "filters"}),
        unknown=[],
        sql='SELECT "a\nb" FROM "true"',
        plan="first line\nsecond line",
        table="true",
        filters=[(key, '"a: ""b""" = ?')],
    )
    response = _prepend_debug(
        serialize([{"value": 7}], label="Example"), debug
    )
    parsed = JMDParser().parse(response)
    assert parsed.value == [{"value": 7}]
    assert parsed.frontmatter["debug-sql"] == debug.sql
    assert parsed.frontmatter["debug-plan"] == debug.plan
    assert parsed.frontmatter["debug-table"] == "true"
    assert parsed.frontmatter[f"debug-filter-{key}"] == debug.filters[0][1]


def test_unknown_metadata_preserves_schema() -> None:
    """Echoing an unusual control must preserve schema mode and body values."""
    response = serialize(Envelope(
        mode="schema", label="Example", value={"value": "integer optional"},
    ))
    key = "future\nsetting"
    parsed = JMDParser().parse(_prepend_ignored_keys(response, [key]))
    assert parsed.mode == "schema"
    assert parsed.value == {"value": "integer optional"}
    assert parsed.frontmatter["ignored-keys"] == key
