# SPDX-License-Identifier: Apache-2.0
"""Reject duplicate controls before executing SQL at every tool boundary."""

import sqlite3
from collections.abc import Callable
from contextlib import closing

import pytest
from jmd import JMDParser

from jmd_mcp_sql import server
from jmd_mcp_sql.translator import SQLTranslator


@pytest.mark.parametrize(
    ("tool", "key", "value", "body"),
    [
        (server.open_database, "debug", "true", "# Database"),
        (server.read, "page-size", "2", "#? item\nid: ?"),
        (server.write, "debug", "true", "# item\nid: 2"),
        (server.delete, "confirm", "drop-table", "#! item"),
    ],
)
@pytest.mark.parametrize("spelling", ["bare", "quoted", "escaped"])
def test_duplicate_frontmatter_stops_before_sql(
    tool: Callable[[str], str],
    key: str,
    value: str,
    body: str,
    spelling: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Preserve source diagnostics and database state on duplicate controls."""
    repeated = key
    if spelling == "quoted":
        repeated = f'"{key}"'
    elif spelling == "escaped":
        repeated = f'"\\u{ord(key[0]):04x}{key[1:]}"'
    document = f"{key}: {value}\n{repeated}: {value}\n{body}"
    with closing(sqlite3.connect(":memory:")) as conn:
        conn.executescript(
            "CREATE TABLE item (id INTEGER PRIMARY KEY);"
            "INSERT INTO item VALUES (1);"
        )
        translator = SQLTranslator(conn)
        monkeypatch.setattr(server, "_translator", translator)
        executed: list[str] = []
        conn.set_trace_callback(executed.append)

        response = JMDParser().parse(tool(document))

        assert response.label == "Error"
        assert response.value["status"] == 400
        assert response.value["code"] == "invalid_document"
        assert response.value["kind"] == "repeated_scalar_key"
        assert response.value["field"] == key
        assert response.value["line"] == 2
        assert executed == []
        assert server._translator is translator
        assert [row[0] for row in conn.execute("SELECT id FROM item")] == [1]
