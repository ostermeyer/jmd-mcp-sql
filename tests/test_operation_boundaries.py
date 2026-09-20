# SPDX-License-Identifier: Apache-2.0
"""Guard operation intent and ownership of rebuild staging objects."""

from __future__ import annotations

import sqlite3
from contextlib import closing

import pytest
from jmd import JMDParser

from jmd_mcp_sql._errors import boundary
from jmd_mcp_sql.translator import SQLTranslator


@pytest.mark.parametrize(
    ("operation", "document"),
    [
        ("read", "#- item\nid: 1"),
        ("write", "#? item\nid: 2"),
        ("write", "#- item\nid: 2"),
        ("delete", "# item\nid: 1"),
        ("delete", "#? item\nid: 1"),
    ],
)
def test_rejected_mode_preserves_database(
    operation: str, document: str
) -> None:
    """Wrong document modes fail before any database mutation."""
    with closing(sqlite3.connect(":memory:")) as conn:
        conn.executescript(
            "CREATE TABLE item (id INTEGER PRIMARY KEY);"
            "INSERT INTO item VALUES (1);"
        )
        translator = SQLTranslator(conn)
        operations = {
            "read": translator.read,
            "write": translator.write,
            "delete": translator.delete,
        }
        response = JMDParser().parse(
            boundary(operations[operation])(document)
        )
        assert response.label == "Error"
        assert response.value["status"] == 400
        assert response.value["code"] == "invalid_document_mode"
        assert response.value["operation"] == operation
        conn.commit()
        assert [row[0] for row in conn.execute("SELECT id FROM item")] == [1]


@pytest.mark.parametrize("kind", ["TABLE", "VIEW"])
def test_rebuild_preserves_staging_collision(kind: str) -> None:
    """An existing staging name is not owned by the rebuild operation."""
    with closing(sqlite3.connect(":memory:")) as conn:
        conn.executescript(
            "CREATE TABLE item (id INTEGER PRIMARY KEY);"
            "INSERT INTO item VALUES (1);"
        )
        if kind == "TABLE":
            conn.executescript(
                "CREATE TABLE item__rebuild (sentinel TEXT);"
                "INSERT INTO item__rebuild VALUES ('keep');"
            )
        else:
            conn.execute(
                "CREATE VIEW item__rebuild AS SELECT 'keep' AS sentinel"
            )
        translator = SQLTranslator(conn)
        original_schema = [
            tuple(row) for row in conn.execute(
                "SELECT type, name, sql FROM sqlite_schema ORDER BY name"
            )
        ]
        response = JMDParser().parse(
            translator.write(
                "action: rebuild\n#! item\n## columns\nid: integer readonly\n"
                "added: string optional"
            )
        )
        assert response.label == "Error"
        assert response.value["code"] == "rebuild_failed"
        assert not conn.in_transaction
        conn.commit()
        assert [row[0] for row in conn.execute("SELECT id FROM item")] == [1]
        assert [
            row[0] for row in conn.execute("SELECT * FROM item__rebuild")
        ] == ["keep"]
        assert [
            tuple(row) for row in conn.execute(
                "SELECT type, name, sql FROM sqlite_schema ORDER BY name"
            )
        ] == original_schema
