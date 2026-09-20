# SPDX-License-Identifier: Apache-2.0
"""Validate virtual-table column references before SQLite creates objects."""

import sqlite3
from contextlib import closing

import pytest
from jmd import Envelope, JMDParser, serialize

from jmd_mcp_sql import server
from jmd_mcp_sql.translator import SQLTranslator


@pytest.mark.parametrize(
    "unknown", ["doc_ref", 'missing"column', "absent name", "", " "],
)
@pytest.mark.parametrize("mixed", [False, True])
def test_unknown_unindexed_column_leaves_schema_unchanged(
    unknown: str, mixed: bool, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An unknown reference fails even alongside valid unindexed columns."""
    names = ["title", unknown] if mixed else [unknown]
    document = serialize(
        Envelope(
            mode="schema", label="DocIndex",
            value={
                "using": "fts5",
                "columns": {"title": "string", "body": "string"},
                "unindexed": names,
                "options": ["tokenize = 'unicode61'"],
            },
        ),
    )
    with closing(sqlite3.connect(":memory:")) as conn:
        conn.execute("CREATE TABLE keep (id INTEGER PRIMARY KEY)")
        translator = SQLTranslator(conn)
        monkeypatch.setattr(server, "_translator", translator)
        before = [tuple(row) for row in conn.execute(
            "SELECT type, name, sql FROM sqlite_schema ORDER BY name",
        )]
        statements: list[str] = []
        conn.set_trace_callback(statements.append)

        result = JMDParser().parse(server.write(document))

        assert result.label == "Error"
        assert result.value["status"] == 400
        assert result.value["code"] == "unknown_column"
        assert result.value["field"] == unknown
        assert result.value["context"] == "unindexed"
        assert result.value["available"] == ["body", "title"]
        assert not any(
            sql.lstrip().upper().startswith("CREATE") for sql in statements
        )
        assert [tuple(row) for row in conn.execute(
            "SELECT type, name, sql FROM sqlite_schema ORDER BY name",
        )] == before
        assert translator._schema.resolve("DocIndex") is None


@pytest.mark.parametrize(
    "name", ["doc_ref", 'a"b', "a: b", "a, b", "ä", " doc_ref "],
)
def test_declared_unindexed_column_is_stored_but_not_searchable(
    name: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Valid references preserve identifier spelling and SQLite semantics."""
    document = serialize(
        Envelope(
            mode="schema", label="DocIndex",
            value={
                "using": "fts5",
                "columns": {"title": "string", name: "string"},
                "unindexed": [name],
            },
        ),
    )
    with closing(sqlite3.connect(":memory:")) as conn:
        translator = SQLTranslator(conn)
        monkeypatch.setattr(server, "_translator", translator)

        result = JMDParser().parse(server.write(document))
        assert result.label == "Result"
        assert result.value["created"] is True
        schema = JMDParser().parse(server.read("#! DocIndex"))
        assert schema.value["unindexed"] == [name]
        assert name in schema.value["columns"]

        conn.execute(
            "INSERT INTO DocIndex VALUES (?, ?)", ("searchable", "hidden"),
        )
        assert [tuple(row) for row in conn.execute(
            "SELECT * FROM DocIndex",
        )] == [("searchable", "hidden")]
        assert conn.execute(
            "SELECT count(*) FROM DocIndex WHERE DocIndex MATCH ?",
            ("searchable",),
        ).fetchone()[0] == 1
        assert conn.execute(
            "SELECT count(*) FROM DocIndex WHERE DocIndex MATCH ?",
            ("hidden",),
        ).fetchone()[0] == 0
