# SPDX-License-Identifier: Apache-2.0
"""Keep arbitrary column names separate from all schema metadata."""

from __future__ import annotations

import sqlite3
from contextlib import closing

import pytest
from jmd import JMDParser

from jmd_mcp_sql._errors import RequestError
from jmd_mcp_sql.translator import SQLTranslator

_NAMES = (
    "check", "primary-key", "unique", "references", "using", "unindexed",
    "options", "Index", "Trigger", "columns", "constraints", 'a"b',
)


def test_schema_namespaces_roundtrip() -> None:
    """Read and replay every metadata-like column without losing constraints."""
    declarations = ", ".join(
        '"' + name.replace('"', '""') + '" TEXT' for name in _NAMES
    )
    with closing(sqlite3.connect(":memory:")) as conn:
        conn.executescript(
            'CREATE TABLE Parent(id TEXT PRIMARY KEY);'
            'INSERT INTO Parent VALUES (\'p\');'
            f'CREATE TABLE Item({declarations}, n INTEGER, '
            'PRIMARY KEY ("primary-key", "unique"), UNIQUE ("check"), '
            'CHECK(n > 0), FOREIGN KEY ("references") REFERENCES Parent(id));'
        )
        source = SQLTranslator(conn).read("#! Item")
        schema = JMDParser().parse(source).value
        assert set(schema["columns"]) == {*_NAMES, "n"}
        assert schema["columns"]["check"] == "string optional"
        assert schema["constraints"] == {
            "primary-key": ["primary-key", "unique"],
            "unique": ["check"],
            "check": ["n > 0"],
            "references": ["references: Parent.id"],
        }
        assert "## columns" in source
        assert "## constraints" in source
        assert "### check[]" in source
        with closing(sqlite3.connect(":memory:")) as replica:
            replica.execute("CREATE TABLE Parent(id TEXT PRIMARY KEY)")
            replica.execute("INSERT INTO Parent VALUES ('p')")
            translator = SQLTranslator(replica)
            assert JMDParser().parse(translator.write(source)).label == "Result"
            assert JMDParser().parse(translator.read("#! Item")).value == schema
            for database in (conn, replica):
                database.commit()
                database.execute("PRAGMA foreign_keys = ON")
                database.execute(
                    'INSERT INTO Item("check", "primary-key", "unique", '
                    '"references", n) VALUES (\'x\', \'a\', \'b\', \'p\', 1)'
                )
                for statement in (
                    "INSERT INTO Item(n) VALUES (0)",
                    'INSERT INTO Item("check", n) VALUES (\'x\', 1)',
                    'INSERT INTO Item("primary-key", "unique", n) '
                    "VALUES ('a', 'b', 1)",
                    'INSERT INTO Item("references", n) VALUES (\'missing\', 1)',
                ):
                    with pytest.raises(sqlite3.IntegrityError):
                        database.execute(statement)


def test_virtual_metadata_namespace_roundtrip() -> None:
    """FTS options and metadata-like columns coexist on read and write."""
    with closing(sqlite3.connect(":memory:")) as conn:
        conn.execute(
            'CREATE VIRTUAL TABLE Notes USING fts5('
            '"using", "options", "unindexed" UNINDEXED, "columns", '
            '"constraints", tokenize=porter)'
        )
        source = SQLTranslator(conn).read("#! Notes")
        schema = JMDParser().parse(source).value
        assert schema["using"] == "fts5"
        assert schema["columns"] == dict.fromkeys(
            ["using", "options", "unindexed", "columns", "constraints"],
            "string",
        )
        assert schema["unindexed"] == ["unindexed"]
        with closing(sqlite3.connect(":memory:")) as replica:
            translator = SQLTranslator(replica)
            assert JMDParser().parse(translator.write(source)).label == "Result"
            replay = JMDParser().parse(translator.read("#! Notes"))
            assert replay.value == schema


def test_inline_objects_do_not_consume_columns() -> None:
    """Inline DDL objects share the table root, never the column namespace."""
    with closing(sqlite3.connect(":memory:")) as conn:
        result = SQLTranslator(conn).write(
            "#! Item\n## columns\nIndex: integer\nTrigger: string\n"
            "## Index[]\n- name: item_index\n  columns: Index\n"
            "## Trigger[]\n- name: item_trigger\n  when: AFTER\n"
            "  event: INSERT\n  body: SELECT 1;\n"
        )
        assert JMDParser().parse(result).label == "Result"
        assert [row[1] for row in conn.execute("PRAGMA table_info(Item)")] == [
            "Index", "Trigger",
        ]
        assert conn.execute(
            "SELECT count(*) FROM sqlite_schema "
            "WHERE name IN ('item_index', 'item_trigger')"
        ).fetchone()[0] == 2


@pytest.mark.parametrize("body, field, scope", [
    ("id: integer", "id", "columns"),
    ("## columns\nid: integer\n## check[]\n- id > 0", "check", "constraints"),
    ("## columns\nid: integer\n## unique[]\n- id", "unique", "constraints"),
])
def test_old_placements_are_refused(
    body: str, field: str, scope: str,
) -> None:
    """Do not guess field roles in legacy or mixed documents."""
    with closing(sqlite3.connect(":memory:")) as conn:
        with pytest.raises(RequestError) as caught:
            SQLTranslator(conn).write("#! Item\n" + body)
        assert caught.value.code == "misplaced_field"
        assert caught.value.details["field"] == field
        suggestion = caught.value.details["suggestion"]
        assert isinstance(suggestion, str) and scope in suggestion
        assert conn.execute(
            "SELECT count(*) FROM sqlite_schema WHERE name = 'Item'"
        ).fetchone()[0] == 0
