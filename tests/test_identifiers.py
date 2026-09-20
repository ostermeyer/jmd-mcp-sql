# SPDX-License-Identifier: Apache-2.0
"""Qualify identifier handling against SQLite and parsed JMD responses."""

from __future__ import annotations

import sqlite3
from contextlib import closing

import pytest
from jmd import Envelope, JMDParser, serialize

from jmd_mcp_sql.translator import SQLTranslator


@pytest.mark.parametrize(
    "name",
    [
        'a"b', "Order Details", "name: value", "Überblick", "true", r"a\b",
        'x"); DROP TABLE sentinel; --',
    ],
)
def test_table_column_roundtrip(name: str) -> None:
    """Creating and reading unusual names preserves their exact identity."""
    with closing(sqlite3.connect(":memory:")) as conn:
        translator = SQLTranslator(conn)
        source = serialize(
            Envelope(
                mode="schema",
                label=name,
                value={"columns": {
                    "id": "integer readonly", name: "string optional",
                }},
            )
        )
        result = JMDParser().parse(translator.write(source))
        assert result.label == "Result"
        names = conn.execute(
            "SELECT name FROM pragma_table_info(?)", (name,)
        ).fetchall()
        assert [row[0] for row in names] == ["id", name]

        schema = translator.read(f"#! {name}")
        envelope = JMDParser().parse(schema)
        assert envelope.mode == "schema"
        assert envelope.label == name
        assert envelope.value["columns"][name] == "string optional"

        written = JMDParser().parse(
            translator.write(serialize({"id": 1, name: "saved"}, label=name))
        )
        assert written.value == {"id": 1, name: "saved"}
        read = JMDParser().parse(
            translator.read(serialize({"id": 1}, label=name))
        )
        assert read.value == written.value

        with closing(sqlite3.connect(":memory:")) as other:
            replica = SQLTranslator(other)
            assert JMDParser().parse(replica.write(schema)).label == "Result"
            assert JMDParser().parse(replica.read(f"#! {name}")).value == (
                envelope.value
            )


def test_quoted_table_unique_constraint() -> None:
    """Automatic index names containing quotes remain inspectable."""
    with closing(sqlite3.connect(":memory:")) as conn:
        conn.execute('CREATE TABLE "a""b" (value TEXT UNIQUE)')
        translator = SQLTranslator(conn)
        schema = JMDParser().parse(translator.read('#! a"b'))
        assert schema.value["constraints"]["unique"] == ["value"]
        assert "value" in schema.value["columns"]
        assert JMDParser().parse(translator.read("#! Database")).value[
            "tables"
        ] == ['a"b']


@pytest.mark.parametrize("name", ['index"quoted', "true", "a: b", r"a\b"])
def test_index_name_roundtrip(name: str) -> None:
    """Index introspection quotes SQL names and serializes JMD values."""
    with closing(sqlite3.connect(":memory:")) as conn:
        conn.execute('CREATE TABLE "table""quoted" (value TEXT)')
        translator = SQLTranslator(conn)
        request = serialize(
            Envelope(
                mode="schema",
                label="Index",
                value={
                    "name": name,
                    "table": 'table"quoted',
                    "columns": "value",
                    "unique": True,
                },
            )
        )
        assert JMDParser().parse(translator.write(request)).label == "Result"
        response = translator.read(
            serialize(Envelope(mode="schema", label="Index", value={
                "name": name,
            }))
        )
        value = JMDParser().parse(response).value
        assert value["name"] == name
        assert value["table"] == 'table"quoted'
        assert value["columns"] == "value"
        assert JMDParser().parse(translator.read("#! Database")).value[
            "indexes"
        ] == [name]


def test_view_and_trigger_names_roundtrip() -> None:
    """Stored quoted DDL names and multiline bodies survive schema reads."""
    with closing(sqlite3.connect(":memory:")) as conn:
        conn.executescript(
            'CREATE TABLE "table""quoted" (id INTEGER);'
            'CREATE VIEW "view""quoted" AS '
            'SELECT id FROM "table""quoted";'
            'CREATE TRIGGER "trigger""quoted" AFTER INSERT '
            'ON "table""quoted" BEGIN SELECT 1; END;'
        )
        translator = SQLTranslator(conn)
        for label, name, key in (
            ("View", 'view"quoted', "views"),
            ("Trigger", 'trigger"quoted', "triggers"),
        ):
            request = serialize(
                Envelope(mode="schema", label=label, value={"name": name})
            )
            value = JMDParser().parse(translator.read(request)).value
            assert value["name"] == name
            assert name in JMDParser().parse(
                translator.read("#! Database")
            ).value[key]
            if label == "Trigger":
                assert value["table"] == 'table"quoted'
                assert value["body"] == "SELECT 1;"
            else:
                assert value["select"] == 'SELECT id FROM "table""quoted"'


def test_database_listing_preserves_names_as_strings() -> None:
    """Punctuation and type-looking names do not become other JMD values."""
    with closing(sqlite3.connect(":memory:")) as conn:
        conn.executescript(
            'CREATE TABLE "true" (id INTEGER);'
            'CREATE TABLE "a: b" (id INTEGER);'
            'CREATE TABLE "line\nbreak" (id INTEGER);'
        )
        translator = SQLTranslator(conn)
        value = JMDParser().parse(translator.read("#! Database")).value
        assert set(value["tables"]) == {"true", "a: b", "line\nbreak"}


def test_virtual_table_identifiers() -> None:
    """FTS column names do not get confused with separators or options."""
    with closing(sqlite3.connect(":memory:")) as conn:
        conn.execute(
            'CREATE VIRTUAL TABLE "notes""quoted" USING fts5('
            '"a""b" UNINDEXED, "x, y", "a=b", "UNINDEXED")'
        )
        translator = SQLTranslator(conn)
        schema = translator.read('#! notes"quoted')
        value = JMDParser().parse(schema).value
        assert value == {
            "using": "fts5",
            "columns": {
                'a"b': "string",
                "x, y": "string",
                "a=b": "string",
                "UNINDEXED": "string",
            },
            "unindexed": ['a"b'],
        }
        with closing(sqlite3.connect(":memory:")) as other:
            replica = SQLTranslator(other)
            assert JMDParser().parse(replica.write(schema)).label == "Result"
            assert JMDParser().parse(
                replica.read('#! notes"quoted')
            ).value == value


def test_primary_key_order_roundtrip() -> None:
    """Replaying a schema preserves the declared key order, not column order."""
    with closing(sqlite3.connect(":memory:")) as conn:
        conn.execute(
            "CREATE TABLE pair (a INTEGER, b INTEGER, PRIMARY KEY (b, a))"
        )
        translator = SQLTranslator(conn)
        schema = translator.read("#! pair")
        assert JMDParser().parse(schema).value["constraints"][
            "primary-key"
        ] == ["b", "a"]
        with closing(sqlite3.connect(":memory:")) as other:
            replica = SQLTranslator(other)
            assert JMDParser().parse(replica.write(schema)).label == "Result"
            keys = other.execute(
                "SELECT name FROM pragma_table_info('pair') "
                "WHERE pk > 0 ORDER BY pk"
            ).fetchall()
            assert [row[0] for row in keys] == ["b", "a"]
