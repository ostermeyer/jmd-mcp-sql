# SPDX-License-Identifier: Apache-2.0
"""Compare discovered CHECK constraints with native SQLite enforcement."""

from __future__ import annotations

import sqlite3

import pytest
from jmd import JMDParser

from jmd_mcp_sql.translator import SQLTranslator


@pytest.mark.parametrize("placement", ["column", "table"])
def test_checks_preserve_equivalent_declarations(placement: str) -> None:
    """Column and table declarations retain enums and general constraints."""
    conn = sqlite3.connect(":memory:")
    if placement == "column":
        conn.execute(
            "CREATE TABLE Item(kind TEXT CHECK(kind IN ('a','b')), "
            "n INTEGER CHECK(n > 0) CHECK(n < 10))"
        )
    else:
        conn.execute(
            "CREATE TABLE Item(kind TEXT, n INTEGER, "
            "CHECK(kind IN ('a','b')), CHECK(n > 0), CHECK(n < 10))"
        )
    original = SQLTranslator(conn)
    output = original.read("#! Item")
    schema = JMDParser().parse(output).value
    assert schema["columns"]["kind"] == "a|b optional"
    assert schema["constraints"]["check"] == ["n > 0", "n < 10"]
    replica_conn = sqlite3.connect(":memory:")
    replica = SQLTranslator(replica_conn)
    replica.write(output)
    cases = [("a", 1), ("b", 9), ("c", 1), ("a", 0), ("a", 10), (None, None)]
    for values in cases:
        outcomes = []
        for database in (conn, replica_conn):
            try:
                database.execute("INSERT INTO Item VALUES (?, ?)", values)
            except sqlite3.IntegrityError:
                outcomes.append(False)
            else:
                outcomes.append(True)
        assert outcomes[0] == outcomes[1]
    replica_conn.close()
    conn.close()


@pytest.mark.parametrize("expression, accepted, rejected", [
    ("kind IN ('a,b','c')", "a,b", "a"),
    ("kind IN ('a|b','c')", "a|b", "a"),
    ("kind IN ('can''t','ready')", "can't", "can"),
    ("kind IN ('a)b','c')", "a)b", "a"),
    ("kind IN (' a ','c')", " a ", "a"),
    ("kind IN ('one')", "one", "two"),
    ("kind IN ('a','b') AND n > 0", "a", "c"),
    ("length(kind) > 0 AND instr(kind, 'CHECK(') = 0", "x", "CHECK("),
])
def test_complex_checks_are_not_approximated(
    expression: str, accepted: str, rejected: str,
) -> None:
    """Keep full expressions when enum shorthand cannot retain their meaning."""
    conn = sqlite3.connect(":memory:")
    conn.execute(
        f"CREATE TABLE Item(kind TEXT CHECK({expression}), n INTEGER)"
    )
    output = SQLTranslator(conn).read("#! Item")
    schema = JMDParser().parse(output).value
    assert schema["columns"]["kind"] == "string optional"
    assert schema["constraints"]["check"] == [expression]
    replica_conn = sqlite3.connect(":memory:")
    SQLTranslator(replica_conn).write(output)
    for database in (conn, replica_conn):
        database.execute("INSERT INTO Item VALUES (?, 1)", (accepted,))
        with pytest.raises(sqlite3.IntegrityError):
            database.execute("INSERT INTO Item VALUES (?, 1)", (rejected,))
    replica_conn.close()
    conn.close()


def test_checks_ignore_quoted_tokens_comments_and_nested_parentheses() -> None:
    """Extract real constraints while preserving comments inside expressions."""
    conn = sqlite3.connect(":memory:")
    conn.execute("""
        CREATE TABLE "odd(table)"(
            "CHECK" TEXT DEFAULT 'CHECK(nope)',
            n INTEGER CONSTRAINT "named ) CHECK(fake)"
                CHECK /* before opening */ (
                    coalesce(n, 1) > 0 -- trailing comment
                )
                CHECK(n < 10),
            "CHECK(fake)" TEXT,
            /* CHECK(missing) , ) */ CONSTRAINT [other check]
                CHECK(length("CHECK") >= 0)
        )
    """)
    output = SQLTranslator(conn).read("#! odd(table)")
    schema = JMDParser().parse(output).value
    checks = schema["constraints"]["check"]
    assert len(checks) == 3
    assert "coalesce(n, 1) > 0 -- trailing comment\n" in checks[0]
    assert checks[1:] == ["n < 10", 'length("CHECK") >= 0']
    replica_conn = sqlite3.connect(":memory:")
    SQLTranslator(replica_conn).write(output)
    for database in (conn, replica_conn):
        database.execute('INSERT INTO "odd(table)"(n) VALUES (1)')
        for n in (0, 10):
            with pytest.raises(sqlite3.IntegrityError):
                database.execute(
                    'INSERT INTO "odd(table)"(n) VALUES (?)', (n,)
                )
    replica_conn.close()
    conn.close()


def test_enum_and_additional_check_both_survive() -> None:
    """The enum shortcut consumes only its own complete constraint."""
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE Item(kind TEXT CHECK(kind IN ('a','b')) "
        "CHECK(kind != 'b'))"
    )
    schema = JMDParser().parse(SQLTranslator(conn).read("#! Item")).value
    assert schema["columns"]["kind"] == "a|b optional"
    assert schema["constraints"]["check"] == ["kind != 'b'"]
    conn.close()
