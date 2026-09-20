"""Measure SQLite/client contract differences using isolated in-memory data."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable
from contextlib import closing

from jmd import JMDParser

from jmd_mcp_sql._errors import boundary
from jmd_mcp_sql.translator import SQLTranslator


def emit(case: str, **fields: object) -> None:
    """Emit one compact evidence record."""
    print(json.dumps({"case": case, **fields}, ensure_ascii=False))


def invoke(operation: Callable[[str], str], document: str) -> object:
    """Exercise the translator through its ordinary exception renderer."""
    envelope = JMDParser().parse(boundary(operation)(document))
    return {"label": envelope.label, "value": envelope.value}


def rows(conn: sqlite3.Connection, sql: str) -> list[dict[str, object]]:
    """Read database state independently of the JMD response."""
    return [dict(row) for row in conn.execute(sql).fetchall()]


def main() -> None:
    """Run bounded observations; never open the deployed qualification files."""
    emit("environment", sqlite=sqlite3.sqlite_version)

    with closing(sqlite3.connect(":memory:")) as conn:
        conn.execute(
            "CREATE TABLE item (key TEXT PRIMARY KEY, value TEXT) WITHOUT ROWID"
        )
        translator = SQLTranslator(conn)
        response = invoke(translator.write, "# item\nkey: a\nvalue: saved")
        emit(
            "N01_without_rowid",
            response=response,
            persisted=rows(conn, "SELECT * FROM item"),
            transaction=conn.in_transaction,
        )

    with closing(sqlite3.connect(":memory:")) as conn:
        conn.execute("CREATE TABLE item (id INTEGER PRIMARY KEY, bucket TEXT)")
        conn.executemany(
            "INSERT INTO item VALUES (?, ?)", [(1, "x"), (2, "x"), (3, "y")]
        )
        conn.commit()
        translator = SQLTranslator(conn)
        response = invoke(translator.delete, "#- item\nbucket: x")
        emit(
            "N02_delete_many_echo_one",
            response=response,
            remaining=rows(conn, "SELECT * FROM item"),
        )

    with closing(sqlite3.connect(":memory:")) as conn:
        translator = SQLTranslator(conn)
        created = translator.write(
            "#! Pair\n"
            "## columns\n"
            "a: integer\n"
            "b: integer\n"
            "## constraints\n"
            "### unique[]\n"
            "- a, b"
        )
        schema = translator.read("#! Pair")
        ddl = rows(conn, "SELECT sql FROM sqlite_schema WHERE name='Pair'")
        emit("F03_composite", created=created, schema=schema, ddl=ddl)
        with closing(sqlite3.connect(":memory:")) as other:
            replica = SQLTranslator(other)
            replica.write(schema)
            emit(
                "F03_composite_replay",
                ddl=rows(
                    other, "SELECT sql FROM sqlite_schema WHERE name='Pair'"
                ),
            )

    with closing(sqlite3.connect(":memory:")) as conn:
        conn.row_factory = sqlite3.Row
        conn.execute(
            "CREATE TABLE item (id INTEGER PRIMARY KEY, slug TEXT UNIQUE)"
        )
        returned = rows(
            conn,
            "INSERT OR REPLACE INTO item VALUES (1, 'same'), (2, 'same') "
            "RETURNING *",
        )
        emit(
            "F02_native_returning",
            returned=returned,
            persisted=rows(conn, "SELECT * FROM item"),
        )

    with closing(sqlite3.connect(":memory:")) as conn:
        conn.execute(
            "CREATE TABLE item (id INTEGER PRIMARY KEY, value INTEGER, "
            "doubled INTEGER GENERATED ALWAYS AS (value * 2))"
        )
        conn.execute("INSERT INTO item(id, value) VALUES (1, 7)")
        conn.commit()
        translator = SQLTranslator(conn)
        emit(
            "N03_generated_column",
            schema=translator.read("#! item"),
            ordinary=invoke(translator.read, "#? item"),
            projection=invoke(
                translator.read, "select: id, doubled\n#? item"
            ),
        )

    with closing(sqlite3.connect(":memory:")) as conn:
        conn.execute("CREATE TABLE Orders (id INTEGER PRIMARY KEY)")
        conn.execute("INSERT INTO Orders VALUES (1)")
        conn.commit()
        translator = SQLTranslator(conn)
        emit(
            "N04_inferred_table_name",
            response=invoke(translator.delete, "#- Order\nid: 1"),
            remaining=rows(conn, "SELECT * FROM Orders"),
        )

    with closing(sqlite3.connect(":memory:")) as conn:
        conn.execute(
            "CREATE TABLE item "
            "(id INTEGER PRIMARY KEY, rowid INTEGER, value TEXT)"
        )
        translator = SQLTranslator(conn)
        emit(
            "N05_shadowed_rowid",
            first=invoke(
                translator.write, "# item\nid: 1\nrowid: 2\nvalue: first"
            ),
            second=invoke(
                translator.write, "# item\nid: 2\nrowid: 99\nvalue: second"
            ),
            persisted=rows(conn, "SELECT * FROM item ORDER BY id"),
        )

    with closing(sqlite3.connect(":memory:")) as conn:
        translator = SQLTranslator(conn)
        emit(
            "F10_declared_unindexed",
            create=invoke(
                translator.write,
                "#! Notes\n"
                "using: fts5\n"
                "## columns\n"
                "title: string\n"
                "order_ref: integer"
                "\n## unindexed[]\n- order_ref",
            ),
            ddl=rows(conn, "SELECT sql FROM sqlite_schema WHERE name='Notes'"),
        )

    with closing(sqlite3.connect(":memory:")) as conn:
        conn.execute(
            "CREATE TABLE item (a INTEGER, b INTEGER, PRIMARY KEY (b, a))"
        )
        translator = SQLTranslator(conn)
        schema = translator.read("#! item")
        with closing(sqlite3.connect(":memory:")) as other:
            replica = SQLTranslator(other)
            response = invoke(replica.write, schema)
            emit(
                "N06_primary_key_order",
                schema=schema,
                response=response,
                original=rows(conn, "PRAGMA table_info(item)"),
                replay=rows(other, "PRAGMA table_info(item)"),
            )

    with closing(sqlite3.connect(":memory:")) as conn:
        conn.execute(
            "CREATE TABLE item (stamp TEXT DEFAULT 'CURRENT_TIMESTAMP')"
        )
        translator = SQLTranslator(conn)
        schema = translator.read("#! item")
        with closing(sqlite3.connect(":memory:")) as other:
            replica = SQLTranslator(other)
            replica.write(schema)
            conn.execute("INSERT INTO item DEFAULT VALUES")
            other.execute("INSERT INTO item DEFAULT VALUES")
            emit(
                "N07_default_literal",
                schema=schema,
                original=rows(conn, "SELECT * FROM item"),
                replay=rows(other, "SELECT * FROM item"),
            )


if __name__ == "__main__":
    main()
