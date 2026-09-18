# SPDX-License-Identifier: Apache-2.0
"""Failed requests preserve the active database and leave no pending rows."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest
from jmd import JMDParser

from jmd_mcp_sql import server
from jmd_mcp_sql.translator import SQLTranslator


@pytest.mark.parametrize("failure", ["missing-directory", "not-a-database"])
def test_failed_open_preserves_current_connection(
    failure: str,
    empty: SQLTranslator,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Both connection and schema-inspection failures retain active state."""
    empty._conn.execute("CREATE TABLE item (id INTEGER PRIMARY KEY)")
    empty._conn.execute("INSERT INTO item VALUES (1)")
    empty._conn.commit()
    current = tmp_path / "current.db"
    monkeypatch.setattr(server, "_translator", empty)
    monkeypatch.setattr(server, "_db_path", current)
    monkeypatch.setattr(server, "_config", {})

    if failure == "missing-directory":
        candidate = tmp_path / "missing" / "new.db"
    else:
        candidate = tmp_path / "invalid.db"
        candidate.write_text("This is not a SQLite database.", encoding="utf-8")

    response = JMDParser().parse(
        server.open_database(f"# Database\npath: {candidate}")
    )
    assert response.label == "Error"
    assert server._translator is empty
    assert server._db_path == current
    assert empty._conn.execute("SELECT id FROM item").fetchone()[0] == 1
    assert "id: 1" in server.read("# item\nid: 1")


@pytest.mark.parametrize("failure", ["unknown-column", "constraint"])
def test_failed_bulk_insert_leaves_no_residue(
    failure: str,
    empty: SQLTranslator,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A later successful commit cannot persist rows from a failed bulk call."""
    empty._conn.execute(
        "CREATE TABLE item (id INTEGER PRIMARY KEY, qty INTEGER CHECK(qty > 0))"
    )
    empty._conn.commit()
    monkeypatch.setattr(server, "_translator", empty)
    bad_record = (
        "- id: 2\n  missing: 2"
        if failure == "unknown-column"
        else "- id: 2\n  qty: -1"
    )
    response = JMDParser().parse(
        server.write("# item[]\n- id: 1\n  qty: 1\n" + bad_record)
    )
    assert response.label == "Error"
    assert response.value["status"] == (
        400 if failure == "unknown-column" else 409
    )
    assert not empty._conn.in_transaction
    assert empty._conn.execute("SELECT COUNT(*) FROM item").fetchone()[0] == 0

    assert (
        JMDParser().parse(server.write("# item\nid: 3\nqty: 1")).label == "item"
    )
    rows = empty._conn.execute("SELECT id FROM item ORDER BY id").fetchall()
    assert [row[0] for row in rows] == [3]


def test_bulk_success_commits_all_rows(empty: SQLTranslator) -> None:
    """A successful batch is complete and has no unfinished transaction."""
    empty._conn.execute("CREATE TABLE item (id INTEGER PRIMARY KEY)")
    response = JMDParser().parse(empty.write("# item[]\n- id: 1\n- id: 2"))
    assert response.value == [{"id": 1}, {"id": 2}]
    assert not empty._conn.in_transaction
    assert empty._conn.execute("SELECT COUNT(*) FROM item").fetchone()[0] == 2


def test_successful_open_closes_previous_connection(
    empty: SQLTranslator,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Successful replacement changes state and releases the former handle."""
    monkeypatch.setattr(server, "_translator", empty)
    monkeypatch.setattr(server, "_db_path", None)
    monkeypatch.setattr(server, "_config", {})
    candidate = tmp_path / "new.db"
    response = JMDParser().parse(
        server.open_database(f"# Database\npath: {candidate}")
    )
    try:
        assert response.label == "Database"
        assert server._db_path == candidate
        assert server._translator is not empty
        with pytest.raises(sqlite3.ProgrammingError):
            empty._conn.execute("SELECT 1")
    finally:
        assert server._translator is not None
        server._translator.close()
