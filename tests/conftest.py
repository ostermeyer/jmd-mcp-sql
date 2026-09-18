# SPDX-License-Identifier: Apache-2.0
"""Comprehensive unit tests for SQLTranslator.

Tests cover all three public methods (read, write, delete) across all four
JMD document modes (#, #?, #!, #-), all frontmatter conventions from §23
(page-size, page, count, select, sort), and all error paths.

Fixtures
--------
nw : session-scoped SQLTranslator over the Northwind demo database.
     Used for all read-only tests — fast because it is created once.
nw_rw : function-scoped SQLTranslator over a fresh Northwind copy.
        Used for tests that mutate data (write, delete).
empty : function-scoped SQLTranslator over an empty in-memory database.
        Used for schema lifecycle tests (create → alter → insert → drop).
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from jmd_mcp_sql.translator import SQLTranslator

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_NORTHWIND_SQL = Path(__file__).parent.parent / "jmd_mcp_sql" / "northwind.sql"


def _make_northwind() -> SQLTranslator:
    """Return a SQLTranslator backed by a fresh in-memory Northwind DB."""
    conn = sqlite3.connect(":memory:")
    conn.executescript(_NORTHWIND_SQL.read_text(encoding="utf-8"))
    return SQLTranslator(conn)


def _make_empty() -> SQLTranslator:
    """Return a SQLTranslator backed by a pristine empty in-memory DB."""
    return SQLTranslator(sqlite3.connect(":memory:"))


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(scope="session")
def nw() -> SQLTranslator:
    """Session-scoped read-only Northwind translator."""
    return _make_northwind()


@pytest.fixture()
def nw_rw() -> SQLTranslator:
    """Function-scoped mutable Northwind translator."""
    return _make_northwind()


@pytest.fixture()
def empty() -> SQLTranslator:
    """Function-scoped empty-database translator."""
    return _make_empty()
