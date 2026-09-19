# SPDX-License-Identifier: Apache-2.0
"""JMD MCP server for SQLite.

This module wires together the MCP framework (FastMCP), the SQL translator,
and the database connection.  It exposes four tools that an LLM can call:

    open   — open a SQLite database file or show current database info
    read   — query records, filter with QBE, or describe table schemas
    write  — insert/replace records or create/extend tables
    delete — remove records or drop tables

The server can be started against any SQLite database file by passing its
path as a command-line argument.  When no argument is given, it uses the
bundled Northwind demo database, creating it automatically from the SQL
dump (``northwind.sql``) on the first run.

Usage::

    # Against a custom database
    python -m jmd_mcp_sql.server /path/to/mydb.db

    # Against the Northwind demo
    python -m jmd_mcp_sql.server
"""

from __future__ import annotations

import argparse
import sqlite3
from pathlib import Path

from jmd import JMDParser, serialize
from mcp.server.fastmcp import FastMCP

from ._capabilities import capabilities_response
from ._controls import accepted_controls
from ._debug import (
    _check_frontmatter,
    _prepend_ignored_keys,
)
from ._errors import RequestError, boundary
from ._parsing import parse_input
from .config import load as load_config
from .translator import SQLTranslator

_INSTRUCTIONS = (
    'Explore relational data with JMD and QBE. Read "# Capabilities" for'
    ' supported operations, controls, examples and limits; read "#! Database"'
    ' and "#! <Table>" for database discovery. Put controls before the root'
    ' heading and fields below it. Use small projected queries and complete'
    ' pagination; combine results by keys and explain your analysis criteria.'
    ' Northwind is a playground, including employee-of-the-month analysis.'
)

# Global FastMCP instance.  Tool functions are registered via @mcp.tool()
# decorators below and become available to the MCP host on connection.
mcp = FastMCP("jmd-mcp-sql", instructions=_INSTRUCTIONS)

# Set by main() before mcp.run(); None while the module is imported without
# a running server (e.g. during tests or type-checking).
_translator: SQLTranslator | None = None
_db_path: Path | None = None
_config: dict[str, str | None] = {}


def _t() -> SQLTranslator:
    """Return the active SQLTranslator, raising if the server is not running."""
    if _translator is None:
        raise RuntimeError("Server not initialized — call main() first")
    return _translator


def _resolve_db_path(raw: str) -> Path:
    """Resolve and validate a database path against the configured root.

    Args:
        raw: The path string from the JMD document.

    Returns:
        The resolved absolute ``Path``.

    Raises:
        ValueError: If the path is outside the configured root.
    """
    resolved = Path(raw).expanduser().resolve()
    root = _config.get("root")
    if root is not None:
        root_resolved = Path(root).expanduser().resolve()
        if not resolved.is_relative_to(root_resolved):
            msg = f"Path {resolved} is outside the allowed root {root_resolved}"
            raise RequestError(
                msg,
                code="path_denied",
                status=403,
                path=str(resolved),
                root=str(root_resolved),
            )
    return resolved


def _open_db(db_path: Path) -> str:
    """Open a SQLite database and set it as the active connection.

    Closes the previous connection if one exists.  If the file does
    not exist, SQLite creates a new empty database.

    Args:
        db_path: Resolved, validated absolute path.

    Returns:
        JMD document with database metadata in frontmatter and table
        list in the body.
    """
    global _translator, _db_path

    created = not db_path.exists()

    # Establish and inspect the replacement before touching active state.
    conn = sqlite3.connect(str(db_path), check_same_thread=False)
    try:
        replacement = SQLTranslator(conn)
        replacement._schema.tables()
    except Exception:
        conn.close()
        raise

    previous = _translator
    _translator = replacement
    _db_path = db_path
    if previous is not None:
        previous.close()

    return _db_status(created=created)


def _db_status(*, created: bool = False) -> str:
    """Build a JMD response describing the active database.

    Args:
        created: Whether the database file was just created.

    Returns:
        JMD document with frontmatter metadata and table list.
    """
    tables = _t()._schema.tables()
    table_names = sorted(tables.keys())

    metadata: dict[str, object] = {
        "path": str(_db_path), "table-count": len(table_names),
    }
    if created:
        metadata["created"] = True
    return serialize(
        {"tables": table_names}, label="Database", frontmatter=metadata
    )


@mcp.tool(name="open")
@boundary
def open_database(document: str) -> str:
    """Open a SQLite database with # Database and path in the body.

    Without path, inspect the current database. Missing files are created;
    opening another file replaces the active connection. Returns database
    metadata and table names. Read "# Capabilities" for the server contract.
    """
    parser = JMDParser()
    envelope = parse_input(parser.parse, document)
    parsed = envelope.value
    if envelope.mode != "data" or envelope.label != "Database":
        raise RequestError(
            "open requires a # Database data document.",
            code="invalid_document_mode",
        )
    if not isinstance(parsed, dict) or set(parsed) - {"path"}:
        raise RequestError(
            "Database accepts only an optional path body field.",
            code="invalid_request",
        )
    if "path" in envelope.frontmatter:
        raise RequestError(
            "path belongs in the body below # Database.",
            code="misplaced_field", field="path", placement="body",
        )
    ignored = _check_frontmatter(
        envelope.frontmatter, accepted_controls("open", "data"), "observable"
    )
    path_value = parsed.get("path")
    if path_value is not None and not isinstance(path_value, str):
        raise RequestError(
            "path must be a string.", code="invalid_request", field="path"
        )

    if path_value is None:
        # Status query.
        if _db_path is None:
            return serialize(
                {
                    "status": 400,
                    "code": "no_database",
                    "message": "No database is currently open",
                },
                label="Error",
            )
        return _prepend_ignored_keys(_db_status(), ignored)

    db_path = _resolve_db_path(str(path_value))
    return _prepend_ignored_keys(_open_db(db_path), ignored)


@mcp.tool()
@boundary
def read(document: str) -> str:
    """Read "# Capabilities" for operations, controls, QBE syntax and limits.

    "#! Database" lists objects; "#! <Table>" describes columns.
    "# <Table>" performs exact lookup; "#? <Table>" applies QBE.
    Controls such as select, sort, page-size and page precede the heading.
    Combine small query results by keys for analysis.
    """
    discovery = capabilities_response(document)
    if discovery is not None:
        return discovery
    return _t().read(document)


@mcp.tool()
@boundary
def write(document: str) -> str:
    """Write JMD data (# Table or # Table[]) using INSERT OR REPLACE.

    Omitted fields are not preserved as a partial update. Schema documents
    (#! Table) create tables or add columns; existing definitions are not
    implicitly altered. Read "# Capabilities" before using schema changes
    or optional DDL objects.
    """
    return _t().write(document)


@mcp.tool()
@boundary
def delete(document: str) -> str:
    """Delete matching records with #- Table and body fields.

    Use #- Table[] for primary-key lists. Schema drops use #! and require
    confirm in frontmatter:
    drop-table, drop-index, drop-trigger or drop-view. Unknown controls are
    refused. Read "# Capabilities" for supported shapes and current limits.
    """
    return _t().delete(document)


def main() -> None:
    """Entry point: parse arguments, open the database, and start the server."""
    global _translator, _db_path, _config

    _config = load_config()

    parser = argparse.ArgumentParser(description="JMD MCP server for SQLite")
    parser.add_argument(
        "db",
        nargs="?",
        default=None,
        help="Path to SQLite database file (default: Northwind demo)",
    )
    args = parser.parse_args()

    if args.db:
        db_path = Path(args.db)
        if not db_path.exists():
            raise SystemExit(f"Database not found: {db_path}")
    else:
        db_path = Path(__file__).parent / "northwind.db"
        if not db_path.exists():
            # The demo database ships as a plain-text SQL dump.  Create the
            # binary .db from it on first run and reuse it on subsequent runs.
            sql_path = Path(__file__).parent / "northwind.sql"
            if not sql_path.exists():
                raise SystemExit(
                    "Northwind demo database not found. "
                    "northwind.sql is missing from the "
                    "jmd_mcp_sql/ package directory."
                )
            conn = sqlite3.connect(str(db_path))
            conn.executescript(sql_path.read_text(encoding="utf-8"))
            conn.close()

    # check_same_thread=False is safe here because FastMCP processes one
    # request at a time over stdio; there is no concurrent access.
    conn = sqlite3.connect(str(db_path), check_same_thread=False)
    _translator = SQLTranslator(conn)
    _db_path = db_path.resolve()

    mcp.run()


if __name__ == "__main__":
    main()
