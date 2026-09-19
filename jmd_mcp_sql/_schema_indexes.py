# SPDX-License-Identifier: Apache-2.0
"""Render column declarations and manage indexes."""

from __future__ import annotations

import re
import sqlite3
from typing import Any

from jmd import Envelope, JMDParser, SchemaField, serialize

from ._context import TranslatorContext
from ._ddl import (
    _build_create_index_sql,
    _coerce_bool,
    _index_where_clause,
    _quote_default,
    _split_columns,
)
from ._errors import sqlite_payload
from ._parsing import parse_input
from ._sql import _JMD_TO_SQLITE, _quote_identifier


def _render_column_def(
    ctx: TranslatorContext, f: SchemaField, use_table_level_pk: bool
) -> str:
    """Render one column-def fragment for inside CREATE TABLE."""
    sqlite_type = _JMD_TO_SQLITE.get(f.base_type.lower(), "TEXT")
    parts = [_quote_identifier(f.key), sqlite_type]
    # Single-column PK is rendered inline; composite PK takes the
    # table-level path (caller passes use_table_level_pk).
    if f.readonly and not use_table_level_pk:
        parts.append("PRIMARY KEY")
    if not f.optional:
        parts.append("NOT NULL")
    if f.default is not None:
        parts.append(f"DEFAULT {_quote_default(f.default)}")
    if f.enum_values:
        in_list = ", ".join(_quote_default(v) for v in f.enum_values)
        parts.append(f"CHECK ({_quote_identifier(f.key)} IN ({in_list}))")
    return " ".join(parts)


# ------------------------------------------------------------------
# Index DDL — top-level ``#! Index`` shape (Slice B)
# ------------------------------------------------------------------


def _build_inline_index_sql(
    ctx: TranslatorContext, entry: dict[str, Any], table_name: str
) -> str | dict[str, Any]:
    """Render one ``## Index[]`` entry into a CREATE INDEX SQL.

    Returns the SQL string on success, or an error dict ready to
    be serialised (``status``, ``code``, ``message``) on failure.
    Inline entries inherit ``table:`` from the enclosing
    ``#! Table`` document; an explicit ``table:`` override is
    accepted for symmetry with the top-level shape.
    """
    name = entry.get("name")
    cols_raw = entry.get("columns", "")
    if not name or not cols_raw:
        return {
            "status": 400,
            "code": "bad_request",
            "message": ("## Index[] entry requires 'name' and 'columns'"),
        }
    unique = _coerce_bool(entry.get("unique", False))
    where_val = entry.get("where")
    target = str(entry.get("table") or table_name)
    return _build_create_index_sql(
        str(name),
        target,
        _split_columns(str(cols_raw)),
        unique,
        str(where_val) if where_val else None,
    )


def _write_index_doc(ctx: TranslatorContext, jmd_source: str) -> str:
    """Handle ``write('#! Index ...')`` — create one index."""
    data = parse_input(JMDParser().parse, jmd_source).value
    name = data.get("name")
    table = data.get("table")
    cols_raw = data.get("columns", "")
    if not name or not table or not cols_raw:
        return serialize(
            {
                "status": 400,
                "code": "bad_request",
                "message": ("#! Index requires name, table, and columns"),
            },
            label="Error",
        )
    unique = _coerce_bool(data.get("unique", False))
    where_val = data.get("where")
    sql = _build_create_index_sql(
        str(name),
        str(table),
        _split_columns(str(cols_raw)),
        unique,
        str(where_val) if where_val else None,
    )
    try:
        ctx.conn.execute(sql)
        ctx.conn.commit()
    except sqlite3.Error as e:
        return serialize(
            sqlite_payload(e, code="ddl_failed"),
            label="Error",
        )
    ctx.refresh_schema()
    return serialize(
        {"index": str(name), "table": str(table), "created": True},
        label="Result",
    )


def _read_index_doc(ctx: TranslatorContext, jmd_source: str) -> str:
    """Handle ``read('#! Index ...')`` — return one index's schema."""
    data = parse_input(JMDParser().parse, jmd_source).value
    name = data.get("name")
    if not name:
        return serialize(
            {
                "status": 400,
                "code": "bad_request",
                "message": "#! Index read requires 'name' field",
            },
            label="Error",
        )
    row = ctx.conn.execute(
        "SELECT name, tbl_name, sql FROM sqlite_master"
        " WHERE type='index' AND name=?",
        (str(name),),
    ).fetchone()
    if not row or not row[2]:
        return serialize(
            {
                "status": 404,
                "code": "not_found",
                "message": f"Index '{name}' does not exist",
            },
            label="Error",
        )
    idx_name, table, sql = row[0], row[1], row[2]
    info = ctx.conn.execute(
        f"PRAGMA index_info({_quote_identifier(idx_name)})"
    ).fetchall()
    cols = [r[2] for r in info]
    unique = bool(re.search(r"\bUNIQUE\b", sql, re.IGNORECASE))
    where = _index_where_clause(sql)
    document: dict[str, object] = {
        "name": idx_name,
        "table": table,
        "columns": ", ".join(cols),
    }
    if unique:
        document["unique"] = True
    if where:
        document["where"] = where
    return serialize(Envelope(mode="schema", label="Index", value=document))


def _delete_index_doc(
    ctx: TranslatorContext, jmd_source: str, fm: dict[str, Any]
) -> str:
    """Handle ``delete('#! Index ...')`` — drop one index."""
    if fm.get("confirm") != "drop-index":
        return serialize(
            {
                "status": 400,
                "code": "confirmation_required",
                "message": (
                    "Dropping an index requires"
                    " 'confirm: drop-index' in the frontmatter"
                ),
            },
            label="Error",
        )
    data = parse_input(JMDParser().parse, jmd_source).value
    name = data.get("name")
    if not name:
        return serialize(
            {
                "status": 400,
                "code": "bad_request",
                "message": "#! Index delete requires 'name' field",
            },
            label="Error",
        )
    row = ctx.conn.execute(
        "SELECT name FROM sqlite_master WHERE type='index' AND name=?",
        (str(name),),
    ).fetchone()
    if not row:
        return serialize(
            {
                "status": 404,
                "code": "not_found",
                "message": f"Index '{name}' does not exist",
            },
            label="Error",
        )
    ctx.conn.execute(f"DROP INDEX {_quote_identifier(str(name))}")
    ctx.conn.commit()
    ctx.refresh_schema()
    return serialize(
        {"index": str(name), "dropped": True},
        label="Result",
    )


# ------------------------------------------------------------------
# Trigger DDL — top-level ``#! Trigger`` shape (Slice C)
# ------------------------------------------------------------------
