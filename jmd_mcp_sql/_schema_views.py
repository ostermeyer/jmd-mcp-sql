# SPDX-License-Identifier: Apache-2.0
"""Manage view documents."""

from __future__ import annotations

import sqlite3
from typing import Any

from jmd import JMDParser, serialize

from ._context import TranslatorContext
from ._ddl import (
    _parse_view_select,
)
from ._errors import sqlite_payload
from ._parsing import parse_input
from ._sql import _quote_identifier


def _write_view_doc(ctx: TranslatorContext, jmd_source: str) -> str:
    """Handle ``write('#! View ...')`` — create one view."""
    data = parse_input(JMDParser().parse, jmd_source).value
    name = data.get("name")
    select = data.get("select")
    if not name or not select:
        return serialize(
            {
                "status": 400,
                "code": "bad_request",
                "message": "#! View requires name and select",
            },
            label="Error",
        )
    sql = f"CREATE VIEW {_quote_identifier(str(name))} AS {select}"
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
        {"view": str(name), "created": True},
        label="Result",
    )


def _read_view_doc(ctx: TranslatorContext, jmd_source: str) -> str:
    """Handle ``read('#! View ...')`` — return one view's schema."""
    data = parse_input(JMDParser().parse, jmd_source).value
    name = data.get("name")
    if not name:
        return serialize(
            {
                "status": 400,
                "code": "bad_request",
                "message": "#! View read requires 'name' field",
            },
            label="Error",
        )
    row = ctx.conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='view' AND name=?",
        (str(name),),
    ).fetchone()
    if not row or not row[0]:
        return serialize(
            {
                "status": 404,
                "code": "not_found",
                "message": f"View '{name}' does not exist",
            },
            label="Error",
        )
    select_body = _parse_view_select(row[0])
    if select_body is None:
        return serialize(
            {
                "status": 500,
                "code": "parse_failed",
                "message": ("could not parse stored view SQL"),
            },
            label="Error",
        )
    # Multi-line bodies survive via JMD JSON-escape.
    select_escaped = (
        select_body.replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\n", "\\n")
    )
    lines = [
        "#! View",
        f"name: {name}",
        f'select: "{select_escaped}"',
    ]
    return "\n".join(lines)


def _delete_view_doc(
    ctx: TranslatorContext, jmd_source: str, fm: dict[str, Any]
) -> str:
    """Handle ``delete('#! View ...')`` — drop one view."""
    if fm.get("confirm") != "drop-view":
        return serialize(
            {
                "status": 400,
                "code": "confirmation_required",
                "message": (
                    "Dropping a view requires"
                    " 'confirm: drop-view' in the frontmatter"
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
                "message": "#! View delete requires 'name' field",
            },
            label="Error",
        )
    row = ctx.conn.execute(
        "SELECT name FROM sqlite_master WHERE type='view' AND name=?",
        (str(name),),
    ).fetchone()
    if not row:
        return serialize(
            {
                "status": 404,
                "code": "not_found",
                "message": f"View '{name}' does not exist",
            },
            label="Error",
        )
    ctx.conn.execute(f"DROP VIEW {_quote_identifier(str(name))}")
    ctx.conn.commit()
    ctx.refresh_schema()
    return serialize(
        {"view": str(name), "dropped": True},
        label="Result",
    )
