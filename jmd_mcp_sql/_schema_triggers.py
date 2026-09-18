# SPDX-License-Identifier: Apache-2.0
"""Manage trigger documents and inline trigger declarations."""

from __future__ import annotations

import sqlite3
from typing import Any

from jmd import JMDParser, serialize

from ._context import TranslatorContext
from ._ddl import (
    _build_create_trigger_sql,
    _parse_trigger_sql,
)
from ._errors import sqlite_payload
from ._parsing import parse_input
from ._sql import _quote_identifier


def _build_inline_trigger_sql(
    ctx: TranslatorContext, entry: dict[str, Any], table_name: str
) -> str | dict[str, Any]:
    """Render one ``## Trigger[]`` entry into a CREATE TRIGGER SQL.

    The enclosing ``#! Table`` supplies a default ``table:`` so
    inline triggers usually omit it; an explicit override is
    accepted.
    """
    name = entry.get("name")
    when = entry.get("when")
    event = entry.get("event")
    body = entry.get("body")
    if not name or not when or not event or not body:
        return {
            "status": 400,
            "code": "bad_request",
            "message": ("## Trigger[] entry requires name, when, event, body"),
        }
    condition = entry.get("condition")
    target = str(entry.get("table") or table_name)
    return _build_create_trigger_sql(
        str(name),
        target,
        str(when),
        str(event),
        str(condition) if condition else None,
        str(body),
    )


def _write_trigger_doc(ctx: TranslatorContext, jmd_source: str) -> str:
    """Handle ``write('#! Trigger ...')`` — create one trigger."""
    data = parse_input(JMDParser().parse, jmd_source).value
    name = data.get("name")
    table = data.get("table")
    when = data.get("when")
    event = data.get("event")
    body = data.get("body")
    if not name or not table or not when or not event or not body:
        return serialize(
            {
                "status": 400,
                "code": "bad_request",
                "message": (
                    "#! Trigger requires name, table, when, event, body"
                ),
            },
            label="Error",
        )
    condition = data.get("condition")
    sql = _build_create_trigger_sql(
        str(name),
        str(table),
        str(when),
        str(event),
        str(condition) if condition else None,
        str(body),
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
        {"trigger": str(name), "table": str(table), "created": True},
        label="Result",
    )


def _read_trigger_doc(ctx: TranslatorContext, jmd_source: str) -> str:
    """Handle ``read('#! Trigger ...')`` — return one trigger's schema."""
    data = parse_input(JMDParser().parse, jmd_source).value
    name = data.get("name")
    if not name:
        return serialize(
            {
                "status": 400,
                "code": "bad_request",
                "message": ("#! Trigger read requires 'name' field"),
            },
            label="Error",
        )
    row = ctx.conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='trigger' AND name=?",
        (str(name),),
    ).fetchone()
    if not row or not row[0]:
        return serialize(
            {
                "status": 404,
                "code": "not_found",
                "message": f"Trigger '{name}' does not exist",
            },
            label="Error",
        )
    parsed = _parse_trigger_sql(row[0])
    if parsed is None:
        return serialize(
            {
                "status": 500,
                "code": "parse_failed",
                "message": ("could not parse stored trigger SQL"),
            },
            label="Error",
        )
    lines = [
        "#! Trigger",
        f"name: {parsed['name']}",
        f"table: {parsed['table']}",
        f"when: {parsed['when']}",
        f"event: {parsed['event']}",
    ]
    if parsed["condition"]:
        lines.append(f"condition: {parsed['condition']}")
    # Body is multi-line; use JMD JSON-escape form.
    body_escaped = (
        parsed["body"]
        .replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\n", "\\n")
    )
    lines.append(f'body: "{body_escaped}"')
    return "\n".join(lines)


def _delete_trigger_doc(
    ctx: TranslatorContext, jmd_source: str, fm: dict[str, Any]
) -> str:
    """Handle ``delete('#! Trigger ...')`` — drop one trigger."""
    if fm.get("confirm") != "drop-trigger":
        return serialize(
            {
                "status": 400,
                "code": "confirmation_required",
                "message": (
                    "Dropping a trigger requires"
                    " 'confirm: drop-trigger' in the frontmatter"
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
                "message": ("#! Trigger delete requires 'name' field"),
            },
            label="Error",
        )
    row = ctx.conn.execute(
        "SELECT name FROM sqlite_master WHERE type='trigger' AND name=?",
        (str(name),),
    ).fetchone()
    if not row:
        return serialize(
            {
                "status": 404,
                "code": "not_found",
                "message": f"Trigger '{name}' does not exist",
            },
            label="Error",
        )
    ctx.conn.execute(f"DROP TRIGGER {_quote_identifier(str(name))}")
    ctx.conn.commit()
    ctx.refresh_schema()
    return serialize(
        {"trigger": str(name), "dropped": True},
        label="Result",
    )


# ------------------------------------------------------------------
# View DDL — top-level ``#! View`` shape (Slice D)
# ------------------------------------------------------------------
