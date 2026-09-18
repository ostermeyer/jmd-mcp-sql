# SPDX-License-Identifier: Apache-2.0
"""Rebuild existing tables inside an explicit SQLite transaction."""

from __future__ import annotations

import sqlite3
from typing import Any

from jmd import SchemaField, serialize

from ._context import TranslatorContext
from ._errors import RequestError, sqlite_payload
from ._schema_indexes import _build_inline_index_sql
from ._schema_tables import _render_create_table_sql
from ._schema_triggers import _build_inline_trigger_sql
from ._sql import _quote_identifier
from .schema import TableInfo


def _rebuild_table(
    ctx: TranslatorContext,
    table_name: str,
    existing: TableInfo,
    scalar_fields: list[SchemaField],
    primary_keys_sec: list[str],
    uniques_sec: list[str],
    checks_sec: list[str],
    references_sec: list[str],
    indexes_sec: list[Any],
    triggers_sec: list[Any],
) -> str:
    """SQLite table-rebuild dance for non-additive schema changes.

    1. Build CREATE TABLE for a staging name with the new schema.
    2. INSERT INTO staging SELECT FROM old, copying only columns
       that exist on both sides (added columns get DEFAULT/NULL,
       dropped columns lose their data).
    3. Drop the old table; rename staging to its name.
    4. Recreate inline ## Index[] / ## Trigger[] entries.

    Atomic: the whole sequence runs inside one explicit BEGIN/
    COMMIT (or ROLLBACK on any failure). Pre-existing indexes
    and triggers on the table are dropped along with the table
    and must be redeclared in the rebuild document.
    """
    staging_name = f"{table_name}__rebuild"
    sql_or_err = _render_create_table_sql(
        ctx,
        staging_name,
        scalar_fields,
        primary_keys_sec,
        uniques_sec,
        checks_sec,
        references_sec,
    )
    if isinstance(sql_or_err, dict):
        return serialize(sql_or_err, label="Error")
    create_staging_sql = sql_or_err

    # Common columns: copy what survives the schema change.
    old_col_names = {c.name for c in existing.columns}
    new_col_names = {f.key for f in scalar_fields}
    common = [f.key for f in scalar_fields if f.key in old_col_names]
    common_q = ", ".join(_quote_identifier(c) for c in common)
    if common:
        insert_sql = (
            f"INSERT INTO {_quote_identifier(staging_name)}"
            f" ({common_q})"
            f" SELECT {common_q}"
            f" FROM {_quote_identifier(table_name)}"
        )
    else:
        insert_sql = None

    # Switch to autocommit so we drive the transaction by hand.
    # SQLite supports DDL inside transactions; the legacy Python
    # sqlite3 isolation modes implicit-commit on DDL otherwise.
    old_iso = ctx.conn.isolation_level
    ctx.conn.isolation_level = None
    try:
        ctx.conn.execute("BEGIN IMMEDIATE")
        try:
            # Defensive: drop any leftover staging table from a
            # previous failed rebuild attempt.
            ctx.conn.execute(
                f"DROP TABLE IF EXISTS {_quote_identifier(staging_name)}"
            )
            ctx.conn.execute(create_staging_sql)
            if insert_sql is not None:
                ctx.conn.execute(insert_sql)
            ctx.conn.execute(f"DROP TABLE {_quote_identifier(table_name)}")
            ctx.conn.execute(
                f"ALTER TABLE"
                f" {_quote_identifier(staging_name)}"
                f" RENAME TO {_quote_identifier(table_name)}"
            )
            # Inline indexes & triggers from the rebuild doc.
            for entry in indexes_sec:
                if not isinstance(entry, dict):
                    continue
                idx = _build_inline_index_sql(ctx, entry, table_name)
                if isinstance(idx, dict):
                    raise RequestError.from_payload(idx)
                ctx.conn.execute(idx)
            for entry in triggers_sec:
                if not isinstance(entry, dict):
                    continue
                trg = _build_inline_trigger_sql(ctx, entry, table_name)
                if isinstance(trg, dict):
                    raise RequestError.from_payload(trg)
                ctx.conn.execute(trg)
            ctx.conn.execute("COMMIT")
        except RequestError as exc:
            ctx.conn.execute("ROLLBACK")
            return serialize(exc.payload(), label="Error")
        except sqlite3.Error as e:
            ctx.conn.execute("ROLLBACK")
            return serialize(
                sqlite_payload(e, code="rebuild_failed"),
                label="Error",
            )
    finally:
        ctx.conn.isolation_level = old_iso

    ctx.refresh_schema()
    added = sorted(new_col_names - old_col_names)
    dropped = sorted(old_col_names - new_col_names)
    result: dict[str, Any] = {
        "table": table_name,
        "rebuilt": True,
    }
    if added:
        result["added"] = added
    if dropped:
        result["dropped"] = dropped
    return serialize(result, label="Result")
