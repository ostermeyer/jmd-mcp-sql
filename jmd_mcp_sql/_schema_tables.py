# SPDX-License-Identifier: Apache-2.0
"""Create, alter, and describe ordinary and virtual tables."""

from __future__ import annotations

import sqlite3
from typing import Any

from jmd import Envelope, SchemaField, serialize

from ._columns import column_namespace, resolve_column
from ._context import TranslatorContext
from ._ddl import (
    _build_create_virtual_table_sql,
    _is_unindexed_arg,
    _parse_reference,
    _parse_virtual_table,
    _quote_default,
    _split_columns,
)
from ._errors import sqlite_payload
from ._schema_checks import check_constraint
from ._schema_indexes import _build_inline_index_sql, _render_column_def
from ._schema_triggers import _build_inline_trigger_sql
from ._sql import _JMD_TO_SQLITE, _quote_identifier
from .schema import TableInfo


def _render_create_table_sql(
    ctx: TranslatorContext,
    table_name: str,
    scalar_fields: list[SchemaField],
    primary_keys_sec: list[str],
    uniques_sec: list[str],
    checks_sec: list[str],
    references_sec: list[str],
) -> str | dict[str, Any]:
    """Build the CREATE TABLE SQL string (no execute).

    Returns a SQL string on success or an error-payload dict
    (status / code / message) on validation failure (e.g. a
    malformed ``## references[]`` entry).
    """
    composite_pk_cols: list[str] = []
    for entry in primary_keys_sec:
        composite_pk_cols.extend(_split_columns(entry))
    use_table_level_pk = len(composite_pk_cols) >= 2

    col_defs: list[str] = []
    for f in scalar_fields:
        col_defs.append(_render_column_def(ctx, f, use_table_level_pk))

    constraints: list[str] = []
    if use_table_level_pk:
        constraints.append(
            "PRIMARY KEY ("
            + ", ".join(_quote_identifier(c) for c in composite_pk_cols)
            + ")"
        )
    for u in uniques_sec:
        cols = _split_columns(u)
        if not cols:
            continue
        constraints.append(
            "UNIQUE (" + ", ".join(_quote_identifier(c) for c in cols) + ")"
        )
    for c in checks_sec:
        constraints.append(check_constraint(c))
    for r in references_sec:
        fk = _parse_reference(r)
        if fk is None:
            return {
                "status": 400,
                "code": "bad_request",
                "message": (
                    f"references entry {r!r} not in form"
                    " 'local_col: Table.foreign_col'"
                ),
            }
        local, ftab, fcol = fk
        constraints.append(
            f"FOREIGN KEY ({_quote_identifier(local)}) "
            f"REFERENCES {_quote_identifier(ftab)}"
            f"({_quote_identifier(fcol)})"
        )

    body_sql = ", ".join(col_defs + constraints)
    return f"CREATE TABLE {_quote_identifier(table_name)} ({body_sql})"


def _create_table(
    ctx: TranslatorContext,
    table_name: str,
    scalar_fields: list[SchemaField],
    primary_keys_sec: list[str],
    uniques_sec: list[str],
    checks_sec: list[str],
    references_sec: list[str],
    indexes_sec: list[Any],
    triggers_sec: list[Any],
) -> str:
    """Render and execute a fresh CREATE TABLE."""
    sql_or_err = _render_create_table_sql(
        ctx,
        table_name,
        scalar_fields,
        primary_keys_sec,
        uniques_sec,
        checks_sec,
        references_sec,
    )
    if isinstance(sql_or_err, dict):
        return serialize(sql_or_err, label="Error")
    sql = sql_or_err
    try:
        ctx.conn.execute(sql)
    except sqlite3.Error as e:
        return serialize(
            sqlite_payload(e, code="ddl_failed"),
            label="Error",
        )
    # Inline ``## Index[]`` entries are created in the same
    # logical operation as the table; if any one fails, we
    # drop the table to keep create-table-with-indexes
    # all-or-nothing.
    for entry in indexes_sec:
        if not isinstance(entry, dict):
            continue
        idx_sql_or_err = _build_inline_index_sql(ctx, entry, table_name)
        if isinstance(idx_sql_or_err, dict):
            # Validation/render error — abort and drop.
            ctx.conn.execute(f"DROP TABLE {_quote_identifier(table_name)}")
            ctx.conn.commit()
            return serialize(idx_sql_or_err, label="Error")
        try:
            ctx.conn.execute(idx_sql_or_err)
        except sqlite3.Error as e:
            ctx.conn.execute(f"DROP TABLE {_quote_identifier(table_name)}")
            ctx.conn.commit()
            return serialize(
                sqlite_payload(e, code="ddl_failed"),
                label="Error",
            )
    for entry in triggers_sec:
        if not isinstance(entry, dict):
            continue
        trg_sql_or_err = _build_inline_trigger_sql(ctx, entry, table_name)
        if isinstance(trg_sql_or_err, dict):
            ctx.conn.execute(f"DROP TABLE {_quote_identifier(table_name)}")
            ctx.conn.commit()
            return serialize(trg_sql_or_err, label="Error")
        try:
            ctx.conn.execute(trg_sql_or_err)
        except sqlite3.Error as e:
            ctx.conn.execute(f"DROP TABLE {_quote_identifier(table_name)}")
            ctx.conn.commit()
            return serialize(
                sqlite_payload(e, code="ddl_failed"),
                label="Error",
            )
    ctx.conn.commit()
    ctx.refresh_schema()
    return serialize({"table": table_name, "created": True}, label="Result")


def _read_virtual_table(
    ctx: TranslatorContext,
    label: str,
    table: TableInfo,
    create_sql: str,
) -> str:
    """Render the read-back form of a CREATE VIRTUAL TABLE.

    Format mirrors the write input:
        using: <module>
        ## columns
        <col>: string
        ...
        ## unindexed[]
        - <col>
        ## options[]
        - <key = value>
    """
    parsed = _parse_virtual_table(create_sql)
    if parsed is None:
        return f"#! {label}"
    module, args = parsed
    unindexed: list[str] = []
    options: list[str] = []
    for a in args:
        cls = _is_unindexed_arg(a)
        if cls is None:
            # Module option (key = value).
            options.append(a.strip())
        else:
            cname, is_uni = cls
            if is_uni:
                unindexed.append(cname)
    document: dict[str, object] = {"using": module}
    document["columns"] = {col.name: "string" for col in table.columns}
    if unindexed:
        document["unindexed"] = unindexed
    if options:
        document["options"] = options
    return serialize(Envelope(mode="schema", label=label, value=document))


def _create_virtual_table(
    ctx: TranslatorContext,
    table_name: str,
    module: str,
    scalar_fields: list[SchemaField],
    unindexed_sec: list[str],
    options_sec: list[str],
) -> str:
    """Render and execute a CREATE VIRTUAL TABLE statement."""
    columns = [f.key for f in scalar_fields]
    unindexed = set(unindexed_sec)
    namespace = column_namespace(columns)
    for name in sorted(unindexed):
        resolve_column(name, namespace, "unindexed")
    sql = _build_create_virtual_table_sql(
        table_name,
        module,
        columns,
        unindexed,
        options_sec,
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
        {
            "table": table_name,
            "created": True,
            "virtual": True,
            "using": module,
        },
        label="Result",
    )


def _alter_table(
    ctx: TranslatorContext,
    table_name: str,
    existing: TableInfo,
    scalar_fields: list[SchemaField],
    any_constraint_section: bool,
) -> str:
    """Additive ALTER: add new columns, never modify existing."""
    existing_cols = {c.name for c in existing.columns}
    added: list[str] = []
    with ctx.conn:
        for f in scalar_fields:
            if f.key in existing_cols:
                continue
            sqlite_type = _JMD_TO_SQLITE.get(f.base_type.lower(), "TEXT")
            parts = [
                f"ALTER TABLE {_quote_identifier(table_name)}",
                "ADD COLUMN",
                f"{_quote_identifier(f.key)} {sqlite_type}",
            ]
            # SQLite ADD COLUMN restrictions: NOT NULL requires a
            # DEFAULT; UNIQUE / FK with non-NULL default is
            # forbidden. We render DEFAULT and only attach
            # NOT NULL when a default is also given.
            if f.default is not None:
                parts.append(f"DEFAULT {_quote_default(f.default)}")
            if not f.optional and f.default is not None:
                parts.append("NOT NULL")
            ctx.conn.execute(" ".join(parts))
            added.append(f.key)
    ctx.refresh_schema()
    skipped = [f.key for f in scalar_fields if f.key in existing_cols]
    result: dict[str, Any] = {
        "table": table_name,
        "altered": bool(added),
        "added": added,
    }
    if skipped:
        result["skipped"] = skipped
    if any_constraint_section:
        # Constraint changes on existing tables need a rebuild,
        # which is Slice F. Surface this loud-and-clear.
        result["constraint-changes-skipped"] = True
    return serialize(result, label="Result")
