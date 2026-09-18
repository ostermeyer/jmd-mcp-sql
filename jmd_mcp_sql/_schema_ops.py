# SPDX-License-Identifier: Apache-2.0
"""Dispatch schema operations and describe tables and the database."""

from __future__ import annotations

from jmd import JMDParser, SchemaField, serialize

from ._context import TranslatorContext, label_from_source
from ._ddl import (
    _as_string_list,
    _column_enum_values,
    _column_part_name,
    _extract_create_table_body,
    _is_table_level_constraint,
    _is_virtual_table_sql,
    _split_top_level,
    _table_check_clauses,
    _table_foreign_keys,
    _table_unique_constraints,
    _unquote_default_for_jmd,
    _user_indexes,
    _user_triggers,
    _user_views,
)
from ._parsing import parse_input, table_schema
from ._schema_indexes import (
    _delete_index_doc,
    _read_index_doc,
    _write_index_doc,
)
from ._schema_rebuild import _rebuild_table
from ._schema_tables import (
    _alter_table,
    _create_table,
    _create_virtual_table,
    _read_virtual_table,
)
from ._schema_triggers import (
    _delete_trigger_doc,
    _read_trigger_doc,
    _write_trigger_doc,
)
from ._schema_views import _delete_view_doc, _read_view_doc, _write_view_doc
from ._sql import _quote_identifier, _sqlite_type_to_jmd


def _read_schema(ctx: TranslatorContext, jmd_source: str) -> str:
    """Return the table structure as a JMD #! schema document.

    The output mirrors the input syntax expected by _write_schema,
    so the LLM can read a schema, understand column types and
    constraints, and construct correctly-typed data documents.

    The special label ``Database`` (when no real table of that
    name exists) returns a root-schema document that describes
    the server's full capabilities — tables, supported
    frontmatter keys, QBE operators, and tolerance policies.
    """
    label = label_from_source(jmd_source)

    # Root-schema: self-description of the server.
    if label.lower() == "database" and ctx.schema.resolve("Database") is None:
        return _read_root_schema(ctx)

    # Reserved DDL-object labels (Slice B+).
    if label == "Index" and ctx.schema.resolve("Index") is None:
        return _read_index_doc(ctx, jmd_source)
    if label == "Trigger" and ctx.schema.resolve("Trigger") is None:
        return _read_trigger_doc(ctx, jmd_source)
    if label == "View" and ctx.schema.resolve("View") is None:
        return _read_view_doc(ctx, jmd_source)

    table = ctx.resolve_or_error(label)

    # Pull the raw DDL: CHECK constraints (column-level for
    # enum reconstruction, table-level for ## check[]) have no
    # PRAGMA introspection — we have to parse sqlite_master.
    row = ctx.conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name=?",
        (table.name,),
    ).fetchone()
    create_sql = row[0] if row else ""
    if _is_virtual_table_sql(create_sql):
        return _read_virtual_table(ctx, label, table, create_sql)
    body = _extract_create_table_body(create_sql)
    parts = _split_top_level(body) if body else []
    column_part_by_name: dict[str, str] = {}
    constraint_parts: list[str] = []
    for p in parts:
        if _is_table_level_constraint(p):
            constraint_parts.append(p)
        else:
            cn = _column_part_name(p)
            if cn:
                column_part_by_name[cn] = p

    pk_columns = [c for c in table.columns if c.primary_key]
    composite_pk = len(pk_columns) >= 2

    lines = [f"#! {label}"]
    for col in table.columns:
        jmd_type = _sqlite_type_to_jmd(col.type)
        modifiers: list[str] = []
        if col.primary_key:
            modifiers.append("readonly")
        if col.nullable:
            modifiers.append("optional")
        # Enum reconstruction: column-level CHECK with IN-list.
        col_part = column_part_by_name.get(col.name, "")
        enum_vals = (
            _column_enum_values(col_part, col.name) if col_part else None
        )
        # JMD enum form is `key: a|b|c` — bare pipe-list as
        # the type token (the spec implies base_type=string).
        # Adding `string ` in front breaks the parser's pipe
        # detection, so we emit just the pipe-list when an enum
        # is present.
        type_token = "|".join(enum_vals) if enum_vals else jmd_type
        suffix = " " + " ".join(modifiers) if modifiers else ""
        default_token = (
            f" = {_unquote_default_for_jmd(col.default)}"
            if col.default is not None
            else ""
        )
        lines.append(f"{col.name}: {type_token}{suffix}{default_token}")

    if composite_pk:
        lines.append("")
        lines.append("## primary-key[]")
        for pkc in pk_columns:
            lines.append(f"- {pkc.name}")

    uniques = _table_unique_constraints(ctx.conn, table.name)
    if uniques:
        lines.append("")
        lines.append("## unique[]")
        for cols in uniques:
            lines.append(f"- {', '.join(cols)}")

    table_checks = _table_check_clauses(constraint_parts)
    if table_checks:
        lines.append("")
        lines.append("## check[]")
        for chk in table_checks:
            lines.append(f"- {chk}")

    fks = _table_foreign_keys(ctx.conn, table.name)
    if fks:
        lines.append("")
        lines.append("## references[]")
        for local, ftab, fcol in fks:
            lines.append(f"- {local}: {ftab}.{fcol}")

    return "\n".join(lines)


def _read_root_schema(ctx: TranslatorContext) -> str:
    """Build the root-schema document for ``#! Database``.

    The document describes this server's capabilities so that
    an LLM can discover tables, frontmatter keys, filter
    operators, and tolerance policies in a single call.
    """
    tables = sorted(ctx.schema.tables().keys())

    lines: list[str] = ["#! Database"]

    # Tables — the only entity-level information about a
    # Database.  Server capabilities (frontmatter keys, filter
    # operators, tolerance policies, debug values) belong in
    # the tool descriptions, not in entity schemas.
    lines.append("## tables[]")
    for t in tables:
        lines.append(f"- {t}")

    indexes = _user_indexes(ctx.conn)
    if indexes:
        lines.append("")
        lines.append("## indexes[]")
        for idx_name, _tbl in indexes:
            lines.append(f"- {idx_name}")

    triggers = _user_triggers(ctx.conn)
    if triggers:
        lines.append("")
        lines.append("## triggers[]")
        for trg_name, _tbl in triggers:
            lines.append(f"- {trg_name}")

    views = _user_views(ctx.conn)
    if views:
        lines.append("")
        lines.append("## views[]")
        for v_name in views:
            lines.append(f"- {v_name}")

    return "\n".join(lines)


def _write_schema(ctx: TranslatorContext, jmd_source: str) -> str:
    """Create a new table or add columns to an existing one.

    Column-level modifiers ``readonly`` (single-col PK),
    ``optional`` (NULL), ``= <expr>`` (DEFAULT), and the
    ``a|b|c`` enum form (column-level CHECK) are honoured.

    Table-level constraints come in via sub-sections:
        ``## primary-key[]``  composite PK (column names)
        ``## unique[]``       UNIQUE constraints (one entry =
                               comma-separated columns)
        ``## check[]``        CHECK expressions (raw SQL)
        ``## references[]``   single-col FKs in the form
                               ``local: Table.foreign``

    Non-destructive on existing tables: ALTER only adds columns.
    Constraint changes on an existing table will land in
    ``constraint-changes-skipped`` until ``action: rebuild``
    (Slice F) is implemented.
    """
    schema = table_schema(jmd_source)
    table_name = schema.label

    # Reserved DDL-object labels: dispatch to the per-kind
    # handler unless an actual table by the same name exists
    # (mirrors the ``#! Database`` root-schema fallback).
    if table_name == "Index" and ctx.schema.resolve("Index") is None:
        return _write_index_doc(ctx, jmd_source)
    if table_name == "Trigger" and ctx.schema.resolve("Trigger") is None:
        return _write_trigger_doc(ctx, jmd_source)
    if table_name == "View" and ctx.schema.resolve("View") is None:
        return _write_view_doc(ctx, jmd_source)

    # SQL-specific constraint and DDL sections are generic data arrays;
    # only column declarations belong to the specialized schema parser.
    data = parse_input(JMDParser().parse, jmd_source).value
    primary_keys_sec = _as_string_list(data.get("primary-key"))
    uniques_sec = _as_string_list(data.get("unique"))
    checks_sec = _as_string_list(data.get("check"))
    references_sec = _as_string_list(data.get("references"))
    indexes_sec = data.get("Index", []) or []
    triggers_sec = data.get("Trigger", []) or []
    using_module = data.get("using")
    unindexed_sec = _as_string_list(data.get("unindexed"))
    options_sec = _as_string_list(data.get("options"))

    scalar_fields = [f for f in schema.fields if isinstance(f, SchemaField)]

    existing = ctx.schema.resolve(table_name)
    if existing is not None and existing.is_view:
        return serialize(
            {
                "status": 400,
                "code": "read_only",
                "message": (f"'{table_name}' is a view and cannot be altered"),
            },
            label="Error",
        )

    if existing is None and using_module:
        return _create_virtual_table(
            ctx,
            table_name,
            str(using_module),
            scalar_fields,
            unindexed_sec,
            options_sec,
        )
    if existing is None:
        return _create_table(
            ctx,
            table_name,
            scalar_fields,
            primary_keys_sec,
            uniques_sec,
            checks_sec,
            references_sec,
            indexes_sec,
            triggers_sec,
        )
    # Frontmatter ``action: rebuild`` → SQLite table-rebuild
    # dance: stage new schema, copy data, swap. Without it we
    # only do additive ALTER (existing behaviour). The data
    # parser above lost its frontmatter view by parsing again;
    # re-extract from source.
    fm_parser = JMDParser()
    parse_input(fm_parser.parse, jmd_source)
    fm = fm_parser.frontmatter
    if fm.get("action") == "rebuild":
        return _rebuild_table(
            ctx,
            table_name,
            existing,
            scalar_fields,
            primary_keys_sec,
            uniques_sec,
            checks_sec,
            references_sec,
            indexes_sec,
            triggers_sec,
        )
    return _alter_table(
        ctx,
        table_name,
        existing,
        scalar_fields,
        bool(primary_keys_sec or uniques_sec or checks_sec or references_sec),
    )


def _delete_schema(ctx: TranslatorContext, jmd_source: str) -> str:
    """Drop a table, view, or other DDL object.

    Requires an explicit ``confirm:`` frontmatter key (per kind:
    ``drop-table`` for tables/views, ``drop-index`` for indexes)
    as a safety gate.
    """
    # Extract frontmatter for the confirm check.
    fm_parser = JMDParser()
    parse_input(fm_parser.parse, jmd_source)
    fm = fm_parser.frontmatter

    # Reserved DDL-object dispatch (Slice B+).
    label = label_from_source(jmd_source)
    if label == "Index" and ctx.schema.resolve("Index") is None:
        return _delete_index_doc(ctx, jmd_source, fm)
    if label == "Trigger" and ctx.schema.resolve("Trigger") is None:
        return _delete_trigger_doc(ctx, jmd_source, fm)
    if label == "View" and ctx.schema.resolve("View") is None:
        return _delete_view_doc(ctx, jmd_source, fm)

    if fm.get("confirm") != "drop-table":
        return serialize(
            {
                "status": 400,
                "code": "confirmation_required",
                "message": (
                    "Dropping a table requires "
                    "'confirm: drop-table' in the frontmatter"
                ),
            },
            label="Error",
        )

    table = ctx.schema.resolve(label)
    if table is None:
        return serialize(
            {
                "status": 404,
                "code": "not_found",
                "message": f"Table '{label}' does not exist",
            },
            label="Error",
        )
    if table.is_view:
        ctx.conn.execute(f"DROP VIEW IF EXISTS {_quote_identifier(table.name)}")
    else:
        ctx.conn.execute(
            f"DROP TABLE IF EXISTS {_quote_identifier(table.name)}"
        )
    ctx.conn.commit()
    # Invalidate the cache after any DDL operation.
    ctx.refresh_schema()
    return serialize({"dropped": label}, label="Result")
