# SPDX-License-Identifier: Apache-2.0
"""Dispatch schema operations and describe tables and the database."""

from __future__ import annotations

from jmd import Envelope, JMDParser, SchemaField, serialize

from ._context import TranslatorContext, label_from_source
from ._ddl import (
    _as_string_list,
    _is_virtual_table_sql,
    _table_foreign_keys,
    _table_unique_constraints,
    _unquote_default_for_jmd,
    _user_indexes,
    _user_triggers,
)
from ._parsing import parse_input, table_schema
from ._schema_checks import check_clauses, enum_values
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
    name exists) lists database objects. Server controls and query
    syntax are described separately by the Capabilities data document.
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

    # SQLite exposes no CHECK pragma. Read every stored CHECK expression,
    # irrespective of whether it was declared on a column or the table.
    row = ctx.conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name=?",
        (table.name,),
    ).fetchone()
    create_sql = row[0] if row else ""
    if _is_virtual_table_sql(create_sql):
        return _read_virtual_table(ctx, label, table, create_sql)
    checks = check_clauses(create_sql)
    represented: set[int] = set()

    pk_columns = table.primary_keys
    composite_pk = len(pk_columns) >= 2

    columns: dict[str, object] = {}
    constraints: dict[str, object] = {}
    document: dict[str, object] = {"columns": columns}
    for col in table.columns:
        jmd_type = _sqlite_type_to_jmd(col.type)
        modifiers: list[str] = []
        if col.primary_key:
            modifiers.append("readonly")
        if col.nullable:
            modifiers.append("optional")
        # Compact only a complete string enum; all other checks retain SQL.
        enum_vals = None
        if jmd_type == "string":
            for index, expression in enumerate(checks):
                enum_vals = enum_values(expression, col.name)
                if enum_vals is not None:
                    represented.add(index)
                    break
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
        columns[col.name] = f"{type_token}{suffix}{default_token}"

    if composite_pk:
        constraints["primary-key"] = pk_columns

    uniques = _table_unique_constraints(ctx.conn, table.name)
    if uniques:
        constraints["unique"] = [", ".join(cols) for cols in uniques]

    remaining_checks = [
        expression for index, expression in enumerate(checks)
        if index not in represented
    ]
    if remaining_checks:
        constraints["check"] = remaining_checks

    fks = _table_foreign_keys(ctx.conn, table.name)
    if fks:
        constraints["references"] = [
            f"{local}: {ftab}.{fcol}" for local, ftab, fcol in fks
        ]

    if constraints:
        document["constraints"] = constraints
    return serialize(Envelope(mode="schema", label=label, value=document))


def _read_root_schema(ctx: TranslatorContext) -> str:
    """Build the root-schema document for ``#! Database``.

    Lists tables, indexes, triggers and views in the current database.
    Capabilities data provides the server-wide operation vocabulary.
    """
    # Share object classification with open; query resolution still includes
    # both kinds. Names remain scalar values, preserving punctuation in JMD.
    document: dict[str, object] = dict(ctx.schema.object_names())

    indexes = _user_indexes(ctx.conn)
    if indexes:
        document["indexes"] = [name for name, _table in indexes]

    triggers = _user_triggers(ctx.conn)
    if triggers:
        document["triggers"] = [name for name, _table in triggers]

    return serialize(Envelope(mode="schema", label="Database", value=document))


def _write_schema(ctx: TranslatorContext, jmd_source: str) -> str:
    """Create a new table or add columns to an existing one.

    Column-level modifiers ``readonly`` (single-col PK),
    ``optional`` (NULL), ``= <expr>`` (DEFAULT), and the
    ``a|b|c`` enum form (column-level CHECK) are honoured.

    Table-level constraints live under ``## constraints``:
        ``### primary-key[]``  composite PK (column names)
        ``### unique[]``       UNIQUE constraints (one entry =
                               comma-separated columns)
        ``### check[]``        CHECK expressions (raw SQL)
        ``### references[]``   single-col FKs in the form
                               ``local: Table.foreign``

    Non-destructive on existing tables: ALTER only adds columns.
    Constraint changes on an existing table are reported in
    ``constraint-changes-skipped`` unless ``action: rebuild`` is supplied.
    """
    table_name = label_from_source(jmd_source)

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
    schema = table_schema(jmd_source)
    data = parse_input(JMDParser().parse, jmd_source).value
    constraints = data.get("constraints", {})
    primary_keys_sec = _as_string_list(constraints.get("primary-key"))
    uniques_sec = _as_string_list(constraints.get("unique"))
    checks_sec = _as_string_list(constraints.get("check"))
    references_sec = _as_string_list(constraints.get("references"))
    indexes_sec = data.get("Index", []) or []
    triggers_sec = data.get("Trigger", []) or []
    using_module = data.get("using")
    unindexed_sec = _as_string_list(data.get("unindexed"), strip=False)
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
