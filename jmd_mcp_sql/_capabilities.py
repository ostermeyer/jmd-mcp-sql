# SPDX-License-Identifier: Apache-2.0
"""Describe the supported JMD interface as data, without database access."""

from __future__ import annotations

from jmd import JMDParser, jmd_mode, serialize

from ._context import label_from_source
from ._controls import capability_controls
from ._debug import _check_frontmatter, _prepend_ignored_keys
from ._errors import RequestError
from ._parsing import parse_input


def capabilities_response(source: str) -> str | None:
    """Handle Capabilities while leaving table query/schema modes free."""
    if (
        jmd_mode(source) != "data"
        or label_from_source(source).casefold() != "capabilities"
    ):
        return None
    envelope = parse_input(JMDParser().parse, source)
    if envelope.value != {}:
        raise RequestError(
            "Capabilities does not accept body fields.",
            code="invalid_request",
            suggestion="Use # Capabilities without body fields.",
        )
    ignored = _check_frontmatter(
        envelope.frontmatter, frozenset(), "observable"
    )
    return _prepend_ignored_keys(
        serialize(_capabilities(), label="Capabilities"), ignored
    )


def _capabilities() -> dict[str, object]:
    """Build discovery data; control names come from request validation."""
    return {
        "server": "jmd-mcp-sql",
        "purpose": "Explore relational data with JMD and QBE; SQLite executes"
        " the supported SQL operations. Northwind is the default playground.",
        "discovery": {
            "capabilities": "# Capabilities",
            "database": "#! Database",
            "database-objects": "tables[] and views[] are separate."
            " Both kinds can be read and queried.",
            "table": "#! <Table>",
            "objects": "#! Index, #! Trigger, #! View with name in the body",
            "name-resolution": "Exact table name, then case-insensitive and"
            " singular/plural matching. Prefer names returned by discovery.",
            "reserved-labels": "# Capabilities is server data. A table named"
            " Capabilities remains accessible through #? and #!."
            " Database, Index, Trigger and View have special schema meanings"
            " only when no table resolves to that name.",
        },
        "tools": [
            {"name": "open", "request": "# Database",
             "body": "Optional path: absolute-or-relative SQLite file path.",
             "effect": "No path returns status. Missing files are created."
             " Opening another database replaces the active connection.",
             "response": "# Database with separate tables[] and views[];"
             " path, table-count (tables only) and optional created"
             " in frontmatter."},
            {"name": "read", "request": "# Capabilities | # Table | #? Table"
             " | #! Table", "effect": "Discover, look up, query or inspect."},
            {"name": "write", "request": "# Table | # Table[] | #! Table",
             "effect": "INSERT OR REPLACE for data; schema create or add"
             " columns. REPLACE may delete conflicting rows; it is not a"
             " partial update. Bulk records execute in one transaction."},
            {"name": "delete", "request": "#- Table | #- Table[] | #! Table",
             "effect": "Record predicates require at least one field."
             " Arrays contain primary-key values, or objects for composite"
             " keys. Schema drops require the matching confirm control."},
        ],
        "controls": capability_controls(),
        "qbe": {
            "request": "#? <Table> followed by field: expression",
            "combination": "All field predicates combine with AND.",
            "operators": [
                {"syntax": "value", "meaning": "Equality with a bound value;"
                 " null matches SQL NULL; quoted null is a string."},
                {"syntax": ">value | >=value | <value | <=value",
                 "meaning": "Ordered comparison with a literal value."},
                {"syntax": "BETWEEN lower AND upper",
                 "meaning": "Inclusive SQL range; NOT BETWEEN or !BETWEEN"
                 " negates it. Bounds are bound JMD scalars."},
                {"syntax": ">=lower AND <upper",
                 "meaning": "Ordered comparisons on the same field joined by"
                 " AND; each bound can be inclusive or exclusive."
                 " SQLite evaluates types, collations and NULLs."
                 " ISO dates remain strings; no date conversion."},
                {"syntax": "a|b|c", "meaning": "Alternatives; null alternatives"
                 " also match SQL NULL."},
                {"syntax": "~text", "meaning": "SQL LIKE substring matching;"
                 " SQLite case rules apply (ASCII case folding by default)."
                 " Percent and underscore are literal characters."},
                {"syntax": "~re:pattern", "meaning": "Python regular expression"
                 " with full-match semantics. Invalid patterns are refused"
                 " before execution, including on empty tables."},
                {"syntax": "!expression", "meaning": "Negation; SQL NULL"
                 " three-valued logic applies. !null matches non-null values;"
                 " other negated comparisons do not match NULL."},
                {"syntax": "?", "meaning": "Project this field without"
                 " filtering; explicit projections limit output fields."},
                {"syntax": "?: ?", "meaning": "Project all remaining fields."},
            ],
            "projection": "Use field: ? or select frontmatter. If both appear,"
            " they must request the same columns. In comma-separated controls,"
            " use actual names without per-name SQL/JMD quotes, e.g."
            " select: TicketID, opened at. Names containing commas are outside"
            " this control grammar; quote body keys as required by JMD.",
            "joins": "Optional convenience. Select unambiguous columns;"
            " equivalent join keys appear once, but unrelated duplicate"
            " names are refused. Table-qualified aliases are not supported.",
            "aggregates": "Optional group, count, sum, avg, min, max"
            " and having."
            " Projection, sort and having refer to aggregate result names;"
            " duplicate result names and malformed comparisons are refused."
            " Arithmetic works identically with or without a join:"
            " + - * /, parentheses, unary signs and single-argument"
            " ABS, ROUND, LENGTH, UPPER, LOWER calls.",
            "range-operands": "AND and BETWEEN are case-insensitive."
            " Double-quote endpoint strings containing AND or OR;"
            " outer JMD quotes only encode the complete expression."
            " ! negates the complete field predicate. No Boolean OR or"
            " parentheses grammar; fields still combine with AND.",
            "unsupported": "Nested object/array predicates have no relational"
            " mapping and are refused. Filters compare one field with literal"
            " values; field-to-field comparisons and date"
            " arithmetic are not offered. Narrow with supported filters,"
            " page projected rows completely and finish the analysis locally."
            " QBE does not expose arbitrary SQL.",
        },
        "responses": {
            "query": "# Table[]; no matches return an empty array.",
            "lookup": "# Table for one match, # Table[] for multiple;"
            " no match returns # Error with status 404.",
            "page": "# Table with data[]; total, page, pages and page-size"
            " in frontmatter. Follow pages until all records are fetched.",
            "count": "count in frontmatter and an empty # Table body."
            " Grouped count is a result column.",
            "errors": "# Error with status, code, message and available"
            " context. Parser diagnostics and SQLite codes are structured;"
            " exception strings are not the error protocol.",
            "unknown-controls": "open and data/query reads and writes echo"
            " ignored-keys; deletes reject unknown controls."
            " Schema reads/writes echo unknown controls.",
        },
        "schema": {
            "columns": "Under ## columns, declare"
            " field: integer|float|string|boolean; optional allows"
            " NULL, readonly marks primary keys, = value defines a default,"
            " a|b|c defines an enum CHECK.",
            "sections": "Under ## constraints, ### primary-key[] lists"
            " columns; ### unique[] entries each"
            " name comma-separated columns; ### check[] holds SQL expressions;"
            " ### references[] uses local: Table.foreign. Legacy flat"
            " declarations are refused with placement guidance.",
            "indexes": "#! Index: name, table, columns; optional unique, where."
            " Inline Index[] entries omit table.",
            "triggers": "#! Trigger: name, table, when, event, body;"
            " optional condition. Inline Trigger[] entries omit table.",
            "views": "#! View: name, select (SQL text).",
            "virtual-tables": "#! Table with using: module; optional"
            " unindexed[] column names and options[] module arguments at the"
            " root. Its column declarations also belong under ## columns."
            " Every unindexed[] name must reference a declared column;"
            " unknown names are rejected before table creation.",
            "existing-tables": "Default writes only add columns. action:"
            " rebuild copies the column intersection into the declared"
            " schema; dependent indexes and triggers must be redeclared.",
            "checks": "Column and table CHECK constraints are included:"
            " simple string enums use a|b|c; other expressions use"
            " ### check[] under ## constraints.",
            "refresh": "Schema metadata is cached. After external DDL, call"
            " open with the same database path to refresh it; open without"
            " a path only returns status.",
            "limits": "Schema inspection is an approximation, not a lossless"
            " backup or a complete representation of SQLite DDL."
            " Column names are independent of schema metadata names.",
        },
        "analysis": {
            "workflow": "Inspect schemas, choose a period and criteria, read"
            " small projected datasets, page completely, relate them by"
            " keys, and calculate or reason over the combined results."
            " A one-to-many join repeats values from the one-side; aggregate"
            " order-level amounts such as freight before joining detail rows."
            " Local calculation is part of the workflow when QBE cannot"
            " express a comparison or calculation.",
            "northwind": "For employee of the month, read Employees,"
            " Orders for the chosen month, then Order Details for those"
            " OrderIDs. Compare discounted revenue, order counts or other"
            " justified criteria. No single query or built-in winner required.",
            "example": "sort: OrderID\npage-size: 20\n#? Orders\n"
            "OrderID: ?\nEmployeeID: ?\n"
            "OrderDate: >=1997-07-01 AND <1997-08-01",
        },
        "known-limitations": [
            "Data writes use INSERT OR REPLACE, not partial UPDATE.",
            "Post-write echoes are not guaranteed final trigger-modified"
            " snapshots. WITHOUT ROWID tables need further qualification.",
            "Predicate deletes can affect multiple rows while echoing one.",
            "Generated columns are not fully represented by schema discovery.",

        ],
    }
