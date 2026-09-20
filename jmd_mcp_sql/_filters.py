# SPDX-License-Identifier: Apache-2.0
"""QBE filter translation — Conditions and WHERE clauses.

Pure-function module for the JMD Query-by-Example layer. Builds
SQL WHERE fragments from parsed :class:`QueryField` lists, plus
the ``key=value`` shortcut used by data-mode reads and deletes.

Imported by :mod:`_query_ops`, :mod:`_data_ops`, and the
data-mode helpers on :class:`SQLTranslator`.
"""

from __future__ import annotations

import math
import re
from typing import Any

from jmd._query import Condition, QueryField

from ._columns import column_namespace, resolve_column
from ._context import TranslatorContext
from ._debug import DebugInfo
from ._errors import RequestError
from ._sql import _quote_identifier, _sqlite_type_to_jmd


def build_where(filters: dict[str, Any]) -> tuple[str, list[Any]]:
    """Build a WHERE clause from a plain key=value dict.

    All conditions are exact equality joined with AND. Used for
    data-mode reads (``#``) and delete operations (``#-``).
    """
    if not filters:
        return "", []
    clauses = [f"{_quote_identifier(k)} = ?" for k in filters]
    return " AND ".join(clauses), list(filters.values())


def build_where_from_fields(
    ctx: TranslatorContext,
    fields: list[Any],
    table_cols: set[str],
    *,
    col_namespace: dict[str, str | None] | None = None,
    dbg: DebugInfo | None = None,
) -> tuple[str, list[Any]]:
    """Build a WHERE clause from a list of :class:`QueryField` nodes.

    Args:
        ctx: Translator context (used only for the optional coercion
            debug channel; the schema is read out of it).
        fields: Parsed query fields from JMDQueryParser.
        table_cols: Valid column names for the target table.
        col_namespace: Optional qualified-reference mapping for
            JOIN queries.
        dbg: Optional debug collector for filter mapping and
            coercion notes.

    Returns:
        Tuple of ``(where_clause, params)``.

    Raises:
        ValueError: On unknown or ambiguous column names.
    """
    clauses: list[str] = []
    params: list[Any] = []
    for f in fields:
        if not isinstance(f, QueryField):
            raise RequestError(
                "Nested QBE scopes require a relationship mapping.",
                code="unsupported_query",
                suggestion="Query related tables separately using their keys.",
            )
        if f.condition.op in ("?", "?:"):
            continue
        namespace = (
            col_namespace if col_namespace is not None
            else column_namespace(table_cols)
        )
        qcol = resolve_column(f.key, namespace, "filter")
        clause, p = _condition_to_sql(f.key, f.condition, qcol)
        if clause:
            clauses.append(clause)
            params.extend(p)
            if dbg is not None and dbg.wants("filters"):
                dbg.filters.append((f.key, clause))
            if dbg is not None and dbg.wants("coercions"):
                _collect_coercion(ctx, dbg, f.key, f.condition)
    return (" AND ".join(clauses), params) if clauses else ("", [])


def _condition_to_sql(
    col: str,
    cond: Condition,
    qcol: str | None = None,
) -> tuple[str, list[Any]]:
    """Translate a single JMD :class:`Condition` into a SQL fragment.

    JMD supports a rich filter syntax on query documents.  Each
    filter value is parsed into a Condition with an operator and a
    list of values.  This function maps each operator to its SQL
    equivalent::

        =       →  col = ?                 (exact match)
        >, >=   →  col > ? / col >= ?       (range)
        <, <=   →  col < ? / col <= ?       (range)
        |       →  col IN (?, …)            (alternation / OR)
        ~       →  col LIKE '%val%'         (substring, case-insensitive)
        regex   →  col REGEXP ?             (full-match via UDF)
        !       →  NOT (inner condition)    (negation, composable)

    Args:
        col: The column name (unquoted).
        cond: The parsed Condition object from jmd._query.
        qcol: Optional pre-qualified SQL reference (e.g.
            ``'t0."OrderID"'``).  When ``None``, the column is
            quoted via :func:`_quote_identifier`.

    Returns:
        ``(sql_fragment, parameters)``. Unsupported operators raise a
        structured refusal instead of silently broadening the query.
    """
    effective_qcol = qcol if qcol is not None else _quote_identifier(col)
    op, values = cond.op, cond.values

    if op == "!":
        inner, p = _condition_to_sql(col, values[0], effective_qcol)
        return f"NOT ({inner})", p
    if op == "BETWEEN":
        return (
            f"{effective_qcol} BETWEEN ? AND ?",
            [_scalar(value, col) for value in values],
        )
    if op == "range":
        # The range adapter admits only ordered comparisons. Keep NULL bounds
        # bound as NULL so SQLite evaluates the whole conjunction itself.
        range_clauses = []
        params = []
        for bound in values:
            if (
                not isinstance(bound, Condition)
                or bound.op not in (">", ">=", "<", "<=")
            ):
                raise RequestError(
                    "Invalid range comparison.",
                    code="invalid_predicate", field=col,
                )
            range_clauses.append(f"{effective_qcol} {bound.op} ?")
            params.append(_scalar(bound.values[0], col))
        return "(" + " AND ".join(range_clauses) + ")", params
    if op == "=":
        value = _scalar(values[0], col)
        if value is None:
            return f"{effective_qcol} IS NULL", []
        return f"{effective_qcol} = ?", [value]
    if op in (">", ">=", "<", "<="):
        value = _scalar(values[0], col)
        if value is None:
            raise RequestError(
                "Ordering comparisons require a non-null value.",
                code="invalid_predicate", field=col,
            )
        return f"{effective_qcol} {op} ?", [value]
    if op == "|":
        alternatives = [_scalar(value, col) for value in values]
        non_null = [value for value in alternatives if value is not None]
        clauses: list[str] = []
        if non_null:
            placeholders = ", ".join("?" for _ in non_null)
            clauses.append(f"{effective_qcol} IN ({placeholders})")
        if None in alternatives:
            clauses.append(f"{effective_qcol} IS NULL")
        return "(" + " OR ".join(clauses) + ")", non_null
    if op == "~":
        operand = _scalar(values[0], col)
        if operand is None:
            raise RequestError(
                "Substring matching requires a non-null value.",
                code="invalid_predicate", field=col,
            )
        value = str(operand)
        escaped = value.replace("!", "!!")
        escaped = escaped.replace("%", "!%").replace("_", "!_")
        return f"{effective_qcol} LIKE ? ESCAPE '!'", [f"%{escaped}%"]
    if op == "regex":
        pattern = str(values[0])
        try:
            re.compile(pattern)
        except (re.error, OverflowError) as exc:
            raise RequestError(
                "Invalid regular expression.",
                code="invalid_regex", field=col,
                position=getattr(exc, "pos", None),
            ) from exc
        return f"{effective_qcol} REGEXP ?", [pattern]

    raise RequestError(
        f"Unsupported QBE operator '{op}'.",
        code="unsupported_query",
        field=col,
    )


def _collect_coercion(
    ctx: TranslatorContext,
    dbg: DebugInfo,
    col: str,
    cond: Condition,
) -> None:
    """Record type-coercion info for a filter column on the debug bag."""
    table_info = None
    for t in ctx.schema.tables().values():
        for c in t.columns:
            if c.name == col:
                table_info = c
                break
        if table_info:
            break
    if table_info is None:
        return
    sqlite_type = (table_info.type or "TEXT").upper()
    jmd_type = _sqlite_type_to_jmd(table_info.type)
    op = cond.op
    if op in (">", ">=", "<", "<=", "="):
        if sqlite_type in ("TEXT", "VARCHAR"):
            dbg.coercions.append((col, f"string-compare on {jmd_type}"))
    elif op == "regex":
        dbg.coercions.append(
            (col, f"regex on {jmd_type} (implicit full-match anchoring)")
        )
    elif op == "~":
        dbg.coercions.append(
            (col, f"LIKE on {jmd_type} (case-insensitive substring)")
        )


def _scalar(value: object, field: str) -> object:
    """Reject values SQLite cannot bind as scalar query operands."""
    if (
        value is None
        or isinstance(value, (str, bool, int))
        or isinstance(value, float) and math.isfinite(value)
    ):
        return value
    raise RequestError(
        "A query operand must be a finite JMD scalar.",
        code="invalid_predicate", field=field,
    )


def build_lookup_where(filters: dict[str, Any]) -> tuple[str, list[Any]]:
    """Use QBE equality semantics for exact reads, including null values."""
    clauses: list[str] = []
    params: list[Any] = []
    for key, value in filters.items():
        clause, bound = _condition_to_sql(key, Condition("=", [value]))
        clauses.append(clause)
        params.extend(bound)
    return " AND ".join(clauses), params
