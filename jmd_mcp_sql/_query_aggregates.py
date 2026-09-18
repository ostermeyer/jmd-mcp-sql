# SPDX-License-Identifier: Apache-2.0
"""Execute grouped queries with optional joins."""

from __future__ import annotations

from typing import Any

from ._context import TranslatorContext
from ._errors import RequestError
from ._parsing import integer_control
from ._query_parser import (
    _AGG_FUNCS,
    _parse_agg_expr,
    _parse_comparison,
    _parse_select_cols,
    _validate_and_qualify_expression,
)
from ._query_results import _paginated_jmd, _rows_to_jmd
from ._sql import _quote_identifier
from .schema import TableInfo


def _aggregate(
    ctx: TranslatorContext,
    table: TableInfo,
    label: str,
    where: str,
    where_params: list[Any],
    fm: dict[str, Any],
) -> str:
    """Build and execute a GROUP BY query from frontmatter aggregation keys.

    Translates frontmatter keys ``group``, ``sum``, ``avg``, ``min``,
    ``max``, ``count``, ``having``, and ``sort`` into a single SQL
    SELECT … GROUP BY … HAVING … ORDER BY statement.

    Result columns for aggregate functions are named ``<func>_<field>``
    (e.g. ``sum_Freight``, ``avg_UnitPrice``).  The ``count`` bare key
    produces a ``count`` column via COUNT(*).

    ``having:`` accepts comma-separated comparison conditions that
    reference result column aliases (e.g. ``having: count > 5,
    sum_Freight > 1000``).  Each condition is parameterized.

    ``sort:`` accepts comma-separated ``<column> [asc|desc]`` pairs
    referencing any result column (grouping key or aggregate alias).

    All field references are validated against the table schema before
    any SQL is generated.  Unknown fields raise a ``ValueError`` which
    the caller converts to a ``# Error`` document.

    Pagination via ``page-size:`` / ``page:`` is applied to the aggregated
    result set using a subquery COUNT.

    If ``select:`` is present it filters the result columns after
    fetching (post-aggregation projection).
    """
    # ----------------------------------------------------------------
    # Validation: every user-supplied field name must exist in the
    # table before we interpolate it into SQL.  This prevents SQLite's
    # silent "unknown quoted identifier → string literal" fallback,
    # which would produce nonsense results without any error.
    # ----------------------------------------------------------------
    table_cols = {c.name for c in table.columns}

    def _require_table_col(field: str, context: str) -> None:
        if field not in table_cols:
            available = ", ".join(sorted(table_cols))
            raise RequestError(
                f"Unknown column '{field}' in '{context}' for table "
                f"'{table.name}'. Available columns: {available}"
            )

    select_parts: list[str] = []
    group_cols: list[str] = []

    if "group" in fm:
        for col in str(fm["group"]).split(","):
            col = col.strip()
            if col:
                _require_table_col(col, "group")
                group_cols.append(col)
                select_parts.append(_quote_identifier(col))

    if "count" in fm:
        select_parts.append("COUNT(*) AS count")

    for func in _AGG_FUNCS:
        if func not in fm:
            continue
        for raw_col in str(fm[func]).split(","):
            raw_col = raw_col.strip()
            if not raw_col:
                continue
            expr, alias = _parse_agg_expr(raw_col)
            # For simple (non-join) aggregation, only plain column names
            # are valid — no arithmetic expressions.
            _require_table_col(expr, func)
            if alias is None:
                alias = f"{func}_{expr}"
            select_parts.append(
                f"{func.upper()}({_quote_identifier(expr)})"
                f" AS {_quote_identifier(alias)}"
            )

    if not select_parts:
        select_parts = ["COUNT(*) AS count"]

    # Result columns: grouping keys + aggregate aliases + count.
    # Used to validate order/having references, which must name a
    # result column, not an underlying table column.
    result_cols: set[str] = set(group_cols)
    if "count" in fm:
        result_cols.add("count")
    for func in _AGG_FUNCS:
        if func not in fm:
            continue
        for raw_col in str(fm[func]).split(","):
            raw_col = raw_col.strip()
            if raw_col:
                _, alias = _parse_agg_expr(raw_col)
                col_name = raw_col.split()[0] if alias is None else ""
                result_cols.add(
                    alias if alias is not None else f"{func}_{col_name}"
                )

    select_clause = ", ".join(select_parts)
    sql = f"SELECT {select_clause} FROM {_quote_identifier(table.name)}"

    if where:
        sql += f" WHERE {where}"

    if group_cols:
        group_clause = ", ".join(_quote_identifier(c) for c in group_cols)
        sql += f" GROUP BY {group_clause}"

    having_clauses: list[str] = []
    having_params: list[Any] = []
    if "having" in fm:
        for raw in str(fm["having"]).split(","):
            parsed = _parse_comparison(raw.strip())
            if parsed:
                clause, val = parsed
                # Validate the column name in the having condition.
                having_col = clause.split()[0]
                if having_col not in result_cols:
                    raise RequestError(
                        f"Unknown result column '{having_col}' in "
                        f"'having'. Available: "
                        f"{', '.join(sorted(result_cols))}"
                    )
                having_clauses.append(clause)
                having_params.append(val)
    if having_clauses:
        sql += " HAVING " + " AND ".join(having_clauses)

    order_parts: list[str] = []
    if "sort" in fm:
        for item in str(fm["sort"]).split(","):
            parts = item.strip().split()
            if not parts:
                continue
            col = parts[0]
            if col not in result_cols:
                raise RequestError(
                    f"Unknown result column '{col}' in 'order'. "
                    f"Available: {', '.join(sorted(result_cols))}"
                )
            direction = parts[1].upper() if len(parts) > 1 else "ASC"
            if direction not in ("ASC", "DESC"):
                direction = "ASC"
            order_parts.append(f"{col} {direction}")
    if order_parts:
        sql += " ORDER BY " + ", ".join(order_parts)

    all_params = where_params + having_params

    # select: post-fetch projection — filter rows to named columns.
    sel_cols: list[str] = []
    if "select" in fm:
        sel_cols = _parse_select_cols(str(fm["select"]))
        if sel_cols:
            for col in sel_cols:
                if col not in result_cols:
                    available = ", ".join(sorted(result_cols))
                    raise RequestError(
                        f"Unknown result column '{col}' in 'select'. "
                        f"Available: {available}"
                    )

    page_size = (
        integer_control(fm["page-size"], "page-size")
        if "page-size" in fm
        else 0
    )
    if page_size > 0:
        page = max(1, integer_control(fm.get("page", 1), "page"))
        count_sql = f"SELECT COUNT(*) FROM ({sql})"
        total = ctx.conn.execute(count_sql, all_params).fetchone()[0]
        offset = (page - 1) * page_size
        rows = ctx.fetchall(
            sql + f" LIMIT {page_size} OFFSET {offset}", all_params
        )
        if sel_cols:
            rows = [{k: r[k] for k in sel_cols} for r in rows]
        return _paginated_jmd(ctx, rows, label, total, page, page_size)

    rows = ctx.fetchall(sql, all_params)
    if sel_cols:
        rows = [{k: r[k] for k in sel_cols} for r in rows]
    return _rows_to_jmd(rows, label)


def _aggregate_join(
    ctx: TranslatorContext,
    label: str,
    from_clause: str,
    where: str,
    where_params: list[Any],
    fm: dict[str, Any],
    namespace: dict[str, str | None],
) -> str:
    """Build and execute a GROUP BY query over a multi-table FROM clause.

    Mirrors :meth:`_aggregate` but works with an already-built
    ``FROM … JOIN …`` string and a column namespace that maps column
    names to qualified references.  Aggregate expressions may use
    arithmetic (e.g. ``UnitPrice * Quantity * (1 - Discount) as
    revenue``); each expression is validated and qualified via
    :func:`_validate_and_qualify_expression`.

    Args:
        ctx: Translator context.
        label: Document label for the JMD result.
        from_clause: SQL fragment starting at the table name, e.g.
            ``'"Orders" t0 JOIN "Order Details" t1 ON …'``.
        where: Pre-built WHERE clause string (may be empty).
        where_params: Bind parameters for the WHERE clause.
        fm: Parsed frontmatter dict.
        namespace: Column → qualified-reference mapping from
            :meth:`_build_col_namespace`.

    Returns:
        A JMD document string with the aggregation result.

    Raises:
        ValueError: On unknown columns, ambiguous references, or
            invalid expressions.
    """
    select_parts: list[str] = []
    group_cols: list[str] = []

    if "group" in fm:
        for col in str(fm["group"]).split(","):
            col = col.strip()
            if not col:
                continue
            if col not in namespace:
                available = ", ".join(sorted(namespace.keys()))
                raise RequestError(
                    f"Unknown column '{col}' in 'group'. Available: {available}"
                )
            if namespace[col] is None:
                raise RequestError(
                    f"Ambiguous column '{col}' in 'group'. "
                    f"Qualify with a table alias."
                )
            group_cols.append(col)
            qualified = namespace[col]
            select_parts.append(f"{qualified} AS {_quote_identifier(col)}")

    if "count" in fm:
        select_parts.append("COUNT(*) AS count")

    result_cols: set[str] = set(group_cols)
    if "count" in fm:
        result_cols.add("count")

    for func in _AGG_FUNCS:
        if func not in fm:
            continue
        for raw_expr in str(fm[func]).split(","):
            raw_expr = raw_expr.strip()
            if not raw_expr:
                continue
            expr, custom_alias = _parse_agg_expr(raw_expr)
            qualified_expr = _validate_and_qualify_expression(expr, namespace)
            alias = custom_alias if custom_alias else f"{func}_{expr.strip()}"
            select_parts.append(
                f"{func.upper()}({qualified_expr})"
                f" AS {_quote_identifier(alias)}"
            )
            result_cols.add(alias)

    if not select_parts:
        select_parts = ["COUNT(*) AS count"]
        result_cols.add("count")

    select_clause = ", ".join(select_parts)
    sql = f"SELECT {select_clause} FROM {from_clause}"

    if where:
        sql += f" WHERE {where}"

    if group_cols:
        qualified_groups: list[str] = []
        for column in group_cols:
            qualified = namespace[column]
            assert qualified is not None  # Validated before SQL construction.
            qualified_groups.append(qualified)
        group_clause = ", ".join(qualified_groups)
        sql += f" GROUP BY {group_clause}"

    having_clauses: list[str] = []
    having_params: list[Any] = []
    if "having" in fm:
        for raw in str(fm["having"]).split(","):
            parsed = _parse_comparison(raw.strip())
            if parsed:
                clause, val = parsed
                having_col = clause.split()[0]
                if having_col not in result_cols:
                    raise RequestError(
                        f"Unknown result column '{having_col}' in "
                        f"'having'. Available: "
                        f"{', '.join(sorted(result_cols))}"
                    )
                having_clauses.append(clause)
                having_params.append(val)
    if having_clauses:
        sql += " HAVING " + " AND ".join(having_clauses)

    order_parts: list[str] = []
    if "sort" in fm:
        for item in str(fm["sort"]).split(","):
            parts = item.strip().split()
            if not parts:
                continue
            col = parts[0]
            if col not in result_cols:
                raise RequestError(
                    f"Unknown result column '{col}' in 'order'. "
                    f"Available: {', '.join(sorted(result_cols))}"
                )
            direction = parts[1].upper() if len(parts) > 1 else "ASC"
            if direction not in ("ASC", "DESC"):
                direction = "ASC"
            order_parts.append(f"{col} {direction}")
    if order_parts:
        sql += " ORDER BY " + ", ".join(order_parts)

    all_params = where_params + having_params

    # select: post-fetch projection.
    sel_cols: list[str] = []
    if "select" in fm:
        sel_cols = _parse_select_cols(str(fm["select"]))
        if sel_cols:
            for col in sel_cols:
                if col not in result_cols:
                    available = ", ".join(sorted(result_cols))
                    raise RequestError(
                        f"Unknown result column '{col}' in 'select'. "
                        f"Available: {available}"
                    )

    page_size = (
        integer_control(fm["page-size"], "page-size")
        if "page-size" in fm
        else 0
    )
    if page_size > 0:
        page = max(1, integer_control(fm.get("page", 1), "page"))
        count_sql = f"SELECT COUNT(*) FROM ({sql})"
        total = ctx.conn.execute(count_sql, all_params).fetchone()[0]
        offset = (page - 1) * page_size
        rows = ctx.fetchall(
            sql + f" LIMIT {page_size} OFFSET {offset}", all_params
        )
        if sel_cols:
            rows = [{k: r[k] for k in sel_cols} for r in rows]
        return _paginated_jmd(ctx, rows, label, total, page, page_size)

    rows = ctx.fetchall(sql, all_params)
    if sel_cols:
        rows = [{k: r[k] for k in sel_cols} for r in rows]
    return _rows_to_jmd(rows, label)
