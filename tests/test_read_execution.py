# SPDX-License-Identifier: Apache-2.0
"""Cross-path read contracts and a multi-query Northwind analysis."""

from __future__ import annotations

import sqlite3
from collections import defaultdict
from collections.abc import Iterator

import pytest
from jmd import JMDParser

from jmd_mcp_sql._errors import RequestError
from jmd_mcp_sql.translator import SQLTranslator


@pytest.fixture()
def relational() -> Iterator[SQLTranslator]:
    """Provide small related tables whose expected results are explicit."""
    conn = sqlite3.connect(":memory:")
    conn.executescript(
        "CREATE TABLE A (id INTEGER, group_id INTEGER, amount INTEGER);"
        "CREATE TABLE B (group_id INTEGER, label TEXT);"
        "INSERT INTO A VALUES (1, 10, 1), (2, 10, 2),"
        " (3, 20, 3), (4, 20, 4);"
        "INSERT INTO B VALUES (10, 'first'), (20, 'second');"
    )
    translator = SQLTranslator(conn)
    try:
        yield translator
    finally:
        translator.close()


_PATHS = [
    ("select: id\nsort: id", [{"id": 3}], 3),
    (
        "join: B on group_id\nselect: id, label\nsort: id",
        [{"id": 3, "label": "second"}],
        3,
    ),
    (
        "group: group_id\nsum: amount\nsort: group_id",
        [{"group_id": 20, "sum_amount": 7}],
        2,
    ),
    (
        "join: B on group_id\ngroup: label\nsum: amount\nsort: label",
        [{"label": "second", "sum_amount": 7}],
        2,
    ),
]


@pytest.mark.parametrize(("controls", "expected", "total"), _PATHS)
def test_shared_page_and_diagnostics(
    relational: SQLTranslator,
    controls: str,
    expected: list[dict[str, int | str]],
    total: int,
) -> None:
    """Paging, false count, predicates and diagnostics compose in all paths."""
    result = JMDParser().parse(relational.read(
        controls + "\ncount: false\npage-size: 1\npage: 2\n"
        "debug: sql, plan, timing\n#? A\namount: >1"
    ))
    assert result.value["data"] == expected
    assert result.frontmatter["total"] == total
    assert result.frontmatter["pages"] == total
    assert result.frontmatter["page"] == 2
    assert "WHERE" in result.frontmatter["debug-sql"]
    assert "LIMIT 1 OFFSET 1" in result.frontmatter["debug-sql"]
    assert result.frontmatter["debug-plan"]
    assert result.frontmatter["debug-timing"].endswith("ms")


@pytest.mark.parametrize("join", ["", "join: B on group_id\n"])
def test_true_count(relational: SQLTranslator, join: str) -> None:
    """Count-only reads count matching joined or ordinary rows."""
    result = JMDParser().parse(relational.read(
        join + "count: true\ndebug: sql\n#? A\namount: >1"
    ))
    assert result.frontmatter["count"] == 3
    assert result.value == {}
    assert "SELECT COUNT(*)" in result.frontmatter["debug-sql"]


@pytest.mark.parametrize(("controls", "_expected", "_total"), _PATHS)
def test_count_requires_boolean(
    relational: SQLTranslator,
    controls: str,
    _expected: list[dict[str, int | str]],
    _total: int,
) -> None:
    """A malformed control is refused consistently before executing a read."""
    with pytest.raises(RequestError) as caught:
        relational.read(controls + '\ncount: "false"\n#? A')
    assert caught.value.code == "invalid_control"
    assert caught.value.details["field"] == "count"


def test_joined_table_filter(relational: SQLTranslator) -> None:
    """A filter can address a column provided by the joined table."""
    result = JMDParser().parse(relational.read(
        "join: B on group_id\nsort: id\n#? A\nid: ?\nlabel: second"
    ))
    assert result.value == [{"id": 3}, {"id": 4}]


def test_aggregate_projection(relational: SQLTranslator) -> None:
    """QBE projection can request an aggregate alias without filtering it."""
    result = JMDParser().parse(relational.read(
        "group: group_id\nsum: amount\nsort: group_id\n"
        "#? A\nsum_amount: ?"
    ))
    assert result.value == [{"sum_amount": 3}, {"sum_amount": 7}]


@pytest.mark.parametrize(
    "scope", ["## related\nlabel: first", "## related[]\n- label: first"]
)
def test_nested_predicate_is_not_dropped(
    relational: SQLTranslator, scope: str
) -> None:
    """Unsupported predicates must never become full-table reads."""
    with pytest.raises(RequestError) as caught:
        relational.read("#? A\n" + scope)
    assert caught.value.code == "unsupported_query"


def test_invalid_sort_is_not_reinterpreted(relational: SQLTranslator) -> None:
    """An invalid direction must not silently turn into ascending order."""
    with pytest.raises(RequestError):
        relational.read("sort: amount sideways\n#? A")


def test_northwind_analysis_in_separate_queries(nw: SQLTranslator) -> None:
    """Combine paged QBE results and compare net sales with a SQL oracle."""
    employees = JMDParser().parse(nw.read(
        "#? Employees\nEmployeeID: ?\nFirstName: ?\nLastName: ?"
    )).value
    names = {
        row["EmployeeID"]: f'{row["FirstName"]} {row["LastName"]}'
        for row in employees
    }
    employee_by_order: dict[int, int] = {}
    page = 1
    while True:
        result = JMDParser().parse(nw.read(
            f"sort: OrderID\npage-size: 10\npage: {page}\n"
            "#? Orders\nOrderID: ?\nEmployeeID: ?\nOrderDate: ~1997-07"
        ))
        for row in result.value["data"]:
            employee_by_order[row["OrderID"]] = row["EmployeeID"]
        if page >= result.frontmatter["pages"]:
            break
        page += 1
    assert employee_by_order
    totals: defaultdict[int, float] = defaultdict(float)
    order_ids = list(employee_by_order)
    for offset in range(0, len(order_ids), 10):
        batch = "|".join(str(key) for key in order_ids[offset:offset + 10])
        details = JMDParser().parse(nw.read(
            "select: OrderID, UnitPrice, Quantity, Discount\n"
            f"#? Order Details\nOrderID: {batch}"
        )).value
        for row in details:
            employee = employee_by_order[row["OrderID"]]
            totals[employee] += (
                row["UnitPrice"] * row["Quantity"] * (1 - row["Discount"])
            )
    expected = {
        row[0]: row[1]
        for row in nw.ctx.conn.execute(
            'SELECT o.EmployeeID, SUM(d.UnitPrice*d.Quantity*(1-d.Discount)) '
            'FROM Orders o JOIN "Order Details" d ON o.OrderID=d.OrderID '
            "WHERE o.OrderDate >= '1997-07-01' "
            "AND o.OrderDate < '1997-08-01' GROUP BY o.EmployeeID"
        )
    }
    assert dict(totals) == pytest.approx(expected)
    assert all(employee in names for employee in totals)
    assert len(totals) > 1
