# SPDX-License-Identifier: Apache-2.0
"""Compare range predicates with independent, parameterized SQLite queries."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator

import pytest
from jmd import Envelope, JMDParser, serialize

from jmd_mcp_sql._errors import RequestError
from jmd_mcp_sql.translator import SQLTranslator


@pytest.fixture()
def ranges() -> Iterator[SQLTranslator]:
    """Include NULLs, numeric boundaries, timestamps and connector-like text."""
    conn = sqlite3.connect(":memory:")
    conn.executescript(
        "CREATE TABLE Q(id INTEGER, amount REAL, stamp TEXT, note TEXT);"
        "CREATE TABLE R(id INTEGER PRIMARY KEY);"
    )
    conn.executemany("INSERT INTO Q VALUES (?, ?, ?, ?)", [
        (1, None, None, None),
        (2, -1.5, "1997-01-01", "A AND B"),
        (3, 0, "1997-01-01 00:00:00", 'A "quoted"'),
        (4, 10, "1997-04-30 23:59:59.999", "M"),
        (5, 50, "1997-05-01", "Z OR Z"),
        (6, 51, "1998-01-01", "ordinary AND text"),
    ])
    conn.execute("INSERT INTO R SELECT id FROM Q")
    translator = SQLTranslator(conn)
    try:
        yield translator
    finally:
        translator.close()


_PATHS = [
    "", "join: R on id\n", "group: id\ncount: true\n",
    "join: R on id\ngroup: id\ncount: true\n",
]


@pytest.mark.parametrize("controls", _PATHS)
@pytest.mark.parametrize("field, predicate, sql, bounds", [
    ("amount", "BETWEEN 0 AND 50", "amount BETWEEN ? AND ?", (0, 50)),
    ("amount", "between -1.5 and 1e1", "amount BETWEEN ? AND ?", (-1.5, 10)),
    ("amount", "NOT BETWEEN 0 AND 50", "amount NOT BETWEEN ? AND ?", (0, 50)),
    ("amount", "!BETWEEN 0 AND 50", "NOT(amount BETWEEN ? AND ?)", (0, 50)),
    ("amount", ">=0 AND <50", "amount >= ? AND amount < ?", (0, 50)),
    ("amount", ">0 AND <=50", "amount > ? AND amount <= ?", (0, 50)),
    ("amount", "<=50 and >=0", "amount <= ? AND amount >= ?", (50, 0)),
    ("amount", ">=0 AND >=10 AND <50",
     "amount >= ? AND amount >= ? AND amount < ?", (0, 10, 50)),
    ("amount", "!>=0 AND <50", "NOT(amount >= ? AND amount < ?)", (0, 50)),
    ("amount", "BETWEEN 50 AND 0", "amount BETWEEN ? AND ?", (50, 0)),
    ("amount", "BETWEEN null AND 50", "amount BETWEEN ? AND ?", (None, 50)),
    ("amount", "!BETWEEN null AND 50", "NOT(amount BETWEEN ? AND ?)",
     (None, 50)),
    ("amount", ">=null AND <50", "amount >= ? AND amount < ?", (None, 50)),
    ("amount", "!>=null AND <50", "NOT(amount >= ? AND amount < ?)",
     (None, 50)),
    ("amount", 'BETWEEN "0" AND "50"', "amount BETWEEN ? AND ?", ("0", "50")),
    ("stamp", ">=1997-01-01 AND <1997-05-01",
     "stamp >= ? AND stamp < ?", ("1997-01-01", "1997-05-01")),
    ("note", 'BETWEEN "A AND B" AND "Z OR Z"', "note BETWEEN ? AND ?",
     ("A AND B", "Z OR Z")),
    ("note", '>= "A AND B" AND < "Z OR Z"', "note >= ? AND note < ?",
     ("A AND B", "Z OR Z")),
    ("note", 'BETWEEN "" AND "M"', "note BETWEEN ? AND ?", ("", "M")),
])
def test_ranges_match_sqlite(
    ranges: SQLTranslator, controls: str, field: str, predicate: str,
    sql: str, bounds: tuple[object, ...],
) -> None:
    """All query paths retain SQLite affinity, bounds and three-valued logic."""
    expected = [
        {"id": row[0]} for row in ranges.ctx.conn.execute(
            "SELECT id FROM Q WHERE " + sql + " ORDER BY id", bounds,
        )
    ]
    request = serialize(Envelope(
        mode="query", label="Q", value={field: predicate},
        frontmatter={"select": "id", "sort": "id"},
    ))
    assert JMDParser().parse(ranges.read(controls + request)).value == expected


@pytest.mark.parametrize("controls", _PATHS)
@pytest.mark.parametrize("predicate", [
    "BETWEEN", "BETWEEN 1", "BETWEEN 1 AND", "BETWEEN AND 2",
    "BETWEEN 1 AND 2 AND 3", "BETWEEN 1 OR 2",
    ">=1 AND", ">=1 AND 2", ">=1 AND <<2", ">=1 OR <2",
    'BETWEEN "broken AND 2', 'BETWEEN "a" extra AND "z"',
    'BETWEEN "bad\\q" AND "z"', "BETWEEN 1e999 AND 2",
])
def test_malformed_ranges_fail_before_query(
    ranges: SQLTranslator, controls: str, predicate: str,
) -> None:
    """Malformed attempts never become string comparisons or broad queries."""
    ranges.ctx.schema.tables()
    statements: list[str] = []
    ranges.ctx.conn.set_trace_callback(statements.append)
    request = serialize(Envelope(
        mode="query", label="Q", value={"amount": predicate},
    ))
    with pytest.raises(RequestError) as caught:
        ranges.read(controls + request)
    assert caught.value.code == "invalid_predicate"
    assert not any(sql.startswith("SELECT") for sql in statements)
    ranges.ctx.conn.set_trace_callback(None)
    assert len(JMDParser().parse(ranges.read("#? Q")).value) == 6


def test_bounds_remain_values_and_columns_are_resolved(
    ranges: SQLTranslator,
) -> None:
    """Injection-like text stays a parameter; an unknown field is refused."""
    predicate = 'BETWEEN "A\\" OR 1=1 --" AND "Z OR Z"'
    request = serialize(Envelope(
        mode="query", label="Q", value={"note": predicate},
        frontmatter={"select": "id", "sort": "id"},
    ))
    expected = [
        {"id": row[0]} for row in ranges.ctx.conn.execute(
            "SELECT id FROM Q WHERE note BETWEEN ? AND ? ORDER BY id",
            ('A" OR 1=1 --', "Z OR Z"),
        )
    ]
    assert JMDParser().parse(ranges.read(request)).value == expected
    assert ranges.ctx.conn.execute("SELECT count(*) FROM Q").fetchone()[0] == 6
    with pytest.raises(RequestError):
        ranges.read("#? Q\nmissing: BETWEEN 1 AND 2")


@pytest.mark.parametrize("predicate, ids", [
    ("ordinary AND text", [6]),
    ('~"AND"', [2, 6]),
    ("~re:.*AND.*", [2, 6]),
    ('>="A AND B"', [2, 4, 5, 6]),
    ('BETWEEN "A \\"quoted\\"" AND "A \\"quoted\\""', [3]),
])
def test_existing_literals_and_quoted_bounds(
    ranges: SQLTranslator, predicate: str, ids: list[int],
) -> None:
    """Connectors inside operands, equality, contains and regex stay literal."""
    request = serialize(Envelope(
        mode="query", label="Q", value={"note": predicate},
        frontmatter={"select": "id", "sort": "id"},
    ))
    assert JMDParser().parse(ranges.read(request)).value == [
        {"id": identifier} for identifier in ids
    ]


def test_range_composes_with_other_fields_and_pagination(
    ranges: SQLTranslator,
) -> None:
    """Count and pages are computed after every WHERE predicate."""
    result = JMDParser().parse(ranges.read(
        "page: 2\npage-size: 1\nsort: id\nselect: id\n#? Q\n"
        "amount: BETWEEN 0 AND 50\nstamp: <1997-05-01"
    ))
    assert result.frontmatter["total"] == 2
    assert result.value["data"] == [{"id": 4}]
    count = JMDParser().parse(ranges.read(
        "count: true\n#? Q\namount: BETWEEN 0 AND 50\nstamp: <1997-05-01"
    ))
    assert count.frontmatter["count"] == 2
