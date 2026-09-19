# SPDX-License-Identifier: Apache-2.0
"""Every query stage must resolve names without losing result columns."""

from __future__ import annotations

import pytest
from jmd import Envelope, JMDParser, serialize

from jmd_mcp_sql._errors import RequestError
from jmd_mcp_sql.translator import SQLTranslator


def _joined(empty: SQLTranslator) -> SQLTranslator:
    """Create joins with both equivalent keys and unrelated shared names."""
    empty.ctx.conn.executescript(
        "CREATE TABLE A (id INTEGER, other INTEGER, value INTEGER);"
        "CREATE TABLE B (id INTEGER, value INTEGER);"
        "CREATE TABLE C (other INTEGER, id INTEGER);"
        "INSERT INTO A VALUES (1, 10, 2);"
        "INSERT INTO B VALUES (1, 3);"
        "INSERT INTO C VALUES (10, 99);"
    )
    return empty


@pytest.mark.parametrize("control", [
    "", "select: value", "sort: value", "group: value",
    "sum: value", "sum: value * 2 as total",
])
def test_ambiguous_join_column(
    empty: SQLTranslator, control: str
) -> None:
    """Ambiguity is refused in implicit/explicit projection and expressions."""
    db = _joined(empty)
    with pytest.raises(RequestError) as caught:
        db.read("join: B on id\n" + control + "\n#? A")
    assert caught.value.code == "ambiguous_column"


def test_ambiguous_join_filter(empty: SQLTranslator) -> None:
    """Explicit projection cannot hide ambiguity in the predicate."""
    db = _joined(empty)
    with pytest.raises(RequestError) as caught:
        db.read("join: B on id\nselect: id\n#? A\nvalue: >1")
    assert caught.value.code == "ambiguous_column"


def test_join_key_is_not_global(empty: SQLTranslator) -> None:
    """An unrelated same-name column in a later join stays ambiguous."""
    db = _joined(empty)
    with pytest.raises(RequestError) as caught:
        db.read("join: B on id, C on other\nselect: id\n#? A")
    assert caught.value.code == "ambiguous_column"


def test_equivalent_join_key_emitted_once(empty: SQLTranslator) -> None:
    """A shared equijoin key has one canonical value in the result."""
    empty.ctx.conn.executescript(
        "CREATE TABLE A (id INTEGER, amount INTEGER);"
        "CREATE TABLE B (id INTEGER, label TEXT);"
        "INSERT INTO A VALUES (1, 3); INSERT INTO B VALUES (1, 'first');"
    )
    result = JMDParser().parse(empty.read("join: B on id\n#? A"))
    assert result.value == [{"id": 1, "amount": 3, "label": "first"}]


def test_result_values_are_mapped_by_position(empty: SQLTranslator) -> None:
    """Case-distinct output labels retain the value from their own source."""
    empty.ctx.conn.executescript(
        "CREATE TABLE A (id INTEGER, value INTEGER);"
        "CREATE TABLE B (id INTEGER, Value INTEGER);"
        "INSERT INTO A VALUES (1, 2); INSERT INTO B VALUES (1, 3);"
    )
    result = JMDParser().parse(empty.read(
        "join: B on id\nselect: value, Value\n#? A"
    ))
    assert result.value == [{"value": 2, "Value": 3}]



def test_count_does_not_project_ambiguous_values(empty: SQLTranslator) -> None:
    """Counting joined rows requires no choice of duplicate data columns."""
    db = _joined(empty)
    result = JMDParser().parse(db.read("join: B on id\ncount: true\n#? A"))
    assert result.frontmatter["count"] == 1


@pytest.mark.parametrize("joined", ["", "join: B on id\n"])
def test_nontrivial_result_names(empty: SQLTranslator, joined: str) -> None:
    """Grouping, aggregate projection, sort and HAVING share exact names."""
    empty.ctx.conn.executescript(
        'CREATE TABLE A (id INTEGER, "order value" INTEGER);'
        "CREATE TABLE B (id INTEGER);"
        "INSERT INTO A VALUES (1, 3), (2, 4);"
        "INSERT INTO B VALUES (1), (2);"
    )
    result = JMDParser().parse(empty.read(
        joined + "sum: order value\nselect: sum_order value\n"
        "sort: sum_order value desc\nhaving: sum_order value > 5\n#? A"
    ))
    assert result.value == [{"sum_order value": 7}]


def test_expression_compiles_column_tokens_once(empty: SQLTranslator) -> None:
    """References cannot rewrite earlier SQL aliases or function names."""
    empty.ctx.conn.executescript(
        "CREATE TABLE A (id INTEGER, t0 INTEGER, ROUND INTEGER);"
        "CREATE TABLE B (id INTEGER);"
        "INSERT INTO A VALUES (1, 3, 4); INSERT INTO B VALUES (1);"
    )
    result = JMDParser().parse(empty.read(
        "join: B on id\nsum: t0 + ROUND as total\n#? A"
    ))
    assert result.value == [{"total": 7}]


def test_operator_in_result_name(empty: SQLTranslator) -> None:
    """A result name containing an operator is still one resolved name."""
    empty.ctx.conn.execute("CREATE TABLE A (amount INTEGER)")
    empty.ctx.conn.execute("INSERT INTO A VALUES (7)")
    result = JMDParser().parse(empty.read(
        "sum: amount as total > net\nhaving: total > net > 5\n#? A"
    ))
    assert result.value == [{"total > net": 7}]


def test_expression_keeps_unicode_identifier(empty: SQLTranslator) -> None:
    """Expression parsing cannot normalize one database name into another."""
    empty.ctx.conn.executescript(
        'CREATE TABLE A (id INTEGER, A INTEGER, "Ａ" INTEGER);'
        "CREATE TABLE B (id INTEGER);"
        "INSERT INTO A VALUES (1, 1, 9); INSERT INTO B VALUES (1);"
    )
    result = JMDParser().parse(empty.read(
        "join: B on id\nsum: Ａ + 1 as total\n#? A"
    ))
    assert result.value == [{"total": 10}]



def test_quoted_field_key_is_resolved(empty: SQLTranslator) -> None:
    """Field decoding belongs to JMD, including colons and embedded quotes."""
    empty.ctx.conn.execute('CREATE TABLE A ("a: ""b""" INTEGER)')
    empty.ctx.conn.execute("INSERT INTO A VALUES (7)")
    request = serialize(Envelope(
        mode="query", label="A", value={'a: "b"': ">5"},
    ))
    assert JMDParser().parse(empty.read(request)).value == [{'a: "b"': 7}]




@pytest.mark.parametrize("expression", [
    "value +", "value ** 2", "value // 2", "value.attr", "value[0]",
    "__import__(value)", "ABS()", "ROUND(value, scale=2)",
])
def test_invalid_arithmetic(empty: SQLTranslator, expression: str) -> None:
    """Unsupported syntax is rejected before it can reach the SQL engine."""
    db = _joined(empty)
    with pytest.raises(RequestError):
        db.read("join: C on other\nsum: " + expression + " as total\n#? A")
