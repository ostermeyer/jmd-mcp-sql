# SPDX-License-Identifier: Apache-2.0
"""Cross-path predicate semantics and failure-before-execution regressions."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator

import pytest
from jmd import JMDParser
from jmd._parser_common import JMDParseError

from jmd_mcp_sql._errors import RequestError
from jmd_mcp_sql.translator import SQLTranslator


@pytest.fixture()
def queries() -> Iterator[SQLTranslator]:
    """Provide nullable data with distinct lookup and grouping results."""
    conn = sqlite3.connect(":memory:")
    conn.executescript(
        "CREATE TABLE Q (id INTEGER, bucket INTEGER, note TEXT, amount REAL);"
        "CREATE TABLE R (id INTEGER, tag TEXT);"
        "INSERT INTO Q VALUES (1, 10, NULL, NULL), (2, 10, 'alpha', 2),"
        " (3, 20, '100%_!done', 3), (4, 20, 'null', 4);"
        "INSERT INTO R VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd');"
    )
    translator = SQLTranslator(conn)
    try:
        yield translator
    finally:
        translator.close()


_PATHS = [
    "", "join: R on id\n",
    "group: id\ncount: true\n",
    "join: R on id\ngroup: id\ncount: true\n",
]


@pytest.mark.parametrize("controls", _PATHS)
@pytest.mark.parametrize(("predicate", "ids"), [
    ("null", [1]),
    ("!null", [2, 3, 4]),
    ('"null"', [4]),
    ("null|alpha", [1, 2]),
    ("!null|alpha", [3, 4]),
    ("!alpha", [3, 4]),
    ("!~re:alpha", [3, 4]),
    ("~%", [3]),
    ("~_", [3]),
    ("~!", [3]),
])
def test_predicate_semantics(
    queries: SQLTranslator, controls: str, predicate: str, ids: list[int]
) -> None:
    """All paths retain the same predicates, including NULL and negation."""
    result = JMDParser().parse(queries.read(
        controls + "select: id\nsort: id\n#? Q\nnote: " + predicate
    ))
    assert result.value == [{"id": identifier} for identifier in ids]


def test_exact_lookup_null(queries: SQLTranslator) -> None:
    """Data-mode equality and QBE equality identify the same null record."""
    exact = JMDParser().parse(queries.read("# Q\nnote: null"))
    query = JMDParser().parse(queries.read("#? Q\nnote: null"))
    assert query.value == [exact.value]
    assert exact.value["id"] == 1


@pytest.mark.parametrize("controls", _PATHS)
@pytest.mark.parametrize("predicate", ["~re:[", "!~re:(", ">null"])
def test_invalid_predicate_before_select(
    queries: SQLTranslator, controls: str, predicate: str
) -> None:
    """Invalid predicates fail even without rows and before SQL execution."""
    queries.ctx.conn.execute("DELETE FROM Q")
    queries.ctx.schema.tables()
    statements: list[str] = []
    queries.ctx.conn.set_trace_callback(statements.append)
    with pytest.raises(RequestError) as caught:
        queries.read(controls + "#? Q\nnote: " + predicate)
    assert caught.value.code in {"invalid_regex", "invalid_predicate"}
    assert not any(sql.startswith("SELECT") for sql in statements)


@pytest.mark.parametrize("joined", ["", "join: R on id\n"])
@pytest.mark.parametrize("expression", [
    "not a comparison", "amount >", "amount >> 2", "unknown > 1", "",
])
def test_invalid_having(
    queries: SQLTranslator, joined: str, expression: str
) -> None:
    """Malformed or unresolved HAVING never becomes an unfiltered group."""
    with pytest.raises(RequestError):
        queries.read(
            joined + "group: bucket\nsum: amount\nhaving: "
            + expression + "\n#? Q"
        )


@pytest.mark.parametrize("joined", ["", "join: R on id\n"])
def test_having_uses_result_expression(
    queries: SQLTranslator, joined: str
) -> None:
    """An aggregate alias shadowing a source column keeps aggregate meaning."""
    result = JMDParser().parse(queries.read(
        joined + "group: bucket\nsum: amount as amount\n"
        "having: amount > 5\n#? Q"
    ))
    assert result.value == [{"bucket": 20, "amount": 7.0}]


@pytest.mark.parametrize("joined", ["", "join: R on id\n"])
def test_having_null(queries: SQLTranslator, joined: str) -> None:
    """HAVING and QBE use the same null-aware predicate compiler."""
    result = JMDParser().parse(queries.read(
        joined + "group: id\nsum: amount\nhaving: sum_amount = null\n#? Q"
    ))
    assert result.value == [{"id": 1, "sum_amount": None}]


@pytest.mark.parametrize("control", [
    "select: id, id", "sort:", "group:", "sum:", "join:", "having: id > 1",
    "sum: amount as id\ngroup: id",
    "sum: amount as value\nmax: amount as value",
])
def test_invalid_query_controls(
    queries: SQLTranslator, control: str
) -> None:
    """Invalid or duplicate result declarations cannot be silently accepted."""
    with pytest.raises(RequestError):
        queries.read(control + "\n#? Q")


def test_count_with_null_predicate(queries: SQLTranslator) -> None:
    """A null predicate composes with a count-only read."""
    result = JMDParser().parse(queries.read("count: true\n#? Q\nnote: null"))
    assert result.frontmatter["count"] == 1


def test_empty_scalar_is_empty_string(queries: SQLTranslator) -> None:
    """An empty query field is an empty-string condition per JMD section 13."""
    queries.ctx.conn.execute("UPDATE Q SET note = '' WHERE id = 2")
    result = JMDParser().parse(queries.read("select: id\n#? Q\nnote:"))
    assert result.value == [{"id": 2}]


@pytest.mark.parametrize("body", [
    "id", "id: 1\nid: 2", "id: 1\n#? Q\nid: 2",
])
def test_invalid_jmd_body(queries: SQLTranslator, body: str) -> None:
    """Body flags, repeated scalar fields and second roots cannot disappear."""
    with pytest.raises(JMDParseError):
        queries.read("#? Q\n" + body)


@pytest.mark.parametrize("controls", _PATHS)
def test_wildcard_does_not_hide_unknown_projection(
    queries: SQLTranslator, controls: str
) -> None:
    """A wildcard cannot turn an unknown projected field into a success."""
    with pytest.raises(RequestError) as caught:
        queries.read(controls + "#? Q\nmissing: ?\n?: ?")
    assert caught.value.code == "unknown_column"


def test_wildcard_projection(queries: SQLTranslator) -> None:
    """The all-fields marker preserves the ordinary complete row shape."""
    result = JMDParser().parse(queries.read("#? Q\nid: 1\n?: ?"))
    assert result.value == [{
        "id": 1, "bucket": 10, "note": None, "amount": None,
    }]

