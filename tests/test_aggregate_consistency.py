# SPDX-License-Identifier: Apache-2.0
"""Compare the same aggregate expressions with and without a dimension join."""

from __future__ import annotations

import sqlite3

import pytest
from jmd import JMDParser

from jmd_mcp_sql._errors import RequestError
from jmd_mcp_sql.translator import SQLTranslator


@pytest.mark.parametrize("function", ["sum", "avg", "min", "max"])
@pytest.mark.parametrize("expression", [
    "price * qty * (1 - discount)", "ROUND(price) + ABS(-qty)",
])
def test_aggregate_expression_is_independent_of_join(
    function: str, expression: str,
) -> None:
    """Match native SQLite for arithmetic, NULLs, HAVING and result sorting."""
    conn = sqlite3.connect(":memory:")
    conn.executescript("""
        CREATE TABLE Sales(bucket INTEGER, price REAL, qty INTEGER,
                           discount REAL);
        CREATE TABLE Dimension(bucket INTEGER PRIMARY KEY);
        INSERT INTO Dimension VALUES (1), (2), (3);
        INSERT INTO Sales VALUES (1, 12.5, 2, 0.1), (1, 4.0, 3, 0.0),
                                 (2, 5.0, 2, 0.2), (3, NULL, 1, 0.0);
    """)
    translator = SQLTranslator(conn)
    sql = (
        f"SELECT bucket, {function}({expression}) AS total FROM Sales"
        " GROUP BY bucket HAVING total > 5 ORDER BY total DESC, bucket"
    )
    expected = [dict(row) for row in conn.execute(sql).fetchall()]
    request = (
        f"group: bucket\n{function}: {expression} as total\n"
        "having: total > 5\nsort: total desc, bucket\n"
        "select: bucket, total\n#? Sales"
    )
    for prefix in ("", "join: Dimension on bucket\n"):
        result = JMDParser().parse(translator.read(prefix + request)).value
        assert result == expected
    conn.close()


@pytest.mark.parametrize("prefix", ["", "join: Dimension on bucket\n"])
@pytest.mark.parametrize("expression", [
    "price ** 2", "price.real", "unknown + 1", "julianday(price)",
])
def test_unsupported_expressions_fail_on_both_paths(
    prefix: str, expression: str,
) -> None:
    """An unnecessary join must neither enable nor bypass expression rules."""
    conn = sqlite3.connect(":memory:")
    conn.executescript(
        "CREATE TABLE Sales(bucket INTEGER, price REAL);"
        "CREATE TABLE Dimension(bucket INTEGER PRIMARY KEY);"
    )
    translator = SQLTranslator(conn)
    with pytest.raises(RequestError):
        translator.read(prefix + f"sum: {expression} as total\n#? Sales")
    conn.close()
