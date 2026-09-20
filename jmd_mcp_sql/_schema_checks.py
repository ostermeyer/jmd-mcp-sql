# SPDX-License-Identifier: Apache-2.0
"""Extract stored CHECK expressions without interpreting their SQL semantics."""

from __future__ import annotations

import re
from dataclasses import dataclass


@dataclass(frozen=True)
class _Token:
    """Keep lexical kind and source positions for lossless expression slices."""

    kind: str
    text: str
    start: int
    end: int


_LEXEME = re.compile(
    r"(?P<space>\s+)"
    r"|(?P<comment>--[^\n]*(?:\n|$)|/\*[\s\S]*?(?:\*/|$))"
    r"|(?P<string>'(?:[^']|'')*')"
    r'|(?P<identifier>"(?:[^"]|"")*"|`(?:[^`]|``)*`|\[[^\]]*\])'
    r"|(?P<word>[\w$]+)"
    r"|(?P<symbol>.)",
    re.DOTALL,
)


def _tokens(sql: str) -> list[_Token]:
    """Ignore trivia while retaining quoted tokens as indivisible units."""
    return [
        _Token(match.lastgroup or "", match.group(), match.start(), match.end())
        for match in _LEXEME.finditer(sql)
        if match.lastgroup not in {"space", "comment"}
    ]


def check_clauses(create_sql: str) -> list[str]:
    """Return every column/table CHECK expression from stored CREATE TABLE.

    Only CHECK tokens at the table body's depth introduce constraints.
    Strings, identifiers, comments and nested expressions cannot introduce
    another constraint. Expression text, including comments, stays intact.
    """
    tokens = _tokens(create_sql)
    depth = 0
    result: list[str] = []
    index = 0
    while index < len(tokens):
        token = tokens[index]
        if (
            depth == 1 and token.kind == "word"
            and token.text.upper() == "CHECK"
            and index + 1 < len(tokens) and tokens[index + 1].text == "("
        ):
            opening = tokens[index + 1]
            level = 1
            end = index + 2
            while end < len(tokens) and level:
                nested = tokens[end]
                if nested.kind == "symbol":
                    level += (nested.text == "(") - (nested.text == ")")
                end += 1
            if level:
                # Stored SQL has already been accepted by SQLite. A mismatch
                # here signals an inspection failure, never an absent check.
                raise ValueError("Unbalanced stored CHECK expression.")
            result.append(create_sql[opening.end:tokens[end - 1].start])
            index = end
            continue
        if token.kind == "symbol":
            depth += (token.text == "(") - (token.text == ")")
        index += 1
    return result


def check_constraint(expression: str) -> str:
    """Wrap a SQL expression without letting a trailing comment eat the end."""
    meaningful = [
        token for token in _LEXEME.finditer(expression)
        if token.lastgroup != "space"
    ]
    trailing = meaningful[-1] if meaningful else None
    end_line = (
        "\n" if trailing is not None and trailing.lastgroup == "comment"
        and trailing.group().startswith("--") else ""
    )
    return f"CHECK ({expression}{end_line})"


def enum_values(expression: str, column: str) -> list[str] | None:
    """Recognize only a complete IN-list representable by JMD's enum shorthand.

    Complex expressions and values containing separators retain their original
    CHECK representation instead of being approximated by a lossy enum.
    """
    tokens = _tokens(expression)
    if len(tokens) < 6:
        return None
    first = tokens[0]
    name = first.text
    if first.kind == "identifier":
        if name.startswith("["):
            name = name[1:-1]
        else:
            quote = name[0]
            name = name[1:-1].replace(quote * 2, quote)
    elif first.kind != "word":
        return None
    if (
        name != column or tokens[1].kind != "word"
        or tokens[1].text.upper() != "IN"
        or tokens[2].text != "(" or tokens[-1].text != ")"
    ):
        return None
    values: list[str] = []
    for index, token in enumerate(tokens[3:-1]):
        if index % 2:
            if token.kind != "symbol" or token.text != ",":
                return None
        else:
            if token.kind != "string":
                return None
            value = token.text[1:-1].replace("''", "'")
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_-]*", value):
                return None
            values.append(value)
    if len(values) < 2 or tokens[-2].kind != "string":
        return None
    return values
