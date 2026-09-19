# SPDX-License-Identifier: Apache-2.0
"""Compile the supported arithmetic subset without textual substitutions."""

from __future__ import annotations

import ast
import math

from ._columns import Namespace, resolve_column
from ._errors import RequestError

_FUNCTIONS = {"ABS", "ROUND", "LENGTH", "UPPER", "LOWER", "COALESCE", "NULLIF"}
_BINARY = {ast.Add: "+", ast.Sub: "-", ast.Mult: "*", ast.Div: "/"}


def arithmetic(expr: str, namespace: Namespace) -> str:
    """Resolve plain columns or a bounded arithmetic tree to trusted SQL."""
    if expr in namespace:
        return resolve_column(expr, namespace, "aggregate")
    try:
        root = ast.parse(expr, mode="eval")
    except (SyntaxError, ValueError) as exc:
        raise RequestError(
            "Invalid aggregate expression.",
            code="invalid_expression", expression=expr,
        ) from exc
    return _compile(root.body, namespace, expr)


def _compile(node: ast.expr, namespace: Namespace, source: str) -> str:
    """Emit only supported nodes; user text is never copied into SQL."""
    if isinstance(node, ast.Name):
        # Python normalizes identifiers; SQL/JMD must keep the source name.
        name = ast.get_source_segment(source, node) or node.id
        return resolve_column(name, namespace, "aggregate")
    if (
        isinstance(node, ast.Constant)
        and isinstance(node.value, (int, float))
        and not isinstance(node.value, bool)
        and (isinstance(node.value, int) or math.isfinite(node.value))
    ):
        return repr(node.value)
    if isinstance(node, ast.BinOp) and type(node.op) in _BINARY:
        return (
            f"({_compile(node.left, namespace, source)}"
            f" {_BINARY[type(node.op)]}"
            f" {_compile(node.right, namespace, source)})"
        )
    if isinstance(node, ast.UnaryOp) and isinstance(
        node.op, (ast.UAdd, ast.USub)
    ):
        sign = "+" if isinstance(node.op, ast.UAdd) else "-"
        return f"({sign}{_compile(node.operand, namespace, source)})"
    if (
        isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
        and (ast.get_source_segment(source, node.func) or "").upper()
        in _FUNCTIONS and not node.keywords
    ):
        function = node.func.id.upper()
        arity = len(node.args)
        valid = (
            function == "COALESCE" and arity >= 2
            or function == "NULLIF" and arity == 2
            or function == "ROUND" and arity in (1, 2)
            or function in {"ABS", "LENGTH", "UPPER", "LOWER"} and arity == 1
        )
        if valid:
            args = ", ".join(
                _compile(arg, namespace, source) for arg in node.args
            )
            return f"{function}({args})"
    raise RequestError(
        "Unsupported aggregate expression.",
        code="invalid_expression",
        suggestion="Use known columns, finite numbers, + - * / and"
        " supported scalar functions.",
    )
