# SPDX-License-Identifier: Apache-2.0
"""Regression coverage for structured failures at the four MCP boundaries."""

from __future__ import annotations

import ast
import sqlite3
from collections.abc import Callable
from pathlib import Path

import pytest
from jmd import JMDParser, serialize
from jmd._parser_common import JMDParseError

from jmd_mcp_sql import server
from jmd_mcp_sql._debug import StrictRefusalError
from jmd_mcp_sql._errors import RequestError, boundary, sqlite_payload
from jmd_mcp_sql._parsing import parse_input
from jmd_mcp_sql.translator import SQLTranslator


def _payload(document: str) -> dict[str, object]:
    """Parse a complete error document instead of asserting text fragments."""
    envelope = JMDParser().parse(document)
    assert envelope.label == "Error"
    assert isinstance(envelope.value, dict)
    return dict(envelope.value)


@pytest.mark.parametrize(
    "tool",
    [server.open_database, server.read, server.write, server.delete],
)
def test_unknown_failures_are_logged_and_contained(
    tool: Callable[[str], str],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Every tool logs unexpected diagnostics but returns a stable refusal."""

    def fail(*args: object) -> None:
        raise RuntimeError("private exception diagnostic")

    monkeypatch.setattr(server, "_t", fail)
    monkeypatch.setattr(server, "_resolve_db_path", fail)
    payload = _payload(tool("# Database\npath: database.db"))
    assert payload == {
        "status": 500,
        "code": "internal_error",
        "message": "The operation failed internally.",
    }
    assert any(record.exc_info is not None for record in caplog.records)
    assert "private exception diagnostic" in caplog.text


def test_request_fields_survive_without_exception_stringification() -> None:
    """The exception's public fields remain usable with a forbidden __str__."""

    class UnprintableRequestError(RequestError):
        """Detect accidental exception stringification."""

        def __str__(self) -> str:
            """Refuse conversion to an unstructured message."""
            raise AssertionError("Exception text must not be consulted")

    @boundary
    def fail() -> str:
        raise UnprintableRequestError(
            "Choose a known column.",
            code="unknown_column",
            field="absent",
            accepted=["id", "name"],
        )

    payload = _payload(fail())
    assert payload["code"] == "unknown_column"
    assert payload["field"] == "absent"
    assert payload["accepted"] == ["id", "name"]


def test_strict_refusal_retains_key_sets() -> None:
    """Unknown and accepted frontmatter keys remain structured arrays."""

    @boundary
    def fail() -> str:
        raise StrictRefusalError(["typo"], ["confirm", "debug"])

    payload = _payload(fail())
    assert payload["unknown"] == ["typo"]
    assert payload["accepted"] == ["confirm", "debug"]


def test_parser_diagnostics_remain_structured() -> None:
    """Location and category survive without copying the library message."""

    @boundary
    def fail() -> str:
        raise JMDParseError(
            kind="duplicate_key",
            line=3,
            key="id",
            message="private parser diagnostic",
        )

    payload = _payload(fail())
    assert payload["code"] == "invalid_document"
    assert payload["kind"] == "duplicate_key"
    assert payload["line"] == 3
    assert payload["field"] == "id"
    assert "private parser diagnostic" not in payload.values()


def test_legacy_parser_failure_is_not_exposed() -> None:
    """Legacy ValueError is translated only around a parser invocation."""

    def parser(source: str) -> str:
        raise ValueError("private parser diagnostic")

    @boundary
    def parse() -> str:
        return parse_input(parser, "source")

    payload = _payload(parse())
    assert payload["status"] == 400
    assert payload["code"] == "invalid_document"
    assert "private parser diagnostic" not in payload.values()


@pytest.mark.parametrize(
    ("number", "status"),
    [
        (19, 409),
        (2067, 409),
        (5, 503),
        (6, 503),
        (8, 403),
        (13, 507),
        (10, 500),
        (11, 500),
        (26, 500),
        (14, 400),
    ],
)
def test_sqlite_result_codes_classify_failures(
    number: int, status: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Primary and extended SQLite codes are data, independent of text."""
    exc = sqlite3.OperationalError("private vendor diagnostic")
    monkeypatch.setattr(exc, "sqlite_errorcode", number, raising=False)
    monkeypatch.setattr(exc, "sqlite_errorname", "SQLITE_TEST", raising=False)
    payload = sqlite_payload(exc)
    assert payload["status"] == status
    assert payload["sqlite-code"] == number
    assert payload["sqlite-name"] == "SQLITE_TEST"
    assert "private vendor diagnostic" not in payload.values()


def test_integrity_error_without_result_code() -> None:
    """Python 3.10 still classifies a constraint via its exception class."""
    payload = sqlite_payload(sqlite3.IntegrityError("private diagnostic"))
    assert payload["status"] == 409
    assert "sqlite-code" not in payload


@pytest.mark.parametrize("local_catch", [False, True])
def test_programming_error_is_internal(
    local_catch: bool, caplog: pytest.LogCaptureFixture,
) -> None:
    """A database API programming defect is not blamed on the request."""

    @boundary
    def fail() -> str:
        if local_catch:
            try:
                raise sqlite3.ProgrammingError("private diagnostic")
            except sqlite3.Error as exc:
                return serialize(sqlite_payload(exc), label="Error")
        raise sqlite3.ProgrammingError("private diagnostic")

    payload = _payload(fail())
    assert payload["code"] == "internal_error"
    assert payload["status"] == 500
    assert any(record.exc_info is not None for record in caplog.records)


def test_path_refusal_has_context(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A configured database root produces an actionable structured refusal."""
    root = tmp_path / "allowed"
    monkeypatch.setattr(server, "_config", {"root": str(root)})
    payload = _payload(
        server.open_database(f"# Database\npath: {tmp_path / 'outside.db'}")
    )
    assert payload["status"] == 403
    assert payload["code"] == "path_denied"
    assert payload["root"] == str(root)
    assert payload["path"] == str(tmp_path / "outside.db")


def test_ddl_error_does_not_copy_sqlite_text(empty: SQLTranslator) -> None:
    """Locally handled DDL errors use the same structured SQLite adapter."""
    payload = _payload(
        empty.write(
            "#! Broken\n"
            "## columns\n"
            "id: integer\n"
            "## constraints\n"
            "### check[]\n"
            "- unknown_column > 0"
        )
    )
    assert payload["code"] == "ddl_failed"
    assert payload["message"] == (
        "SQLite could not complete the requested operation."
    )
    if hasattr(sqlite3, "SQLITE_ERROR"):
        assert payload["sqlite-code"] == sqlite3.SQLITE_ERROR


def test_exception_text_is_not_used_in_source() -> None:
    """Guard all handlers against str/repr, interpolation, and args leakage."""
    source_root = Path(server.__file__).parent
    for path in source_root.glob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for handler in ast.walk(tree):
            if not isinstance(handler, ast.ExceptHandler) or not handler.name:
                continue
            for node in ast.walk(handler):
                if isinstance(node, ast.Call) and isinstance(
                    node.func, ast.Name
                ):
                    if node.func.id in {"str", "repr"}:
                        assert not any(
                            isinstance(arg, ast.Name) and arg.id == handler.name
                            for arg in node.args
                        ), (path.name, node.lineno)
                if isinstance(node, ast.FormattedValue):
                    assert not (
                        isinstance(node.value, ast.Name)
                        and node.value.id == handler.name
                    ), path.name
                if isinstance(node, ast.Attribute) and node.attr == "args":
                    assert not (
                        isinstance(node.value, ast.Name)
                        and node.value.id == handler.name
                    ), path.name
