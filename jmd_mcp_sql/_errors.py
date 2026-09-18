# SPDX-License-Identifier: Apache-2.0
"""Structured failures and the MCP error boundary.

Expected failures carry fields; only this boundary renders exceptions.
Unexpected failures retain their traceback in the server log.
"""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Callable, Mapping
from functools import wraps
from typing import ParamSpec

from jmd import serialize
from jmd._parser_common import JMDParseError

_LOG = logging.getLogger(__name__)
_P = ParamSpec("_P")


class RequestError(ValueError):
    """Carry a request refusal without depending on exception text."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "invalid_request",
        status: int = 400,
        **details: object,
    ) -> None:
        """Store the public classification, explanation, and context."""
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.details = details

    def payload(self) -> dict[str, object]:
        """Return structured fields for the response serializer."""
        return {
            **self.details,
            "status": self.status,
            "code": self.code,
            "message": self.message,
        }

    @classmethod
    def from_payload(cls, payload: Mapping[str, object]) -> RequestError:
        """Preserve an existing structured refusal during transaction unwind."""
        message = payload.get("message")
        code = payload.get("code")
        status = payload.get("status")
        return cls(
            message if isinstance(message, str) else "Invalid request.",
            code=code if isinstance(code, str) else "invalid_request",
            status=status if isinstance(status, int) else 400,
            **{
                key: value
                for key, value in payload.items()
                if key not in {"message", "code", "status"}
            },
        )


def sqlite_payload(
    exc: sqlite3.Error,
    *,
    code: str = "database_error",
) -> dict[str, object]:
    """Translate SQLite result codes without copying vendor exception text.

    Python 3.10 may not expose sqlite_errorcode/sqlite_errorname; exception
    classes still distinguish integrity failures from operational failures.
    Extended result codes are retained and their low byte selects the family.
    Database API defects propagate to the unexpected-failure boundary, even
    when an operation catches SQLite errors locally.
    """
    if isinstance(exc, (sqlite3.ProgrammingError, sqlite3.InterfaceError)):
        raise exc
    number = getattr(exc, "sqlite_errorcode", None)
    name = getattr(exc, "sqlite_errorname", None)
    primary = number & 255 if isinstance(number, int) else None
    status = 400
    message = "SQLite could not complete the requested operation."
    suggestion = "Check the document against the database schema."
    if isinstance(exc, sqlite3.IntegrityError) or primary == 19:
        status = 409
        message = "The operation violates a database constraint."
        suggestion = "Check keys, required values, references, and constraints."
    elif primary in {5, 6}:
        status = 503
        message = "The database is busy or locked."
        suggestion = "Retry after the competing transaction completes."
    elif primary in {3, 8, 23}:
        status = 403
        message = "The database does not permit this operation."
        suggestion = "Check the database access mode and permissions."
    elif primary == 13:
        status = 507
        message = "The database has insufficient storage."
        suggestion = "Free storage before retrying the operation."
    elif primary in {10, 11, 26}:
        status = 500
        message = "The database could not be read or written reliably."
        suggestion = "Check storage availability and database integrity."
    elif primary == 14:
        message = "The database could not be opened."
        suggestion = "Check that the directory exists and is accessible."
    payload: dict[str, object] = {
        "status": status,
        "code": code,
        "message": message,
        "suggestion": suggestion,
    }
    if isinstance(number, int):
        payload["sqlite-code"] = number
    if isinstance(name, str):
        payload["sqlite-name"] = name
    return payload


def boundary(function: Callable[_P, str]) -> Callable[_P, str]:
    """Render expected failures; log and contain unexpected exceptions."""

    @wraps(function)
    def guarded(*args: _P.args, **kwargs: _P.kwargs) -> str:
        try:
            return function(*args, **kwargs)
        except RequestError as exc:
            payload = exc.payload()
        except JMDParseError as exc:
            payload = {
                "status": 400,
                "code": "invalid_document",
                "message": "The JMD document violates the grammar.",
                "kind": exc.kind,
                "line": exc.line,
            }
            if exc.key:
                payload["field"] = exc.key
        except (sqlite3.ProgrammingError, sqlite3.InterfaceError):
            _LOG.exception(
                "Unexpected database API failure in %s", function.__name__
            )
            payload = {
                "status": 500,
                "code": "internal_error",
                "message": "The operation failed internally.",
            }
        except sqlite3.Error as exc:
            payload = sqlite_payload(exc)
        except OSError as exc:
            payload = {
                "status": 400,
                "code": "database_unavailable",
                "message": "The database path could not be accessed.",
            }
            if exc.errno is not None:
                payload["errno"] = exc.errno
        except Exception:
            _LOG.exception("Unexpected failure in %s", function.__name__)
            payload = {
                "status": 500,
                "code": "internal_error",
                "message": "The operation failed internally.",
            }
        return serialize(payload, label="Error")

    return guarded
