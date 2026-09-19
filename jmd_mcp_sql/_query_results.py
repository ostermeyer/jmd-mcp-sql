# SPDX-License-Identifier: Apache-2.0
"""Render query rows and pagination metadata."""

from __future__ import annotations

from typing import Any

from jmd import serialize


def _row_to_jmd(row: dict[str, Any], label: str) -> str:
    """Serialize a single result row as a JMD data document."""
    return serialize(row, label=label)


def _rows_to_jmd(rows: list[dict[str, Any]], label: str) -> str:
    """Serialize a list of result rows as a JMD array document."""
    return serialize(rows, label=label)


def _paginated_jmd(
    rows: list[dict[str, Any]],
    label: str,
    total: int,
    page: int,
    page_size: int,
) -> str:
    """Serialize a page with result metadata in canonical frontmatter."""
    return serialize(
        {"data": rows},
        label=label,
        frontmatter={
            "total": total,
            "page": page,
            "pages": (total + page_size - 1) // page_size,
            "page-size": page_size,
        },
    )
