# SPDX-License-Identifier: Apache-2.0
"""Render query rows and pagination metadata."""

from __future__ import annotations

from typing import Any

from jmd import serialize

from ._context import TranslatorContext


def _row_to_jmd(row: dict[str, Any], label: str) -> str:
    """Serialize a single result row as a JMD data document."""
    return serialize(row, label=label)


def _rows_to_jmd(rows: list[dict[str, Any]], label: str) -> str:
    """Serialize a list of result rows as a JMD array document."""
    return serialize(rows, label=label)


def _paginated_jmd(
    ctx: TranslatorContext,
    rows: list[dict[str, Any]],
    label: str,
    total: int,
    page: int,
    page_size: int,
) -> str:
    """Wrap a page of rows in a JMD document with pagination frontmatter.

    Pagination metadata is emitted *before* the root heading so that
    it is structurally distinct from body fields and immediately
    available to the next agent in the pipeline as document-level
    metadata (see JMD spec §3.5, §16).
    """
    pages = (total + page_size - 1) // page_size
    fm = (
        f"total: {total}\n"
        f"page: {page}\n"
        f"pages: {pages}\n"
        f"page-size: {page_size}\n"
    )
    body = serialize({"data": rows}, label=label)
    return fm + "\n" + body
