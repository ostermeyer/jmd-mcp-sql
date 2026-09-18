# SPDX-License-Identifier: Apache-2.0
"""Translator regression tests grouped by responsibility."""

from __future__ import annotations

import pytest

from jmd_mcp_sql.translator import SQLTranslator


class TestReadSchema:
    """Tests for schema-mode read (#! Label)."""

    def test_returns_schema_document(self, nw: SQLTranslator) -> None:
        """#! read returns a schema document."""
        result = nw.read("#! Shippers")
        assert result.startswith("#! Shippers")

    def test_primary_key_has_readonly(self, nw: SQLTranslator) -> None:
        """Primary key columns are marked readonly."""
        result = nw.read("#! Shippers")
        assert "ShipperID: integer readonly" in result

    def test_nullable_column_has_optional(self, nw: SQLTranslator) -> None:
        """Nullable columns are marked optional."""
        result = nw.read("#! Shippers")
        assert "Phone: string optional" in result

    def test_not_null_column_has_no_optional(self, nw: SQLTranslator) -> None:
        """NOT NULL columns do not have the optional modifier."""
        result = nw.read("#! Shippers")
        # CompanyName is NOT NULL
        assert "CompanyName: string\n" in result or result.endswith(
            "CompanyName: string"
        )

    def test_column_types_mapped_correctly(self, nw: SQLTranslator) -> None:
        """SQLite types are mapped to JMD types."""
        result = nw.read("#! Orders")
        assert "OrderID: integer" in result
        assert "Freight: float" in result
        assert "ShipCountry: string" in result


# -----------------------------------------------------------
# 13. TestRootSchema — read("#! Database")
# -----------------------------------------------------------


class TestRootSchema:
    """Tests for the root-schema read (#! Database)."""

    def test_root_schema_starts_with_heading(self, nw: SQLTranslator) -> None:
        """Root-schema starts with #! Database."""
        result = nw.read("#! Database")
        assert result.startswith("#! Database")

    def test_root_schema_lists_tables(self, nw: SQLTranslator) -> None:
        """Root-schema contains the tables array."""
        result = nw.read("#! Database")
        assert "## tables[]" in result
        assert "- Orders" in result
        assert "- Customers" in result

    def test_root_schema_is_pure_entity(self, nw: SQLTranslator) -> None:
        """Root-schema describes the Database entity only.

        Server capabilities (frontmatter keys, filter operators,
        tolerance policies, debug values) belong in the tool
        descriptions, not in the entity schema.  This test guards
        against the old pattern of mixing entity info with
        server-meta info in #! Database.
        """
        result = nw.read("#! Database")
        # Entity content present.
        assert result.startswith("#! Database")
        assert "## tables[]" in result
        # Server-meta content absent.
        assert "## read" not in result
        assert "## write" not in result
        assert "## delete" not in result
        assert "## open" not in result
        assert "## frontmatter-policy" not in result
        assert "## debug" not in result
        assert "### filter-operators" not in result

    def test_real_table_named_database_takes_precedence(
        self, empty: SQLTranslator
    ) -> None:
        """A real table named Database gets its schema, not root."""
        empty.write("#! Database\nid: integer readonly\nname: string")
        result = empty.read("#! Database")
        assert "id: integer readonly" in result
        assert "## tables[]" not in result


# -----------------------------------------------------------
# 14. TestFrontmatterTolerance — §3.5 / §23.7
# -----------------------------------------------------------


# -----------------------------------------------------------
# 15. TestBulkDelete — #- Table[]
# -----------------------------------------------------------


# -----------------------------------------------------------
# 16. TestBulkInsert — # Table[]
# -----------------------------------------------------------


class TestFrontmatterTolerance:
    """Tests for frontmatter tolerance policies."""

    def test_read_data_unknown_key_echoed(self, nw: SQLTranslator) -> None:
        """Unknown key on data-mode read is echoed."""
        result = nw.read("foobar: 42\n\n# Shippers\nShipperID: 1")
        assert result.startswith("ignored-keys: foobar")

    def test_query_unknown_key_echoed(self, nw: SQLTranslator) -> None:
        """Unknown key on query-mode read is echoed."""
        result = nw.read("foobar: 42\npage-size: 5\n\n#? Orders")
        assert "ignored-keys: foobar" in result

    def test_known_keys_not_echoed(self, nw: SQLTranslator) -> None:
        """Known keys do not produce ignored-keys header."""
        result = nw.read("page-size: 5\n\n#? Orders")
        assert "ignored-keys" not in result

    def test_write_unknown_key_echoed(self, nw_rw: SQLTranslator) -> None:
        """Unknown key on write is echoed."""
        result = nw_rw.write(
            "batch: 10\n\n# Orders\nOrderID: 99999\nShipCountry: Test"
        )
        assert result.startswith("ignored-keys: batch")

    def test_delete_unknown_key_rejected(self, nw_rw: SQLTranslator) -> None:
        """Unknown key on delete raises ValueError (strict)."""
        with pytest.raises(ValueError, match="dry-run"):
            nw_rw.delete("dry-run: true\n\n#- Orders\nOrderID: 99999")

    def test_delete_known_key_accepted(self, nw_rw: SQLTranslator) -> None:
        """Known key 'confirm' on delete does not raise."""
        # confirm without drop-table value — not a drop op,
        # so it just passes through to the normal delete path.
        result = nw_rw.delete("confirm: something\n\n#- Orders\nOrderID: 99999")
        # Should reach the normal "not found" path, not error.
        assert "# Error" in result or "# Orders" in result


# -----------------------------------------------------------
# 19. TestDebugMode
# -----------------------------------------------------------


class TestDebugMode:
    """Tests for the debug: frontmatter feature."""

    def test_debug_sql_on_read(self, nw: SQLTranslator) -> None:
        """debug: sql returns the generated SQL."""
        result = nw.read("debug: sql\n\n#? Shippers")
        assert "debug-sql:" in result
        assert "SELECT" in result

    def test_debug_timing_on_read(self, nw: SQLTranslator) -> None:
        """debug: timing returns execution time."""
        result = nw.read("debug: timing\n\n#? Shippers")
        assert "debug-timing:" in result
        assert "ms" in result

    def test_debug_table_on_read(self, nw: SQLTranslator) -> None:
        """debug: table returns the resolved table name."""
        result = nw.read("debug: table\n\n#? Shippers")
        assert "debug-table: Shippers" in result

    def test_debug_plan_on_read(self, nw: SQLTranslator) -> None:
        """debug: plan returns EXPLAIN QUERY PLAN output."""
        result = nw.read("debug: plan\n\n#? Shippers")
        assert "debug-plan:" in result
        assert "SCAN" in result or "SEARCH" in result

    def test_debug_composable(self, nw: SQLTranslator) -> None:
        """Multiple debug values work together."""
        result = nw.read("debug: sql, timing, table\n\n#? Shippers")
        assert "debug-sql:" in result
        assert "debug-timing:" in result
        assert "debug-table:" in result

    def test_debug_unknown_value_noted(self, nw: SQLTranslator) -> None:
        """Unknown debug values are noted in response."""
        result = nw.read("debug: sql, foobar\n\n#? Shippers")
        assert "debug-sql:" in result
        assert "debug-unknown: foobar" in result

    def test_debug_sql_on_write(self, nw_rw: SQLTranslator) -> None:
        """debug: sql on write shows the INSERT SQL."""
        result = nw_rw.write(
            "debug: sql\n\n# Orders\nOrderID: 99999\nShipCountry: Debug"
        )
        assert "debug-sql:" in result
        assert "INSERT" in result

    def test_debug_sql_on_delete(self, nw_rw: SQLTranslator) -> None:
        """debug: sql on delete shows SQL but executes."""
        nw_rw.write("# Orders\nOrderID: 99998\nShipCountry: Del")
        result = nw_rw.delete("debug: sql\n\n#- Orders\nOrderID: 99998")
        assert "debug-sql:" in result
        assert "DELETE" in result
        # Verify it actually deleted.
        check = nw_rw.read("# Orders\nOrderID: 99998")
        assert "not_found" in check

    def test_debug_on_data_read(self, nw: SQLTranslator) -> None:
        """Debug works on data-mode read (# Label)."""
        result = nw.read("debug: sql, table\n\n# Shippers\nShipperID: 1")
        assert "debug-sql:" in result
        assert "debug-table:" in result

    def test_debug_filters(self, nw: SQLTranslator) -> None:
        """debug: filters shows field-to-SQL mapping."""
        result = nw.read("debug: filters\n\n#? Orders\nShipCountry: Germany")
        assert "debug-filter-ShipCountry:" in result

    def test_debug_filters_substring(self, nw: SQLTranslator) -> None:
        """debug: filters shows LIKE for ~ operator."""
        result = nw.read("debug: filters\n\n#? Customers\nCompanyName: ~market")
        assert "debug-filter-CompanyName:" in result
        assert "LIKE" in result

    def test_debug_resolved_sort(self, nw: SQLTranslator) -> None:
        """debug: resolved shows ORDER BY for sort."""
        result = nw.read("debug: resolved\nsort: Freight desc\n\n#? Orders")
        assert "debug-resolved-sort:" in result
        assert "ORDER BY" in result

    def test_debug_resolved_pagination(self, nw: SQLTranslator) -> None:
        """debug: resolved shows LIMIT/OFFSET for pagination."""
        result = nw.read("debug: resolved\npage-size: 10\npage: 2\n\n#? Orders")
        assert "debug-resolved-page-size: LIMIT 10" in result
        assert "debug-resolved-page: OFFSET 10" in result

    def test_debug_coercions(self, nw: SQLTranslator) -> None:
        """debug: coercions shows type info for filters."""
        result = nw.read("debug: coercions\n\n#? Orders\nShipCountry: ~Germ")
        assert "debug-coercion-ShipCountry:" in result

    # NOTE: debug info used to be documented in #! Database, but
    # that mixed entity schema with server-meta info.  Debug is
    # now documented in each tool's docstring — see the 'read',
    # 'write', 'delete' descriptions in server.py.
