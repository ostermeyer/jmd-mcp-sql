# SPDX-License-Identifier: Apache-2.0
"""Translator regression tests grouped by responsibility."""

from __future__ import annotations

import pytest

from jmd_mcp_sql.translator import SQLTranslator


class TestWriteData:
    """Tests for data-mode write (# Label)."""

    def test_insert_new_row(self, nw_rw: SQLTranslator) -> None:
        """Inserting a new row returns the written record."""
        result = nw_rw.write(
            "# Orders\nOrderID: 99999\nShipCountry: Testland\nFreight: 1.5"
        )
        assert "# Orders" in result
        assert "OrderID: 99999" in result
        assert "ShipCountry: Testland" in result

    def test_inserted_row_is_readable(self, nw_rw: SQLTranslator) -> None:
        """After insert the row can be read back."""
        nw_rw.write(
            "# Orders\nOrderID: 99999\nShipCountry: Testland\nFreight: 1.5"
        )
        result = nw_rw.read("# Orders\nOrderID: 99999")
        assert "ShipCountry: Testland" in result

    def test_replace_existing_row(self, nw_rw: SQLTranslator) -> None:
        """Writing an existing PK replaces the row."""
        nw_rw.write("# Orders\nOrderID: 10248\nShipCountry: Replaced")
        result = nw_rw.read("# Orders\nOrderID: 10248")
        assert "ShipCountry: Replaced" in result

    def test_write_to_view_returns_error(self, nw_rw: SQLTranslator) -> None:
        """Writing to a view returns a read_only Error document."""
        result = nw_rw.write("# Current Product List\nProductID: 1")
        assert "# Error" in result
        assert "read_only" in result


# ---------------------------------------------------------------------------
# 10 + 12. TestSchemaLifecycle — CREATE → ALTER → INSERT → READ → DROP
# ---------------------------------------------------------------------------


class TestSchemaLifecycle:
    """Tests for schema write (#! create/alter) and delete (#! drop)."""

    def test_create_table(self, empty: SQLTranslator) -> None:
        """#! write creates a new table."""
        result = empty.write(
            "#! Widgets\n## columns\nid: integer readonly\n"
            "name: string\nprice: float optional"
        )
        assert "created" in result or "Widgets" in result

    def test_created_table_schema_readable(self, empty: SQLTranslator) -> None:
        """After creation #! read returns the column schema."""
        empty.write(
            "#! Widgets\n## columns\nid: integer readonly\n"
            "name: string\nprice: float optional"
        )
        schema = empty.read("#! Widgets")
        assert "id: integer readonly" in schema
        assert "name: string" in schema
        assert "price: float optional" in schema

    def test_alter_adds_column(self, empty: SQLTranslator) -> None:
        """Writing #! on existing table adds new columns."""
        empty.write(
            "#! Widgets\n"
            "## columns\n"
            "id: integer readonly\n"
            "name: string"
        )
        empty.write(
            "#! Widgets\n## columns\nid: integer readonly\n"
            "name: string\ncolor: string optional"
        )
        schema = empty.read("#! Widgets")
        assert "color: string optional" in schema

    def test_alter_does_not_remove_existing_column(
        self, empty: SQLTranslator
    ) -> None:
        """Altering a table never drops existing columns."""
        empty.write(
            "#! Widgets\n"
            "## columns\n"
            "id: integer readonly\n"
            "name: string"
        )
        empty.write(
            "#! Widgets\n"
            "## columns\n"
            "id: integer readonly\n"
            "color: string optional"
        )
        schema = empty.read("#! Widgets")
        assert "name: string" in schema

    def test_insert_into_created_table(self, empty: SQLTranslator) -> None:
        """Rows can be inserted into a table created via #!."""
        empty.write(
            "#! Widgets\n"
            "## columns\n"
            "id: integer readonly\n"
            "name: string"
        )
        result = empty.write("# Widgets\nid: 1\nname: Sprocket")
        assert "Widgets" in result
        assert "Sprocket" in result

    def test_drop_table(self, empty: SQLTranslator) -> None:
        """#! delete drops the table when confirmed."""
        empty.write(
            "#! Widgets\n"
            "## columns\n"
            "id: integer readonly\n"
            "name: string"
        )
        result = empty.delete("confirm: drop-table\n\n#! Widgets")
        assert "dropped" in result or "Widgets" in result

    def test_dropped_table_is_gone(self, empty: SQLTranslator) -> None:
        """After DROP, reading the table schema raises ValueError."""
        empty.write(
            "#! Widgets\n"
            "## columns\n"
            "id: integer readonly\n"
            "name: string"
        )
        empty.delete("confirm: drop-table\n\n#! Widgets")
        with pytest.raises(ValueError, match="Widgets"):
            empty.read("#! Widgets")

    def test_drop_without_confirm_returns_error(
        self, empty: SQLTranslator
    ) -> None:
        """#! delete without confirm: drop-table is rejected."""
        empty.write(
            "#! Widgets\n"
            "## columns\n"
            "id: integer readonly\n"
            "name: string"
        )
        result = empty.delete("#! Widgets")
        assert "# Error" in result
        assert "confirmation_required" in result

    def test_drop_nonexistent_table_returns_error(
        self, empty: SQLTranslator
    ) -> None:
        """Dropping a table that does not exist returns a 404 Error."""
        result = empty.delete("confirm: drop-table\n\n#! NoSuchTable")
        assert "# Error" in result
        assert "404" in result


# ---------------------------------------------------------------------------
# 11. TestDeleteData — #- Label
# ---------------------------------------------------------------------------


class TestDeleteData:
    """Tests for delete-mode documents (#- Label)."""

    def test_delete_matching_row(self, nw_rw: SQLTranslator) -> None:
        """Delete by PK returns the deleted record as a data document."""
        nw_rw.write("# Orders\nOrderID: 88888\nShipCountry: Deleteme")
        result = nw_rw.delete("#- Orders\nOrderID: 88888")
        assert "# Orders" in result
        assert "88888" in result
        assert "Deleteme" in result

    def test_delete_removes_row(self, nw_rw: SQLTranslator) -> None:
        """After deletion the row is no longer readable."""
        nw_rw.write("# Orders\nOrderID: 88888\nShipCountry: Deleteme")
        nw_rw.delete("#- Orders\nOrderID: 88888")
        result = nw_rw.read("# Orders\nOrderID: 88888")
        assert "not_found" in result

    def test_delete_no_match_returns_404(self, nw_rw: SQLTranslator) -> None:
        """Deleting a non-existent row returns a 404 Error."""
        result = nw_rw.delete("#- Orders\nOrderID: 99999")
        assert "# Error" in result
        assert "404" in result

    def test_delete_without_filter_returns_error(
        self, nw_rw: SQLTranslator
    ) -> None:
        """Delete without any filter fields returns a bad_request Error."""
        result = nw_rw.delete("#- Orders")
        assert "# Error" in result
        assert "bad_request" in result

    def test_delete_from_view_returns_error(self, nw_rw: SQLTranslator) -> None:
        """Deleting from a view returns a read_only Error."""
        result = nw_rw.delete("#- Current Product List\nProductID: 1")
        assert "# Error" in result
        assert "read_only" in result


# ---------------------------------------------------------------------------
# 13. TestReadSchema — #! Label (PRAGMA describe)
# ---------------------------------------------------------------------------


class TestBulkInsert:
    """Tests for bulk-insert documents (# Table[])."""

    def test_bulk_insert_multiple_records(self, nw_rw: SQLTranslator) -> None:
        """Bulk-insert creates multiple records."""
        result = nw_rw.write(
            "# Orders[]\n"
            "- OrderID: 88881\n"
            "  ShipCountry: BulkA\n"
            "- OrderID: 88882\n"
            "  ShipCountry: BulkB\n"
            "- OrderID: 88883\n"
            "  ShipCountry: BulkC"
        )
        assert "88881" in result
        assert "88882" in result
        assert "88883" in result

    def test_bulk_insert_returns_array(self, nw_rw: SQLTranslator) -> None:
        """Bulk-insert returns a JMD array document."""
        result = nw_rw.write(
            "# Orders[]\n"
            "- OrderID: 88884\n"
            "  ShipCountry: BulkD\n"
            "- OrderID: 88885\n"
            "  ShipCountry: BulkE"
        )
        assert "# Orders[]" in result

    def test_bulk_insert_empty_list_rejected(
        self, nw_rw: SQLTranslator
    ) -> None:
        """Bulk-insert with empty list returns error."""
        result = nw_rw.write("# Orders[]")
        assert "# Error" in result

    def test_bulk_insert_unknown_column_rejected(
        self, nw_rw: SQLTranslator
    ) -> None:
        """Bulk-insert with unknown column returns error."""
        result = nw_rw.write("# Orders[]\n- OrderID: 88886\n  Bogus: oops")
        assert "# Error" in result
        assert "Bogus" in result


# -----------------------------------------------------------
# 17. TestSchemaAlterSkipped — skipped[] block
# -----------------------------------------------------------


class TestSchemaAlterSkipped:
    """Tests for skipped[] in schema-alter responses."""

    def test_alter_no_change_shows_skipped(self, empty: SQLTranslator) -> None:
        """Re-submitting same schema shows skipped columns."""
        empty.write("#! Items\n## columns\nid: integer readonly\nname: string")
        result = empty.write(
            "#! Items\n"
            "## columns\n"
            "id: integer readonly\n"
            "name: string"
        )
        assert "altered: false" in result
        assert "skipped" in result
        assert "id" in result
        assert "name" in result

    def test_alter_with_new_col_no_skipped(self, empty: SQLTranslator) -> None:
        """Adding a new column does not show it in skipped."""
        empty.write("#! Items\n## columns\nid: integer readonly\nname: string")
        result = empty.write("#! Items\n## columns\ncolor: string")
        assert "altered: true" in result
        assert "color" in result


class TestBulkDelete:
    """Tests for bulk-delete documents (#- Table[])."""

    def test_bulk_delete_scalar_ids(self, nw_rw: SQLTranslator) -> None:
        """Bulk-delete with scalar PK values."""
        # Insert test rows.
        nw_rw.write("# Orders\nOrderID: 88881\nShipCountry: BulkA")
        nw_rw.write("# Orders\nOrderID: 88882\nShipCountry: BulkB")
        result = nw_rw.delete("#- Orders[]\n- 88881\n- 88882")
        assert "88881" in result
        assert "88882" in result

    def test_bulk_delete_returns_array(self, nw_rw: SQLTranslator) -> None:
        """Bulk-delete returns a JMD array document."""
        nw_rw.write("# Orders\nOrderID: 88883\nShipCountry: BulkC")
        nw_rw.write("# Orders\nOrderID: 88884\nShipCountry: BulkD")
        result = nw_rw.delete("#- Orders[]\n- 88883\n- 88884")
        assert "# Orders[]" in result

    def test_bulk_delete_empty_list_rejected(
        self, nw_rw: SQLTranslator
    ) -> None:
        """Bulk-delete with empty list returns error."""
        result = nw_rw.delete("#- Orders[]")
        assert "# Error" in result

    def test_bulk_delete_empty_label_rejected(
        self, nw_rw: SQLTranslator
    ) -> None:
        """Bulk-delete without table label returns error."""
        result = nw_rw.delete("#- []\n- 1\n- 2")
        assert "# Error" in result
        assert "label" in result.lower()
