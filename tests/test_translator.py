# SPDX-License-Identifier: Apache-2.0
"""Translator regression tests grouped by responsibility."""

from __future__ import annotations

import pytest

from jmd_mcp_sql.translator import SQLTranslator


class TestReadData:
    """Tests for data-mode read (# Label)."""

    def test_single_match_returns_record(self, nw: SQLTranslator) -> None:
        """Exactly one match returns a single-record document."""
        result = nw.read("# Orders\nOrderID: 10248")
        assert result.startswith("# Orders")
        assert "OrderID: 10248" in result
        assert "ShipCountry: France" in result

    def test_multiple_matches_returns_array(self, nw: SQLTranslator) -> None:
        """Multiple matches return an array document."""
        result = nw.read("# Orders\nShipCountry: France")
        assert result.startswith("# Orders[]")

    def test_no_match_returns_404(self, nw: SQLTranslator) -> None:
        """No matching rows returns a 404 Error document."""
        result = nw.read("# Orders\nOrderID: 99999")
        assert "# Error" in result
        assert "404" in result
        assert "not_found" in result

    def test_unknown_column_returns_400(self, nw: SQLTranslator) -> None:
        """An unknown column name returns a 400 bad_request Error."""
        result = nw.read("# Orders\nNoSuchCol: x")
        assert "# Error" in result
        assert "400" in result
        assert "bad_request" in result
        assert "NoSuchCol" in result


# ---------------------------------------------------------------------------
# 2. TestReadQuery — #? Label (Query-by-Example)
# ---------------------------------------------------------------------------


class TestReadQuery:
    """Tests for query-mode read (#? Label)."""

    def test_no_filter_returns_all_rows(self, nw: SQLTranslator) -> None:
        """A bare #? document returns all rows."""
        result = nw.read("count: true\n\n#? Orders")
        assert result.startswith("count: 830")

    def test_equality_filter(self, nw: SQLTranslator) -> None:
        """Equality filter restricts results to matching rows."""
        result = nw.read("count: true\n\n#? Orders\nShipCountry: France")
        assert result.startswith("count: 77")

    def test_comparison_filter_gt(self, nw: SQLTranslator) -> None:
        """Greater-than filter returns only rows above threshold."""
        result = nw.read("count: true\n\n#? Orders\nFreight: > 50")
        # Verify we get fewer rows than total 830
        count = int(result.split("count:")[1].split()[0])
        assert 0 < count < 830

    def test_alternation_filter(self, nw: SQLTranslator) -> None:
        """Pipe-separated values act as OR (IN clause)."""
        result_combined = nw.read(
            "count: true\n\n#? Orders\nShipCountry: Germany|France"
        )
        result_de = nw.read("count: true\n\n#? Orders\nShipCountry: Germany")
        result_fr = nw.read("count: true\n\n#? Orders\nShipCountry: France")
        count_combined = int(result_combined.split("count:")[1].split()[0])
        count_de = int(result_de.split("count:")[1].split()[0])
        count_fr = int(result_fr.split("count:")[1].split()[0])
        assert count_combined == count_de + count_fr

    def test_substring_filter(self, nw: SQLTranslator) -> None:
        """Tilde prefix matches case-insensitive substring."""
        result = nw.read("count: true\n\n#? Customers\nCompanyName: ~market")
        count = int(result.split("count:")[1].split()[0])
        assert count > 0

    def test_regex_filter(self, nw: SQLTranslator) -> None:
        """Regex filter matches on pattern."""
        result = nw.read("count: true\n\n#? Products\nProductName: ~re: ^Chai")
        count = int(result.split("count:")[1].split()[0])
        assert count > 0

    def test_negation_filter(self, nw: SQLTranslator) -> None:
        """Exclamation prefix excludes matching rows."""
        result_all = nw.read("count: true\n\n#? Orders")
        result_neg = nw.read("count: true\n\n#? Orders\nShipCountry: !Germany")
        result_de = nw.read("count: true\n\n#? Orders\nShipCountry: Germany")
        total = int(result_all.split("count:")[1].split()[0])
        neg = int(result_neg.split("count:")[1].split()[0])
        de = int(result_de.split("count:")[1].split()[0])
        assert neg == total - de

    def test_combined_filters(self, nw: SQLTranslator) -> None:
        """Multiple filter lines are ANDed together."""
        result = nw.read(
            "count: true\n\n#? Orders\nShipCountry: France\nFreight: > 50"
        )
        count = int(result.split("count:")[1].split()[0])
        result_fr_only = nw.read(
            "count: true\n\n#? Orders\nShipCountry: France"
        )
        count_fr = int(result_fr_only.split("count:")[1].split()[0])
        assert count < count_fr


# ---------------------------------------------------------------------------
# 3. TestPagination — page-size / page frontmatter
# ---------------------------------------------------------------------------


class TestPagination:
    """Tests for §23.1 pagination frontmatter conventions."""

    def test_page_size_produces_frontmatter(self, nw: SQLTranslator) -> None:
        """page-size triggers pagination response frontmatter."""
        result = nw.read("page-size: 5\npage: 1\n\n#? Orders")
        assert "total: 830" in result
        assert "page: 1" in result
        assert "pages: 166" in result
        assert "page-size: 5" in result

    def test_page_size_limits_rows(self, nw: SQLTranslator) -> None:
        """page-size limits the number of data rows returned."""
        result = nw.read("page-size: 3\npage: 1\n\n#? Orders")
        # Three items in the array
        assert result.count("\n- ") == 3

    def test_page_offset(self, nw: SQLTranslator) -> None:
        """page: 2 returns the second page of results."""
        r1 = nw.read("page-size: 5\npage: 1\n\n#? Orders")
        r2 = nw.read("page-size: 5\npage: 2\n\n#? Orders")
        # First OrderID on page 1 must not appear as first on page 2
        first_id_p1 = [ln for ln in r1.splitlines() if "OrderID:" in ln][0]
        first_id_p2 = [ln for ln in r2.splitlines() if "OrderID:" in ln][0]
        assert first_id_p1 != first_id_p2

    def test_no_page_size_no_pagination_frontmatter(
        self, nw: SQLTranslator
    ) -> None:
        """Without page-size there is no pagination frontmatter."""
        result = nw.read(
            "page-size: 5\npage: 1\n\n#? Orders\nShipCountry: France"
        )
        # Remove pagination prefix and verify it was there
        assert "total:" in result
        # Without page-size, no pagination metadata
        result_no_paging = nw.read("#? Shippers")
        assert "total:" not in result_no_paging
        assert "page-size:" not in result_no_paging

    def test_page_beyond_last_returns_empty(self, nw: SQLTranslator) -> None:
        """Requesting a page beyond the last returns empty data."""
        result = nw.read("page-size: 100\npage: 999\n\n#? Orders")
        assert "## data[]" in result
        # No list items
        assert "\n- " not in result


# ---------------------------------------------------------------------------
# 4. TestCountMode — count: true frontmatter
# ---------------------------------------------------------------------------


class TestCountMode:
    """Tests for §23.2 count-mode frontmatter convention."""

    def test_count_is_frontmatter(self, nw: SQLTranslator) -> None:
        """count: response value appears as frontmatter before # heading."""
        result = nw.read("count: true\n\n#? Orders")
        assert result.startswith("count: 830")

    def test_count_followed_by_heading(self, nw: SQLTranslator) -> None:
        """Root heading follows the count frontmatter."""
        result = nw.read("count: true\n\n#? Orders")
        assert "# Orders" in result
        count_pos = result.index("count:")
        heading_pos = result.index("# Orders")
        assert count_pos < heading_pos

    def test_count_with_filter(self, nw: SQLTranslator) -> None:
        """count: true respects QBE filters."""
        result = nw.read("count: true\n\n#? Orders\nShipCountry: France")
        assert result.startswith("count: 77")

    def test_count_data_mode(self, nw: SQLTranslator) -> None:
        """count: true works on data-mode documents too."""
        result = nw.read("count: true\n\n# Orders\nShipCountry: France")
        assert result.startswith("count: 77")


# ---------------------------------------------------------------------------
# 5. TestFieldProjection — select: frontmatter
# ---------------------------------------------------------------------------


class TestFieldProjection:
    """Tests for §23.3 field-projection frontmatter convention."""

    def test_select_restricts_columns(self, nw: SQLTranslator) -> None:
        """select: returns only the specified columns."""
        result = nw.read(
            "select: OrderID, ShipCountry\npage-size: 5\n\n#? Orders"
        )
        assert "OrderID:" in result
        assert "ShipCountry:" in result
        assert "Freight:" not in result
        assert "CustomerID:" not in result

    def test_select_unknown_column_raises(self, nw: SQLTranslator) -> None:
        """Selecting an unknown column raises ValueError."""
        with pytest.raises(ValueError, match="NoSuchCol"):
            nw.read("select: NoSuchCol\n\n#? Orders")

    def test_select_with_pagination(self, nw: SQLTranslator) -> None:
        """select: and page-size compose correctly."""
        result = nw.read("select: OrderID\npage-size: 3\n\n#? Orders")
        assert "total: 830" in result
        assert "page-size: 3" in result
        assert "OrderID:" in result
        assert "ShipCountry:" not in result


# ---------------------------------------------------------------------------
# 6. TestSort — sort: frontmatter
# ---------------------------------------------------------------------------


class TestSort:
    """Tests for §23.4 sort frontmatter convention."""

    def test_sort_desc_changes_order(self, nw: SQLTranslator) -> None:
        """sort: desc returns highest values first."""
        result_asc = nw.read("sort: Freight asc\npage-size: 1\n\n#? Orders")
        result_desc = nw.read("sort: Freight desc\npage-size: 1\n\n#? Orders")
        freight_asc = [
            ln for ln in result_asc.splitlines() if "Freight:" in ln
        ][0]
        freight_desc = [
            ln for ln in result_desc.splitlines() if "Freight:" in ln
        ][0]
        val_asc = float(freight_asc.split(":")[1])
        val_desc = float(freight_desc.split(":")[1])
        assert val_desc > val_asc

    def test_sort_asc_is_default(self, nw: SQLTranslator) -> None:
        """sort: without direction defaults to ascending."""
        result_explicit = nw.read(
            "sort: Freight asc\npage-size: 3\n\n#? Orders"
        )
        result_default = nw.read("sort: Freight\npage-size: 3\n\n#? Orders")
        # Extract OrderIDs from both to confirm same sequence
        ids_explicit = [
            ln for ln in result_explicit.splitlines() if "OrderID:" in ln
        ]
        ids_default = [
            ln for ln in result_default.splitlines() if "OrderID:" in ln
        ]
        assert ids_explicit == ids_default

    def test_multi_column_sort(self, nw: SQLTranslator) -> None:
        """Comma-separated sort columns are all applied."""
        result = nw.read(
            "sort: ShipCountry asc, Freight desc\npage-size: 5\n\n#? Orders"
        )
        assert "total:" in result  # pagination ran without error

    def test_sort_with_filter(self, nw: SQLTranslator) -> None:
        """sort: composes with QBE filters."""
        result = nw.read(
            "sort: Freight desc\npage-size: 3\n\n#? Orders\nShipCountry: France"
        )
        freights = [
            float(ln.split(":")[1])
            for ln in result.splitlines()
            if ln.strip().startswith("Freight:")
        ]
        assert freights == sorted(freights, reverse=True)


# ---------------------------------------------------------------------------
# 7. TestAggregation — group / sum / avg / min / max / having / sort
# ---------------------------------------------------------------------------
