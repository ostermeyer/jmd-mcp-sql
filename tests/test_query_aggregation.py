# SPDX-License-Identifier: Apache-2.0
"""Translator regression tests grouped by responsibility."""

from __future__ import annotations

from jmd_mcp_sql.translator import SQLTranslator


class TestAggregation:
    """Tests for aggregation frontmatter keys."""

    def test_group_count(self, nw: SQLTranslator) -> None:
        """Group + count produces count column per group."""
        result = nw.read("group: ShipCountry\ncount\n\n#? Orders")
        assert "ShipCountry:" in result
        assert "count:" in result

    def test_group_sum(self, nw: SQLTranslator) -> None:
        """Group + sum produces sum_<field> column."""
        result = nw.read(
            "group: ShipCountry\nsum: Freight\npage-size: 5\n\n#? Orders"
        )
        assert "sum_Freight:" in result

    def test_having_filters_groups(self, nw: SQLTranslator) -> None:
        """having: filters out groups not satisfying the condition."""
        # Count groups without having filter via total: in pagination
        result_all = nw.read(
            "group: ShipCountry\ncount\npage-size: 100\n\n#? Orders"
        )
        result_filtered = nw.read(
            "group: ShipCountry\ncount\nhaving: count > 100\n"
            "page-size: 100\n\n#? Orders"
        )
        total_all = int(
            [ln for ln in result_all.splitlines() if ln.startswith("total:")][
                0
            ].split(":")[1]
        )
        total_filtered = int(
            [
                ln
                for ln in result_filtered.splitlines()
                if ln.startswith("total:")
            ][0].split(":")[1]
        )
        assert total_filtered < total_all

    def test_sort_on_aggregate_alias(self, nw: SQLTranslator) -> None:
        """sort: can reference aggregate result column aliases."""
        result = nw.read(
            "group: ShipCountry\n"
            "count\n"
            "sort: count desc\n"
            "page-size: 3\n\n#? Orders"
        )
        counts = [
            int(ln.split(":")[1])
            for ln in result.splitlines()
            if ln.strip().startswith("count:")
            and ln.split(":")[1].strip().isdigit()
        ]
        assert counts == sorted(counts, reverse=True)

    def test_expression_alias(self, nw: SQLTranslator) -> None:
        """Aggregate sum with as-alias uses the alias as result column name."""
        result = nw.read(
            "join: Order Details on OrderID\n"
            "group: EmployeeID\n"
            "sum: UnitPrice * Quantity * (1 - Discount) as revenue\n"
            "page-size: 5\n\n#? Orders"
        )
        assert "revenue:" in result

    def test_simple_alias(self, nw: SQLTranslator) -> None:
        """sum: col as alias in non-join aggregation uses the alias."""
        result = nw.read(
            "group: EmployeeID\n"
            "sum: Freight as total_freight\n"
            "page-size: 5\n\n#? Orders"
        )
        assert "total_freight:" in result

    def test_aggregation_with_pagination(self, nw: SQLTranslator) -> None:
        """page-size applies to aggregated result set."""
        result = nw.read("group: ShipCountry\ncount\npage-size: 3\n\n#? Orders")
        assert "page-size: 3" in result
        assert result.count("\n- ") == 3


# ---------------------------------------------------------------------------
# 8. TestJoins — join: frontmatter
# ---------------------------------------------------------------------------


class TestJoins:
    """Tests for join: frontmatter key."""

    def test_simple_join(self, nw: SQLTranslator) -> None:
        """join: fetches columns from both tables."""
        result = nw.read(
            "select: OrderID, CompanyName\n"
            "join: Customers on CustomerID\n"
            "page-size: 3\n\n#? Orders"
        )
        assert "OrderID:" in result
        assert "CompanyName:" in result

    def test_join_with_aggregation(self, nw: SQLTranslator) -> None:
        """join: composes with aggregation frontmatter."""
        result = nw.read(
            "join: Order Details on OrderID\n"
            "sum: UnitPrice * Quantity * (1 - Discount) as revenue\n"
            "group: EmployeeID\n"
            "sort: revenue desc\n"
            "page-size: 3\n\n#? Orders"
        )
        assert "revenue:" in result
        assert "EmployeeID:" in result
        assert "page-size: 3" in result


# ---------------------------------------------------------------------------
# 9. TestWriteData — # Label insert/replace
# ---------------------------------------------------------------------------
