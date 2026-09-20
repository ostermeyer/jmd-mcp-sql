# SPDX-License-Identifier: Apache-2.0
"""Exercise discovery through the MCP surface and its declared examples."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from jmd import JMDParser, serialize

from jmd_mcp_sql import server
from jmd_mcp_sql._errors import RequestError
from jmd_mcp_sql.translator import SQLTranslator


def test_discovery_without_database(monkeypatch: pytest.MonkeyPatch) -> None:
    """The entry point needs no open connection and serializes as JMD data."""
    monkeypatch.setattr(server, "_translator", None)
    result = JMDParser().parse(server.read("# Capabilities"))
    assert result.mode == "data"
    assert result.label == "Capabilities"
    assert JMDParser().parse(serialize(result)).value == result.value
    assert {tool["name"] for tool in result.value["tools"]} == {
        "open", "read", "write", "delete"
    }
    controls = {item["key"]: item for item in result.value["controls"]}
    assert controls["count"]["type"] == "boolean"
    assert controls["select"]["placement"] == "frontmatter"
    assert controls["sort"]["scopes"] == ["read.query"]


def test_advertised_example(
    nw: SQLTranslator, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An LLM can execute the catalogue example through the actual read tool."""
    monkeypatch.setattr(server, "_translator", nw)
    info = JMDParser().parse(server.read("# Capabilities")).value
    response = JMDParser().parse(server.read(info["analysis"]["example"]))
    assert response.label == "Orders"
    assert response.frontmatter["total"] > 20
    assert len(response.value["data"]) == 20
    assert set(response.value["data"][0]) == {"OrderID", "EmployeeID"}
    schema = JMDParser().parse(server.read(info["discovery"]["database"]))
    assert "Orders" in schema.value["tables"]


def test_metadata_budget() -> None:
    """Measure emitted MCP metadata, not source fragments or docstrings."""
    tools = asyncio.run(server.mcp.list_tools())
    assert {tool.name for tool in tools} == {"open", "read", "write", "delete"}
    for tool in tools:
        assert tool.description
        assert len(tool.description) <= 500, (tool.name, len(tool.description))
        assert "# Capabilities" in tool.description
    options = server.mcp._mcp_server.create_initialization_options()
    assert options.instructions
    assert len(options.instructions) <= 500
    assert "# Capabilities" in options.instructions


def test_capabilities_table_is_queryable(empty: SQLTranslator) -> None:
    """The singleton leaves real table schema and QBE routes available."""
    empty.ctx.conn.execute("CREATE TABLE Capabilities (id INTEGER)")
    empty.ctx.conn.execute("INSERT INTO Capabilities VALUES (7)")
    assert "tools" in JMDParser().parse(empty.read("# Capabilities")).value
    assert JMDParser().parse(empty.read("#? Capabilities")).value == [{"id": 7}]
    assert "id" in JMDParser().parse(
        empty.read("#! Capabilities")
    ).value["columns"]


def test_discovery_body_is_refused() -> None:
    """A malformed discovery request must not be mistaken for success."""
    result = JMDParser().parse(server.read("# Capabilities\npath: ignored"))
    assert result.label == "Error"
    assert result.value["code"] == "invalid_request"


def test_discovery_unknown_controls_are_observable() -> None:
    """An unrecognized discovery modifier is echoed, never silently lost."""
    result = JMDParser().parse(server.read("future: true\n# Capabilities"))
    assert result.frontmatter["ignored-keys"] == "future"


def test_schema_control_policy(empty: SQLTranslator) -> None:
    """Schema paths apply the declared unknown-control policies too."""
    created = empty.write("future: true\n#! Example\n## columns\nid: integer")
    assert JMDParser().parse(created).frontmatter["ignored-keys"] == "future"
    with pytest.raises(RequestError) as caught:
        empty.delete("confirm: drop-table\nfuture: true\n#! Example")
    assert caught.value.code == "unknown_frontmatter_key"
    assert "Example" in empty.ctx.schema.tables()


def test_open_path_is_body_data() -> None:
    """The short description's field placement is enforced before opening."""
    result = JMDParser().parse(server.open_database(
        "path: /does/not/matter.db\n# Database"
    ))
    assert result.value["code"] == "misplaced_field"
    assert result.value["field"] == "path"


def test_database_status_roundtrips(
    empty: SQLTranslator, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Database names and metadata use canonical scalar serialization."""
    name = "true"
    empty.ctx.conn.execute('CREATE TABLE "true" (id INTEGER)')
    monkeypatch.setattr(server, "_translator", empty)
    monkeypatch.setattr(server, "_db_path", Path("/tmp/a\nb.db"))
    result = JMDParser().parse(server.open_database("# Database"))
    assert result.value["tables"] == [name]
    assert result.frontmatter["path"] == "/tmp/a\nb.db"
