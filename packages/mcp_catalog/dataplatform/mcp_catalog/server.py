"""FastMCP server wiring for multi-catalog inspection and read-only SQL."""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from typing import Any

from mcp.server.mcpserver import MCPServer

from dataplatform.core.adapter_registry import create_table_store
from dataplatform.core.exceptions import DataPlatformError
from dataplatform.core.platform_config import PlatformConfig, load_platform_config
from dataplatform.core.table_store import TableStore
from dataplatform.mcp_catalog.catalog_inspector import (
    DEFAULT_MAX_QUERY_ROWS,
    CatalogInspector,
)


def create_inspector_from_environment(
    config_path: Path | str | None = None,
    environment: str | None = None,
) -> CatalogInspector:
    """Build a CatalogInspector lazily from platform.toml and environment vars."""
    resolved_path = config_path or os.environ.get("DATAPLATFORM_CONFIG")
    platform_config = load_platform_config(resolved_path)
    resolved_env = environment or os.environ.get("DATAPLATFORM_ENV")
    table_store = create_table_store(platform_config, environment=resolved_env)
    return CatalogInspector(
        platform_config=platform_config,
        table_store=table_store,
        environment=resolved_env,
    )


def create_mcp_server(
    *,
    inspector: CatalogInspector | None = None,
    platform_config: PlatformConfig | None = None,
    table_store: TableStore | None = None,
    environment: str | None = None,
    server_name: str = "dataplatform-catalog",
) -> MCPServer:
    """Create an MCPServer exposing read-only multi-catalog lakehouse tools."""
    mcp = MCPServer(server_name)
    cached_inspector: list[CatalogInspector] = []
    if inspector is not None:
        cached_inspector.append(inspector)
    elif platform_config is not None and table_store is not None:
        cached_inspector.append(
            CatalogInspector(
                platform_config=platform_config,
                table_store=table_store,
                environment=environment,
            )
        )

    def resolve_inspector() -> CatalogInspector:
        if not cached_inspector:
            cached_inspector.append(
                create_inspector_from_environment(environment=environment)
            )
        return cached_inspector[0]

    @mcp.tool()
    async def list_catalogs() -> str:
        """List configured medallion catalogs and active environment prefix rules."""
        try:
            active = resolve_inspector()
            return await asyncio.to_thread(active.list_catalogs_markdown)
        except DataPlatformError as exc:
            return f"Catalog error: {exc}"

    @mcp.tool()
    async def describe_schema(catalog: str, schema: str) -> str:
        """List tables inside a logical catalog and schema."""
        try:
            active = resolve_inspector()
            return await asyncio.to_thread(
                active.describe_schema_markdown, catalog, schema
            )
        except DataPlatformError as exc:
            return f"Catalog error: {exc}"

    @mcp.tool()
    async def describe_table(table_name: str, sample_rows: int = 0) -> str:
        """Describe columns, version, and optional sample rows for a table."""
        try:
            active = resolve_inspector()
            return await asyncio.to_thread(
                active.describe_table_markdown,
                table_name,
                sample_rows=sample_rows,
            )
        except DataPlatformError as exc:
            return f"Catalog error: {exc}"

    @mcp.tool()
    async def get_table_health(table_name: str) -> str:
        """Return row count, column null rates, latest version, and quarantine rows."""
        try:
            active = resolve_inspector()
            return await asyncio.to_thread(active.get_table_health_markdown, table_name)
        except DataPlatformError as exc:
            return f"Catalog error: {exc}"

    @mcp.tool()
    async def execute_query(
        sql: str,
        max_rows: int = DEFAULT_MAX_QUERY_ROWS,
    ) -> str:
        """Execute a strictly read-only SQL query against the active lakehouse."""
        try:
            active = resolve_inspector()
            return await asyncio.to_thread(
                active.execute_query_markdown,
                sql,
                max_rows=max_rows,
            )
        except DataPlatformError as exc:
            return f"Query rejected or failed: {exc}"

    return mcp


def main() -> None:
    """Console entry point launching the multi-catalog MCP server over stdio."""
    server: Any = create_mcp_server()
    server.run()
