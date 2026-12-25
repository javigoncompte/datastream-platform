"""Multi-catalog read-only MCP server delegating to the active TableStore."""

from dataplatform.mcp_catalog.catalog_inspector import (
    DEFAULT_MAX_QUERY_ROWS,
    HARD_MAX_QUERY_ROWS,
    CatalogInspector,
    CatalogQueryError,
    ColumnNullStat,
    TableHealthReport,
    format_markdown_table,
    validate_read_only_sql,
)
from dataplatform.mcp_catalog.server import create_mcp_server

__version__ = "0.1.0"

__all__ = [
    "DEFAULT_MAX_QUERY_ROWS",
    "HARD_MAX_QUERY_ROWS",
    "CatalogInspector",
    "CatalogQueryError",
    "ColumnNullStat",
    "TableHealthReport",
    "create_mcp_server",
    "format_markdown_table",
    "validate_read_only_sql",
]
