# `mcp-catalog`

Engine-agnostic Model Context Protocol (MCP) server for inspecting and querying
any lakehouse catalog configured in `platform.toml` (Local DuckDB/Polars,
MotherDuck / DuckLake, Daft / PyIceberg / S3 Tables, and Databricks Unity
Catalog).

## Exposed Read-Only Tools

- `list_catalogs`: Lists configured medallion catalogs and environment prefixing.
- `describe_schema(catalog, schema)`: Lists tables in a catalog/schema.
- `describe_table(table_name, sample_rows=0)`: Returns schema, version, and optional sample rows.
- `get_table_health(table_name)`: Reports row count, null rates, latest version, and quarantine status.
- `execute_query(sql, max_rows=100)`: Runs strictly read-only SQL (`SELECT`/`WITH`/`SHOW`/`DESCRIBE`/`EXPLAIN`/`SUMMARIZE`) with a hard row cap.

## Usage

```bash
uv run dp-mcp
```
