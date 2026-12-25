"""Tests for multi-catalog CatalogInspector, read-only SQL guardrails, and MCP."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from dataplatform.adapter_local.local_table_store import LocalTableStore
from dataplatform.core.platform_config import EnvironmentConfig, PlatformConfig
from dataplatform.core.table_store import WriteSpec, WriteStrategy
from dataplatform.mcp_catalog.catalog_inspector import (
    CatalogInspector,
    CatalogQueryError,
    validate_read_only_sql,
)
from dataplatform.mcp_catalog.server import create_mcp_server


@pytest.mark.parametrize(
    "bad_sql",
    [
        "",
        "DELETE FROM bronze.crm.users",
        "DROP TABLE silver.crm.users",
        "INSERT INTO silver.crm.users VALUES (1)",
        "SELECT 1; DROP TABLE silver.crm.users",
        "WITH cte AS (SELECT 1) DELETE FROM x",
        "/* comment */ UPDATE t SET a = 1",
        "COPY (SELECT 1) TO '/tmp/out.parquet'",
        "ATTACH 'foo.db' AS x",
    ],
)
def test_validate_read_only_sql_blocks_mutations_and_multi_statements(
    bad_sql: str,
) -> None:
    with pytest.raises(CatalogQueryError):
        validate_read_only_sql(bad_sql)


def test_validate_read_only_sql_allows_read_queries_and_string_literals() -> None:
    sql = "SELECT 'delete; drop' AS label, count(*) FROM silver.crm.users;"
    assert validate_read_only_sql(sql) == (
        "SELECT 'delete; drop' AS label, count(*) FROM silver.crm.users"
    )
    assert validate_read_only_sql("WITH x AS (SELECT 1) SELECT * FROM x")


def test_catalog_inspector_describes_tables_health_and_executes_sql(
    tmp_path: Path,
) -> None:
    platform_config = PlatformConfig(
        name="acme-platform",
        default_environment="local",
        adapter="local",
        environments={
            "local": EnvironmentConfig(
                adapter_options={"root_dir": str(tmp_path / "lakehouse")}
            )
        },
    )
    store = LocalTableStore(platform_config=platform_config)
    store.write_table(
        pl.DataFrame({
            "user_id": ["u1", "u2", "u3"],
            "email": ["a@example.com", None, "c@example.com"],
        }),
        "silver.crm.users",
        WriteSpec(strategy=WriteStrategy.OVERWRITE),
    )
    store.write_table(
        pl.DataFrame({
            "user_id": ["u4"],
            "email": [None],
            "_qa_errors": ["missing_email"],
        }),
        "quarantine.crm.users",
        WriteSpec(strategy=WriteStrategy.OVERWRITE),
    )

    inspector = CatalogInspector(platform_config=platform_config, table_store=store)

    catalogs_md = inspector.list_catalogs_markdown()
    assert "acme-platform" in catalogs_md
    assert "quarantine" in catalogs_md

    schema_md = inspector.describe_schema_markdown("silver", "crm")
    assert "silver.crm.users" in schema_md

    table_md = inspector.describe_table_markdown("silver.crm.users", sample_rows=2)
    assert "user_id" in table_md
    assert "email" in table_md
    assert "Sample Rows" in table_md

    health = inspector.inspect_table_health("silver.crm.users")
    assert health.row_count == 3
    assert health.quarantine_row_count == 1
    email_stat = next(c for c in health.columns if c.column_name == "email")
    assert email_stat.null_count == 1

    health_md = inspector.get_table_health_markdown("silver.crm.users")
    assert "Quarantine table" in health_md
    assert "(1 row(s))" in health_md

    query_md = inspector.execute_query_markdown(
        "SELECT user_id, email FROM silver.crm.users ORDER BY user_id", max_rows=2
    )
    assert "| user_id | email |" in query_md
    assert "| u1 | a@example.com |" in query_md
    assert "| u2 | NULL |" in query_md
    assert "Results capped at 2 row(s)." in query_md

    # FastMCP server wires all five read-only tools cleanly without cloud env vars.
    mcp_server = create_mcp_server(inspector=inspector)
    assert mcp_server is not None
