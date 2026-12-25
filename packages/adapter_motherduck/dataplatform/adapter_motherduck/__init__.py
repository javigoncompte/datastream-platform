"""MotherDuck, DuckLake, and DuckDB Iceberg REST TableStore plugin."""

from dataplatform.adapter_motherduck.catalog_config import (
    MotherDuckAdapterOptions,
    MotherDuckCatalogMode,
)
from dataplatform.adapter_motherduck.motherduck_table_store import (
    DUCKLAKE_SUPPORTED_STRATEGIES,
    ICEBERG_REST_SUPPORTED_STRATEGIES,
    MotherDuckTableStore,
    create_motherduck_table_store,
)
from dataplatform.adapter_motherduck.sql_builder import (
    build_ducklake_attach_sql,
    build_ducklake_merge_sql,
    build_iceberg_rest_attach_sql,
    build_partition_delete_sql,
)

__version__ = "0.1.0"

__all__ = [
    "DUCKLAKE_SUPPORTED_STRATEGIES",
    "ICEBERG_REST_SUPPORTED_STRATEGIES",
    "MotherDuckAdapterOptions",
    "MotherDuckCatalogMode",
    "MotherDuckTableStore",
    "build_ducklake_attach_sql",
    "build_ducklake_merge_sql",
    "build_iceberg_rest_attach_sql",
    "build_partition_delete_sql",
    "create_motherduck_table_store",
]
