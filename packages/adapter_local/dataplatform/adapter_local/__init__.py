"""Local DuckDB and Polars TableStore adapter package."""

from dataplatform.adapter_local.local_table_store import (
    LocalTableStore,
    create_local_table_store,
)

__version__ = "0.1.0"

__all__ = [
    "LocalTableStore",
    "create_local_table_store",
]
