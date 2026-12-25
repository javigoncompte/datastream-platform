"""Daft and PyIceberg v2 TableStore plugin."""

from dataplatform.adapter_daft.catalog_config import (
    DaftAdapterOptions,
    DaftCatalogKind,
    build_daft_catalog,
    build_pyiceberg_catalog,
    build_pyiceberg_catalog_properties,
)
from dataplatform.adapter_daft.daft_table_store import (
    DAFT_SUPPORTED_STRATEGIES,
    DaftTableStore,
    build_partition_overwrite_filter,
    create_daft_table_store,
)

__version__ = "0.1.0"

__all__ = [
    "DAFT_SUPPORTED_STRATEGIES",
    "DaftAdapterOptions",
    "DaftCatalogKind",
    "DaftTableStore",
    "build_daft_catalog",
    "build_partition_overwrite_filter",
    "build_pyiceberg_catalog",
    "build_pyiceberg_catalog_properties",
    "create_daft_table_store",
]
