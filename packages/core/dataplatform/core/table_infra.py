"""Deprecated Delta table DDL helpers (lazy-loaded until Phase 3)."""

from __future__ import annotations

import importlib
import warnings
from typing import Any

from dataplatform.core.logger import get_logger
from dataplatform.core.spark_session import SparkSession

logger = get_logger(__name__)


def create_table(
    table_name: str,
    df: Any,
    partition_cols: list[str] | None = None,
    primary_key_cols: list[str] | None = None,
) -> Any:
    """Create a Delta table if it does not exist with standard Delta properties."""
    warnings.warn(
        "dataplatform.core.table_infra.create_table is deprecated and will move "
        "to packages/adapter_databricks in Phase 3.",
        DeprecationWarning,
        stacklevel=2,
    )
    delta_tables = importlib.import_module("delta.tables")

    _ = primary_key_cols
    spark = SparkSession().get_spark_session()
    delta_builder = (
        delta_tables.DeltaTable
        .createIfNotExists(spark)
        .tableName(table_name)
        .addColumns(df.schema)
        .property("delta.enableChangeDataFeed", "true")
        .property("delta.autoOptimize.optimizeWrite", "true")
        .property("delta.autoOptimize.autoCompact", "true")
        .property("delta.enableTypeWidening", "true")
    )
    if partition_cols:
        delta_builder = delta_builder.partitionedBy(partition_cols)
    return delta_builder.execute()


def get_tables_last_modified(catalog_name: str, schema_name: str) -> Any:
    """Return a Spark DataFrame with table names and last modified timestamps."""
    warnings.warn(
        "dataplatform.core.table_infra.get_tables_last_modified is deprecated.",
        DeprecationWarning,
        stacklevel=2,
    )
    f = importlib.import_module("pyspark.sql.functions")

    spark = SparkSession().get_spark_session()
    tables = (
        spark
        .sql(f"SHOW TABLES IN {catalog_name}.{schema_name}")
        .select("tableName")
        .collect()
    )

    table_data: list[tuple[str, Any]] = []
    for table in tables:
        table_name = table.tableName
        full_table_name = f"{catalog_name}.{schema_name}.{table_name}"
        try:
            history = spark.sql(f"DESCRIBE HISTORY {full_table_name}")
            if not history.isEmpty():
                last_timestamp = history.select(f.max("timestamp")).first()[0]
                table_data.append((table_name, last_timestamp))
            else:
                table_df = spark.table(full_table_name)
                timestamp_cols = [
                    column
                    for column in table_df.columns
                    if "timestamp" in column.lower() or "date" in column.lower()
                ]
                if timestamp_cols:
                    max_ts = table_df.select(*[
                        f.max(f.col(column)).alias(column) for column in timestamp_cols
                    ]).first()
                    values = (
                        [
                            value
                            for value in max_ts.asDict().values()
                            if value is not None
                        ]
                        if max_ts
                        else []
                    )
                    last_timestamp = max(values) if values else None
                    table_data.append((table_name, last_timestamp))
                else:
                    table_data.append((table_name, None))
        except Exception:
            table_data.append((table_name, None))

    return spark.createDataFrame(table_data, ["table_name", "last_modified"])


def get_delta_tables_in_schema(catalog_name: str, schema_name: str) -> list[str]:
    """Return Delta table names in the given Unity Catalog catalog and schema."""
    warnings.warn(
        "dataplatform.core.table_infra.get_delta_tables_in_schema is deprecated.",
        DeprecationWarning,
        stacklevel=2,
    )
    spark = SparkSession().get_spark_session()
    tables_df = spark.table("system.information_schema.tables")
    filtered_df = tables_df.filter(
        (tables_df.table_catalog == catalog_name)
        & (tables_df.table_schema == schema_name)
        & (tables_df.data_source_format == "DELTA")
    ).select("table_catalog", "table_schema", "table_name")
    return [f"{row.table_name}" for row in filtered_df.collect()]
