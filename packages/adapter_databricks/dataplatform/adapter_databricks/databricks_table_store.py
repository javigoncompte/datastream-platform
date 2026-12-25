"""Databricks Unity Catalog & Delta Lake TableStore implementation."""

from __future__ import annotations

import importlib
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import narwhals as nw

from dataplatform.adapter_databricks.delta_sql import (
    build_merge_condition,
    build_null_safe_change_predicate,
    build_partition_replace_where,
)
from dataplatform.adapter_databricks.workspace import (
    DatabricksAdapterOptions,
    create_spark_session,
)
from dataplatform.core.exceptions import (
    TableNotFoundError,
    UnsupportedWriteStrategyError,
)
from dataplatform.core.logger import get_logger
from dataplatform.core.platform_config import (
    PlatformConfig,
    TableIdentifier,
    resolve_table_identifier,
)
from dataplatform.core.table_store import (
    AuditColumnsConfig,
    TableVersionInfo,
    WriteSpec,
    WriteStrategy,
)

logger = get_logger(__name__)

DATABRICKS_SUPPORTED_STRATEGIES: frozenset[WriteStrategy] = frozenset({
    WriteStrategy.APPEND,
    WriteStrategy.OVERWRITE,
    WriteStrategy.PARTITION_OVERWRITE,
    WriteStrategy.UPSERT_KEYS,
})


def unwrap_spark_dataframe(source_df: Any, spark: Any) -> Any:
    """Convert a Narwhals, PyArrow, or Polars frame to a PySpark DataFrame."""
    if isinstance(source_df, (nw.DataFrame, nw.LazyFrame)):
        native = nw.to_native(source_df)
    else:
        native = source_df

    # Already a PySpark DataFrame (duck-typed to avoid hard PySpark import).
    if hasattr(native, "write") and hasattr(native, "sparkSession"):
        return native

    # Fall back to Arrow -> pandas -> Spark DataFrame for cross-engine inputs.
    wrapped = nw.from_native(native)
    eager = wrapped.collect() if isinstance(wrapped, nw.LazyFrame) else wrapped
    return spark.createDataFrame(eager.to_arrow().to_pandas())


class DatabricksTableStore:
    """TableStore backed by Databricks Unity Catalog and Delta Lake."""

    def __init__(
        self,
        platform_config: PlatformConfig,
        *,
        environment: str | None = None,
        options: DatabricksAdapterOptions | None = None,
        spark: Any | None = None,
        delta_table_cls: Any | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._platform_config = platform_config
        self._environment, env_config = platform_config.get_environment_config(
            environment
        )
        self._options = options or DatabricksAdapterOptions.model_validate(
            env_config.adapter_options
        )
        self._spark = spark
        self._delta_table_cls = delta_table_cls
        self._clock = clock or (lambda: datetime.now(UTC))

    @property
    def options(self) -> DatabricksAdapterOptions:
        """Return the active DatabricksAdapterOptions."""
        return self._options

    @property
    def spark(self) -> Any:
        """Lazily initialize and return the SparkSession."""
        if self._spark is None:
            self._spark = create_spark_session(self._options)
        return self._spark

    def _get_delta_table_cls(self) -> Any:
        if self._delta_table_cls is not None:
            return self._delta_table_cls
        return importlib.import_module("delta.tables").DeltaTable

    def capabilities(self) -> frozenset[WriteStrategy]:
        """Return all WriteStrategy modes supported by Databricks Delta Lake."""
        return DATABRICKS_SUPPORTED_STRATEGIES

    def resolve_table_identifier(self, logical_name: str) -> TableIdentifier:
        """Resolve a logical medallion table name for the active environment."""
        return resolve_table_identifier(
            logical_name=logical_name,
            platform_config=self._platform_config,
            environment=self._environment,
        )

    def table_exists(self, logical_name: str) -> bool:
        """Return True when the Unity Catalog table exists."""
        identifier = self.resolve_table_identifier(logical_name)
        return bool(self.spark.catalog.tableExists(identifier.fully_qualified_name))

    def list_tables(self, catalog: str, schema: str) -> list[str]:
        """List Unity Catalog tables in the resolved catalog and schema."""
        resolved = self.resolve_table_identifier(f"{catalog}.{schema}._placeholder")
        rows = self.spark.sql(
            f"SHOW TABLES IN `{resolved.catalog}`.`{resolved.schema}`"
        ).collect()
        return sorted(str(row["tableName"]) for row in rows)

    def get_latest_version(self, logical_name: str) -> int | None:
        """Return the latest Delta transaction log version, or None if missing."""
        if not self.table_exists(logical_name):
            return None
        identifier = self.resolve_table_identifier(logical_name)
        delta_table_cls = self._get_delta_table_cls()
        history_df = delta_table_cls.forName(
            self.spark, identifier.fully_qualified_name
        ).history(1)
        row = history_df.select("version").first()
        if row is None or row["version"] is None:
            return None
        return int(row["version"])

    def read_table(
        self,
        logical_name: str,
        starting_version: int | None = None,
    ) -> nw.LazyFrame[Any]:
        """Read a Delta table or Change Data Feed lazily as a Narwhals LazyFrame."""
        identifier = self.resolve_table_identifier(logical_name)
        if not self.table_exists(logical_name):
            raise TableNotFoundError(
                f"Delta table '{identifier.fully_qualified_name}' does not exist."
            )

        reader = self.spark.read.format("delta")
        if starting_version is not None:
            reader = reader.option("readChangeFeed", "true").option(
                "startingVersion", starting_version + 1
            )
        spark_df = reader.table(identifier.fully_qualified_name)
        return nw.from_native(spark_df)

    def _stamp_insert_audit_columns(
        self,
        spark_df: Any,
        audit_config: AuditColumnsConfig,
    ) -> Any:
        if not audit_config.enabled:
            return spark_df
        pyspark_functions: Any = importlib.import_module("pyspark.sql.functions")
        stamped_df = spark_df
        for col_name in (audit_config.created_column, audit_config.modified_column):
            stamped_df = stamped_df.withColumn(
                col_name, pyspark_functions.current_timestamp()
            )
        return stamped_df

    def _ensure_audit_columns_on_target(
        self,
        fqn: str,
        source_spark_df: Any,
        audit_config: AuditColumnsConfig,
    ) -> tuple[bool, bool]:
        if not audit_config.enabled:
            return False, False

        existing_cols = {field.name for field in self.spark.table(fqn).schema.fields}
        created_missing = audit_config.created_column not in existing_cols
        modified_missing = audit_config.modified_column not in existing_cols
        if not (created_missing or modified_missing):
            return False, False

        pyspark_functions: Any = importlib.import_module("pyspark.sql.functions")
        pyspark_types = importlib.import_module("pyspark.sql.types")
        empty_df = self.spark.createDataFrame([], schema=source_spark_df.schema)
        if created_missing and audit_config.created_column not in empty_df.columns:
            empty_df = empty_df.withColumn(
                audit_config.created_column,
                pyspark_functions.lit(None).cast(pyspark_types.TimestampType()),
            )
        if modified_missing and audit_config.modified_column not in empty_df.columns:
            empty_df = empty_df.withColumn(
                audit_config.modified_column,
                pyspark_functions.lit(None).cast(pyspark_types.TimestampType()),
            )
        (
            empty_df
            .limit(0)
            .write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(fqn)
        )
        return created_missing, modified_missing

    def _merge_upsert(
        self,
        fqn: str,
        source_spark_df: Any,
        write_spec: WriteSpec,
    ) -> None:
        pyspark_functions: Any = importlib.import_module("pyspark.sql.functions")
        audit = write_spec.audit_columns
        audit_names = (
            {audit.created_column, audit.modified_column} if audit.enabled else set()
        )
        created_added, modified_added = self._ensure_audit_columns_on_target(
            fqn, source_spark_df, audit
        )

        business_cols = [
            col for col in source_spark_df.columns if col not in audit_names
        ]
        insert_values: dict[str, Any] = {
            col: pyspark_functions.col(f"source.{col}") for col in business_cols
        }
        update_values: dict[str, Any] = {
            col: pyspark_functions.col(f"source.{col}") for col in business_cols
        }
        if audit.enabled:
            insert_values[audit.created_column] = pyspark_functions.current_timestamp()
            insert_values[audit.modified_column] = pyspark_functions.current_timestamp()
            update_values[audit.modified_column] = pyspark_functions.current_timestamp()

        merge_condition = build_merge_condition(write_spec.key_columns)
        change_predicate = build_null_safe_change_predicate(
            source_columns=source_spark_df.columns,
            key_columns=write_spec.key_columns,
            audit_columns=audit_names,
        )

        delta_table_cls = self._get_delta_table_cls()
        delta_table = delta_table_cls.forName(self.spark, fqn)
        (
            delta_table
            .alias("target")
            .merge(source_spark_df.alias("source"), condition=merge_condition)
            .withSchemaEvolution()
            .whenMatchedUpdate(condition=change_predicate, set=update_values)
            .whenNotMatchedInsert(values=insert_values)
            .execute()
        )

        if audit.enabled and (created_added or modified_added):
            backfill = pyspark_functions.to_timestamp(
                pyspark_functions.lit(self._options.default_backfill_timestamp)
            )
            null_audit_condition = (
                f"`{audit.created_column}` IS NULL OR `{audit.modified_column}` IS NULL"
            )
            delta_table.update(
                condition=null_audit_condition,
                set={
                    audit.created_column: pyspark_functions.coalesce(
                        pyspark_functions.col(audit.created_column), backfill
                    ),
                    audit.modified_column: pyspark_functions.coalesce(
                        pyspark_functions.col(audit.modified_column), backfill
                    ),
                },
            )

    def _configure_table_change_tracking(self, fqn: str) -> None:
        """Enable DBR 19 Auto CDF via row tracking (or legacy CDF fallback)."""
        if self._options.enable_auto_cdf:
            self.spark.sql(
                f"ALTER TABLE {fqn} SET TBLPROPERTIES "
                "('delta.enableRowTracking' = 'true')"
            )
        elif self._options.auto_cdf_fallback_legacy:
            self.spark.sql(
                f"ALTER TABLE {fqn} SET TBLPROPERTIES "
                "('delta.enableChangeDataFeed' = 'true')"
            )

    def write_table(
        self,
        source_df: Any,
        logical_name: str,
        write_spec: WriteSpec,
    ) -> TableVersionInfo:
        """Persist source_df to Unity Catalog Delta Lake according to write_spec."""
        if write_spec.strategy not in self.capabilities():
            raise UnsupportedWriteStrategyError(
                f"DatabricksTableStore does not support {write_spec.strategy}."
            )

        identifier = self.resolve_table_identifier(logical_name)
        fqn = identifier.fully_qualified_name
        source_spark_df = unwrap_spark_dataframe(source_df, self.spark)
        exists = self.table_exists(logical_name)
        commit_timestamp = self._clock()

        if write_spec.strategy == WriteStrategy.OVERWRITE or not exists:
            stamped_df = self._stamp_insert_audit_columns(
                source_spark_df, write_spec.audit_columns
            )
            writer = (
                stamped_df.write
                .format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
            )
            if write_spec.partition_columns:
                writer = writer.partitionBy(*write_spec.partition_columns)
            writer.saveAsTable(fqn)
            if not exists:
                self._configure_table_change_tracking(fqn)
        elif write_spec.strategy == WriteStrategy.APPEND:
            stamped_df = self._stamp_insert_audit_columns(
                source_spark_df, write_spec.audit_columns
            )
            (
                stamped_df.write
                .format("delta")
                .mode("append")
                .option("mergeSchema", "true")
                .saveAsTable(fqn)
            )
        elif write_spec.strategy == WriteStrategy.PARTITION_OVERWRITE:
            stamped_df = self._stamp_insert_audit_columns(
                source_spark_df, write_spec.audit_columns
            )
            partition_rows: list[list[Any]] = []
            if not write_spec.partition_filter_sql and write_spec.partition_columns:
                distinct_rows = (
                    stamped_df
                    .select(*write_spec.partition_columns)
                    .distinct()
                    .collect()
                )
                partition_rows = [list(row) for row in distinct_rows]
            replace_where = build_partition_replace_where(
                partition_rows=partition_rows,
                partition_columns=write_spec.partition_columns,
                partition_filter_sql=write_spec.partition_filter_sql,
            )
            (
                stamped_df.write
                .format("delta")
                .mode("overwrite")
                .option("replaceWhere", replace_where)
                .saveAsTable(fqn)
            )
        else:
            self._merge_upsert(fqn, source_spark_df, write_spec)

        version = self.get_latest_version(logical_name) or 0
        logger.info(
            "Committed %s to %s (version=%s).", write_spec.strategy.value, fqn, version
        )
        return TableVersionInfo(
            version=version,
            timestamp=commit_timestamp,
            operation=write_spec.strategy.value.upper(),
            row_count=None,
        )


def create_databricks_table_store(
    platform_config: PlatformConfig,
    environment: str | None = None,
) -> DatabricksTableStore:
    """Plugin entry-point factory for instantiating DatabricksTableStore."""
    return DatabricksTableStore(
        platform_config=platform_config,
        environment=environment,
    )
