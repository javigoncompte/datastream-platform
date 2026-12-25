"""Offline DuckDB and Polars TableStore backed by versioned Parquet snapshots."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import narwhals as nw
import polars as pl

from dataplatform.core.exceptions import (
    TableNotFoundError,
    UnsupportedWriteStrategyError,
)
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

VERSIONS_MANIFEST_FILENAME = "_versions.json"
DEFAULT_LOCAL_LAKEHOUSE_DIR = ".local_lakehouse"

LOCAL_SUPPORTED_STRATEGIES: frozenset[WriteStrategy] = frozenset({
    WriteStrategy.APPEND,
    WriteStrategy.OVERWRITE,
    WriteStrategy.PARTITION_OVERWRITE,
    WriteStrategy.UPSERT_KEYS,
})


def materialize_polars_dataframe(source_df: Any) -> pl.DataFrame:
    """Convert any Narwhals-compatible frame to a materialized Polars DataFrame."""
    if isinstance(source_df, pl.DataFrame):
        return source_df
    if isinstance(source_df, pl.LazyFrame):
        return source_df.collect()
    if isinstance(source_df, nw.DataFrame):
        return pl.DataFrame(source_df.to_arrow())
    if isinstance(source_df, nw.LazyFrame):
        return pl.DataFrame(source_df.collect().to_arrow())

    wrapped = nw.from_native(source_df)
    if isinstance(wrapped, nw.LazyFrame):
        return pl.DataFrame(wrapped.collect().to_arrow())
    return pl.DataFrame(wrapped.to_arrow())


def apply_insert_audit_columns(
    incoming_df: pl.DataFrame,
    audit_config: AuditColumnsConfig,
    commit_timestamp: datetime,
) -> pl.DataFrame:
    """Stamp created and modified UTC audit timestamps when enabled."""
    if not audit_config.enabled:
        return incoming_df

    timestamp_literal = pl.lit(commit_timestamp).cast(pl.Datetime("us", "UTC"))
    return incoming_df.with_columns(
        timestamp_literal.alias(audit_config.created_column),
        timestamp_literal.alias(audit_config.modified_column),
    )


def filter_existing_rows_for_partition_overwrite(
    existing_df: pl.DataFrame,
    incoming_df: pl.DataFrame,
    write_spec: WriteSpec,
) -> pl.DataFrame:
    """Retain only rows in existing_df outside the incoming partition scope."""
    if write_spec.partition_filter_sql:
        connection = duckdb.connect(":memory:")
        try:
            connection.register("existing_table", existing_df.to_arrow())
            query = (
                "SELECT * FROM existing_table "
                f"WHERE NOT COALESCE(({write_spec.partition_filter_sql}), FALSE)"
            )
            arrow_result = connection.sql(query).to_arrow_table()
            return pl.DataFrame(arrow_result)
        finally:
            connection.close()

    partition_cols = list(write_spec.partition_columns)
    incoming_partitions_df = incoming_df.select(partition_cols).unique()
    return existing_df.join(
        incoming_partitions_df,
        on=partition_cols,
        how="anti",
        nulls_equal=True,
    )


def merge_upsert_dataframes(
    existing_df: pl.DataFrame,
    incoming_df: pl.DataFrame,
    write_spec: WriteSpec,
    commit_timestamp: datetime,
) -> pl.DataFrame:
    """Merge incoming_df into existing_df with NULL-safe diffing and audit cols."""
    key_cols = list(write_spec.key_columns)
    audit_config = write_spec.audit_columns
    audit_col_names = (
        {audit_config.created_column, audit_config.modified_column}
        if audit_config.enabled
        else set()
    )
    timestamp_literal = pl.lit(commit_timestamp).cast(pl.Datetime("us", "UTC"))

    source_business_df = incoming_df.drop([
        col for col in audit_col_names if col in incoming_df.columns
    ])
    comparable_cols = [
        col for col in source_business_df.columns if col not in set(key_cols)
    ]

    # Align any evolved columns from source onto existing_df before comparison.
    aligned_existing_df = existing_df
    for col_name in source_business_df.columns:
        if col_name not in aligned_existing_df.columns:
            aligned_existing_df = aligned_existing_df.with_columns(
                pl.lit(None).cast(source_business_df.schema[col_name]).alias(col_name)
            )
    if audit_config.enabled:
        for audit_col in (audit_config.created_column, audit_config.modified_column):
            if audit_col not in aligned_existing_df.columns:
                aligned_existing_df = aligned_existing_df.with_columns(
                    pl.lit(None).cast(pl.Datetime("us", "UTC")).alias(audit_col)
                )

    # 1. Existing rows absent from incoming source remain untouched.
    unmatched_existing_df = aligned_existing_df.join(
        source_business_df.select(key_cols).unique(),
        on=key_cols,
        how="anti",
        nulls_equal=True,
    )

    # 2. Brand-new keys in incoming source get inserted with fresh audit timestamps.
    new_rows_df = source_business_df.join(
        aligned_existing_df.select(key_cols).unique(),
        on=key_cols,
        how="anti",
        nulls_equal=True,
    )
    inserted_rows_df = apply_insert_audit_columns(
        new_rows_df, audit_config, commit_timestamp
    )

    # 3. Matched keys: update only when at least one non-key, non-audit column changed.
    matched_joined_df = aligned_existing_df.join(
        source_business_df,
        on=key_cols,
        how="inner",
        suffix="__src",
        nulls_equal=True,
    )

    if matched_joined_df.height == 0:
        frames_to_concat = [
            frame
            for frame in (unmatched_existing_df, inserted_rows_df)
            if frame.height > 0
        ]
        if not frames_to_concat:
            return inserted_rows_df
        return pl.concat(frames_to_concat, how="diagonal_relaxed")

    if comparable_cols:
        change_expr = pl.any_horizontal([
            pl.col(col_name).ne_missing(pl.col(f"{col_name}__src"))
            for col_name in comparable_cols
        ])
    else:
        change_expr = pl.lit(False)

    matched_with_flag_df = matched_joined_df.with_columns(
        change_expr.alias("__row_changed")
    )

    unchanged_select_cols = aligned_existing_df.columns
    unchanged_matched_df = matched_with_flag_df.filter(~pl.col("__row_changed")).select(
        unchanged_select_cols
    )

    changed_slice_df = matched_with_flag_df.filter(pl.col("__row_changed"))
    updated_exprs: list[pl.Expr] = [pl.col(key) for key in key_cols]
    for col_name in comparable_cols:
        updated_exprs.append(pl.col(f"{col_name}__src").alias(col_name))
    extra_existing_cols = [
        col
        for col in aligned_existing_df.columns
        if col not in set(key_cols)
        and col not in set(comparable_cols)
        and col not in audit_col_names
    ]
    for col_name in extra_existing_cols:
        updated_exprs.append(pl.col(col_name))

    if audit_config.enabled:
        updated_exprs.append(
            pl.coalesce([pl.col(audit_config.created_column), timestamp_literal]).alias(
                audit_config.created_column
            )
        )
        updated_exprs.append(timestamp_literal.alias(audit_config.modified_column))

    updated_matched_df = changed_slice_df.select(updated_exprs)

    non_empty_frames = [
        frame
        for frame in (
            unmatched_existing_df,
            unchanged_matched_df,
            updated_matched_df,
            inserted_rows_df,
        )
        if frame.height > 0
    ]
    if not non_empty_frames:
        return aligned_existing_df.head(0)
    return pl.concat(non_empty_frames, how="diagonal_relaxed")


class LocalTableStore:
    """Local DuckDB/Polars Parquet TableStore for offline development and testing."""

    def __init__(
        self,
        platform_config: PlatformConfig,
        *,
        environment: str | None = None,
        root_dir: Path | str | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._platform_config = platform_config
        self._environment, env_config = platform_config.get_environment_config(
            environment
        )
        configured_root = (
            root_dir
            if root_dir is not None
            else str(
                env_config.adapter_options.get("root_dir", DEFAULT_LOCAL_LAKEHOUSE_DIR)
            )
        )
        self._root_dir = Path(configured_root).expanduser().resolve()
        self._clock = clock or (lambda: datetime.now(UTC))

    @property
    def root_dir(self) -> Path:
        """Return the resolved filesystem directory storing local Parquet tables."""
        return self._root_dir

    @property
    def connection(self) -> duckdb.DuckDBPyConnection:
        """Open a DuckDB connection with views over all latest local Parquet tables."""
        conn = duckdb.connect(":memory:")
        if not self._root_dir.is_dir():
            return conn
        for catalog_dir in sorted(self._root_dir.iterdir()):
            if not catalog_dir.is_dir():
                continue
            catalog_name = catalog_dir.name
            quoted_catalog = f'"{catalog_name.replace(chr(34), chr(34) * 2)}"'
            conn.sql(f"ATTACH ':memory:' AS {quoted_catalog}")
            for schema_dir in sorted(catalog_dir.iterdir()):
                if not schema_dir.is_dir():
                    continue
                schema_name = schema_dir.name
                quoted_schema = f'"{schema_name.replace(chr(34), chr(34) * 2)}"'
                conn.sql(
                    f"CREATE SCHEMA IF NOT EXISTS {quoted_catalog}.{quoted_schema}"
                )
                for table_dir in sorted(schema_dir.iterdir()):
                    if not table_dir.is_dir():
                        continue
                    identifier = TableIdentifier(
                        catalog=catalog_name,
                        schema=schema_name,
                        table=table_dir.name,
                    )
                    versions = self._read_versions(identifier)
                    if not versions:
                        continue
                    snapshot = self._snapshot_path(identifier, versions[-1].version)
                    if not snapshot.is_file():
                        continue
                    quoted_table = f'"{table_dir.name.replace(chr(34), chr(34) * 2)}"'
                    escaped_path = str(snapshot).replace("'", "''")
                    conn.sql(
                        f"CREATE OR REPLACE VIEW "
                        f"{quoted_catalog}.{quoted_schema}.{quoted_table} "
                        f"AS SELECT * FROM read_parquet('{escaped_path}')"
                    )
        return conn

    def capabilities(self) -> frozenset[WriteStrategy]:
        """Return all WriteStrategy modes supported by LocalTableStore."""
        return LOCAL_SUPPORTED_STRATEGIES

    def resolve_table_identifier(self, logical_name: str) -> TableIdentifier:
        """Resolve a logical table name for the active environment."""
        return resolve_table_identifier(
            logical_name=logical_name,
            platform_config=self._platform_config,
            environment=self._environment,
        )

    def _table_dir(self, identifier: TableIdentifier) -> Path:
        return (
            self._root_dir / identifier.catalog / identifier.schema / identifier.table
        )

    def _manifest_path(self, identifier: TableIdentifier) -> Path:
        return self._table_dir(identifier) / VERSIONS_MANIFEST_FILENAME

    def _snapshot_path(self, identifier: TableIdentifier, version: int) -> Path:
        return self._table_dir(identifier) / f"v{version:06d}.parquet"

    def _delta_path(self, identifier: TableIdentifier, version: int) -> Path:
        return self._table_dir(identifier) / f"delta_v{version:06d}.parquet"

    def _read_versions(self, identifier: TableIdentifier) -> list[TableVersionInfo]:
        manifest_path = self._manifest_path(identifier)
        if not manifest_path.is_file():
            return []
        raw_items = json.loads(manifest_path.read_text(encoding="utf-8"))
        return [TableVersionInfo.model_validate(item) for item in raw_items]

    def _write_versions(
        self,
        identifier: TableIdentifier,
        versions: list[TableVersionInfo],
    ) -> None:
        manifest_path = self._manifest_path(identifier)
        serialized = [version.model_dump(mode="json") for version in versions]
        manifest_path.write_text(json.dumps(serialized, indent=2), encoding="utf-8")

    def table_exists(self, logical_name: str) -> bool:
        """Return True when the physical table directory has a committed version."""
        identifier = self.resolve_table_identifier(logical_name)
        return len(self._read_versions(identifier)) > 0

    def list_tables(self, catalog: str, schema: str) -> list[str]:
        """List committed table names in the resolved catalog and schema directory."""
        resolved = self.resolve_table_identifier(f"{catalog}.{schema}._placeholder")
        schema_dir = self._root_dir / resolved.catalog / resolved.schema
        if not schema_dir.is_dir():
            return []
        return sorted(
            child.name
            for child in schema_dir.iterdir()
            if child.is_dir() and (child / VERSIONS_MANIFEST_FILENAME).is_file()
        )

    def get_latest_version(self, logical_name: str) -> int | None:
        """Return the highest committed version number, or None if missing."""
        identifier = self.resolve_table_identifier(logical_name)
        versions = self._read_versions(identifier)
        if not versions:
            return None
        return versions[-1].version

    def read_table(
        self,
        logical_name: str,
        starting_version: int | None = None,
    ) -> nw.LazyFrame[Any]:
        """Read the latest snapshot or incremental batches after starting_version."""
        identifier = self.resolve_table_identifier(logical_name)
        versions = self._read_versions(identifier)
        if not versions:
            raise TableNotFoundError(
                f"Table '{identifier.fully_qualified_name}' does not exist in "
                f"'{self._root_dir}'."
            )

        latest_version = versions[-1].version
        if starting_version is None:
            snapshot_path = self._snapshot_path(identifier, latest_version)
            return nw.from_native(pl.scan_parquet(snapshot_path))

        incremental_paths = [
            self._delta_path(identifier, version_info.version)
            for version_info in versions
            if version_info.version > starting_version
            and self._delta_path(identifier, version_info.version).is_file()
        ]
        if not incremental_paths:
            empty_lazy_df = pl.scan_parquet(
                self._snapshot_path(identifier, latest_version)
            ).head(0)
            return nw.from_native(empty_lazy_df)

        lazy_scans: list[pl.LazyFrame] = [
            pl.scan_parquet(path) for path in incremental_paths
        ]
        combined_lazy_df = pl.concat(lazy_scans, how="diagonal_relaxed")
        return nw.from_native(combined_lazy_df).lazy()

    def write_table(
        self,
        source_df: Any,
        logical_name: str,
        write_spec: WriteSpec,
    ) -> TableVersionInfo:
        """Write source_df as a new versioned Parquet snapshot following write_spec."""
        if write_spec.strategy not in self.capabilities():
            raise UnsupportedWriteStrategyError(
                f"LocalTableStore does not support strategy '{write_spec.strategy}'."
            )

        identifier = self.resolve_table_identifier(logical_name)
        table_dir = self._table_dir(identifier)
        table_dir.mkdir(parents=True, exist_ok=True)

        versions = self._read_versions(identifier)
        next_version = (versions[-1].version + 1) if versions else 1
        commit_timestamp = self._clock()
        incoming_df = materialize_polars_dataframe(source_df)

        existing_df: pl.DataFrame | None = None
        if versions:
            existing_df = pl.read_parquet(
                self._snapshot_path(identifier, versions[-1].version)
            )

        if write_spec.strategy == WriteStrategy.OVERWRITE or existing_df is None:
            stamped_incoming_df = apply_insert_audit_columns(
                incoming_df, write_spec.audit_columns, commit_timestamp
            )
            final_df = stamped_incoming_df
            delta_df = stamped_incoming_df
        elif write_spec.strategy == WriteStrategy.APPEND:
            stamped_incoming_df = apply_insert_audit_columns(
                incoming_df, write_spec.audit_columns, commit_timestamp
            )
            final_df = pl.concat(
                [existing_df, stamped_incoming_df], how="diagonal_relaxed"
            )
            delta_df = stamped_incoming_df
        elif write_spec.strategy == WriteStrategy.PARTITION_OVERWRITE:
            stamped_incoming_df = apply_insert_audit_columns(
                incoming_df, write_spec.audit_columns, commit_timestamp
            )
            retained_df = filter_existing_rows_for_partition_overwrite(
                existing_df, stamped_incoming_df, write_spec
            )
            final_df = pl.concat(
                [retained_df, stamped_incoming_df], how="diagonal_relaxed"
            )
            delta_df = stamped_incoming_df
        else:
            final_df = merge_upsert_dataframes(
                existing_df, incoming_df, write_spec, commit_timestamp
            )
            delta_df = apply_insert_audit_columns(
                incoming_df, write_spec.audit_columns, commit_timestamp
            )

        final_df.write_parquet(self._snapshot_path(identifier, next_version))
        delta_df.write_parquet(self._delta_path(identifier, next_version))

        version_info = TableVersionInfo(
            version=next_version,
            timestamp=commit_timestamp,
            operation=write_spec.strategy.value.upper(),
            row_count=final_df.height,
        )
        versions.append(version_info)
        self._write_versions(identifier, versions)
        return version_info


def create_local_table_store(
    platform_config: PlatformConfig,
    environment: str | None = None,
) -> LocalTableStore:
    """Plugin entry-point factory for instantiating LocalTableStore."""
    return LocalTableStore(platform_config=platform_config, environment=environment)
