"""MotherDuck, DuckLake, and DuckDB Iceberg REST TableStore implementation."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import narwhals as nw
import pyarrow as pa

from dataplatform.adapter_motherduck.catalog_config import (
    MotherDuckAdapterOptions,
    MotherDuckCatalogMode,
)
from dataplatform.adapter_motherduck.sql_builder import (
    build_ducklake_attach_sql,
    build_ducklake_merge_sql,
    build_iceberg_rest_attach_sql,
    build_partition_delete_sql,
    escape_sql_literal,
    quote_sql_identifier,
    quote_table_fqn,
)
from dataplatform.core.exceptions import (
    SecretNotFoundError,
    TableNotFoundError,
    UnsupportedWriteStrategyError,
)
from dataplatform.core.logger import get_logger
from dataplatform.core.platform_config import (
    PlatformConfig,
    TableIdentifier,
    resolve_table_identifier,
)
from dataplatform.core.secret_provider import (
    EnvironmentSecretProvider,
    SecretProvider,
)
from dataplatform.core.table_store import (
    AuditColumnsConfig,
    TableVersionInfo,
    WriteSpec,
    WriteStrategy,
)

logger = get_logger(__name__)

DUCKLAKE_SUPPORTED_STRATEGIES: frozenset[WriteStrategy] = frozenset({
    WriteStrategy.APPEND,
    WriteStrategy.OVERWRITE,
    WriteStrategy.PARTITION_OVERWRITE,
    WriteStrategy.UPSERT_KEYS,
})

ICEBERG_REST_SUPPORTED_STRATEGIES: frozenset[WriteStrategy] = frozenset({
    WriteStrategy.APPEND,
    WriteStrategy.OVERWRITE,
    WriteStrategy.PARTITION_OVERWRITE,
})


def materialize_arrow_table(source_df: Any) -> pa.Table:
    """Convert any Arrow, DuckDB, Polars, or Narwhals frame to a PyArrow Table."""
    if isinstance(source_df, pa.Table):
        return source_df
    if isinstance(source_df, duckdb.DuckDBPyRelation):
        return source_df.to_arrow_table()
    if isinstance(source_df, nw.DataFrame):
        return source_df.to_arrow()
    if isinstance(source_df, nw.LazyFrame):
        return source_df.collect().to_arrow()

    wrapped = nw.from_native(source_df)
    if isinstance(wrapped, nw.LazyFrame):
        return wrapped.collect().to_arrow()
    return wrapped.to_arrow()


class MotherDuckTableStore:
    """TableStore backed by DuckDB / MotherDuck, DuckLake, or Iceberg REST."""

    def __init__(
        self,
        platform_config: PlatformConfig,
        *,
        environment: str | None = None,
        options: MotherDuckAdapterOptions | None = None,
        connection: duckdb.DuckDBPyConnection | None = None,
        secret_provider: SecretProvider | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._platform_config = platform_config
        self._environment, env_config = platform_config.get_environment_config(
            environment
        )
        self._options = options or MotherDuckAdapterOptions.model_validate(
            env_config.adapter_options
        )
        self._secret_provider = secret_provider or EnvironmentSecretProvider()
        self._clock = clock or (lambda: datetime.now(UTC))
        self._attached_catalogs: set[str] = set()
        self._view_counter = 0
        self._owns_connection = connection is None
        self._connection = connection or self._open_connection()

    def _open_connection(self) -> duckdb.DuckDBPyConnection:
        database_target = self._options.database
        config: dict[str, str | bool | int | float | list[str]] = {}
        if database_target.startswith("md:"):
            try:
                config["motherduck_token"] = self._secret_provider.get_secret(
                    self._options.token_env_var
                )
            except SecretNotFoundError:
                pass

        connection = duckdb.connect(database_target, config=config)
        if self._options.mode == MotherDuckCatalogMode.DUCKLAKE:
            connection.sql("INSTALL ducklake; LOAD ducklake;")
        elif self._options.mode == MotherDuckCatalogMode.ICEBERG_REST:
            connection.sql("INSTALL iceberg; LOAD iceberg;")
        return connection

    @property
    def connection(self) -> duckdb.DuckDBPyConnection:
        """Return the underlying DuckDB connection."""
        return self._connection

    @property
    def options(self) -> MotherDuckAdapterOptions:
        """Return the active MotherDuckAdapterOptions."""
        return self._options

    def close(self) -> None:
        """Close the DuckDB connection if owned by this TableStore."""
        if self._owns_connection:
            self._connection.close()

    def __enter__(self) -> MotherDuckTableStore:
        return self

    def __exit__(self, *_exc_info: object) -> None:
        self.close()

    def capabilities(self) -> frozenset[WriteStrategy]:
        """Return WriteStrategy modes supported for the active catalog backend."""
        if self._options.mode == MotherDuckCatalogMode.ICEBERG_REST:
            return ICEBERG_REST_SUPPORTED_STRATEGIES
        return DUCKLAKE_SUPPORTED_STRATEGIES

    def resolve_table_identifier(self, logical_name: str) -> TableIdentifier:
        """Resolve a logical medallion table name for the active environment."""
        return resolve_table_identifier(
            logical_name=logical_name,
            platform_config=self._platform_config,
            environment=self._environment,
        )

    def ensure_catalog_attached(self, catalog: str) -> None:
        """Attach a resolved catalog to the connection on first use."""
        if catalog in self._attached_catalogs:
            return

        existing_databases = {
            str(row[0])
            for row in self._connection.sql(
                "SELECT database_name FROM duckdb_databases()"
            ).fetchall()
        }
        if catalog in existing_databases:
            self._attached_catalogs.add(catalog)
            return

        if self._options.mode == MotherDuckCatalogMode.DUCKLAKE:
            self._attach_ducklake_catalog(catalog)
        elif self._options.mode == MotherDuckCatalogMode.ICEBERG_REST:
            self._attach_iceberg_rest_catalog(catalog)
        else:
            attach_target = self._options.catalog_attachments.get(
                catalog, f"md:{catalog}"
            )
            self._connection.sql(
                f"ATTACH IF NOT EXISTS '{escape_sql_literal(attach_target)}' "
                f"AS {quote_sql_identifier(catalog)}"
            )

        self._attached_catalogs.add(catalog)

    def _attach_ducklake_catalog(self, catalog: str) -> None:
        if catalog in self._options.catalog_attachments:
            metadata_uri = self._options.catalog_attachments[catalog]
            data_path = self._options.ducklake_data_path
        elif self._options.ducklake_metadata_uri:
            base_uri = self._options.ducklake_metadata_uri
            if "{catalog}" in base_uri:
                metadata_uri = base_uri.format(catalog=catalog)
            else:
                metadata_uri = base_uri
            data_path = (
                self._options.ducklake_data_path.format(catalog=catalog)
                if self._options.ducklake_data_path
                and "{catalog}" in self._options.ducklake_data_path
                else self._options.ducklake_data_path
            )
        else:
            raise ValueError(
                f"Cannot attach DuckLake catalog '{catalog}': set "
                "'ducklake_metadata_uri' or 'catalog_attachments' in adapter_options."
            )

        if data_path and not data_path.startswith((
            "s3://",
            "gs://",
            "az://",
            "abfss://",
        )):
            Path(data_path).expanduser().mkdir(parents=True, exist_ok=True)

        attach_sql = build_ducklake_attach_sql(
            catalog_alias=catalog,
            metadata_uri=metadata_uri,
            data_path=data_path,
        )
        self._connection.sql(attach_sql)

    def _attach_iceberg_rest_catalog(self, catalog: str) -> None:
        secret_name: str | None = None
        if self._options.iceberg_token_env_var:
            try:
                token = self._secret_provider.get_secret(
                    self._options.iceberg_token_env_var
                )
            except SecretNotFoundError:
                token = None
            if token:
                secret_name = f"__dp_iceberg_secret_{catalog}"
                self._connection.sql(
                    f"CREATE OR REPLACE SECRET {quote_sql_identifier(secret_name)} ("
                    "TYPE ICEBERG, "
                    f"TOKEN '{escape_sql_literal(token)}'"
                    ")"
                )

        endpoint = self._options.catalog_attachments.get(
            catalog, self._options.iceberg_endpoint
        )
        if not endpoint:
            raise ValueError(f"Missing Iceberg REST endpoint for catalog '{catalog}'.")
        attach_sql = build_iceberg_rest_attach_sql(
            catalog_alias=catalog,
            endpoint=endpoint,
            warehouse=self._options.iceberg_warehouse or catalog,
            secret_name=secret_name,
            access_delegation_mode=self._options.iceberg_access_delegation_mode,
        )
        self._connection.sql(attach_sql)

    def _next_source_view_name(self) -> str:
        self._view_counter += 1
        return f"__dp_md_source_{self._view_counter}"

    def table_exists(self, logical_name: str) -> bool:
        """Return True when the resolved table exists in the attached catalog."""
        identifier = self.resolve_table_identifier(logical_name)
        self.ensure_catalog_attached(identifier.catalog)
        rows = self._connection.sql(
            "SELECT 1 FROM information_schema.tables "
            f"WHERE table_catalog = '{escape_sql_literal(identifier.catalog)}' "
            f"AND table_schema = '{escape_sql_literal(identifier.schema)}' "
            f"AND table_name = '{escape_sql_literal(identifier.table)}' "
            "LIMIT 1"
        ).fetchall()
        return len(rows) > 0

    def list_tables(self, catalog: str, schema: str) -> list[str]:
        """List table names within a logical catalog and schema."""
        resolved = self.resolve_table_identifier(f"{catalog}.{schema}._placeholder")
        self.ensure_catalog_attached(resolved.catalog)
        rows = self._connection.sql(
            "SELECT table_name FROM information_schema.tables "
            f"WHERE table_catalog = '{escape_sql_literal(resolved.catalog)}' "
            f"AND table_schema = '{escape_sql_literal(resolved.schema)}' "
            "ORDER BY table_name"
        ).fetchall()
        return [str(row[0]) for row in rows]

    def get_latest_version(self, logical_name: str) -> int | None:
        """Return the latest DuckLake snapshot ID if the table exists, else None."""
        identifier = self.resolve_table_identifier(logical_name)
        if not self.table_exists(logical_name):
            return None
        if self._options.mode != MotherDuckCatalogMode.DUCKLAKE:
            return None

        rows = self._connection.sql(
            "SELECT MAX(snapshot_id) FROM "
            f"ducklake_snapshots('{escape_sql_literal(identifier.catalog)}')"
        ).fetchall()
        if not rows or rows[0][0] is None:
            return None
        return int(rows[0][0])

    def read_table(
        self,
        logical_name: str,
        starting_version: int | None = None,
    ) -> nw.LazyFrame[Any]:
        """Read a table lazily, or DuckLake table_changes after starting_version."""
        identifier = self.resolve_table_identifier(logical_name)
        if not self.table_exists(logical_name):
            raise TableNotFoundError(
                f"Table '{identifier.fully_qualified_name}' does not exist."
            )

        fqn = quote_table_fqn(identifier.catalog, identifier.schema, identifier.table)
        if starting_version is None:
            relation = self._connection.sql(f"SELECT * FROM {fqn}")
            return nw.from_native(relation)

        if self._options.mode != MotherDuckCatalogMode.DUCKLAKE:
            raise UnsupportedWriteStrategyError(
                "Incremental change-feed reads require MotherDuckCatalogMode.DUCKLAKE."
            )

        latest_version = self.get_latest_version(logical_name)
        if latest_version is None or latest_version <= starting_version:
            empty_rel = self._connection.sql(f"SELECT * FROM {fqn} LIMIT 0")
            return nw.from_native(empty_rel)

        start_snapshot = starting_version + 1
        changes_rel = self._connection.sql(
            "SELECT * FROM ducklake_table_changes("
            f"'{escape_sql_literal(identifier.catalog)}', "
            f"'{escape_sql_literal(identifier.schema)}', "
            f"'{escape_sql_literal(identifier.table)}', "
            f"{start_snapshot}, {latest_version})"
        )
        return nw.from_native(changes_rel)

    def _build_audit_select_sql(
        self,
        source_view: str,
        columns: list[str],
        audit_columns: AuditColumnsConfig,
        commit_timestamp: datetime,
    ) -> str:
        audit_names = (
            {audit_columns.created_column, audit_columns.modified_column}
            if audit_columns.enabled
            else set()
        )
        business_cols = [col for col in columns if col not in audit_names]
        select_items = [quote_sql_identifier(col) for col in business_cols]
        if audit_columns.enabled:
            ts_literal = (
                f"CAST('{escape_sql_literal(commit_timestamp.isoformat())}' "
                "AS TIMESTAMPTZ)"
            )
            select_items.append(
                f"{ts_literal} AS {quote_sql_identifier(audit_columns.created_column)}"
            )
            select_items.append(
                f"{ts_literal} AS {quote_sql_identifier(audit_columns.modified_column)}"
            )
        return (
            f"SELECT {', '.join(select_items)} FROM {quote_sql_identifier(source_view)}"
        )

    def write_table(
        self,
        source_df: Any,
        logical_name: str,
        write_spec: WriteSpec,
    ) -> TableVersionInfo:
        """Persist source_df to DuckLake / MotherDuck / Iceberg REST per write_spec."""
        if write_spec.strategy not in self.capabilities():
            raise UnsupportedWriteStrategyError(
                f"MotherDuckTableStore ({self._options.mode.value}) does not support "
                f"WriteStrategy.{write_spec.strategy.name}. Use PARTITION_OVERWRITE "
                "for Iceberg REST or switch to DuckLake / adapter_daft for upserts."
            )

        identifier = self.resolve_table_identifier(logical_name)
        self.ensure_catalog_attached(identifier.catalog)

        schema_fqn = (
            f"{quote_sql_identifier(identifier.catalog)}."
            f"{quote_sql_identifier(identifier.schema)}"
        )
        self._connection.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_fqn}")

        fqn = quote_table_fqn(identifier.catalog, identifier.schema, identifier.table)
        arrow_table = materialize_arrow_table(source_df)
        source_view = self._next_source_view_name()
        commit_timestamp = self._clock()
        exists = self.table_exists(logical_name)

        self._connection.register(source_view, arrow_table)
        try:
            select_sql = self._build_audit_select_sql(
                source_view=source_view,
                columns=list(arrow_table.column_names),
                audit_columns=write_spec.audit_columns,
                commit_timestamp=commit_timestamp,
            )

            if write_spec.strategy == WriteStrategy.OVERWRITE or not exists:
                self._connection.sql(f"CREATE OR REPLACE TABLE {fqn} AS {select_sql}")
            elif write_spec.strategy == WriteStrategy.APPEND:
                self._connection.sql(f"INSERT INTO {fqn} {select_sql}")
            elif write_spec.strategy == WriteStrategy.PARTITION_OVERWRITE:
                delete_sql = build_partition_delete_sql(
                    target_fqn=fqn,
                    source_view=source_view,
                    partition_columns=write_spec.partition_columns,
                    partition_filter_sql=write_spec.partition_filter_sql,
                )
                self._connection.sql(delete_sql)
                self._connection.sql(f"INSERT INTO {fqn} {select_sql}")
            else:
                audit_names = (
                    {
                        write_spec.audit_columns.created_column,
                        write_spec.audit_columns.modified_column,
                    }
                    if write_spec.audit_columns.enabled
                    else set()
                )
                business_columns = [
                    col for col in arrow_table.column_names if col not in audit_names
                ]
                merge_sql = build_ducklake_merge_sql(
                    target_fqn=fqn,
                    source_view=source_view,
                    key_columns=write_spec.key_columns,
                    business_columns=business_columns,
                    audit_columns=write_spec.audit_columns,
                    commit_timestamp=commit_timestamp,
                )
                self._connection.sql(merge_sql)
        finally:
            self._connection.unregister(source_view)

        version = self.get_latest_version(logical_name) or 1
        row_count_rows = self._connection.sql(f"SELECT COUNT(*) FROM {fqn}").fetchall()
        row_count = int(row_count_rows[0][0]) if row_count_rows else None
        logger.info(
            "Committed %s to %s (version=%s, rows=%s).",
            write_spec.strategy.value,
            identifier.fully_qualified_name,
            version,
            row_count,
        )
        return TableVersionInfo(
            version=version,
            timestamp=commit_timestamp,
            operation=write_spec.strategy.value.upper(),
            row_count=row_count,
        )


def create_motherduck_table_store(
    platform_config: PlatformConfig,
    environment: str | None = None,
) -> MotherDuckTableStore:
    """Plugin entry-point factory for instantiating MotherDuckTableStore."""
    return MotherDuckTableStore(
        platform_config=platform_config,
        environment=environment,
    )
