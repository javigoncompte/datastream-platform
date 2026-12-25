"""Daft and PyIceberg v2 TableStore implementation with narwhals-daft support."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from datetime import UTC, date, datetime
from typing import Any

import daft
import narwhals as nw
import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchNamespaceError, NoSuchTableError
from pyiceberg.table import Table as IcebergTable

from dataplatform.adapter_daft.catalog_config import (
    DaftAdapterOptions,
    build_daft_catalog,
    build_pyiceberg_catalog,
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

DAFT_SUPPORTED_STRATEGIES: frozenset[WriteStrategy] = frozenset({
    WriteStrategy.APPEND,
    WriteStrategy.OVERWRITE,
    WriteStrategy.PARTITION_OVERWRITE,
    WriteStrategy.UPSERT_KEYS,
})


def materialize_arrow_table(source_df: Any) -> pa.Table:
    """Convert any Daft, Arrow, Polars, or Narwhals frame to a PyArrow Table."""
    if isinstance(source_df, pa.Table):
        return source_df
    if isinstance(source_df, daft.DataFrame):
        return source_df.to_arrow()
    if isinstance(source_df, nw.DataFrame):
        return source_df.to_arrow()
    if isinstance(source_df, nw.LazyFrame):
        return source_df.collect().to_arrow()

    wrapped = nw.from_native(source_df)
    if isinstance(wrapped, nw.LazyFrame):
        return wrapped.collect().to_arrow()
    return wrapped.to_arrow()


def stamp_arrow_audit_columns(
    arrow_table: pa.Table,
    audit_columns: AuditColumnsConfig,
    commit_timestamp: datetime,
) -> pa.Table:
    """Attach UTC microsecond created/modified audit columns to an Arrow table."""
    if not audit_columns.enabled:
        return arrow_table

    row_count = arrow_table.num_rows
    ts_type = pa.timestamp("us", tz="UTC")
    ts_array = pa.array([commit_timestamp] * row_count, type=ts_type)

    updated = arrow_table
    for audit_col in (audit_columns.created_column, audit_columns.modified_column):
        if audit_col in updated.column_names:
            col_index = updated.column_names.index(audit_col)
            updated = updated.set_column(col_index, audit_col, ts_array)
        else:
            updated = updated.append_column(audit_col, ts_array)
    return updated


def format_sql_literal(value: Any) -> str:
    """Format a Python scalar into a SQL literal for Daft overwrite_filter."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, (datetime, date)):
        escaped = value.isoformat().replace("'", "''")
        return f"'{escaped}'"
    escaped = str(value).replace("'", "''")
    return f"'{escaped}'"


def build_partition_overwrite_filter(
    incoming_table: pa.Table,
    partition_columns: Sequence[str],
    partition_filter_sql: str | None,
) -> str:
    """Build a Daft SQL overwrite_filter from explicit SQL or partition cols."""
    if partition_filter_sql:
        return partition_filter_sql

    if not partition_columns:
        raise ValueError(
            "PARTITION_OVERWRITE requires partition_columns or partition_filter_sql."
        )

    missing = [
        col for col in partition_columns if col not in incoming_table.column_names
    ]
    if missing:
        raise ValueError(f"Incoming frame is missing partition columns: {missing}.")

    distinct_tuples: set[tuple[Any, ...]] = set()
    columns_py = [incoming_table[col].to_pylist() for col in partition_columns]
    for row_values in zip(*columns_py, strict=True):
        distinct_tuples.add(row_values)

    if not distinct_tuples:
        return "1 = 0"

    row_predicates: list[str] = []
    for values in sorted(distinct_tuples, key=lambda item: tuple(str(v) for v in item)):
        terms: list[str] = []
        for col_name, val in zip(partition_columns, values, strict=True):
            if val is None:
                terms.append(f"{col_name} IS NULL")
            else:
                terms.append(f"{col_name} = {format_sql_literal(val)}")
        row_predicates.append("(" + " AND ".join(terms) + ")")

    return " OR ".join(row_predicates)


def prepare_upsert_delta_arrow(
    existing_table: pa.Table,
    incoming_table: pa.Table,
    key_columns: Sequence[str],
    audit_columns: AuditColumnsConfig,
    commit_timestamp: datetime,
) -> pa.Table:
    """Compute changed and new rows preserving created_date with NULL-safe diffing."""
    audit_names = (
        {audit_columns.created_column, audit_columns.modified_column}
        if audit_columns.enabled
        else set()
    )
    business_cols = [
        col for col in incoming_table.column_names if col not in audit_names
    ]
    key_set = set(key_columns)
    comparable_cols = [col for col in business_cols if col not in key_set]

    existing_rows_by_key: dict[tuple[Any, ...], dict[str, Any]] = {}
    for row in existing_table.to_pylist():
        key_tuple = tuple(row[key] for key in key_columns)
        existing_rows_by_key[key_tuple] = row

    delta_rows: list[dict[str, Any]] = []
    for incoming_row in incoming_table.to_pylist():
        key_tuple = tuple(incoming_row[key] for key in key_columns)
        existing_row = existing_rows_by_key.get(key_tuple)

        if existing_row is None:
            record = {col: incoming_row[col] for col in business_cols}
            if audit_columns.enabled:
                record[audit_columns.created_column] = commit_timestamp
                record[audit_columns.modified_column] = commit_timestamp
            delta_rows.append(record)
            continue

        row_changed = any(
            existing_row.get(col) != incoming_row.get(col) for col in comparable_cols
        )
        if not row_changed:
            continue

        record = {col: incoming_row[col] for col in business_cols}
        if audit_columns.enabled:
            preserved_created = (
                existing_row.get(audit_columns.created_column) or commit_timestamp
            )
            record[audit_columns.created_column] = preserved_created
            record[audit_columns.modified_column] = commit_timestamp
        delta_rows.append(record)

    schema_fields: list[pa.Field[Any]] = [
        incoming_table.schema.field(col) for col in business_cols
    ]
    if audit_columns.enabled:
        ts_type = pa.timestamp("us", tz="UTC")
        schema_fields.append(pa.field(audit_columns.created_column, ts_type))
        schema_fields.append(pa.field(audit_columns.modified_column, ts_type))

    target_schema = pa.schema(schema_fields)
    if not delta_rows:
        return target_schema.empty_table()
    return pa.Table.from_pylist(delta_rows, schema=target_schema)


class DaftTableStore:
    """TableStore backed by Daft and PyIceberg v2 returning narwhals-daft frames."""

    def __init__(
        self,
        platform_config: PlatformConfig,
        *,
        environment: str | None = None,
        options: DaftAdapterOptions | None = None,
        pyiceberg_catalog: Catalog | None = None,
        secret_provider: SecretProvider | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._platform_config = platform_config
        self._environment, env_config = platform_config.get_environment_config(
            environment
        )
        self._options = options or DaftAdapterOptions.model_validate(
            env_config.adapter_options
        )
        self._secret_provider = secret_provider or EnvironmentSecretProvider()
        self._clock = clock or (lambda: datetime.now(UTC))
        self._catalog: Catalog | None = pyiceberg_catalog
        self._daft_catalog: daft.Catalog | None = None

    @property
    def options(self) -> DaftAdapterOptions:
        """Return the active DaftAdapterOptions."""
        return self._options

    @property
    def pyiceberg_catalog(self) -> Catalog:
        """Lazily initialize and return the PyIceberg Catalog."""
        if self._catalog is None:
            self._catalog = build_pyiceberg_catalog(
                self._options, self._secret_provider
            )
        return self._catalog

    @property
    def daft_catalog(self) -> daft.Catalog:
        """Lazily initialize and return the Daft Catalog wrapper."""
        if self._daft_catalog is None:
            self._daft_catalog = build_daft_catalog(
                self._options, self.pyiceberg_catalog
            )
        return self._daft_catalog

    def capabilities(self) -> frozenset[WriteStrategy]:
        """Return WriteStrategy modes supported by DaftTableStore."""
        return DAFT_SUPPORTED_STRATEGIES

    def resolve_table_identifier(self, logical_name: str) -> TableIdentifier:
        """Resolve a logical medallion table name for the active environment."""
        return resolve_table_identifier(
            logical_name=logical_name,
            platform_config=self._platform_config,
            environment=self._environment,
        )

    def _iceberg_namespace(self, identifier: TableIdentifier) -> tuple[str, str]:
        return (identifier.catalog, identifier.schema)

    def _iceberg_identifier(self, identifier: TableIdentifier) -> tuple[str, str, str]:
        return (identifier.catalog, identifier.schema, identifier.table)

    def _load_iceberg_table(self, logical_name: str) -> IcebergTable:
        identifier = self.resolve_table_identifier(logical_name)
        try:
            return self.pyiceberg_catalog.load_table(
                self._iceberg_identifier(identifier)
            )
        except NoSuchTableError as exc:
            raise TableNotFoundError(
                f"Iceberg table '{identifier.fully_qualified_name}' does not exist."
            ) from exc

    def table_exists(self, logical_name: str) -> bool:
        """Return True when the resolved Iceberg table exists in the catalog."""
        identifier = self.resolve_table_identifier(logical_name)
        return bool(
            self.pyiceberg_catalog.table_exists(self._iceberg_identifier(identifier))
        )

    def list_tables(self, catalog: str, schema: str) -> list[str]:
        """List table names within a logical catalog and schema."""
        resolved = self.resolve_table_identifier(f"{catalog}.{schema}._placeholder")
        namespace = self._iceberg_namespace(resolved)
        try:
            identifiers = self.pyiceberg_catalog.list_tables(namespace)
        except NoSuchNamespaceError:
            return []
        return sorted(str(table_id[-1]) for table_id in identifiers)

    def get_latest_version(self, logical_name: str) -> int | None:
        """Return the current Iceberg snapshot_id, or None when table is missing."""
        if not self.table_exists(logical_name):
            return None
        table = self._load_iceberg_table(logical_name)
        table.refresh()
        current_snapshot = table.current_snapshot()
        if current_snapshot is None:
            return None
        return int(current_snapshot.snapshot_id)

    def read_table(
        self,
        logical_name: str,
        starting_version: int | None = None,
    ) -> nw.LazyFrame[Any]:
        """Read an Iceberg table lazily as a narwhals-daft LazyFrame."""
        table = self._load_iceberg_table(logical_name)
        table.refresh()

        if starting_version is None:
            daft_df = daft.read_iceberg(table)
            return nw.from_native(daft_df)

        current_snapshot = table.current_snapshot()
        if (
            current_snapshot is None
            or int(current_snapshot.snapshot_id) == starting_version
        ):
            empty_daft_df = daft.read_iceberg(table).limit(0)
            return nw.from_native(empty_daft_df)

        # Iceberg v2 snapshot diff: scan rows added or changed since starting_version.
        previous_arrow = table.scan(snapshot_id=starting_version).to_arrow()
        current_arrow = table.scan().to_arrow()
        if previous_arrow.num_rows == 0:
            return nw.from_native(daft.from_arrow(current_arrow))

        # Return newly added/modified rows since starting_version snapshot.
        prev_row_set = {tuple(row.items()) for row in previous_arrow.to_pylist()}
        delta_rows = [
            row
            for row in current_arrow.to_pylist()
            if tuple(row.items()) not in prev_row_set
        ]
        if not delta_rows:
            delta_arrow = current_arrow.schema.empty_table()
        else:
            delta_arrow = pa.Table.from_pylist(delta_rows, schema=current_arrow.schema)
        return nw.from_native(daft.from_arrow(delta_arrow))

    def _ensure_iceberg_table(
        self,
        identifier: TableIdentifier,
        arrow_schema: pa.Schema,
    ) -> tuple[IcebergTable, bool]:
        iceberg_id = self._iceberg_identifier(identifier)
        if self.pyiceberg_catalog.table_exists(iceberg_id):
            table = self.pyiceberg_catalog.load_table(iceberg_id)
            table.refresh()
            return table, True

        self.pyiceberg_catalog.create_namespace_if_not_exists((identifier.catalog,))
        self.pyiceberg_catalog.create_namespace_if_not_exists(
            self._iceberg_namespace(identifier)
        )
        table = self.pyiceberg_catalog.create_table(
            identifier=iceberg_id,
            schema=arrow_schema,
            properties={"format-version": str(self._options.format_version)},
        )
        return table, False

    def write_table(
        self,
        source_df: Any,
        logical_name: str,
        write_spec: WriteSpec,
    ) -> TableVersionInfo:
        """Persist source_df to Iceberg v2 via Daft or PyIceberg upsert."""
        if write_spec.strategy not in self.capabilities():
            raise UnsupportedWriteStrategyError(
                "DaftTableStore does not support "
                f"WriteStrategy.{write_spec.strategy.name}."
            )

        identifier = self.resolve_table_identifier(logical_name)
        commit_timestamp = self._clock()
        raw_arrow = materialize_arrow_table(source_df)
        stamped_arrow = stamp_arrow_audit_columns(
            raw_arrow, write_spec.audit_columns, commit_timestamp
        )

        iceberg_table, existed = self._ensure_iceberg_table(
            identifier, stamped_arrow.schema
        )

        if write_spec.strategy == WriteStrategy.OVERWRITE or not existed:
            daft.from_arrow(stamped_arrow).write_iceberg(
                iceberg_table, mode="overwrite"
            )
        elif write_spec.strategy == WriteStrategy.APPEND:
            daft.from_arrow(stamped_arrow).write_iceberg(iceberg_table, mode="append")
        elif write_spec.strategy == WriteStrategy.PARTITION_OVERWRITE:
            overwrite_filter = build_partition_overwrite_filter(
                incoming_table=stamped_arrow,
                partition_columns=write_spec.partition_columns,
                partition_filter_sql=write_spec.partition_filter_sql,
            )
            daft.from_arrow(stamped_arrow).write_iceberg(
                iceberg_table,
                mode="overwrite",
                overwrite_filter=overwrite_filter,
            )
        else:
            existing_arrow = iceberg_table.scan().to_arrow()
            delta_arrow = prepare_upsert_delta_arrow(
                existing_table=existing_arrow,
                incoming_table=raw_arrow,
                key_columns=write_spec.key_columns,
                audit_columns=write_spec.audit_columns,
                commit_timestamp=commit_timestamp,
            )
            if delta_arrow.num_rows > 0:
                iceberg_table.refresh()
                iceberg_table.upsert(
                    delta_arrow,
                    join_cols=list(write_spec.key_columns),
                )

        iceberg_table.refresh()
        current_snapshot = iceberg_table.current_snapshot()
        version = int(current_snapshot.snapshot_id) if current_snapshot else 0
        final_arrow = iceberg_table.scan().to_arrow()
        row_count = final_arrow.num_rows
        logger.info(
            "Committed %s to Iceberg v2 table %s (snapshot=%s, rows=%s).",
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


def create_daft_table_store(
    platform_config: PlatformConfig,
    environment: str | None = None,
) -> DaftTableStore:
    """Plugin entry-point factory for instantiating DaftTableStore."""
    return DaftTableStore(
        platform_config=platform_config,
        environment=environment,
    )
