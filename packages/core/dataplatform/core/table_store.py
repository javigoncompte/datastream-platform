"""Engine-agnostic table storage protocol and write specification models."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any, Protocol, runtime_checkable

import narwhals as nw
from pydantic import BaseModel, ConfigDict, Field, model_validator

from dataplatform.core.platform_config import TableIdentifier


class WriteStrategy(StrEnum):
    """Explicit write capabilities supported across open table format adapters."""

    APPEND = "append"
    OVERWRITE = "overwrite"
    PARTITION_OVERWRITE = "partition_overwrite"
    UPSERT_KEYS = "upsert_keys"


class AuditColumnsConfig(BaseModel):
    """Audit timestamp column names managed automatically on table writes."""

    model_config = ConfigDict(extra="forbid")

    enabled: bool = True
    created_column: str = "created_date"
    modified_column: str = "last_modified_date"


class WriteSpec(BaseModel):
    """Declarative write contract passed to any TableStore adapter."""

    model_config = ConfigDict(extra="forbid")

    strategy: WriteStrategy
    key_columns: tuple[str, ...] = ()
    partition_columns: tuple[str, ...] = ()
    partition_filter_sql: str | None = None
    audit_columns: AuditColumnsConfig = Field(default_factory=AuditColumnsConfig)

    @model_validator(mode="after")
    def validate_strategy_requirements(self) -> WriteSpec:
        if self.strategy == WriteStrategy.UPSERT_KEYS and not self.key_columns:
            raise ValueError(
                "WriteStrategy.UPSERT_KEYS requires non-empty key_columns."
            )
        if (
            self.strategy == WriteStrategy.PARTITION_OVERWRITE
            and not self.partition_columns
            and not self.partition_filter_sql
        ):
            raise ValueError(
                "WriteStrategy.PARTITION_OVERWRITE requires partition_columns or "
                "partition_filter_sql."
            )
        return self


class TableVersionInfo(BaseModel):
    """Metadata describing a committed table version."""

    model_config = ConfigDict(extra="forbid")

    version: int
    timestamp: datetime
    operation: str
    row_count: int | None = None


@runtime_checkable
class TableStore(Protocol):
    """Protocol implemented by every engine/catalog storage adapter."""

    def capabilities(self) -> frozenset[WriteStrategy]:
        """Return the set of WriteStrategy modes this adapter supports."""
        ...

    def resolve_table_identifier(self, logical_name: str) -> TableIdentifier:
        """Resolve a logical medallion table name for the active environment."""
        ...

    def table_exists(self, logical_name: str) -> bool:
        """Return True when the physical target table exists."""
        ...

    def list_tables(self, catalog: str, schema: str) -> list[str]:
        """List table names within a logical catalog and schema."""
        ...

    def read_table(
        self,
        logical_name: str,
        starting_version: int | None = None,
    ) -> nw.LazyFrame[Any]:
        """Read a table or incremental versions after starting_version lazily."""
        ...

    def write_table(
        self,
        source_df: Any,
        logical_name: str,
        write_spec: WriteSpec,
    ) -> TableVersionInfo:
        """Persist a native or Narwhals DataFrame/LazyFrame according to write_spec."""
        ...

    def get_latest_version(self, logical_name: str) -> int | None:
        """Return the latest committed version, or None if the table is missing."""
        ...
