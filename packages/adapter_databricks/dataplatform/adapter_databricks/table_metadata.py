"""Unity Catalog Delta table metadata and TBLPROPERTIES management."""

from __future__ import annotations

import importlib
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any

from dataplatform.core.platform_config import parse_table_identifier


class TablePropertyType(StrEnum):
    """Supported Unity Catalog / Delta TBLPROPERTIES value types."""

    BOOLEAN = "boolean"
    STRING = "string"
    INTEGER = "integer"
    DECIMAL = "decimal"


@dataclass(frozen=True)
class TableProperty:
    """Typed representation of a Unity Catalog table property."""

    key: str
    value: bool | int | float | str
    property_type: TablePropertyType

    def __post_init__(self) -> None:
        if self.property_type == TablePropertyType.BOOLEAN and not isinstance(
            self.value, bool
        ):
            raise ValueError(f"Property '{self.key}' must be boolean.")
        if self.property_type == TablePropertyType.INTEGER and (
            isinstance(self.value, bool) or not isinstance(self.value, int)
        ):
            raise ValueError(f"Property '{self.key}' must be integer.")
        if self.property_type == TablePropertyType.DECIMAL and (
            isinstance(self.value, bool) or not isinstance(self.value, (int, float))
        ):
            raise ValueError(f"Property '{self.key}' must be decimal.")


@dataclass
class TableMetadata:
    """Snapshot of Unity Catalog Delta table metadata, constraints, and properties."""

    table_name: str
    catalog: str
    schema: str
    table: str
    primary_keys: list[str]
    tags: list[str]
    ingestion_pattern: str | None
    location: str
    last_update: datetime | None
    last_operation: str | None
    operation_metrics: dict[str, Any] | None
    properties: dict[str, TableProperty] = field(default_factory=dict)


RESERVED_PROPERTIES: frozenset[str] = frozenset({
    "external",
    "location",
    "owner",
    "provider",
})
INGESTION_PATTERN_KEY = "dataplatform.ingestion.pattern"

COMMON_DELTA_PROPERTIES: dict[str, TablePropertyType] = {
    "delta.appendOnly": TablePropertyType.BOOLEAN,
    "delta.changeDataFeedEnabled": TablePropertyType.BOOLEAN,
    "delta.enableChangeDataFeed": TablePropertyType.BOOLEAN,
    "delta.enableDeletionVectors": TablePropertyType.BOOLEAN,
    "delta.enableRowTracking": TablePropertyType.BOOLEAN,
    "delta.dataSkippingNumIndexedCols": TablePropertyType.INTEGER,
    "delta.deletedFileRetentionDuration": TablePropertyType.STRING,
    "delta.logRetentionDuration": TablePropertyType.STRING,
    "delta.minReaderVersion": TablePropertyType.INTEGER,
    "delta.minWriterVersion": TablePropertyType.INTEGER,
    INGESTION_PATTERN_KEY: TablePropertyType.STRING,
}


class DeltaMetadataProvider:
    """Inspect and manage Unity Catalog Delta table properties and constraints."""

    def __init__(
        self,
        spark: Any,
        table_name: str,
        *,
        delta_table_cls: Any | None = None,
    ) -> None:
        self._spark = spark
        self._identifier = parse_table_identifier(table_name)
        self._table_name = self._identifier.fully_qualified_name
        self._delta_table_cls = delta_table_cls

    def _delta_table(self) -> Any:
        delta_cls = (
            self._delta_table_cls or importlib.import_module("delta.tables").DeltaTable
        )
        return delta_cls.forName(self._spark, self._table_name)

    def get_primary_keys(self) -> list[str]:
        """Read primary key columns from Unity Catalog information_schema."""
        rows = self._spark.sql(
            "SELECT column_name "
            "FROM system.information_schema.key_column_usage AS cu "
            "JOIN system.information_schema.table_constraints AS tc "
            "USING (constraint_catalog, constraint_schema, constraint_name) "
            f"WHERE cu.table_name = '{self._identifier.table.lower()}' "
            "AND tc.constraint_type = 'PRIMARY KEY' "
            f"AND cu.table_catalog = '{self._identifier.catalog}' "
            f"AND cu.table_schema = '{self._identifier.schema}' "
            "ORDER BY ordinal_position"
        ).collect()
        return [str(row.column_name) for row in rows]

    def get_properties(self) -> dict[str, TableProperty]:
        """Read non-reserved TBLPROPERTIES for the table."""
        rows = self._spark.sql(f"SHOW TBLPROPERTIES {self._table_name}").collect()
        properties: dict[str, TableProperty] = {}
        for row in rows:
            key = str(row.key)
            if key.startswith("option.") or key in RESERVED_PROPERTIES:
                continue
            prop_type = COMMON_DELTA_PROPERTIES.get(key, TablePropertyType.STRING)
            raw_val: Any = row.value
            parsed_val: bool | int | float | str
            if prop_type == TablePropertyType.BOOLEAN and isinstance(raw_val, str):
                parsed_val = raw_val.strip().lower() == "true"
            elif prop_type == TablePropertyType.INTEGER and isinstance(raw_val, str):
                parsed_val = int(raw_val)
            elif prop_type == TablePropertyType.DECIMAL and isinstance(raw_val, str):
                parsed_val = float(raw_val)
            else:
                parsed_val = raw_val
            properties[key] = TableProperty(
                key=key, value=parsed_val, property_type=prop_type
            )
        return properties

    def set_property(
        self,
        key: str,
        value: bool | int | float | str,
        property_type: TablePropertyType | None = None,
    ) -> TableProperty:
        """Validate and set a Delta TBLPROPERTY on the Unity Catalog table."""
        if key in RESERVED_PROPERTIES:
            raise ValueError(f"Cannot set reserved property: '{key}'.")
        resolved_type = property_type or COMMON_DELTA_PROPERTIES.get(
            key, TablePropertyType.STRING
        )
        prop = TableProperty(key=key, value=value, property_type=resolved_type)
        escaped_val = str(prop.value).replace("'", "''")
        self._spark.sql(
            f"ALTER TABLE {self._table_name} "
            f"SET TBLPROPERTIES ('{key}' = '{escaped_val}')"
        )
        return prop

    def unset_property(self, key: str) -> None:
        """Unset a non-reserved Delta TBLPROPERTY."""
        if key in RESERVED_PROPERTIES:
            raise ValueError(f"Cannot unset reserved property: '{key}'.")
        self._spark.sql(
            f"ALTER TABLE {self._table_name} UNSET TBLPROPERTIES IF EXISTS ('{key}')"
        )

    def get_metadata(self) -> TableMetadata:
        """Collect comprehensive table metadata, tags, location, and latest commit."""
        properties = self.get_properties()
        ingestion_prop = properties.get(INGESTION_PATTERN_KEY)
        tag_rows = self._spark.sql(
            "SELECT tag_name FROM system.information_schema.table_tags "
            f"WHERE table_name = '{self._identifier.table.lower()}' "
            f"AND catalog_name = '{self._identifier.catalog}' "
            f"AND schema_name = '{self._identifier.schema}'"
        ).collect()

        delta_table = self._delta_table()
        detail_row = delta_table.detail().select("location").first()
        history_row = delta_table.history(1).first()

        return TableMetadata(
            table_name=self._table_name,
            catalog=self._identifier.catalog,
            schema=self._identifier.schema,
            table=self._identifier.table,
            primary_keys=self.get_primary_keys(),
            tags=[str(row.tag_name) for row in tag_rows],
            ingestion_pattern=str(ingestion_prop.value) if ingestion_prop else None,
            location=str(detail_row.location) if detail_row else "",
            last_update=history_row.timestamp if history_row else None,
            last_operation=str(history_row.operation) if history_row else None,
            operation_metrics=history_row.operationMetrics if history_row else None,
            properties=properties,
        )
