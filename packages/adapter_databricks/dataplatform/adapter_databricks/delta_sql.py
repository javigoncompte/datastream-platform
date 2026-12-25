"""Pure Delta Lake SQL predicate builders and merge configuration models."""

from __future__ import annotations

from collections.abc import Collection, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from enum import StrEnum
from typing import Any


class DeltaDeleteMode(StrEnum):
    """Delete semantics for Delta MERGE operations."""

    HARD = "hard"
    SOFT = "soft"
    NONE = "none"


@dataclass(frozen=True)
class DeltaMergeConfig:
    """Advanced configuration for Delta MERGE operations."""

    join_fields: tuple[str, ...]
    update_condition: str | None = None
    delete_mode: DeltaDeleteMode = DeltaDeleteMode.NONE
    ignore_null_updates: bool = False
    columns_to_ignore: tuple[str, ...] = ()


def quote_delta_column(column_name: str) -> str:
    """Safely backtick-quote a Delta SQL column identifier."""
    escaped = column_name.replace("`", "``")
    return f"`{escaped}`"


def build_merge_condition(key_columns: Sequence[str]) -> str:
    """Build a Delta MERGE join predicate across business key columns."""
    if not key_columns:
        raise ValueError("key_columns must be non-empty for Delta MERGE.")
    return " AND ".join(
        f"target.{quote_delta_column(key)} = source.{quote_delta_column(key)}"
        for key in key_columns
    )


def build_null_safe_change_predicate(
    source_columns: Sequence[str],
    key_columns: Collection[str],
    audit_columns: Collection[str] = (),
    *,
    ignore_null_updates: bool = False,
) -> str:
    """Build a NULL-safe Delta SQL change predicate excluding keys and audit cols."""
    excluded = set(key_columns) | set(audit_columns)
    comparable = [col for col in source_columns if col not in excluded]
    if not comparable:
        return "false"

    if ignore_null_updates:
        terms = [
            f"(source.{quote_delta_column(col)} IS NOT NULL "
            f"AND NOT (target.{quote_delta_column(col)} <=> "
            f"source.{quote_delta_column(col)}))"
            for col in comparable
        ]
        return " OR ".join(terms)

    terms = [
        f"(target.{quote_delta_column(col)} <=> source.{quote_delta_column(col)})"
        for col in comparable
    ]
    return f"NOT ({' AND '.join(terms)})"


def format_delta_literal(value: Any) -> str:
    """Format a scalar Python value into a Spark/Delta SQL literal."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, (datetime, date)):
        escaped = value.isoformat().replace("'", "''")
        return f"'{escaped}'"
    escaped = str(value).replace("'", "''")
    return f"'{escaped}'"


def build_partition_replace_where(
    partition_rows: Sequence[Sequence[Any]],
    partition_columns: Sequence[str],
    partition_filter_sql: str | None = None,
) -> str:
    """Build a Delta replaceWhere predicate from explicit SQL or distinct partitions."""
    if partition_filter_sql:
        return partition_filter_sql
    if not partition_columns:
        raise ValueError(
            "PARTITION_OVERWRITE requires partition_columns or partition_filter_sql."
        )
    if not partition_rows:
        return "1 = 0"

    predicates: list[str] = []
    for values in partition_rows:
        terms: list[str] = []
        for col_name, val in zip(partition_columns, values, strict=True):
            qcol = quote_delta_column(col_name)
            if val is None:
                terms.append(f"{qcol} IS NULL")
            else:
                terms.append(f"{qcol} = {format_delta_literal(val)}")
        predicates.append("(" + " AND ".join(terms) + ")")
    return " OR ".join(predicates)
