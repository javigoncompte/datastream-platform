"""Pure SQL statement builders for DuckLake, MotherDuck, and Iceberg REST."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

from dataplatform.core.table_store import AuditColumnsConfig


def quote_sql_identifier(identifier: str) -> str:
    """Safely double-quote a single DuckDB SQL identifier."""
    escaped = identifier.replace('"', '""')
    return f'"{escaped}"'


def quote_table_fqn(catalog: str, schema: str, table: str) -> str:
    """Format a three-part catalog.schema.table reference with quoted identifiers."""
    return ".".join((
        quote_sql_identifier(catalog),
        quote_sql_identifier(schema),
        quote_sql_identifier(table),
    ))


def escape_sql_literal(value: str) -> str:
    """Escape single quotes inside a SQL string literal."""
    return value.replace("'", "''")


def build_ducklake_attach_sql(
    catalog_alias: str,
    metadata_uri: str,
    *,
    data_path: str | None = None,
) -> str:
    """Build a DuckDB ATTACH statement for a DuckLake catalog."""
    uri = (
        metadata_uri
        if metadata_uri.startswith("ducklake:")
        else f"ducklake:{metadata_uri}"
    )
    alias = quote_sql_identifier(catalog_alias)
    escaped_uri = escape_sql_literal(uri)
    if data_path:
        escaped_path = escape_sql_literal(data_path)
        return (
            f"ATTACH IF NOT EXISTS '{escaped_uri}' AS {alias} "
            f"(DATA_PATH '{escaped_path}')"
        )
    return f"ATTACH IF NOT EXISTS '{escaped_uri}' AS {alias}"


def build_iceberg_rest_attach_sql(
    catalog_alias: str,
    endpoint: str,
    *,
    warehouse: str | None = None,
    secret_name: str | None = None,
    access_delegation_mode: str = "vended_credentials",
) -> str:
    """Build a DuckDB ATTACH ... (TYPE ICEBERG) statement enforcing vended creds."""
    normalized_delegation = access_delegation_mode.strip().lower().replace("-", "_")
    if normalized_delegation == "remote_signing":
        raise ValueError(
            "DuckDB and MotherDuck do not support S3 remote-signing for Iceberg "
            "REST catalogs. Use access_delegation_mode='vended_credentials'."
        )

    alias = quote_sql_identifier(catalog_alias)
    warehouse_target = escape_sql_literal(warehouse or catalog_alias)
    options = [
        "TYPE ICEBERG",
        f"ENDPOINT '{escape_sql_literal(endpoint)}'",
        f"ACCESS_DELEGATION_MODE '{escape_sql_literal(normalized_delegation)}'",
    ]
    if secret_name:
        options.append(f"SECRET {quote_sql_identifier(secret_name)}")
    options_sql = ", ".join(options)
    return f"ATTACH IF NOT EXISTS '{warehouse_target}' AS {alias} ({options_sql})"


def build_ducklake_merge_sql(
    target_fqn: str,
    source_view: str,
    key_columns: Sequence[str],
    business_columns: Sequence[str],
    audit_columns: AuditColumnsConfig,
    commit_timestamp: datetime,
) -> str:
    """Build a NULL-safe SQL MERGE INTO statement preserving created_date."""
    timestamp_iso = escape_sql_literal(commit_timestamp.isoformat())
    timestamp_expr = f"CAST('{timestamp_iso}' AS TIMESTAMPTZ)"

    quoted_keys = [quote_sql_identifier(col) for col in key_columns]
    join_predicate = " AND ".join(
        f"target.{qcol} IS NOT DISTINCT FROM source.{qcol}" for qcol in quoted_keys
    )

    key_set = set(key_columns)
    comparable_cols = [col for col in business_columns if col not in key_set]

    insert_cols = [quote_sql_identifier(col) for col in business_columns]
    insert_vals = [f"source.{quote_sql_identifier(col)}" for col in business_columns]
    if audit_columns.enabled:
        insert_cols.append(quote_sql_identifier(audit_columns.created_column))
        insert_cols.append(quote_sql_identifier(audit_columns.modified_column))
        insert_vals.extend([timestamp_expr, timestamp_expr])

    clauses: list[str] = [
        f"MERGE INTO {target_fqn} AS target",
        f"USING {quote_sql_identifier(source_view)} AS source",
        f"ON {join_predicate}",
    ]

    if comparable_cols:
        change_predicate = " OR ".join(
            f"target.{quote_sql_identifier(col)} IS DISTINCT FROM "
            f"source.{quote_sql_identifier(col)}"
            for col in comparable_cols
        )
        update_assignments = [
            f"{quote_sql_identifier(col)} = source.{quote_sql_identifier(col)}"
            for col in comparable_cols
        ]
        if audit_columns.enabled:
            update_assignments.append(
                f"{quote_sql_identifier(audit_columns.modified_column)} = "
                f"{timestamp_expr}"
            )
        clauses.append(
            f"WHEN MATCHED AND ({change_predicate}) THEN UPDATE SET "
            f"{', '.join(update_assignments)}"
        )

    clauses.append(
        f"WHEN NOT MATCHED THEN INSERT ({', '.join(insert_cols)}) "
        f"VALUES ({', '.join(insert_vals)})"
    )
    return "\n".join(clauses)


def build_partition_delete_sql(
    target_fqn: str,
    source_view: str,
    *,
    partition_columns: Sequence[str] = (),
    partition_filter_sql: str | None = None,
) -> str:
    """Build a partition-scoped DELETE statement for PARTITION_OVERWRITE."""
    if partition_filter_sql:
        return f"DELETE FROM {target_fqn} WHERE ({partition_filter_sql})"

    if not partition_columns:
        raise ValueError(
            "PARTITION_OVERWRITE requires partition_columns or partition_filter_sql."
        )

    quoted_source = quote_sql_identifier(source_view)
    predicate = " AND ".join(
        f"target.{quote_sql_identifier(col)} IS NOT DISTINCT FROM "
        f"part_src.{quote_sql_identifier(col)}"
        for col in partition_columns
    )
    return (
        f"DELETE FROM {target_fqn} AS target "
        f"WHERE EXISTS (SELECT 1 FROM {quoted_source} AS part_src WHERE {predicate})"
    )
