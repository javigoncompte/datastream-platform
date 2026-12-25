"""BYO-Bronze ingestion profiles for filtering soft-deleted CDC records."""

from __future__ import annotations

from enum import StrEnum
from typing import Any, TypeVar

import narwhals as nw

from dataplatform.transformation.frame_bridge import (
    from_narwhals_frame,
    to_narwhals_frame,
)

FrameT = TypeVar("FrameT")


class SourceIngestionProfile(StrEnum):
    """Ingestion metadata conventions supported for BYO-Bronze source tables."""

    RAW = "raw"
    FIVETRAN = "fivetran"
    AIRBYTE = "airbyte"
    DEBEZIUM = "debezium"
    CHANGE_FEED = "change_feed"
    LAKEFLOW_CONNECT = "lakeflow_connect"
    ZEROBUS = "zerobus"


DEFAULT_INGESTION_METADATA_COLUMNS: tuple[str, ...] = (
    "_fivetran_deleted",
    "_fivetran_synced",
    "_airbyte_raw_id",
    "_airbyte_extracted_at",
    "_airbyte_meta",
    "_ab_cdc_deleted_at",
    "_ab_cdc_updated_at",
    "__deleted",
    "__op",
    "__source_ts_ms",
    "__START_AT",
    "__END_AT",
    "_change_type",
    "_commit_version",
    "_commit_timestamp",
    "change_type",
)


def build_not_truthy_delete_expression(
    column_name: str,
    dtype: Any,
) -> nw.Expr:
    """Build a null-safe Narwhals predicate keeping non-deleted rows."""
    if dtype == nw.Boolean:
        return nw.col(column_name).is_null() | (~nw.col(column_name))
    if dtype == nw.String:
        normalized = nw.col(column_name).str.strip_chars().str.to_lowercase()
        return nw.col(column_name).is_null() | (
            ~normalized.is_in(["true", "1", "yes"])
        ).fill_null(True)
    return nw.col(column_name).is_null() | (nw.col(column_name) == 0).fill_null(True)


def filter_active_bronze_records(
    source_df: FrameT,
    profile: SourceIngestionProfile = SourceIngestionProfile.RAW,
    *,
    drop_delete_columns: bool = True,
) -> FrameT:
    """Filter soft-deleted or preimage Bronze rows using the source CDC profile."""
    if profile in {SourceIngestionProfile.RAW, SourceIngestionProfile.ZEROBUS}:
        return source_df

    frame, keep_narwhals = to_narwhals_frame(source_df)
    schema = frame.collect_schema()
    columns_to_drop: list[str] = []

    if profile == SourceIngestionProfile.FIVETRAN:
        if "_fivetran_deleted" in schema:
            predicate = build_not_truthy_delete_expression(
                "_fivetran_deleted", schema["_fivetran_deleted"]
            )
            frame = frame.filter(predicate)
            columns_to_drop.append("_fivetran_deleted")

    elif profile == SourceIngestionProfile.AIRBYTE:
        if "_ab_cdc_deleted_at" in schema:
            frame = frame.filter(nw.col("_ab_cdc_deleted_at").is_null())
            columns_to_drop.append("_ab_cdc_deleted_at")

    elif profile == SourceIngestionProfile.DEBEZIUM:
        if "__deleted" in schema:
            predicate = build_not_truthy_delete_expression(
                "__deleted", schema["__deleted"]
            )
            frame = frame.filter(predicate)
            columns_to_drop.append("__deleted")
        if "__op" in schema:
            op_normalized = nw.col("__op").str.strip_chars().str.to_lowercase()
            frame = frame.filter(
                nw.col("__op").is_null() | (op_normalized != "d").fill_null(True)
            )
            columns_to_drop.append("__op")

    elif profile in {
        SourceIngestionProfile.CHANGE_FEED,
        SourceIngestionProfile.LAKEFLOW_CONNECT,
    }:
        for change_col in ("_change_type", "change_type"):
            if change_col in schema:
                normalized = nw.col(change_col).str.strip_chars().str.to_lowercase()
                frame = frame.filter(
                    nw.col(change_col).is_null()
                    | (~normalized.is_in(["delete", "update_preimage"])).fill_null(True)
                )
        if profile == SourceIngestionProfile.LAKEFLOW_CONNECT and "__END_AT" in schema:
            frame = frame.filter(nw.col("__END_AT").is_null())
            columns_to_drop.append("__END_AT")

    if drop_delete_columns and columns_to_drop:
        frame = frame.drop(columns_to_drop)

    return from_narwhals_frame(frame, source_df, keep_narwhals=keep_narwhals)
