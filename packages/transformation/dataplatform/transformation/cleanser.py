"""Engine-agnostic Narwhals cleansing and standardization transforms."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any, TypeVar

import narwhals as nw

from dataplatform.core.argparser import is_argument
from dataplatform.core.logger import get_logger
from dataplatform.transformation.config_reader import (
    ColumnRenameRule,
    DateStandardizationRule,
    TableTransformConfig,
)
from dataplatform.transformation.deduper import deduplicate_frame
from dataplatform.transformation.frame_bridge import (
    from_narwhals_frame,
    to_narwhals_frame,
)
from dataplatform.transformation.source_profiles import (
    DEFAULT_INGESTION_METADATA_COLUMNS,
    filter_active_bronze_records,
)

logger = get_logger(__name__)

FrameT = TypeVar("FrameT")


def clean_string_columns(source_df: FrameT) -> FrameT:
    """Trim whitespace and convert empty string cells to null across string columns."""
    frame, keep_narwhals = to_narwhals_frame(source_df)
    schema = frame.collect_schema()

    expressions: list[nw.Expr] = []
    for column_name, dtype in schema.items():
        if dtype == nw.String:
            stripped = nw.col(column_name).str.strip_chars()
            expressions.append(
                nw
                .when(stripped.is_null() | (stripped == ""))
                .then(nw.lit(None, dtype=nw.String))
                .otherwise(stripped)
                .alias(column_name)
            )
        else:
            expressions.append(nw.col(column_name))

    cleaned_frame = frame.select(expressions) if expressions else frame
    return from_narwhals_frame(cleaned_frame, source_df, keep_narwhals=keep_narwhals)


def normalize_column_values(
    source_df: FrameT,
    columns: Sequence[str],
) -> FrameT:
    """Lowercase and replace non-alphanumeric runs with underscores on string cols."""
    if not columns:
        return source_df

    frame, keep_narwhals = to_narwhals_frame(source_df)
    schema = frame.collect_schema()

    expressions: list[nw.Expr] = []
    for column_name in columns:
        if column_name not in schema:
            raise ValueError(f"Cannot normalize missing column '{column_name}'.")
        if schema[column_name] == nw.String:
            expressions.append(
                nw
                .col(column_name)
                .str.to_lowercase()
                .str.strip_chars()
                .str.replace_all(r"[^a-zA-Z0-9]", "_")
                .alias(column_name)
            )

    updated_frame = frame.with_columns(expressions) if expressions else frame
    return from_narwhals_frame(updated_frame, source_df, keep_narwhals=keep_narwhals)


def standardize_date_columns(
    source_df: FrameT,
    rules: Sequence[DateStandardizationRule | Mapping[str, str]],
) -> FrameT:
    """Rename timestamp columns to <new_name>_timestamp and add <new_name>_date."""
    if not rules:
        return source_df

    frame, keep_narwhals = to_narwhals_frame(source_df)

    for raw_rule in rules:
        if isinstance(raw_rule, DateStandardizationRule):
            original_name = raw_rule.original_name
            new_name = raw_rule.new_name
        else:
            original_name = raw_rule["original_name"]
            new_name = raw_rule["new_name"]

        schema = frame.collect_schema()
        if original_name not in schema:
            raise ValueError(
                f"Cannot standardize missing timestamp column '{original_name}'."
            )
        dtype = schema[original_name]
        if not isinstance(dtype, nw.Datetime):
            raise ValueError(
                "Only timestamp (Datetime) columns can be standardized. "
                f"Column '{original_name}' has dtype '{dtype}'."
            )

        timestamp_col = f"{new_name}_timestamp"
        date_col = f"{new_name}_date"

        if timestamp_col in schema and timestamp_col != original_name:
            frame = frame.drop([timestamp_col])
        if original_name != timestamp_col:
            frame = frame.rename({original_name: timestamp_col})

        frame = frame.with_columns(nw.col(timestamp_col).cast(nw.Date).alias(date_col))

    return from_narwhals_frame(frame, source_df, keep_narwhals=keep_narwhals)


def uppercase_alpha_columns(
    source_df: FrameT,
    column_names: Sequence[str],
) -> FrameT:
    """Uppercase non-empty alphabetic-only string values, nulling invalid values."""
    if not column_names:
        return source_df

    frame, keep_narwhals = to_narwhals_frame(source_df)
    schema = frame.collect_schema()

    expressions: list[nw.Expr] = []
    for column_name in column_names:
        if column_name not in schema:
            raise ValueError(f"Cannot uppercase missing column '{column_name}'.")
        col_expr = nw.col(column_name)
        is_alpha_only = (
            (~col_expr.is_null())
            & (col_expr != "")
            & (col_expr.str.replace_all(r"[^A-Za-z]", "") == col_expr)
        )
        expressions.append(
            nw
            .when(is_alpha_only)
            .then(col_expr.str.to_uppercase())
            .otherwise(nw.lit(None, dtype=nw.String))
            .alias(column_name)
        )

    updated_frame = frame.with_columns(expressions)
    return from_narwhals_frame(updated_frame, source_df, keep_narwhals=keep_narwhals)


def order_columns(
    source_df: FrameT,
    priority_columns: Sequence[str],
    *,
    metadata_columns: Sequence[str] = DEFAULT_INGESTION_METADATA_COLUMNS,
) -> FrameT:
    """Order columns by priority list, then alphabetically, with metadata last."""
    frame, keep_narwhals = to_narwhals_frame(source_df)
    all_columns = list(frame.collect_schema().names())

    priority_set = set(priority_columns)
    metadata_set = set(metadata_columns)

    ordered_priority = [col for col in priority_columns if col in all_columns]
    trailing_metadata = [
        col for col in all_columns if col in metadata_set and col not in priority_set
    ]
    remaining_columns = sorted(
        col
        for col in all_columns
        if col not in priority_set and col not in metadata_set
    )

    final_order = ordered_priority + remaining_columns + trailing_metadata
    ordered_frame = frame.select(final_order)
    return from_narwhals_frame(ordered_frame, source_df, keep_narwhals=keep_narwhals)


def select_columns(
    source_df: FrameT,
    columns: Sequence[str],
) -> FrameT:
    """Select specified columns present on the frame, or all columns if empty."""
    if not columns:
        return source_df

    frame, keep_narwhals = to_narwhals_frame(source_df)
    available = set(frame.collect_schema().names())

    seen: set[str] = set()
    selected: list[str] = []
    for column_name in columns:
        if column_name in available and column_name not in seen:
            selected.append(column_name)
            seen.add(column_name)

    selected_frame = frame.select(selected)
    return from_narwhals_frame(selected_frame, source_df, keep_narwhals=keep_narwhals)


def rename_columns(
    source_df: FrameT,
    rules: Sequence[ColumnRenameRule | Mapping[str, str]],
) -> FrameT:
    """Rename columns according to explicit original_name -> new_name rules."""
    if not rules:
        return source_df

    frame, keep_narwhals = to_narwhals_frame(source_df)
    schema = frame.collect_schema()

    rename_mapping: dict[str, str] = {}
    for raw_rule in rules:
        if isinstance(raw_rule, ColumnRenameRule):
            original_name = raw_rule.original_name
            new_name = raw_rule.new_name
        else:
            original_name = raw_rule["original_name"]
            new_name = raw_rule["new_name"]

        if original_name not in schema:
            raise ValueError(f"Cannot rename missing column '{original_name}'.")
        rename_mapping[original_name] = new_name

    renamed_frame = frame.rename(rename_mapping)
    return from_narwhals_frame(renamed_frame, source_df, keep_narwhals=keep_narwhals)


def rename_columns_to_snake_case(source_df: FrameT) -> FrameT:
    """Normalize all column names to lowercase snake_case."""
    frame, keep_narwhals = to_narwhals_frame(source_df)
    column_names = list(frame.collect_schema().names())

    rename_mapping = {
        col_name: col_name.strip().replace(" ", "_").replace("-", "_").lower()
        for col_name in column_names
    }
    renamed_frame = frame.rename(rename_mapping)
    return from_narwhals_frame(renamed_frame, source_df, keep_narwhals=keep_narwhals)


def convert_substring_match_to_bool(
    source_df: FrameT,
    column_patterns: Sequence[tuple[str, str]],
) -> FrameT:
    """Convert string columns to booleans via case-insensitive substring match."""
    if not column_patterns:
        return source_df

    frame, keep_narwhals = to_narwhals_frame(source_df)
    schema = frame.collect_schema()

    expressions: list[nw.Expr] = []
    for column_name, match_substring in column_patterns:
        if column_name not in schema:
            raise ValueError(
                f"Cannot match substring on missing column '{column_name}'."
            )
        expressions.append(
            nw
            .col(column_name)
            .str.to_uppercase()
            .str.contains(match_substring.upper(), literal=True)
            .fill_null(False)
            .cast(nw.Boolean)
            .alias(column_name)
        )

    updated_frame = frame.with_columns(expressions)
    return from_narwhals_frame(updated_frame, source_df, keep_narwhals=keep_narwhals)


def get_cdc_columns(args: Sequence[str]) -> list[str]:
    """Return additional CDC metadata columns required for the active load mode."""
    args_list = list(args)
    is_bulk_load = is_argument(args_list, "bulk_load")
    is_history = is_argument(args_list, "history")

    if is_bulk_load and is_history:
        return [
            "bronze_commit_version",
            "is_active_record",
            "effective_start_date",
            "effective_end_date",
        ]
    if not is_bulk_load and is_history:
        return [
            "_change_type",
            "_commit_version",
            "_commit_timestamp",
        ]
    return ["bronze_commit_version"]


def cleanse_table(
    source_df: FrameT,
    table_config: TableTransformConfig,
    *,
    extra_select_columns: Sequence[str] = (),
) -> FrameT:
    """Apply the full declarative Silver cleansing pipeline to a single frame."""
    cleaned_df = filter_active_bronze_records(
        source_df, profile=table_config.source_profile
    )
    cleaned_df = clean_string_columns(cleaned_df)
    cleaned_df = rename_columns(cleaned_df, table_config.rename_columns)
    cleaned_df = standardize_date_columns(
        cleaned_df, table_config.standardize_date_columns
    )

    if table_config.select_columns:
        columns_to_select = [
            *table_config.select_columns,
            *extra_select_columns,
        ]
        cleaned_df = select_columns(cleaned_df, columns_to_select)

    cleaned_df = normalize_column_values(
        cleaned_df, table_config.normalize_column_values
    )
    cleaned_df = uppercase_alpha_columns(
        cleaned_df, table_config.uppercase_alpha_columns
    )

    if table_config.deduplicate_keys:
        order_by = table_config.deduplicate_order_by or None
        keep_mode = "last" if order_by else "any"
        cleaned_df = deduplicate_frame(
            cleaned_df,
            subset=table_config.deduplicate_keys,
            keep=keep_mode,
            order_by=order_by,
        )

    if table_config.column_order:
        cleaned_df = order_columns(cleaned_df, table_config.column_order)

    logger.info("Cleansed table '%s'.", table_config.table_name)
    return cleaned_df


def cleanse_tables(
    loaded_tables: Mapping[str, Any],
    table_configs: Mapping[str, TableTransformConfig],
    *,
    args: Sequence[str] = (),
) -> dict[str, Any]:
    """Apply declarative cleansing across loaded frames without mutating inputs."""
    cdc_columns = get_cdc_columns(args)
    cleansed_frames: dict[str, Any] = {}

    for alias, table_config in table_configs.items():
        if alias not in loaded_tables:
            raise ValueError(
                f"Table alias '{alias}' missing from loaded_tables mapping."
            )
        cleansed_frames[alias] = cleanse_table(
            loaded_tables[alias],
            table_config,
            extra_select_columns=cdc_columns,
        )

    return cleansed_frames
