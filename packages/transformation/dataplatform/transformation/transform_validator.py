"""Engine-agnostic post-transformation schema validation using Narwhals."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from dataplatform.transformation.config_reader import TableTransformConfig
from dataplatform.transformation.exceptions import TransformValidationError
from dataplatform.transformation.frame_bridge import to_narwhals_frame


def extract_frame_column_names(source_df: Any) -> set[str]:
    """Read column names from any Narwhals-compatible eager or lazy frame."""
    frame, _ = to_narwhals_frame(source_df)
    return set(frame.collect_schema().names())


def validate_renamed_columns_present(
    present_columns: set[str],
    table_configs: Mapping[str, TableTransformConfig],
) -> None:
    """Verify that every configured renamed output column exists on the frame."""
    missing_columns = [
        rule.new_name
        for config in table_configs.values()
        for rule in config.rename_columns
        if rule.new_name not in present_columns
    ]
    if missing_columns:
        raise TransformValidationError(f"Missing renamed columns: {missing_columns}")


def validate_standardized_date_columns_present(
    present_columns: set[str],
    table_configs: Mapping[str, TableTransformConfig],
) -> None:
    """Verify every standardized date rule produced both _date and _timestamp cols."""
    missing_columns: list[str] = []
    for config in table_configs.values():
        for rule in config.standardize_date_columns:
            expected_date_col = f"{rule.new_name}_date"
            expected_timestamp_col = f"{rule.new_name}_timestamp"
            if expected_date_col not in present_columns:
                missing_columns.append(expected_date_col)
            if expected_timestamp_col not in present_columns:
                missing_columns.append(expected_timestamp_col)

    if missing_columns:
        raise TransformValidationError(
            f"Missing standardized date columns: {missing_columns}"
        )


def validate_selected_columns_present(
    present_columns: set[str],
    table_configs: Mapping[str, TableTransformConfig],
) -> None:
    """Verify every required select_columns entry exists on the frame."""
    missing_columns = [
        column_name
        for config in table_configs.values()
        for column_name in config.select_columns
        if column_name not in present_columns
    ]
    if missing_columns:
        raise TransformValidationError(f"Missing required columns: {missing_columns}")


def validate_transformed_frame(
    source_df: Any,
    table_configs: Mapping[str, TableTransformConfig] | TableTransformConfig,
) -> None:
    """Validate that a transformed frame satisfies all configured column contracts."""
    normalized_configs: Mapping[str, TableTransformConfig] = (
        {"table": table_configs}
        if isinstance(table_configs, TableTransformConfig)
        else table_configs
    )
    present_columns = extract_frame_column_names(source_df)

    validate_renamed_columns_present(present_columns, normalized_configs)
    validate_standardized_date_columns_present(present_columns, normalized_configs)
    validate_selected_columns_present(present_columns, normalized_configs)
