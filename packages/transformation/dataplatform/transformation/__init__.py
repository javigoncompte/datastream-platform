"""Engine-agnostic Narwhals transformation, BYO-Bronze profiles, and QA."""

from dataplatform.transformation.cleanser import (
    clean_string_columns,
    cleanse_table,
    cleanse_tables,
    convert_substring_match_to_bool,
    get_cdc_columns,
    normalize_column_values,
    order_columns,
    rename_columns,
    rename_columns_to_snake_case,
    select_columns,
    standardize_date_columns,
    uppercase_alpha_columns,
)
from dataplatform.transformation.config_reader import (
    ColumnRenameRule,
    DateStandardizationRule,
    TableTransformConfig,
    load_quality_rules,
    load_transform_config,
    parse_quality_rules,
    parse_transform_config,
    read_config,
    read_yaml_config,
)
from dataplatform.transformation.data_loader import (
    load_incremental_tables,
    load_tables_from_config,
)
from dataplatform.transformation.deduper import deduplicate_frame
from dataplatform.transformation.exceptions import (
    TransformationConfigError,
    TransformValidationError,
    UnknownQualityRuleError,
)
from dataplatform.transformation.quality_runner import (
    BUILTIN_QUALITY_RULE_BUILDERS,
    DEFAULT_QUARANTINE_ERROR_COLUMN,
    NarwhalsQualityEngine,
)
from dataplatform.transformation.source_profiles import (
    DEFAULT_INGESTION_METADATA_COLUMNS,
    SourceIngestionProfile,
    filter_active_bronze_records,
)
from dataplatform.transformation.transform_validator import (
    validate_renamed_columns_present,
    validate_selected_columns_present,
    validate_standardized_date_columns_present,
    validate_transformed_frame,
)

__version__ = "0.1.0"

__all__ = [
    "BUILTIN_QUALITY_RULE_BUILDERS",
    "DEFAULT_INGESTION_METADATA_COLUMNS",
    "DEFAULT_QUARANTINE_ERROR_COLUMN",
    "ColumnRenameRule",
    "DateStandardizationRule",
    "NarwhalsQualityEngine",
    "SourceIngestionProfile",
    "TableTransformConfig",
    "TransformValidationError",
    "TransformationConfigError",
    "UnknownQualityRuleError",
    "clean_string_columns",
    "cleanse_table",
    "cleanse_tables",
    "convert_substring_match_to_bool",
    "deduplicate_frame",
    "filter_active_bronze_records",
    "get_cdc_columns",
    "load_incremental_tables",
    "load_quality_rules",
    "load_tables_from_config",
    "load_transform_config",
    "normalize_column_values",
    "order_columns",
    "parse_quality_rules",
    "parse_transform_config",
    "read_config",
    "read_yaml_config",
    "rename_columns",
    "rename_columns_to_snake_case",
    "select_columns",
    "standardize_date_columns",
    "uppercase_alpha_columns",
    "validate_renamed_columns_present",
    "validate_selected_columns_present",
    "validate_standardized_date_columns_present",
    "validate_transformed_frame",
]
