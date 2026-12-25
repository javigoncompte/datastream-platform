"""Consolidated Databricks Unity Catalog, Delta Lake, and DQX adapter plugin."""

from dataplatform.adapter_databricks.databricks_table_store import (
    DATABRICKS_SUPPORTED_STRATEGIES,
    DatabricksTableStore,
    create_databricks_table_store,
)
from dataplatform.adapter_databricks.delta_sql import (
    DeltaDeleteMode,
    DeltaMergeConfig,
    build_merge_condition,
    build_null_safe_change_predicate,
    build_partition_replace_where,
)
from dataplatform.adapter_databricks.dqx_quality_engine import (
    DatabricksQualityEngine,
    serialize_rules_for_dqx,
)
from dataplatform.adapter_databricks.feature_store import (
    FeatureLookupSpec,
    FeatureTrainingConfig,
    build_feature_lookups,
    create_feature_training_set,
    load_feature_training_config,
)
from dataplatform.adapter_databricks.sql_engine import (
    create_databricks_sql_engine,
    databricks_sql_session,
    get_sql_serverless_warehouse,
)
from dataplatform.adapter_databricks.table_metadata import (
    COMMON_DELTA_PROPERTIES,
    INGESTION_PATTERN_KEY,
    RESERVED_PROPERTIES,
    DeltaMetadataProvider,
    TableMetadata,
    TableProperty,
    TablePropertyType,
)
from dataplatform.adapter_databricks.workspace import (
    DatabricksAdapterOptions,
    DatabricksSecretProvider,
    create_spark_session,
    create_workspace_client,
    detect_workspace_environment,
    get_jobs_task_value,
    set_jobs_task_value,
)

__version__ = "0.1.0"

__all__ = [
    "COMMON_DELTA_PROPERTIES",
    "DATABRICKS_SUPPORTED_STRATEGIES",
    "INGESTION_PATTERN_KEY",
    "RESERVED_PROPERTIES",
    "DatabricksAdapterOptions",
    "DatabricksQualityEngine",
    "DatabricksSecretProvider",
    "DatabricksTableStore",
    "DeltaDeleteMode",
    "DeltaMergeConfig",
    "DeltaMetadataProvider",
    "FeatureLookupSpec",
    "FeatureTrainingConfig",
    "TableMetadata",
    "TableProperty",
    "TablePropertyType",
    "build_feature_lookups",
    "build_merge_condition",
    "build_null_safe_change_predicate",
    "build_partition_replace_where",
    "create_databricks_sql_engine",
    "create_databricks_table_store",
    "create_feature_training_set",
    "create_spark_session",
    "create_workspace_client",
    "databricks_sql_session",
    "detect_workspace_environment",
    "get_jobs_task_value",
    "get_sql_serverless_warehouse",
    "load_feature_training_config",
    "serialize_rules_for_dqx",
    "set_jobs_task_value",
]
