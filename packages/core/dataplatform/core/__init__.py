"""Zero-cloud core SDK contracts, configuration, and plugin discovery."""

from dataplatform.core.adapter_registry import (
    TABLE_STORE_ENTRY_POINT_GROUP,
    create_table_store,
    discover_entry_point_adapters,
    list_available_adapters,
    register_table_store_adapter,
    unregister_table_store_adapter,
)
from dataplatform.core.exceptions import (
    AdapterNotFoundError,
    DataPlatformError,
    InvalidTableIdentifierError,
    PlatformConfigError,
    SecretNotFoundError,
    TableNotFoundError,
    UnsupportedWriteStrategyError,
)
from dataplatform.core.logger import get_logger
from dataplatform.core.platform_config import (
    CatalogLayersConfig,
    EnvironmentConfig,
    PlatformConfig,
    TableIdentifier,
    find_platform_config_path,
    load_platform_config,
    parse_table_identifier,
    resolve_table_identifier,
)
from dataplatform.core.quality_engine import (
    CheckSeverity,
    QualityEngine,
    QualityRule,
    QualitySplitResult,
)
from dataplatform.core.secret_provider import (
    EnvironmentSecretProvider,
    SecretProvider,
    normalize_secret_env_key,
)
from dataplatform.core.table_store import (
    AuditColumnsConfig,
    TableStore,
    TableVersionInfo,
    WriteSpec,
    WriteStrategy,
)

__version__ = "0.1.0"

__all__ = [
    "TABLE_STORE_ENTRY_POINT_GROUP",
    "AdapterNotFoundError",
    "AuditColumnsConfig",
    "CatalogLayersConfig",
    "CheckSeverity",
    "DataPlatformError",
    "EnvironmentConfig",
    "EnvironmentSecretProvider",
    "InvalidTableIdentifierError",
    "PlatformConfig",
    "PlatformConfigError",
    "QualityEngine",
    "QualityRule",
    "QualitySplitResult",
    "SecretNotFoundError",
    "SecretProvider",
    "TableIdentifier",
    "TableNotFoundError",
    "TableStore",
    "TableVersionInfo",
    "UnsupportedWriteStrategyError",
    "WriteSpec",
    "WriteStrategy",
    "create_table_store",
    "discover_entry_point_adapters",
    "find_platform_config_path",
    "get_logger",
    "list_available_adapters",
    "load_platform_config",
    "normalize_secret_env_key",
    "parse_table_identifier",
    "register_table_store_adapter",
    "resolve_table_identifier",
    "unregister_table_store_adapter",
]
