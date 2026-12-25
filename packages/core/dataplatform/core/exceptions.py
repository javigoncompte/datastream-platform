"""Domain exceptions raised across the data platform SDK."""


class DataPlatformError(Exception):
    """Base exception for all data platform SDK failures."""


class PlatformConfigError(DataPlatformError):
    """Raised when platform.toml is missing, malformed, or uses an unknown env."""


class InvalidTableIdentifierError(DataPlatformError):
    """Raised when a logical table name does not match catalog.schema.table."""


class TableNotFoundError(DataPlatformError):
    """Raised when a requested table does not exist in the active TableStore."""


class UnsupportedWriteStrategyError(DataPlatformError):
    """Raised when a TableStore adapter cannot execute a requested WriteStrategy."""


class AdapterNotFoundError(DataPlatformError):
    """Raised when no registered TableStore adapter matches the requested name."""


class SecretNotFoundError(DataPlatformError):
    """Raised when a secret cannot be resolved by the active SecretProvider."""
