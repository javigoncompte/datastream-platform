"""Domain exceptions for configuration, cleansing, validation, and QA."""

from dataplatform.core.exceptions import DataPlatformError


class TransformationConfigError(DataPlatformError):
    """Raised when a transform or QA YAML file is missing or invalid."""


class TransformValidationError(DataPlatformError):
    """Raised when a transformed DataFrame violates expected schema rules."""


class UnknownQualityRuleError(DataPlatformError):
    """Raised when a QA rule uses an unsupported function or bad arguments."""
