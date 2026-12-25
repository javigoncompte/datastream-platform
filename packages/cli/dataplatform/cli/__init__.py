"""Data Platform CLI (`dp`) package."""

from dataplatform.cli.auditor import (
    AuditCheckResult,
    AuditReport,
    audit_platform_repository,
)
from dataplatform.cli.main import app, main
from dataplatform.cli.validator import (
    ValidationIssue,
    ValidationReport,
    validate_platform_repository,
)

__version__ = "0.1.0"

__all__ = [
    "AuditCheckResult",
    "AuditReport",
    "ValidationIssue",
    "ValidationReport",
    "app",
    "audit_platform_repository",
    "main",
    "validate_platform_repository",
]
