"""Static validator for platform.toml, format guardrails, transform YAMLs, and QA."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

from dataplatform.core.exceptions import PlatformConfigError
from dataplatform.core.platform_config import PlatformConfig, load_platform_config
from dataplatform.transformation.config_reader import (
    load_quality_rules,
    load_transform_config,
)
from dataplatform.transformation.exceptions import TransformationConfigError
from dataplatform.transformation.quality_runner import BUILTIN_QUALITY_RULE_BUILDERS

IssueSeverity = Literal["error", "warning"]


@dataclass(frozen=True)
class ValidationIssue:
    """Single validation finding tied to a file or configuration section."""

    severity: IssueSeverity
    code: str
    path: str
    message: str


@dataclass(frozen=True)
class ValidationReport:
    """Structured result returned by validate_platform_repository."""

    repo_root: Path
    checked_files: int
    issues: tuple[ValidationIssue, ...] = field(default_factory=tuple)

    @property
    def errors(self) -> tuple[ValidationIssue, ...]:
        """Return blocking validation errors."""
        return tuple(issue for issue in self.issues if issue.severity == "error")

    @property
    def warnings(self) -> tuple[ValidationIssue, ...]:
        """Return non-blocking validation warnings."""
        return tuple(issue for issue in self.issues if issue.severity == "warning")

    @property
    def is_valid(self) -> bool:
        """Return True when zero blocking errors were found."""
        return len(self.errors) == 0


def validate_adapter_guardrails(
    platform_config: PlatformConfig,
    config_relpath: str,
) -> list[ValidationIssue]:
    """Validate format and catalog write guardrails in platform.toml environments."""
    issues: list[ValidationIssue] = []
    adapter_name = platform_config.adapter.strip().lower()

    for env_name, env_config in platform_config.environments.items():
        opts = env_config.adapter_options

        if adapter_name in {"motherduck", "ducklake"}:
            mode = str(opts.get("mode", "ducklake")).strip().lower()
            delegation = (
                str(opts.get("iceberg_access_delegation_mode", "vended_credentials"))
                .strip()
                .lower()
                .replace("-", "_")
            )
            if delegation == "remote_signing":
                issues.append(
                    ValidationIssue(
                        severity="error",
                        code="MOTHERDUCK_REMOTE_SIGNING_UNSUPPORTED",
                        path=config_relpath,
                        message=(
                            f"Environment '{env_name}' uses remote_signing; DuckDB "
                            "and MotherDuck require vended_credentials."
                        ),
                    )
                )
            if mode == "iceberg_rest" and not (
                opts.get("iceberg_endpoint") or opts.get("catalog_attachments")
            ):
                issues.append(
                    ValidationIssue(
                        severity="error",
                        code="ICEBERG_ENDPOINT_MISSING",
                        path=config_relpath,
                        message=(
                            f"Environment '{env_name}' uses mode='iceberg_rest' "
                            "without 'iceberg_endpoint' or 'catalog_attachments'."
                        ),
                    )
                )

        if adapter_name == "daft":
            raw_format_version = opts.get("format_version", 2)
            if raw_format_version != 2:
                issues.append(
                    ValidationIssue(
                        severity="error",
                        code="ICEBERG_V3_WRITE_UNSUPPORTED",
                        path=config_relpath,
                        message=(
                            f"Environment '{env_name}' sets "
                            f"format_version={raw_format_version}; PyIceberg Python "
                            "writers must stay pinned to format_version=2."
                        ),
                    )
                )
            catalog_kind = str(opts.get("catalog_kind", "iceberg_rest")).lower()
            if catalog_kind == "s3_tables" and not opts.get("s3_table_bucket_arn"):
                issues.append(
                    ValidationIssue(
                        severity="error",
                        code="S3_TABLES_ARN_MISSING",
                        path=config_relpath,
                        message=(
                            f"Environment '{env_name}' uses catalog_kind='s3_tables' "
                            "without 's3_table_bucket_arn'."
                        ),
                    )
                )
            elif catalog_kind in {"iceberg_rest", "iceberg_sql"} and not opts.get(
                "uri"
            ):
                issues.append(
                    ValidationIssue(
                        severity="error",
                        code="DAFT_CATALOG_URI_MISSING",
                        path=config_relpath,
                        message=(
                            f"Environment '{env_name}' uses "
                            f"catalog_kind='{catalog_kind}' without 'uri'."
                        ),
                    )
                )

    return issues


def discover_yaml_configs(
    repo_root: Path,
) -> tuple[list[Path], list[Path]]:
    """Find Silver/Gold transform YAML files and QA YAML files under projects/."""
    projects_dir = repo_root / "projects"
    if not projects_dir.is_dir():
        return [], []

    transform_files: list[Path] = []
    qa_files: list[Path] = []
    for yaml_path in sorted(projects_dir.rglob("*.yml")):
        parts = yaml_path.parts
        if any(part.startswith(".") for part in parts):
            continue
        if "qa" in parts and yaml_path.name.endswith("_qa.yml"):
            qa_files.append(yaml_path)
        elif "config" in parts and (
            yaml_path.name.startswith("silver_") or yaml_path.name.startswith("gold_")
        ):
            transform_files.append(yaml_path)
    return transform_files, qa_files


def validate_platform_repository(repo_root: Path | str) -> ValidationReport:
    """Validate platform.toml, adapter guardrails, transform YAMLs, and QA YAMLs."""
    resolved_root = Path(repo_root).expanduser().resolve()
    issues: list[ValidationIssue] = []
    checked_files = 0

    platform_toml = resolved_root / "platform.toml"
    if not platform_toml.is_file():
        issues.append(
            ValidationIssue(
                severity="error",
                code="PLATFORM_TOML_MISSING",
                path="platform.toml",
                message="Missing required platform.toml at repository root.",
            )
        )
    else:
        checked_files += 1
        try:
            platform_config = load_platform_config(platform_toml)
        except PlatformConfigError as exc:
            issues.append(
                ValidationIssue(
                    severity="error",
                    code="PLATFORM_TOML_INVALID",
                    path="platform.toml",
                    message=str(exc),
                )
            )
        else:
            issues.extend(validate_adapter_guardrails(platform_config, "platform.toml"))

    transform_files, qa_files = discover_yaml_configs(resolved_root)

    for transform_path in transform_files:
        checked_files += 1
        relpath = str(transform_path.relative_to(resolved_root))
        try:
            load_transform_config(transform_path)
        except TransformationConfigError as exc:
            issues.append(
                ValidationIssue(
                    severity="error",
                    code="TRANSFORM_YAML_INVALID",
                    path=relpath,
                    message=str(exc),
                )
            )

    for qa_path in qa_files:
        checked_files += 1
        relpath = str(qa_path.relative_to(resolved_root))
        try:
            rules = load_quality_rules(qa_path)
        except TransformationConfigError as exc:
            issues.append(
                ValidationIssue(
                    severity="error",
                    code="QA_YAML_INVALID",
                    path=relpath,
                    message=str(exc),
                )
            )
            continue

        for rule in rules:
            if rule.function not in BUILTIN_QUALITY_RULE_BUILDERS:
                issues.append(
                    ValidationIssue(
                        severity="warning",
                        code="CUSTOM_QA_FUNCTION",
                        path=relpath,
                        message=(
                            f"Rule '{rule.name}' uses non-builtin function "
                            f"'{rule.function}' (requires custom_rule_builders)."
                        ),
                    )
                )

    return ValidationReport(
        repo_root=resolved_root,
        checked_files=checked_files,
        issues=tuple(issues),
    )
