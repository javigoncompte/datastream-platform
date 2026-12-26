"""Static validator for platform.toml, format guardrails, transform YAMLs, and QA."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from ruamel.yaml import YAML, YAMLError

from dataplatform.core.exceptions import PlatformConfigError
from dataplatform.core.platform_config import PlatformConfig, load_platform_config
from dataplatform.core.quality_engine import CheckSeverity, QualityRule
from dataplatform.transformation.config_reader import (
    TableTransformConfig,
    load_quality_rules,
    load_transform_config,
)
from dataplatform.transformation.exceptions import TransformationConfigError
from dataplatform.transformation.quality_runner import BUILTIN_QUALITY_RULE_BUILDERS

IssueSeverity = Literal["error", "warning"]
VALID_METRIC_VIEW_CARDINALITIES = frozenset({"many_to_one", "one_to_many"})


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

        if adapter_name == "databricks":
            raw_runtime = opts.get("runtime_version")
            if raw_runtime is not None:
                major_str = str(raw_runtime).strip().split(".", maxsplit=1)[0]
                if major_str.isdigit() and int(major_str) < 19:
                    issues.append(
                        ValidationIssue(
                            severity="warning",
                            code="DATABRICKS_RUNTIME_LEGACY",
                            path=config_relpath,
                            message=(
                                f"Environment '{env_name}' targets runtime_version="
                                f"'{raw_runtime}'; upgrade to Databricks Runtime 19 "
                                "for Auto CDF and UC Metric Views."
                            ),
                        )
                    )
            if opts.get("enable_auto_cdf") is False and not opts.get(
                "auto_cdf_fallback_legacy", False
            ):
                issues.append(
                    ValidationIssue(
                        severity="warning",
                        code="DATABRICKS_AUTO_CDF_DISABLED",
                        path=config_relpath,
                        message=(
                            f"Environment '{env_name}' disables enable_auto_cdf "
                            "without auto_cdf_fallback_legacy=true; incremental "
                            "readChangeFeed reads require row tracking or legacy CDF."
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
        elif (
            "config" in parts
            and not yaml_path.name.endswith("_metrics.yml")
            and (
                yaml_path.name.startswith("silver_")
                or yaml_path.name.startswith("gold_")
            )
        ):
            transform_files.append(yaml_path)
    return transform_files, qa_files


def find_columns_rejecting_nulls(rules: Sequence[QualityRule]) -> set[str]:
    """Return columns where a null always sends the row to quarantine."""
    required_columns: set[str] = set()
    for rule in rules:
        if (
            rule.severity != CheckSeverity.ERROR
            or rule.function not in BUILTIN_QUALITY_RULE_BUILDERS
            or rule.arguments.get("allow_null")
        ):
            continue
        for argument in ("column", "left_column", "right_column"):
            column = rule.arguments.get(argument)
            if isinstance(column, str):
                required_columns.add(column)
        columns = rule.arguments.get("columns")
        if isinstance(columns, list):
            required_columns.update(str(column) for column in columns)
    return required_columns


def validate_deduplicate_keys_required(
    transform_path: Path,
    table_configs: Mapping[str, TableTransformConfig],
    relpath: str,
) -> list[ValidationIssue]:
    """Require a blocking rule for each key, so blank keys never reach an upsert."""
    qa_path = transform_path.parent / "qa" / f"{transform_path.stem}_qa.yml"
    try:
        rules = load_quality_rules(qa_path) if qa_path.is_file() else []
    except TransformationConfigError:
        return []  # Reported as QA_YAML_INVALID.
    required_columns = find_columns_rejecting_nulls(rules)
    return [
        ValidationIssue(
            severity="error",
            code="DEDUPLICATE_KEY_NOT_REQUIRED",
            path=relpath,
            message=(
                f"Key '{key}' of '{alias}' can be blank. Add an error rule such as "
                f"is_not_null_and_not_empty for it in qa/{qa_path.name}."
            ),
        )
        for alias, table_config in table_configs.items()
        for key in table_config.deduplicate_keys
        if key not in required_columns
    ]


def discover_metric_view_configs(repo_root: Path) -> list[Path]:
    """Find Unity Catalog Metric View YAML files (gold_*_metrics.yml)."""
    projects_dir = repo_root / "projects"
    if not projects_dir.is_dir():
        return []

    metric_files: list[Path] = []
    for yaml_path in sorted(projects_dir.rglob("*.yml")):
        parts = yaml_path.parts
        if any(part.startswith(".") for part in parts):
            continue
        if (
            "config" in parts
            and yaml_path.name.startswith("gold_")
            and yaml_path.name.endswith("_metrics.yml")
        ):
            metric_files.append(yaml_path)
    return metric_files


def validate_metric_view_joins(
    joins: Any,
    relpath: str,
) -> list[ValidationIssue]:
    """Validate join predicates and cardinality in a Metric View YAML document."""
    issues: list[ValidationIssue] = []
    for join in joins or []:
        if not isinstance(join, dict):
            issues.append(
                ValidationIssue(
                    severity="error",
                    code="METRIC_VIEW_YAML_INVALID",
                    path=relpath,
                    message="Each Metric View join entry must be a mapping.",
                )
            )
            continue

        join_name = join.get("name", "<unnamed>")
        if bool(join.get("on")) == bool(join.get("using")):
            issues.append(
                ValidationIssue(
                    severity="error",
                    code="METRIC_VIEW_JOIN_INVALID",
                    path=relpath,
                    message=(
                        f"Join '{join_name}' must define "
                        "either 'on' or 'using', not both or neither."
                    ),
                )
            )

        cardinality = join.get("cardinality")
        if (
            cardinality is not None
            and cardinality not in VALID_METRIC_VIEW_CARDINALITIES
        ):
            issues.append(
                ValidationIssue(
                    severity="error",
                    code="METRIC_VIEW_JOIN_INVALID",
                    path=relpath,
                    message=(
                        f"Join '{join_name}' has invalid "
                        f"cardinality {cardinality!r}; expected one of "
                        f"{sorted(VALID_METRIC_VIEW_CARDINALITIES)}."
                    ),
                )
            )
    return issues


def validate_metric_view_yaml(
    metric_path: Path,
    relpath: str,
) -> list[ValidationIssue]:
    """Validate a Unity Catalog Metric View YAML 1.1 specification."""
    yaml_parser = YAML(typ="safe")
    try:
        raw_data: Any = yaml_parser.load(metric_path.read_text(encoding="utf-8"))
    except (YAMLError, OSError) as exc:
        return [
            ValidationIssue(
                severity="error",
                code="METRIC_VIEW_YAML_INVALID",
                path=relpath,
                message=f"Failed to parse Metric View YAML: {exc}",
            )
        ]

    if not isinstance(raw_data, dict):
        return [
            ValidationIssue(
                severity="error",
                code="METRIC_VIEW_YAML_INVALID",
                path=relpath,
                message="Metric View YAML root must be a mapping.",
            )
        ]

    issues: list[ValidationIssue] = []
    version = str(raw_data.get("version", "")).strip()
    if version != "1.1":
        issues.append(
            ValidationIssue(
                severity="error",
                code="METRIC_VIEW_VERSION_UNSUPPORTED",
                path=relpath,
                message=f"Metric View version must be '1.1' (got {version!r}).",
            )
        )

    source = raw_data.get("source")
    if not isinstance(source, str) or not source.strip():
        issues.append(
            ValidationIssue(
                severity="error",
                code="METRIC_VIEW_SOURCE_MISSING",
                path=relpath,
                message="Metric View must specify a non-empty 'source' table or query.",
            )
        )

    if raw_data.get("fields") and raw_data.get("dimensions"):
        issues.append(
            ValidationIssue(
                severity="error",
                code="METRIC_VIEW_YAML_INVALID",
                path=relpath,
                message="Specify either 'fields' or 'dimensions', not both.",
            )
        )

    measures = raw_data.get("measures")
    if not isinstance(measures, list) or not measures:
        issues.append(
            ValidationIssue(
                severity="error",
                code="METRIC_VIEW_MEASURES_MISSING",
                path=relpath,
                message="Metric View must define at least one measure.",
            )
        )
    else:
        for index, measure in enumerate(measures):
            if (
                not isinstance(measure, dict)
                or not str(measure.get("expr", "")).strip()
            ):
                issues.append(
                    ValidationIssue(
                        severity="error",
                        code="METRIC_VIEW_YAML_INVALID",
                        path=relpath,
                        message=f"Measure #{index + 1} must define a non-empty 'expr'.",
                    )
                )

    issues.extend(validate_metric_view_joins(raw_data.get("joins"), relpath))
    return issues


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
    metric_view_files = discover_metric_view_configs(resolved_root)

    for transform_path in transform_files:
        checked_files += 1
        relpath = str(transform_path.relative_to(resolved_root))
        try:
            table_configs = load_transform_config(transform_path)
        except TransformationConfigError as exc:
            issues.append(
                ValidationIssue(
                    severity="error",
                    code="TRANSFORM_YAML_INVALID",
                    path=relpath,
                    message=str(exc),
                )
            )
            continue
        issues.extend(
            validate_deduplicate_keys_required(transform_path, table_configs, relpath)
        )

    for metric_path in metric_view_files:
        checked_files += 1
        relpath = str(metric_path.relative_to(resolved_root))
        issues.extend(validate_metric_view_yaml(metric_path, relpath))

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
