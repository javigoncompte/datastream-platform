"""Typed YAML configuration loaders for table transforms and data quality rules."""

from __future__ import annotations

import importlib.resources
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator
from ruamel.yaml import YAML, YAMLError

from dataplatform.core.logger import get_logger
from dataplatform.core.quality_engine import CheckSeverity, QualityRule
from dataplatform.transformation.exceptions import TransformationConfigError
from dataplatform.transformation.source_profiles import SourceIngestionProfile

logger = get_logger(__name__)


def strip_null_yaml_items(value: Any) -> Any:
    """Normalize empty YAML sequences (`None` or `[None]`) into empty lists."""
    if value is None:
        return []
    if isinstance(value, list):
        return [item for item in value if item is not None]
    return value


class ColumnRenameRule(BaseModel):
    """Mapping from an existing source column name to a renamed target column."""

    model_config = ConfigDict(extra="forbid")

    original_name: str
    new_name: str

    @field_validator("original_name", "new_name")
    @classmethod
    def validate_non_blank_column(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("Column names in rename rules must not be blank.")
        return stripped


class DateStandardizationRule(BaseModel):
    """Rule mapping a timestamp column to <new_name>_timestamp and <new_name>_date."""

    model_config = ConfigDict(extra="forbid")

    original_name: str
    new_name: str

    @field_validator("original_name", "new_name")
    @classmethod
    def validate_non_blank_column(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("Date standardization column names must not be blank.")
        return stripped


class TableTransformConfig(BaseModel):
    """Declarative Silver/Gold cleansing configuration for one source table."""

    model_config = ConfigDict(extra="forbid")

    table_name: str
    target_table_name: str | None = None
    read_cdc: bool = False
    source_profile: SourceIngestionProfile = SourceIngestionProfile.RAW
    rename_columns: list[ColumnRenameRule] = Field(default_factory=list)
    standardize_date_columns: list[DateStandardizationRule] = Field(
        default_factory=list
    )
    select_columns: list[str] = Field(default_factory=list)
    normalize_column_values: list[str] = Field(default_factory=list)
    uppercase_alpha_columns: list[str] = Field(default_factory=list)
    column_order: list[str] = Field(default_factory=list)
    deduplicate_keys: list[str] = Field(default_factory=list)
    deduplicate_order_by: list[str] = Field(default_factory=list)

    @field_validator(
        "rename_columns",
        "standardize_date_columns",
        "select_columns",
        "normalize_column_values",
        "uppercase_alpha_columns",
        "column_order",
        "deduplicate_keys",
        "deduplicate_order_by",
        mode="before",
    )
    @classmethod
    def normalize_yaml_list(cls, value: Any) -> Any:
        return strip_null_yaml_items(value)


def read_yaml_config(config_path: Path | str) -> Any:
    """Read and parse a YAML configuration file from disk."""
    resolved_path = Path(config_path).expanduser().resolve()
    if not resolved_path.is_file():
        raise TransformationConfigError(
            f"Configuration file not found: '{resolved_path}'."
        )

    yaml_parser = YAML(typ="safe")
    try:
        with resolved_path.open("r", encoding="utf-8") as handle:
            return yaml_parser.load(handle)
    except (OSError, YAMLError) as exc:
        raise TransformationConfigError(
            f"Failed to parse YAML file '{resolved_path}': {exc}"
        ) from exc


def read_config(
    config_name: str | Path,
    package: str | None = None,
    *,
    config_dir: Path | str | None = None,
) -> Any:
    """Load a YAML config from an installed Python package resource or directory."""
    yaml_parser = YAML(typ="safe")
    config_name_str = str(config_name)

    if package:
        try:
            resource = importlib.resources.files(package).joinpath(config_name_str)
            with resource.open("r", encoding="utf-8") as handle:
                logger.info(
                    "Loaded config '%s' from package resource '%s'.",
                    config_name_str,
                    package,
                )
                return yaml_parser.load(handle)
        except (FileNotFoundError, ModuleNotFoundError, ImportError, TypeError):
            logger.debug(
                "Config '%s' not found in package '%s'; checking filesystem.",
                config_name_str,
                package,
            )
        except YAMLError as exc:
            raise TransformationConfigError(
                f"Invalid YAML in package resource '{package}:{config_name_str}': {exc}"
            ) from exc

    candidate_path = (
        Path(config_dir) / config_name_str
        if config_dir is not None
        else Path(config_name_str)
    )
    return read_yaml_config(candidate_path)


def parse_transform_config(
    raw_config: Mapping[str, Any],
) -> dict[str, TableTransformConfig]:
    """Validate a raw table-alias mapping into typed TableTransformConfig models."""
    if not isinstance(raw_config, Mapping) or not raw_config:
        raise TransformationConfigError(
            "Transform configuration must be a non-empty mapping of table aliases."
        )

    parsed_configs: dict[str, TableTransformConfig] = {}
    for alias, raw_spec in raw_config.items():
        if not isinstance(raw_spec, Mapping):
            raise TransformationConfigError(
                f"Transform specification for '{alias}' must be a YAML mapping."
            )
        try:
            parsed_configs[str(alias)] = TableTransformConfig.model_validate(raw_spec)
        except ValidationError as exc:
            raise TransformationConfigError(
                f"Invalid transform configuration for '{alias}': {exc}"
            ) from exc
    return parsed_configs


def load_transform_config(
    config_name: str | Path,
    package: str | None = None,
    *,
    config_dir: Path | str | None = None,
) -> dict[str, TableTransformConfig]:
    """Load and validate a multi-table transform YAML into typed models."""
    raw_config = read_config(
        config_name=config_name,
        package=package,
        config_dir=config_dir,
    )
    return parse_transform_config(raw_config)


def build_default_rule_name(
    function_name: str,
    arguments: Mapping[str, Any],
    index: int,
) -> str:
    """Derive a deterministic rule identifier when YAML omits an explicit name."""
    target = arguments.get("column") or arguments.get("columns")
    if isinstance(target, str) and target.strip():
        return f"{function_name}_{target.strip()}"
    if isinstance(target, Sequence) and target:
        joined = "_".join(str(item) for item in target)
        return f"{function_name}_{joined}"
    return f"{function_name}_{index}"


def parse_quality_rules(
    raw_rules: Sequence[Mapping[str, Any]] | None,
) -> list[QualityRule]:
    """Parse DQX-style or flat quality rule YAML lists into core QualityRule models."""
    if raw_rules is None:
        return []
    if not isinstance(raw_rules, Sequence) or isinstance(raw_rules, (str, bytes)):
        raise TransformationConfigError(
            "Quality rules YAML must contain a sequence of rule objects."
        )

    parsed_rules: list[QualityRule] = []
    for index, entry in enumerate(raw_rules):
        if entry is None:
            continue
        if not isinstance(entry, Mapping):
            raise TransformationConfigError(
                f"Quality rule at index {index} must be a YAML mapping."
            )

        raw_severity = entry.get("severity") or entry.get("criticality") or "error"
        check_block = entry.get("check")
        if isinstance(check_block, Mapping):
            function_name = check_block.get("function")
            arguments = check_block.get("arguments") or {}
        else:
            function_name = entry.get("function")
            arguments = entry.get("arguments") or {}

        if not isinstance(function_name, str) or not function_name.strip():
            raise TransformationConfigError(
                f"Quality rule at index {index} is missing a 'function' name."
            )
        if not isinstance(arguments, Mapping):
            raise TransformationConfigError(
                f"Quality rule at index {index} has non-mapping 'arguments'."
            )

        explicit_name = entry.get("name")
        rule_name = (
            str(explicit_name).strip()
            if explicit_name is not None and str(explicit_name).strip()
            else build_default_rule_name(function_name.strip(), arguments, index)
        )

        try:
            severity = CheckSeverity(str(raw_severity).strip().lower())
            parsed_rules.append(
                QualityRule(
                    name=rule_name,
                    function=function_name.strip(),
                    arguments=dict(arguments),
                    severity=severity,
                )
            )
        except (ValueError, ValidationError) as exc:
            raise TransformationConfigError(
                f"Invalid quality rule '{rule_name}' at index {index}: {exc}"
            ) from exc

    return parsed_rules


def load_quality_rules(
    config_name: str | Path,
    package: str | None = None,
    *,
    config_dir: Path | str | None = None,
) -> list[QualityRule]:
    """Load and parse a QA YAML file into core QualityRule objects."""
    raw_rules = read_config(
        config_name=config_name,
        package=package,
        config_dir=config_dir,
    )
    return parse_quality_rules(raw_rules)
