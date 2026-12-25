"""Platform configuration loading and environment-aware table identifier resolution."""

from __future__ import annotations

import os
import tomllib
from dataclasses import dataclass
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

from dataplatform.core.exceptions import (
    InvalidTableIdentifierError,
    PlatformConfigError,
)

PLATFORM_CONFIG_ENV_VAR = "DATAPLATFORM_CONFIG_PATH"
PLATFORM_ENVIRONMENT_ENV_VAR = "DATAPLATFORM_ENV"
DEFAULT_CONFIG_FILENAME = "platform.toml"


@dataclass(frozen=True)
class TableIdentifier:
    """Three-part catalog.schema.table reference."""

    catalog: str
    schema: str
    table: str

    @property
    def fully_qualified_name(self) -> str:
        """Return the dot-delimited catalog.schema.table identifier."""
        return f"{self.catalog}.{self.schema}.{self.table}"

    def __str__(self) -> str:
        return self.fully_qualified_name


class CatalogLayersConfig(BaseModel):
    """Logical medallion catalog names configured for a workspace."""

    model_config = ConfigDict(extra="forbid")

    bronze: str = "bronze"
    silver: str = "silver"
    gold: str = "gold"
    quarantine: str = "quarantine"


class EnvironmentConfig(BaseModel):
    """Environment-specific catalog prefixing and adapter settings."""

    model_config = ConfigDict(extra="forbid")

    catalog_prefix: str = ""
    shared_bronze_catalog: bool = False
    isolated_bronze_schemas: tuple[str, ...] = ()
    unprefixed_catalogs: tuple[str, ...] = ("sandbox",)
    adapter_options: dict[str, object] = Field(default_factory=dict)


class PlatformConfig(BaseModel):
    """Top-level platform configuration loaded from platform.toml."""

    model_config = ConfigDict(extra="forbid")

    name: str
    default_environment: str = "local"
    adapter: str = "local"
    catalog: CatalogLayersConfig = Field(default_factory=CatalogLayersConfig)
    environments: dict[str, EnvironmentConfig] = Field(
        default_factory=lambda: {"local": EnvironmentConfig()}
    )

    @field_validator("name", "default_environment", "adapter")
    @classmethod
    def validate_non_empty_name(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("Configuration string fields must not be blank.")
        return stripped

    def get_environment_config(
        self, environment: str | None = None
    ) -> tuple[str, EnvironmentConfig]:
        """Resolve the active environment name and its configuration."""
        active_env = (
            environment
            or os.getenv(PLATFORM_ENVIRONMENT_ENV_VAR)
            or self.default_environment
        )
        if active_env not in self.environments:
            available = ", ".join(sorted(self.environments))
            raise PlatformConfigError(
                f"Unknown environment '{active_env}'. "
                f"Configured environments: {available}"
            )
        return active_env, self.environments[active_env]


def parse_table_identifier(logical_name: str) -> TableIdentifier:
    """Parse and validate a three-part catalog.schema.table name."""
    parts = logical_name.split(".")
    if len(parts) != 3:
        raise InvalidTableIdentifierError(
            f"Invalid table name '{logical_name}'. Expected 'catalog.schema.table'."
        )

    catalog, schema, table = (part.strip() for part in parts)
    if not catalog or not schema or not table:
        raise InvalidTableIdentifierError(
            f"Invalid table name '{logical_name}'. "
            "Catalog, schema, and table must be non-empty."
        )
    return TableIdentifier(catalog=catalog, schema=schema, table=table)


def resolve_table_identifier(
    logical_name: str,
    platform_config: PlatformConfig,
    environment: str | None = None,
) -> TableIdentifier:
    """Resolve a logical medallion table name to its physical environment identifier."""
    parsed = parse_table_identifier(logical_name)
    _, env_config = platform_config.get_environment_config(environment)

    if not env_config.catalog_prefix:
        return parsed

    if parsed.catalog in env_config.unprefixed_catalogs:
        return parsed

    if (
        parsed.catalog == platform_config.catalog.bronze
        and env_config.shared_bronze_catalog
    ):
        if parsed.schema not in env_config.isolated_bronze_schemas:
            return parsed

    return TableIdentifier(
        catalog=f"{env_config.catalog_prefix}{parsed.catalog}",
        schema=parsed.schema,
        table=parsed.table,
    )


def find_platform_config_path(start_dir: Path | None = None) -> Path:
    """Locate platform.toml via env override or parent directory traversal."""
    env_override = os.getenv(PLATFORM_CONFIG_ENV_VAR)
    if env_override:
        override_path = Path(env_override).expanduser().resolve()
        if not override_path.is_file():
            raise PlatformConfigError(
                f"{PLATFORM_CONFIG_ENV_VAR} points to missing file: {override_path}"
            )
        return override_path

    current_dir = (start_dir or Path.cwd()).resolve()
    for directory in (current_dir, *current_dir.parents):
        candidate = directory / DEFAULT_CONFIG_FILENAME
        if candidate.is_file():
            return candidate

    raise PlatformConfigError(
        f"Could not find '{DEFAULT_CONFIG_FILENAME}' starting from '{current_dir}'."
    )


def load_platform_config(config_path: Path | str | None = None) -> PlatformConfig:
    """Load and validate PlatformConfig from a TOML file."""
    resolved_path = (
        Path(config_path).expanduser().resolve()
        if config_path is not None
        else find_platform_config_path()
    )
    if not resolved_path.is_file():
        raise PlatformConfigError(f"Platform config file not found: {resolved_path}")

    try:
        raw_toml = tomllib.loads(resolved_path.read_text(encoding="utf-8"))
    except tomllib.TOMLDecodeError as exc:
        raise PlatformConfigError(
            f"Invalid TOML syntax in '{resolved_path}': {exc}"
        ) from exc

    platform_section = raw_toml.get("platform")
    if not isinstance(platform_section, dict):
        raise PlatformConfigError(
            f"Missing required [platform] table in '{resolved_path}'."
        )

    payload: dict[str, object] = {
        **platform_section,
        "catalog": raw_toml.get("catalog", {}),
        "environments": raw_toml.get("environments", {"local": {}}),
    }

    try:
        return PlatformConfig.model_validate(payload)
    except ValidationError as exc:
        raise PlatformConfigError(
            f"Invalid platform configuration in '{resolved_path}': {exc}"
        ) from exc
