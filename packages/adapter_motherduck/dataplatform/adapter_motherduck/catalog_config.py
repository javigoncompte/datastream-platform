"""Configuration models for MotherDuck, DuckLake, and DuckDB Iceberg REST."""

from __future__ import annotations

from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, model_validator


class MotherDuckCatalogMode(StrEnum):
    """Catalog attachment backend operated through DuckDB / MotherDuck."""

    DUCKLAKE = "ducklake"
    ICEBERG_REST = "iceberg_rest"
    MOTHERDUCK_NATIVE = "motherduck"


class MotherDuckAdapterOptions(BaseModel):
    """Typed adapter_options parsed from platform.toml for adapter_motherduck."""

    model_config = ConfigDict(extra="forbid")

    mode: MotherDuckCatalogMode = MotherDuckCatalogMode.DUCKLAKE
    database: str = ":memory:"
    token_env_var: str = "MOTHERDUCK_TOKEN"
    ducklake_metadata_uri: str | None = None
    ducklake_data_path: str | None = None
    iceberg_endpoint: str | None = None
    iceberg_warehouse: str | None = None
    iceberg_token_env_var: str | None = None
    iceberg_oauth_uri: str | None = None
    iceberg_access_delegation_mode: str = "vended_credentials"
    catalog_attachments: dict[str, str] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_mode_guardrails(self) -> MotherDuckAdapterOptions:
        normalized_delegation = (
            self.iceberg_access_delegation_mode.strip().lower().replace("-", "_")
        )
        if normalized_delegation == "remote_signing":
            raise ValueError(
                "DuckDB and MotherDuck do not support Iceberg S3 remote-signing. "
                "Configure iceberg_access_delegation_mode='vended_credentials'."
            )
        if self.mode == MotherDuckCatalogMode.ICEBERG_REST and not (
            self.iceberg_endpoint or self.catalog_attachments
        ):
            raise ValueError(
                "MotherDuckCatalogMode.ICEBERG_REST requires 'iceberg_endpoint' "
                "or explicit 'catalog_attachments'."
            )
        return self
