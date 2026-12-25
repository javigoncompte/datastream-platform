"""Catalog configuration and Iceberg v2 guardrails for adapter_daft."""

from __future__ import annotations

from enum import StrEnum
from typing import Any

import daft
from pydantic import BaseModel, ConfigDict, Field, model_validator
from pyiceberg.catalog import Catalog, load_catalog

from dataplatform.core.exceptions import SecretNotFoundError
from dataplatform.core.secret_provider import SecretProvider


class DaftCatalogKind(StrEnum):
    """Supported catalog backends for DaftTableStore."""

    ICEBERG_REST = "iceberg_rest"
    S3_TABLES = "s3_tables"
    ICEBERG_SQL = "iceberg_sql"


class DaftAdapterOptions(BaseModel):
    """Typed adapter_options parsed from platform.toml for adapter_daft."""

    model_config = ConfigDict(extra="forbid")

    catalog_kind: DaftCatalogKind = DaftCatalogKind.ICEBERG_REST
    catalog_name: str = "dataplatform"
    uri: str | None = None
    warehouse: str | None = None
    s3_table_bucket_arn: str | None = None
    region_name: str | None = None
    token_env_var: str | None = None
    oauth_credential_env_var: str | None = None
    access_delegation_mode: str = "vended-credentials"
    format_version: int = 2
    catalog_properties: dict[str, str] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_catalog_guardrails(self) -> DaftAdapterOptions:
        if self.format_version != 2:
            raise ValueError(
                f"Unsupported Iceberg format_version={self.format_version}. "
                "PyIceberg Python writers must stay pinned to Iceberg v2 "
                "(format_version=2)."
            )
        if self.catalog_kind == DaftCatalogKind.S3_TABLES:
            if not self.s3_table_bucket_arn:
                raise ValueError(
                    "DaftCatalogKind.S3_TABLES requires 's3_table_bucket_arn'."
                )
        elif not self.uri:
            raise ValueError(
                f"DaftCatalogKind.{self.catalog_kind.name} requires 'uri'."
            )
        return self


def build_pyiceberg_catalog_properties(
    options: DaftAdapterOptions,
    secret_provider: SecretProvider,
) -> dict[str, str]:
    """Build PyIceberg catalog configuration dictionary with secret resolution."""
    props: dict[str, str] = dict(options.catalog_properties)
    if options.catalog_kind == DaftCatalogKind.ICEBERG_REST:
        props["type"] = "rest"
        if options.uri:
            props["uri"] = options.uri
        if options.warehouse:
            props["warehouse"] = options.warehouse
        props.setdefault(
            "header.X-Iceberg-Access-Delegation", options.access_delegation_mode
        )
    elif options.catalog_kind == DaftCatalogKind.ICEBERG_SQL:
        props["type"] = "sql"
        if options.uri:
            props["uri"] = options.uri
        if options.warehouse:
            props["warehouse"] = options.warehouse
    elif options.catalog_kind == DaftCatalogKind.S3_TABLES:
        props["type"] = "rest"
        if options.s3_table_bucket_arn:
            props["warehouse"] = options.s3_table_bucket_arn
        if options.region_name:
            props["rest.signing-region"] = options.region_name
            props["rest.signing-name"] = "s3tables"
            props["rest.sigv4-enabled"] = "true"
            props.setdefault(
                "uri",
                f"https://s3tables.{options.region_name}.amazonaws.com/iceberg",
            )

    if options.token_env_var:
        try:
            props["token"] = secret_provider.get_secret(options.token_env_var)
        except SecretNotFoundError:
            pass
    if options.oauth_credential_env_var:
        try:
            props["credential"] = secret_provider.get_secret(
                options.oauth_credential_env_var
            )
        except SecretNotFoundError:
            pass
    return props


def build_pyiceberg_catalog(
    options: DaftAdapterOptions,
    secret_provider: SecretProvider,
) -> Catalog:
    """Instantiate a PyIceberg Catalog from typed DaftAdapterOptions."""
    properties = build_pyiceberg_catalog_properties(options, secret_provider)
    return load_catalog(options.catalog_name, **properties)


def build_daft_catalog(
    options: DaftAdapterOptions,
    pyiceberg_catalog: Any | None = None,
) -> daft.Catalog:
    """Instantiate a Daft Catalog wrapper for Iceberg REST/SQL or S3 Tables."""
    if options.catalog_kind == DaftCatalogKind.S3_TABLES:
        if not options.s3_table_bucket_arn:
            raise ValueError("S3 Tables requires 's3_table_bucket_arn'.")
        return daft.Catalog.from_s3tables(options.s3_table_bucket_arn)
    if pyiceberg_catalog is None:
        raise ValueError("pyiceberg_catalog is required for Iceberg Daft catalogs.")
    return daft.Catalog.from_iceberg(pyiceberg_catalog)
