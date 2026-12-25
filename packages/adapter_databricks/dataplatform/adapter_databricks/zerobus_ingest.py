"""Serverless Zerobus Ingest helper for pushing Bronze events into Unity Catalog."""

from __future__ import annotations

import importlib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from dataplatform.core.exceptions import (
    DataPlatformError,
    InvalidTableIdentifierError,
)
from dataplatform.core.logger import get_logger
from dataplatform.core.platform_config import parse_table_identifier
from dataplatform.core.secret_provider import SecretProvider

logger = get_logger(__name__)


class ZerobusIngestError(DataPlatformError):
    """Raised when Zerobus Ingest stream creation or record delivery fails."""


class ZerobusTableConfig(BaseModel):
    """Typed target configuration for Databricks Zerobus Ingest streams."""

    model_config = ConfigDict(extra="forbid")

    server_endpoint: str = Field(
        ...,
        description=(
            "Regional Zerobus Ingest endpoint URL "
            "(e.g. https://<workspace-id>.zerobus.<region>.cloud.databricks.com)."
        ),
    )
    workspace_url: str = Field(
        ...,
        description="Databricks workspace URL hosting the Unity Catalog target table.",
    )
    table_name: str = Field(
        ...,
        description="Three-part Unity Catalog table identifier (catalog.schema.table).",
    )
    client_id_secret: str = Field(
        default="zerobus_client_id",
        description="Secret name resolved via SecretProvider for OAuth client_id.",
    )
    client_secret_name: str = Field(
        default="zerobus_client_secret",
        description="Secret name resolved via SecretProvider for OAuth client_secret.",
    )

    @field_validator("server_endpoint", "workspace_url")
    @classmethod
    def validate_https_url(cls, value: str) -> str:
        """Require explicit HTTPS URLs for Zerobus endpoints and workspace hosts."""
        stripped = value.strip()
        if not stripped.startswith("https://"):
            raise ValueError("Zerobus endpoints must start with 'https://'.")
        return stripped

    @field_validator("table_name")
    @classmethod
    def validate_table_identifier(cls, value: str) -> str:
        """Validate three-part Unity Catalog catalog.schema.table format."""
        try:
            return parse_table_identifier(value).fully_qualified_name
        except InvalidTableIdentifierError as exc:
            raise ValueError(str(exc)) from exc


@dataclass(frozen=True)
class ZerobusIngestResult:
    """Summary returned after pushing a batch of records through Zerobus Ingest."""

    table_name: str
    records_ingested: int
    last_offset: Any | None = None


def create_zerobus_sdk(
    server_endpoint: str,
    workspace_url: str,
) -> Any:
    """Lazily construct a synchronous ZerobusSdk client."""
    try:
        sync_mod = importlib.import_module("zerobus.sdk.sync")
    except ImportError as exc:
        raise ZerobusIngestError(
            "databricks-zerobus-ingest-sdk is not installed. "
            "Install adapter-databricks[zerobus] to push records to Zerobus Ingest."
        ) from exc
    return sync_mod.ZerobusSdk(server_endpoint, workspace_url)


def build_zerobus_table_properties(
    table_name: str,
    proto_descriptor: Any | None = None,
) -> Any:
    """Construct a zerobus.sdk.shared.TableProperties descriptor lazily."""
    try:
        shared_mod = importlib.import_module("zerobus.sdk.shared")
    except ImportError as exc:
        raise ZerobusIngestError(
            "databricks-zerobus-ingest-sdk is not installed. "
            "Install adapter-databricks[zerobus] to push records to Zerobus Ingest."
        ) from exc
    if proto_descriptor is not None:
        return shared_mod.TableProperties(table_name, proto_descriptor)
    return shared_mod.TableProperties(table_name)


def push_records_to_zerobus(
    config: ZerobusTableConfig,
    records: Iterable[Mapping[str, Any]],
    *,
    secret_provider: SecretProvider | None = None,
    client_id: str | None = None,
    client_secret: str | None = None,
    proto_descriptor: Any | None = None,
    sdk: Any | None = None,
    table_properties: Any | None = None,
) -> ZerobusIngestResult:
    """Push JSON or Protobuf-compatible records into Unity Catalog via Zerobus."""
    resolved_client_id = client_id
    resolved_client_secret = client_secret
    if resolved_client_id is None or resolved_client_secret is None:
        if secret_provider is None:
            raise ZerobusIngestError(
                "Provide either explicit client_id/client_secret or a SecretProvider."
            )
        resolved_client_id = resolved_client_id or secret_provider.get_secret(
            config.client_id_secret
        )
        resolved_client_secret = resolved_client_secret or secret_provider.get_secret(
            config.client_secret_name
        )

    active_sdk = sdk or create_zerobus_sdk(config.server_endpoint, config.workspace_url)
    active_properties = (
        table_properties
        if table_properties is not None
        else build_zerobus_table_properties(
            config.table_name, proto_descriptor=proto_descriptor
        )
    )

    try:
        stream = active_sdk.create_stream(
            resolved_client_id,
            resolved_client_secret,
            active_properties,
        )
    except Exception as exc:
        raise ZerobusIngestError(
            f"Failed to open Zerobus stream for table '{config.table_name}'."
        ) from exc

    records_ingested = 0
    last_offset: Any | None = None
    try:
        for record in records:
            payload = dict(record)
            last_offset = stream.ingest_record_offset(payload)
            records_ingested += 1
    except Exception as exc:
        raise ZerobusIngestError(
            f"Zerobus ingest failed for table '{config.table_name}' after "
            f"{records_ingested} record(s)."
        ) from exc
    finally:
        stream.close()

    logger.info(
        "Ingested %s record(s) into '%s' via Zerobus Ingest.",
        records_ingested,
        config.table_name,
    )
    return ZerobusIngestResult(
        table_name=config.table_name,
        records_ingested=records_ingested,
        last_offset=last_offset,
    )
