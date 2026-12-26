"""Databricks workspace configuration, lazy Spark session, and secret provider."""

from __future__ import annotations

import importlib
import os
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from dataplatform.core.exceptions import SecretNotFoundError
from dataplatform.core.logger import get_logger

logger = get_logger(__name__)


class DatabricksAdapterOptions(BaseModel):
    """Typed adapter_options parsed from platform.toml for adapter_databricks."""

    model_config = ConfigDict(extra="forbid")

    serverless: bool = True
    runtime_version: str = "19.x"
    enable_auto_cdf: bool = True
    auto_cdf_fallback_legacy: bool = False
    profile: str | None = None
    cluster_id: str | None = None
    secret_scope: str | None = None
    workspace_environments: dict[int, str] = Field(default_factory=dict)
    default_backfill_timestamp: str = "1900-01-01 00:00:00"


def create_workspace_client(
    profile: str | None = None,
    host: str | None = None,
    token: str | None = None,
) -> Any:
    """Lazily construct a Databricks WorkspaceClient."""
    sdk = importlib.import_module("databricks.sdk")
    sdk_core = importlib.import_module("databricks.sdk.core")
    config_kwargs: dict[str, Any] = {}
    if profile:
        config_kwargs["profile"] = profile
    if host:
        config_kwargs["host"] = host
    if token:
        config_kwargs["token"] = token
    if config_kwargs:
        return sdk.WorkspaceClient(config=sdk_core.Config(**config_kwargs))
    return sdk.WorkspaceClient()


def detect_workspace_environment(
    workspace_environments: dict[int, str],
    workspace_client: Any | None = None,
    *,
    fallback_environment: str = "dev",
) -> str:
    """Resolve environment name from configured Databricks workspace ID mappings."""
    if not workspace_environments:
        return fallback_environment

    client = workspace_client or create_workspace_client()
    workspace_id = int(client.get_workspace_id())
    resolved = workspace_environments.get(workspace_id)
    if resolved is None:
        logger.warning(
            "Workspace ID %s not found in workspace_environments; using '%s'.",
            workspace_id,
            fallback_environment,
        )
        return fallback_environment
    logger.info(
        "Detected Databricks environment '%s' for workspace %s.", resolved, workspace_id
    )
    return resolved


def create_spark_session(options: DatabricksAdapterOptions) -> Any:
    """Lazily obtain a Databricks Connect or cluster SparkSession."""
    db_connect = importlib.import_module("databricks.connect")
    builder = db_connect.DatabricksSession.builder
    # On Databricks, any builder setting opens a second session that needs a login.
    if "DATABRICKS_RUNTIME_VERSION" in os.environ:
        return builder.getOrCreate()
    if options.serverless:
        builder = builder.serverless(True)
    if options.profile:
        builder = builder.profile(options.profile)
    if options.cluster_id:
        builder = builder.clusterId(options.cluster_id)
    return builder.getOrCreate()


def set_jobs_task_value(
    key: str,
    value: str,
    *,
    workspace_client: Any | None = None,
) -> None:
    """Publish a Databricks Workflows task value via dbutils."""
    client = workspace_client or create_workspace_client()
    client.dbutils.jobs.taskValues.set(key, value)


def get_jobs_task_value(
    key: str,
    *,
    task_key: str | None = None,
    default: str | None = None,
    workspace_client: Any | None = None,
) -> Any:
    """Read a Databricks Workflows task value via dbutils."""
    client = workspace_client or create_workspace_client()
    if task_key is not None:
        return client.dbutils.jobs.taskValues.get(
            taskKey=task_key, key=key, default=default
        )
    return client.dbutils.jobs.taskValues.get(key)


class DatabricksSecretProvider:
    """SecretProvider backed by Databricks secret scopes (dbutils.secrets)."""

    def __init__(
        self,
        default_scope: str | None = None,
        *,
        workspace_client: Any | None = None,
    ) -> None:
        self._default_scope = default_scope
        self._workspace_client = workspace_client

    def _get_client(self) -> Any:
        if self._workspace_client is None:
            self._workspace_client = create_workspace_client()
        return self._workspace_client

    def get_secret(self, secret_name: str, scope: str | None = None) -> str:
        """Fetch a Databricks secret, raising SecretNotFoundError if absent."""
        resolved_scope = scope or self._default_scope
        if not resolved_scope:
            raise SecretNotFoundError(
                f"Cannot read Databricks secret '{secret_name}' without a secret scope."
            )
        try:
            value = self._get_client().dbutils.secrets.get(
                scope=resolved_scope, key=secret_name
            )
        except Exception as exc:
            raise SecretNotFoundError(
                f"Secret '{secret_name}' not found in Databricks scope "
                f"'{resolved_scope}'."
            ) from exc
        if value is None or str(value) == "":
            raise SecretNotFoundError(
                f"Secret '{secret_name}' in Databricks scope '{resolved_scope}' "
                "is empty."
            )
        return str(value)
