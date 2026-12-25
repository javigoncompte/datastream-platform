"""Deprecated AWS/Databricks secret helper (lazy-loaded until Phase 3)."""

from __future__ import annotations

import importlib
import json
import os
import warnings
from typing import Any

from dataplatform.core.exceptions import SecretNotFoundError
from dataplatform.core.secret_provider import EnvironmentSecretProvider


def get_secret(
    secret_name: str,
    *,
    aws_secret_scope: str = "prod-aws-secret-manager",
    region_name: str = "us-east-1",
) -> Any:
    """Resolve a secret via env vars first, then Databricks + AWS Secrets Manager."""
    warnings.warn(
        "dataplatform.core.secret_manager.get_secret is deprecated; "
        "inject a SecretProvider implementation instead.",
        DeprecationWarning,
        stacklevel=2,
    )

    try:
        return EnvironmentSecretProvider().get_secret(secret_name)
    except SecretNotFoundError:
        pass

    boto3 = importlib.import_module("boto3")
    botocore_exceptions = importlib.import_module("botocore.exceptions")
    databricks_sdk = importlib.import_module("databricks.sdk")
    client_error_cls: type[Exception] = botocore_exceptions.ClientError

    workspace_client = databricks_sdk.WorkspaceClient()
    if "AWS_ACCESS_KEY_ID" not in os.environ:
        os.environ["AWS_ACCESS_KEY_ID"] = workspace_client.dbutils.secrets.get(
            scope=aws_secret_scope,
            key="aws-access-key-id",
        )
    if "AWS_SECRET_ACCESS_KEY" not in os.environ:
        os.environ["AWS_SECRET_ACCESS_KEY"] = workspace_client.dbutils.secrets.get(
            scope=aws_secret_scope,
            key="aws-secret-access-key",
        )

    session = boto3.session.Session()
    client = session.client(service_name="secretsmanager", region_name=region_name)
    try:
        response = client.get_secret_value(SecretId=secret_name)
    except client_error_cls as exc:
        raise SecretNotFoundError(
            f"Failed to retrieve secret '{secret_name}' from AWS Secrets Manager."
        ) from exc

    parsed = json.loads(response["SecretString"])
    if isinstance(parsed, dict) and parsed:
        return next(iter(parsed.values()))
    return parsed
