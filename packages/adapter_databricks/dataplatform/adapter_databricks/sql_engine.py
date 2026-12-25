"""Databricks Serverless SQL Warehouse SQLAlchemy session helpers."""

from __future__ import annotations

import os
from collections.abc import Generator
from contextlib import contextmanager
from typing import Any

from sqlalchemy.engine import Engine
from sqlmodel import Session, create_engine

from dataplatform.adapter_databricks.workspace import create_workspace_client
from dataplatform.core.logger import get_logger

logger = get_logger(__name__)


def get_sql_serverless_warehouse(
    *,
    workspace_client: Any | None = None,
) -> tuple[Any, Any]:
    """Locate the first enabled Databricks serverless SQL warehouse."""
    client = workspace_client or create_workspace_client(
        profile=os.environ.get("DATABRICKS_PROFILE"),
        host=os.environ.get("DATABRICKS_HOST"),
        token=os.environ.get("DATABRICKS_TOKEN"),
    )
    warehouses = [
        warehouse
        for warehouse in client.warehouses.list()
        if getattr(warehouse, "enable_serverless_compute", False)
    ]
    if not warehouses:
        raise RuntimeError(
            "No serverless Databricks SQL warehouse found in the active workspace."
        )
    return warehouses[0], client


def create_databricks_sql_engine(
    catalog: str,
    schema: str,
    *,
    workspace_client: Any | None = None,
    echo: bool = False,
) -> Engine:
    """Create a SQLAlchemy engine targeting a Databricks serverless SQL warehouse."""
    warehouse, client = get_sql_serverless_warehouse(workspace_client=workspace_client)
    http_path = warehouse.odbc_params.path
    host = warehouse.odbc_params.hostname
    access_token = client.config.token
    url = (
        f"databricks://token:{access_token}@{host}"
        f"?http_path={http_path}&catalog={catalog}&schema={schema}"
    )
    return create_engine(url, echo=echo)


@contextmanager
def databricks_sql_session(
    catalog: str,
    schema: str,
    *,
    workspace_client: Any | None = None,
) -> Generator[Session, None, None]:
    """Yield a managed SQLModel session against a Databricks SQL warehouse."""
    engine = create_databricks_sql_engine(
        catalog=catalog,
        schema=schema,
        workspace_client=workspace_client,
    )
    session = Session(bind=engine, autocommit=False)
    try:
        yield session
    finally:
        session.close()
