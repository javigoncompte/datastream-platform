"""Deprecated Spark/Databricks session helper (lazy-loaded until Phase 3)."""

from __future__ import annotations

import copy
import importlib
import logging
import os
import sys
import warnings
from typing import Any, cast

log = logging.getLogger(__name__)


class SparkSession:
    """Lazy wrapper around Databricks Connect or local PySpark sessions."""

    def __init__(self) -> None:
        warnings.warn(
            "dataplatform.core.spark_session.SparkSession is deprecated and will move "
            "to packages/adapter_databricks in Phase 3.",
            DeprecationWarning,
            stacklevel=2,
        )
        self.databricks_profile = os.getenv("DATABRICKS_CONFIG_PROFILE")
        self.databricks_config_file_path = os.getenv("DATABRICKS_CONFIG_FILE")
        self.spark = self._create_spark_session()

    def _get_workspace_client(self) -> Any:
        databricks_sdk = importlib.import_module("databricks.sdk")
        workspace_client_cls = databricks_sdk.WorkspaceClient

        if self.databricks_config_file_path and self.databricks_profile:
            return workspace_client_cls(
                config_file=self.databricks_config_file_path,
                profile=self.databricks_profile,
            )
        return workspace_client_cls()

    def _create_spark_session(self) -> Any:
        if not self.databricks_config_file_path and not self.databricks_profile:
            return self._create_pyspark_session()
        try:
            return self._create_databricks_session()
        except ImportError:
            return self._create_pyspark_session()
        except RuntimeError as runtime_error:
            if (
                "Only remote Spark Sessions using Databricks Connect are "
                "supported" in str(runtime_error)
            ):
                return self._create_databricks_session()
            raise runtime_error

    def _create_databricks_session(self) -> Any:
        os.environ["PYDEVD_WARN_EVALUATION_TIMEOUT"] = "90"

        pl = importlib.import_module("polars")
        databricks_connect = importlib.import_module("databricks.connect")
        connect_df_mod = importlib.import_module("pyspark.sql.connect.dataframe")

        def to_polars(self: Any) -> Any:
            query = self._plan.to_proto(self._session.client)
            table = self._session.client.to_table(query)
            local_table = copy.copy(table)
            return pl.from_arrow(local_table)

        cast("Any", connect_df_mod.DataFrame).toPolars = to_polars

        sys.setrecursionlimit(100000)
        workspace_client = self._get_workspace_client()
        databricks_session = databricks_connect.DatabricksSession
        if workspace_client.config:
            return databricks_session.builder.sdkConfig(
                workspace_client.config
            ).getOrCreate()
        return databricks_session.builder.remote(serverless=True).getOrCreate()

    def _create_pyspark_session(self) -> Any:
        pyspark_errors = importlib.import_module("pyspark.errors")
        pyspark_sql = importlib.import_module("pyspark.sql")
        attr_error_cls: type[Exception] = pyspark_errors.PySparkAttributeError

        spark: Any = pyspark_sql.SparkSession.builder.getOrCreate()
        try:
            cast("Any", spark).sparkContext.setCheckpointDir("/checkpointsdir")
        except attr_error_cls as exc:
            log.warning(
                "Working on interactive shell; sparkContext API is not available: %s",
                exc,
            )
        return spark

    def get_spark_session(self) -> Any:
        """Return the active Spark session."""
        return self.spark
