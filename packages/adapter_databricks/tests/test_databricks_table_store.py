"""Offline unit tests for Databricks TableStore, DQX, SQL, metadata, and FS."""

from __future__ import annotations

import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest

from dataplatform.adapter_databricks.databricks_table_store import (
    DatabricksTableStore,
)
from dataplatform.adapter_databricks.delta_sql import (
    build_merge_condition,
    build_null_safe_change_predicate,
    build_partition_replace_where,
)
from dataplatform.adapter_databricks.dqx_quality_engine import (
    DatabricksQualityEngine,
    serialize_rules_for_dqx,
)
from dataplatform.adapter_databricks.feature_store import (
    build_feature_lookups,
    load_feature_training_config,
)
from dataplatform.adapter_databricks.table_metadata import (
    DeltaMetadataProvider,
    TableProperty,
    TablePropertyType,
)
from dataplatform.adapter_databricks.workspace import (
    DatabricksAdapterOptions,
    DatabricksSecretProvider,
    create_spark_session,
    detect_workspace_environment,
)
from dataplatform.core.adapter_registry import (
    create_table_store,
    list_available_adapters,
)
from dataplatform.core.exceptions import SecretNotFoundError, TableNotFoundError
from dataplatform.core.platform_config import EnvironmentConfig, PlatformConfig
from dataplatform.core.quality_engine import (
    CheckSeverity,
    QualityEngine,
    QualityRule,
)
from dataplatform.core.secret_provider import SecretProvider
from dataplatform.core.table_store import (
    AuditColumnsConfig,
    TableStore,
    WriteSpec,
    WriteStrategy,
)


def build_databricks_platform_config() -> PlatformConfig:
    """Build a multi-environment PlatformConfig for Databricks adapter tests."""
    return PlatformConfig(
        name="dbx-test",
        default_environment="dev",
        adapter="databricks",
        environments={
            "dev": EnvironmentConfig(
                catalog_prefix="dev_",
                shared_bronze_catalog=True,
                isolated_bronze_schemas=("spatial",),
                unprefixed_catalogs=("sandbox",),
                adapter_options={"serverless": True, "secret_scope": "app-dev"},
            ),
            "prod": EnvironmentConfig(
                catalog_prefix="",
                shared_bronze_catalog=False,
                adapter_options={"serverless": True, "secret_scope": "app-prod"},
            ),
        },
    )


def test_databricks_adapter_protocols_and_plugin_discovery() -> None:
    assert "databricks" in list_available_adapters()

    config = build_databricks_platform_config()
    store = create_table_store(config)
    assert isinstance(store, DatabricksTableStore)
    assert isinstance(store, TableStore)
    assert isinstance(DatabricksQualityEngine(), QualityEngine)
    assert isinstance(DatabricksSecretProvider("scope"), SecretProvider)


def test_delta_sql_predicates_and_replace_where() -> None:
    assert build_merge_condition(["tenant_id", "user_id"]) == (
        "target.`tenant_id` = source.`tenant_id` AND "
        "target.`user_id` = source.`user_id`"
    )

    change_sql = build_null_safe_change_predicate(
        source_columns=["id", "email", "status", "created_date", "last_modified_date"],
        key_columns=["id"],
        audit_columns={"created_date", "last_modified_date"},
    )
    assert change_sql == (
        "NOT ((target.`email` <=> source.`email`) AND "
        "(target.`status` <=> source.`status`))"
    )

    assert build_null_safe_change_predicate(["id"], key_columns=["id"]) == "false"

    replace_where = build_partition_replace_where(
        partition_rows=[["us", 2025], ["eu", None]],
        partition_columns=["region", "year"],
    )
    assert replace_where == (
        "(`region` = 'us' AND `year` = 2025) OR (`region` = 'eu' AND `year` IS NULL)"
    )
    assert (
        build_partition_replace_where(
            [], ["region"], partition_filter_sql="region = 'us'"
        )
        == "region = 'us'"
    )


def test_databricks_table_store_resolution_and_write_routing() -> None:
    config = build_databricks_platform_config()
    mock_spark = MagicMock()
    mock_spark.catalog.tableExists.return_value = False
    mock_delta_cls = MagicMock()
    history_df = mock_delta_cls.forName.return_value.history.return_value
    history_df.select.return_value.first.return_value = {"version": 7}

    store = DatabricksTableStore(
        config, environment="dev", spark=mock_spark, delta_table_cls=mock_delta_cls
    )
    assert store.resolve_table_identifier("silver.crm.users").fully_qualified_name == (
        "dev_silver.crm.users"
    )
    assert store.resolve_table_identifier("bronze.crm.users").fully_qualified_name == (
        "bronze.crm.users"
    )
    assert (
        store.resolve_table_identifier("bronze.spatial.zones").fully_qualified_name
        == "dev_bronze.spatial.zones"
    )
    assert store.resolve_table_identifier("sandbox.dev.tmp").fully_qualified_name == (
        "sandbox.dev.tmp"
    )

    with pytest.raises(TableNotFoundError):
        store.read_table("silver.crm.missing")

    # Fake PySpark DataFrame with write fluent chain.
    fake_spark_df = MagicMock()
    fake_spark_df.sparkSession = mock_spark
    fake_writer = fake_spark_df.write.format.return_value
    fake_writer.mode.return_value = fake_writer
    fake_writer.option.return_value = fake_writer
    fake_writer.partitionBy.return_value = fake_writer

    # Disable audit columns so no pyspark import is required for unit test.
    version_info = store.write_table(
        fake_spark_df,
        "silver.crm.users",
        WriteSpec(
            strategy=WriteStrategy.OVERWRITE,
            partition_columns=("region",),
            audit_columns=AuditColumnsConfig(enabled=False),
        ),
    )
    fake_writer.mode.assert_called_with("overwrite")
    fake_writer.option.assert_called_with("overwriteSchema", "true")
    fake_writer.partitionBy.assert_called_with("region")
    fake_writer.saveAsTable.assert_called_with("dev_silver.crm.users")
    mock_spark.sql.assert_called_once_with(
        "ALTER TABLE dev_silver.crm.users SET TBLPROPERTIES "
        "('delta.enableRowTracking' = 'true')"
    )
    assert version_info.operation == "OVERWRITE"

    # Partition overwrite routes replaceWhere when table exists and does not
    # re-run ALTER TABLE row tracking setup.
    mock_spark.sql.reset_mock()
    mock_spark.catalog.tableExists.return_value = True
    store.write_table(
        fake_spark_df,
        "silver.crm.users",
        WriteSpec(
            strategy=WriteStrategy.PARTITION_OVERWRITE,
            partition_filter_sql="region = 'us'",
            audit_columns=AuditColumnsConfig(enabled=False),
        ),
    )
    fake_writer.option.assert_called_with("replaceWhere", "region = 'us'")
    mock_spark.sql.assert_not_called()

    # Legacy fallback sets delta.enableChangeDataFeed when enable_auto_cdf=False.
    legacy_config = PlatformConfig(
        name="dbx-legacy",
        default_environment="dev",
        adapter="databricks",
        environments={
            "dev": EnvironmentConfig(
                catalog_prefix="dev_",
                adapter_options={
                    "serverless": True,
                    "runtime_version": "16.4",
                    "enable_auto_cdf": False,
                    "auto_cdf_fallback_legacy": True,
                },
            )
        },
    )
    legacy_spark = MagicMock()
    legacy_spark.catalog.tableExists.return_value = False
    legacy_store = DatabricksTableStore(
        legacy_config,
        environment="dev",
        spark=legacy_spark,
        delta_table_cls=mock_delta_cls,
    )
    legacy_store.write_table(
        fake_spark_df,
        "silver.crm.users",
        WriteSpec(
            strategy=WriteStrategy.OVERWRITE,
            audit_columns=AuditColumnsConfig(enabled=False),
        ),
    )
    legacy_spark.sql.assert_called_once_with(
        "ALTER TABLE dev_silver.crm.users SET TBLPROPERTIES "
        "('delta.enableChangeDataFeed' = 'true')"
    )


def test_databricks_quality_engine_serializes_dqx_rules_and_counts() -> None:
    rules = [
        QualityRule(
            name="pk_present",
            function="is_not_null",
            arguments={"column": "id"},
            severity=CheckSeverity.ERROR,
        ),
        QualityRule(
            name="status_warn",
            function="is_in_list",
            arguments={"column": "status", "allowed": ["open"]},
            severity=CheckSeverity.WARN,
        ),
    ]
    serialized = serialize_rules_for_dqx(rules)
    assert serialized[0] == {
        "name": "pk_present",
        "criticality": "error",
        "check": {"function": "is_not_null", "arguments": {"column": "id"}},
    }

    fake_valid = MagicMock()
    fake_valid.count.return_value = 8
    fake_quarantine = MagicMock()
    fake_quarantine.count.return_value = 2
    fake_dq_engine = MagicMock()
    fake_dq_engine.apply_checks_by_metadata_and_split.return_value = (
        fake_valid,
        fake_quarantine,
    )

    engine = DatabricksQualityEngine(dq_engine=fake_dq_engine)
    result = engine.apply_quality_rules(MagicMock(), rules)
    assert result.total_rows == 10
    assert result.valid_rows == 8
    assert result.quarantine_rows == 2
    assert result.has_quarantined_rows is True


def test_databricks_secret_provider_and_workspace_env_detection() -> None:
    fake_client = MagicMock()
    fake_client.get_workspace_id.return_value = 999001
    fake_client.dbutils.secrets.get.return_value = "s3cr3t"

    assert (
        detect_workspace_environment(
            {999001: "prod", 999002: "dev"}, workspace_client=fake_client
        )
        == "prod"
    )
    assert (
        detect_workspace_environment(
            {999002: "dev"},
            workspace_client=fake_client,
            fallback_environment="local",
        )
        == "local"
    )

    provider = DatabricksSecretProvider("app-prod", workspace_client=fake_client)
    assert provider.get_secret("api-key") == "s3cr3t"

    fake_client.dbutils.secrets.get.side_effect = RuntimeError("missing")
    with pytest.raises(SecretNotFoundError):
        provider.get_secret("missing")


def test_delta_metadata_provider_and_feature_store_yaml(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="must be integer"):
        TableProperty("delta.minReaderVersion", True, TablePropertyType.INTEGER)

    @dataclass
    class FakeRow:
        key: str
        value: str

    mock_spark = MagicMock()
    mock_spark.sql.return_value.collect.return_value = [
        FakeRow("delta.changeDataFeedEnabled", "true"),
        FakeRow("delta.minReaderVersion", "2"),
        FakeRow("location", "s3://ignored-reserved"),
    ]
    provider = DeltaMetadataProvider(mock_spark, "silver.crm.users")
    props = provider.get_properties()
    assert props["delta.changeDataFeedEnabled"].value is True
    assert props["delta.minReaderVersion"].value == 2
    assert "location" not in props

    with pytest.raises(ValueError, match="reserved property"):
        provider.set_property("owner", "alice")

    yaml_file = tmp_path / "feature_lookup.yml"
    yaml_file.write_text(
        """
label_column: churned
exclude_columns:
  - member_id
feature_lookups:
  - table_name: feature_store.crm.member_features
    lookup_key: member_id
    feature_names:
      - tenure_days
    lookback_window_days: 30
""".strip(),
        encoding="utf-8",
    )
    config = load_feature_training_config(yaml_file)
    assert config.label_column == "churned"
    captured: list[dict[str, Any]] = []

    def fake_lookup_cls(**kwargs: Any) -> dict[str, Any]:
        captured.append(kwargs)
        return kwargs

    lookups = build_feature_lookups(config, feature_lookup_cls=fake_lookup_cls)
    assert len(lookups) == 1
    assert captured[0]["table_name"] == "feature_store.crm.member_features"
    assert captured[0]["lookback_window"].days == 30


@pytest.mark.parametrize(
    ("runtime_version", "expected_calls"),
    [("client.6", ["getOrCreate"]), (None, ["serverless", "getOrCreate"])],
)
def test_create_spark_session_reuses_the_platform_session_on_databricks(
    monkeypatch: pytest.MonkeyPatch,
    runtime_version: str | None,
    expected_calls: list[str],
) -> None:
    builder = MagicMock()
    builder.serverless.return_value = builder
    connect_module = MagicMock()
    connect_module.DatabricksSession.builder = builder
    monkeypatch.setitem(sys.modules, "databricks.connect", connect_module)
    if runtime_version is None:
        monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    else:
        monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", runtime_version)

    create_spark_session(DatabricksAdapterOptions(serverless=True))

    assert [call[0] for call in builder.method_calls] == expected_calls
