"""Tests for TableStore contracts, QualityEngine, SecretProvider, and lazy imports."""

import importlib

import pytest
from pydantic import ValidationError

from dataplatform.core.exceptions import SecretNotFoundError
from dataplatform.core.quality_engine import (
    CheckSeverity,
    QualityRule,
    QualitySplitResult,
)
from dataplatform.core.secret_provider import (
    EnvironmentSecretProvider,
    normalize_secret_env_key,
)
from dataplatform.core.table_store import WriteSpec, WriteStrategy


def test_write_spec_validates_strategy_invariants() -> None:
    with pytest.raises(ValidationError, match="key_columns"):
        WriteSpec(strategy=WriteStrategy.UPSERT_KEYS)

    with pytest.raises(ValidationError, match="partition_columns"):
        WriteSpec(strategy=WriteStrategy.PARTITION_OVERWRITE)

    upsert_spec = WriteSpec(
        strategy=WriteStrategy.UPSERT_KEYS,
        key_columns=("member_id", "club_id"),
    )
    assert upsert_spec.audit_columns.enabled is True

    partition_spec = WriteSpec(
        strategy=WriteStrategy.PARTITION_OVERWRITE,
        partition_filter_sql="event_date = DATE '2026-01-01'",
    )
    assert partition_spec.partition_filter_sql is not None


def test_quality_split_result_reports_quarantine_presence() -> None:
    rule = QualityRule(
        name="member_id_not_null",
        function="is_not_null",
        arguments={"column": "member_id"},
        severity=CheckSeverity.ERROR,
    )
    assert rule.severity == CheckSeverity.ERROR

    clean_split = QualitySplitResult(
        valid_df=[],
        quarantine_df=[],
        total_rows=10,
        valid_rows=10,
        quarantine_rows=0,
    )
    assert clean_split.has_quarantined_rows is False

    quarantined_split = QualitySplitResult(
        valid_df=[],
        quarantine_df=[],
        total_rows=10,
        valid_rows=8,
        quarantine_rows=2,
    )
    assert quarantined_split.has_quarantined_rows is True


def test_environment_secret_provider_normalizes_and_isolates_missing_keys() -> None:
    assert normalize_secret_env_key("google-maps", "DP_") == "DP_GOOGLE_MAPS"

    provider = EnvironmentSecretProvider(
        env_prefix="DP_",
        environ={"DP_GOOGLE_MAPS": "secret-val-123", "DP_exactKey": "exact-val"},
    )
    assert provider.get_secret("google-maps") == "secret-val-123"
    assert provider.get_secret("exactKey") == "exact-val"

    with pytest.raises(SecretNotFoundError, match="missing-key"):
        provider.get_secret("missing-key")


@pytest.mark.parametrize(
    "module_name",
    [
        "dataplatform.core",
        "dataplatform.core.secret_manager",
        "dataplatform.core.spark_session",
        "dataplatform.core.table_infra",
        "dataplatform.core.mlflow_experiment",
        "dataplatform.core.pyfunc_model",
    ],
)
def test_core_modules_import_without_cloud_side_effects(module_name: str) -> None:
    imported = importlib.import_module(module_name)
    assert imported is not None
