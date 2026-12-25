"""Unit tests for Databricks Zerobus Ingest helper and credential safety."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from dataplatform.adapter_databricks.zerobus_ingest import (
    ZerobusIngestError,
    ZerobusTableConfig,
    push_records_to_zerobus,
)
from dataplatform.core.secret_provider import EnvironmentSecretProvider


def test_zerobus_table_config_validates_https_and_three_part_name() -> None:
    cfg = ZerobusTableConfig(
        server_endpoint="https://123456.zerobus.us-west-2.cloud.databricks.com",
        workspace_url="https://dbc-example.cloud.databricks.com",
        table_name="bronze.telemetry.events",
    )
    assert cfg.table_name == "bronze.telemetry.events"

    with pytest.raises(ValueError, match="https://"):
        ZerobusTableConfig(
            server_endpoint="http://insecure.example.com",
            workspace_url="https://dbc-example.cloud.databricks.com",
            table_name="bronze.telemetry.events",
        )

    with pytest.raises(ValueError):
        ZerobusTableConfig(
            server_endpoint="https://123456.zerobus.us-west-2.cloud.databricks.com",
            workspace_url="https://dbc-example.cloud.databricks.com",
            table_name="only_two.parts",
        )


def test_push_records_to_zerobus_uses_secret_provider_and_closes_stream(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ZEROBUS_CLIENT_ID", "client-123")
    monkeypatch.setenv("ZEROBUS_CLIENT_SECRET", "super-secret-value")

    cfg = ZerobusTableConfig(
        server_endpoint="https://123456.zerobus.us-west-2.cloud.databricks.com",
        workspace_url="https://dbc-example.cloud.databricks.com",
        table_name="bronze.telemetry.events",
    )
    fake_stream = MagicMock()
    fake_stream.ingest_record_offset.side_effect = [101, 102]
    fake_sdk = MagicMock()
    fake_sdk.create_stream.return_value = fake_stream
    fake_props = object()

    result = push_records_to_zerobus(
        cfg,
        [{"device": "a", "temp": 21}, {"device": "b", "temp": 22}],
        secret_provider=EnvironmentSecretProvider(),
        sdk=fake_sdk,
        table_properties=fake_props,
    )

    assert result.records_ingested == 2
    assert result.last_offset == 102
    assert result.table_name == "bronze.telemetry.events"
    fake_sdk.create_stream.assert_called_once_with(
        "client-123", "super-secret-value", fake_props
    )
    assert fake_stream.ingest_record_offset.call_count == 2
    fake_stream.close.assert_called_once()


def test_push_records_to_zerobus_closes_stream_on_mid_batch_error() -> None:
    cfg = ZerobusTableConfig(
        server_endpoint="https://123456.zerobus.us-west-2.cloud.databricks.com",
        workspace_url="https://dbc-example.cloud.databricks.com",
        table_name="bronze.telemetry.events",
    )
    fake_stream = MagicMock()
    fake_stream.ingest_record_offset.side_effect = [1, RuntimeError("grpc timeout")]
    fake_sdk = MagicMock()
    fake_sdk.create_stream.return_value = fake_stream

    with pytest.raises(ZerobusIngestError, match="after 1 record"):
        push_records_to_zerobus(
            cfg,
            [{"id": 1}, {"id": 2}],
            client_id="cid",
            client_secret="csec",
            sdk=fake_sdk,
            table_properties=object(),
        )

    fake_stream.close.assert_called_once()
