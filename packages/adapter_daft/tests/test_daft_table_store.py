"""Live PyIceberg v2 and Daft tests for DaftTableStore."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import daft
import narwhals as nw
import polars as pl
import pytest

from dataplatform.adapter_daft.catalog_config import (
    DaftAdapterOptions,
    DaftCatalogKind,
    build_pyiceberg_catalog_properties,
)
from dataplatform.adapter_daft.daft_table_store import DaftTableStore
from dataplatform.core.adapter_registry import (
    create_table_store,
    list_available_adapters,
)
from dataplatform.core.exceptions import TableNotFoundError
from dataplatform.core.platform_config import EnvironmentConfig, PlatformConfig
from dataplatform.core.secret_provider import EnvironmentSecretProvider
from dataplatform.core.table_store import TableStore, WriteSpec, WriteStrategy


def build_sqlite_iceberg_platform_config(tmp_path: Path) -> PlatformConfig:
    """Create a PlatformConfig backed by a local SQLite Iceberg v2 catalog."""
    warehouse_dir = tmp_path / "warehouse"
    warehouse_dir.mkdir(parents=True, exist_ok=True)
    return PlatformConfig(
        name="daft-iceberg-test",
        default_environment="local",
        adapter="daft",
        environments={
            "local": EnvironmentConfig(
                adapter_options={
                    "catalog_kind": "iceberg_sql",
                    "catalog_name": "local_iceberg",
                    "uri": f"sqlite:///{tmp_path / 'iceberg.db'}",
                    "warehouse": f"file://{warehouse_dir}",
                    "format_version": 2,
                }
            )
        },
    )


def test_daft_adapter_protocol_and_plugin_discovery(tmp_path: Path) -> None:
    assert "daft" in list_available_adapters()

    config = build_sqlite_iceberg_platform_config(tmp_path)
    store = create_table_store(config)
    assert isinstance(store, DaftTableStore)
    assert isinstance(store, TableStore)


def test_daft_iceberg_v2_guardrails_and_catalog_properties(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with pytest.raises(ValueError, match="format_version=2"):
        DaftAdapterOptions(
            catalog_kind=DaftCatalogKind.ICEBERG_REST,
            uri="https://lakekeeper.example.com/catalog",
            format_version=3,
        )

    with pytest.raises(ValueError, match="s3_table_bucket_arn"):
        DaftAdapterOptions(catalog_kind=DaftCatalogKind.S3_TABLES)

    monkeypatch.setenv("LAKEKEEPER_TOKEN", "secret-jwt")
    rest_options = DaftAdapterOptions(
        catalog_kind=DaftCatalogKind.ICEBERG_REST,
        uri="https://lakekeeper.example.com/catalog",
        warehouse="analytics",
        token_env_var="LAKEKEEPER_TOKEN",
    )
    rest_props = build_pyiceberg_catalog_properties(
        rest_options, EnvironmentSecretProvider()
    )
    assert rest_props["type"] == "rest"
    assert rest_props["header.X-Iceberg-Access-Delegation"] == "vended-credentials"
    assert rest_props["token"] == "secret-jwt"

    s3tables_options = DaftAdapterOptions(
        catalog_kind=DaftCatalogKind.S3_TABLES,
        s3_table_bucket_arn="arn:aws:s3tables:us-east-1:123456789012:bucket/demo",
        region_name="us-east-1",
    )
    s3_props = build_pyiceberg_catalog_properties(
        s3tables_options, EnvironmentSecretProvider()
    )
    assert s3_props["rest.signing-name"] == "s3tables"
    assert s3_props["rest.sigv4-enabled"] == "true"


def test_daft_overwrite_append_and_narwhals_lazy_read(tmp_path: Path) -> None:
    config = build_sqlite_iceberg_platform_config(tmp_path)
    store = DaftTableStore(config)

    assert store.table_exists("bronze.crm.accounts") is False
    assert store.get_latest_version("bronze.crm.accounts") is None
    with pytest.raises(TableNotFoundError):
        store.read_table("bronze.crm.accounts")

    v1 = store.write_table(
        daft.from_pydict({"id": [1, 2], "name": ["Acme", "Beta"]}),
        "bronze.crm.accounts",
        WriteSpec(strategy=WriteStrategy.OVERWRITE),
    )
    assert v1.row_count == 2
    assert store.table_exists("bronze.crm.accounts") is True
    assert store.list_tables("bronze", "crm") == ["accounts"]

    v2 = store.write_table(
        pl.DataFrame({"id": [3], "name": ["Gamma"]}),
        "bronze.crm.accounts",
        WriteSpec(strategy=WriteStrategy.APPEND),
    )
    assert v2.version != v1.version
    assert v2.row_count == 3

    lazy_frame = store.read_table("bronze.crm.accounts")
    assert isinstance(lazy_frame, nw.LazyFrame)
    out_df = pl.DataFrame(lazy_frame.collect().to_arrow()).sort("id")
    assert out_df["id"].to_list() == [1, 2, 3]
    assert out_df["name"].to_list() == ["Acme", "Beta", "Gamma"]

    delta_df = pl.DataFrame(
        store
        .read_table("bronze.crm.accounts", starting_version=v1.version)
        .collect()
        .to_arrow()
    )
    assert delta_df["id"].to_list() == [3]


def test_daft_partition_overwrite_and_upsert_keys_audit_columns(
    tmp_path: Path,
) -> None:
    config = build_sqlite_iceberg_platform_config(tmp_path)
    t1 = datetime(2025, 7, 1, 10, 0, tzinfo=UTC)
    t2 = t1 + timedelta(days=1)
    t3 = t1 + timedelta(days=2)
    clock_times = iter([t1, t2, t3])
    store = DaftTableStore(config, clock=lambda: next(clock_times))

    store.write_table(
        pl.DataFrame({
            "id": [1, 2, 3],
            "region": ["us", "eu", "us"],
            "email": ["a@test.com", None, "c@test.com"],
        }),
        "silver.crm.users",
        WriteSpec(strategy=WriteStrategy.UPSERT_KEYS, key_columns=("id",)),
    )

    # Upsert: id=1 unchanged, id=2 NULL->value, id=3 value->NULL, id=4 new.
    store.write_table(
        pl.DataFrame({
            "id": [1, 2, 3, 4],
            "region": ["us", "eu", "us", "ap"],
            "email": ["a@test.com", "b@test.com", None, "d@test.com"],
        }),
        "silver.crm.users",
        WriteSpec(strategy=WriteStrategy.UPSERT_KEYS, key_columns=("id",)),
    )

    upserted_df = pl.DataFrame(
        store.read_table("silver.crm.users").collect().to_arrow()
    ).sort("id")
    assert upserted_df["id"].to_list() == [1, 2, 3, 4]
    assert upserted_df["email"].to_list() == [
        "a@test.com",
        "b@test.com",
        None,
        "d@test.com",
    ]
    created = upserted_df["created_date"].to_list()
    modified = upserted_df["last_modified_date"].to_list()
    assert created[0] == t1 and modified[0] == t1
    assert created[1] == t1 and modified[1] == t2
    assert created[2] == t1 and modified[2] == t2
    assert created[3] == t2 and modified[3] == t2

    # Partition overwrite replaces only region='us' while leaving eu and ap intact.
    store.write_table(
        pl.DataFrame({
            "id": [10],
            "region": ["us"],
            "email": ["us-only@test.com"],
        }),
        "silver.crm.users",
        WriteSpec(
            strategy=WriteStrategy.PARTITION_OVERWRITE,
            partition_columns=("region",),
        ),
    )
    after_part_df = pl.DataFrame(
        store.read_table("silver.crm.users").collect().to_arrow()
    ).sort("id")
    assert after_part_df["id"].to_list() == [2, 4, 10]
    assert after_part_df["region"].to_list() == ["eu", "ap", "us"]
