"""Live DuckLake and Iceberg REST guardrail tests for MotherDuckTableStore."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest

from dataplatform.adapter_motherduck.catalog_config import (
    MotherDuckAdapterOptions,
    MotherDuckCatalogMode,
)
from dataplatform.adapter_motherduck.motherduck_table_store import (
    MotherDuckTableStore,
)
from dataplatform.adapter_motherduck.sql_builder import (
    build_ducklake_attach_sql,
    build_iceberg_rest_attach_sql,
)
from dataplatform.core.adapter_registry import (
    create_table_store,
    list_available_adapters,
)
from dataplatform.core.exceptions import (
    TableNotFoundError,
    UnsupportedWriteStrategyError,
)
from dataplatform.core.platform_config import EnvironmentConfig, PlatformConfig
from dataplatform.core.table_store import TableStore, WriteSpec, WriteStrategy
from dataplatform.mcp_catalog.catalog_inspector import CatalogInspector


def build_ducklake_platform_config(tmp_path: Path) -> PlatformConfig:
    """Create a PlatformConfig backed by per-catalog local DuckLake files."""
    return PlatformConfig(
        name="ducklake-test",
        default_environment="local",
        adapter="motherduck",
        environments={
            "local": EnvironmentConfig(
                adapter_options={
                    "mode": "ducklake",
                    "database": ":memory:",
                    "ducklake_metadata_uri": str(tmp_path / "{catalog}.ducklake"),
                    "ducklake_data_path": str(tmp_path / "data" / "{catalog}"),
                }
            )
        },
    )


def test_motherduck_adapter_protocol_and_plugin_discovery(tmp_path: Path) -> None:
    available = list_available_adapters()
    assert "motherduck" in available
    assert "ducklake" in available

    config = build_ducklake_platform_config(tmp_path)
    store = create_table_store(config)
    assert isinstance(store, MotherDuckTableStore)
    assert isinstance(store, TableStore)
    store.close()


def test_ducklake_overwrite_append_and_table_changes_cdc(tmp_path: Path) -> None:
    config = build_ducklake_platform_config(tmp_path)
    t0 = datetime(2025, 5, 1, 12, 0, tzinfo=UTC)
    clock_times = iter([t0, t0 + timedelta(hours=1)])

    with MotherDuckTableStore(config, clock=lambda: next(clock_times)) as store:
        assert store.table_exists("bronze.crm.customers") is False
        assert store.get_latest_version("bronze.crm.customers") is None
        with pytest.raises(TableNotFoundError):
            store.read_table("bronze.crm.customers")

        v1 = store.write_table(
            pl.DataFrame({"id": [1, 2], "name": ["Alice", "Bob"]}),
            "bronze.crm.customers",
            WriteSpec(strategy=WriteStrategy.OVERWRITE),
        )
        assert v1.row_count == 2
        assert store.table_exists("bronze.crm.customers") is True
        assert store.list_tables("bronze", "crm") == ["customers"]

        v2 = store.write_table(
            pl.DataFrame({"id": [3], "name": ["Carol"]}),
            "bronze.crm.customers",
            WriteSpec(strategy=WriteStrategy.APPEND),
        )
        assert v2.version > v1.version
        assert v2.row_count == 3

        full_df = store.read_table("bronze.crm.customers").collect().sort("id")
        assert full_df["id"].to_list() == [1, 2, 3]
        assert full_df["name"].to_list() == ["Alice", "Bob", "Carol"]

        # Incremental CDC read after v1 returns only batch 2 via ducklake_table_changes.
        changes_df = store.read_table(
            "bronze.crm.customers", starting_version=v1.version
        ).collect()
        assert changes_df["id"].to_list() == [3]
        assert changes_df["change_type"].to_list() == ["insert"]


def test_ducklake_upsert_keys_preserves_created_date_and_detects_null_changes(
    tmp_path: Path,
) -> None:
    config = build_ducklake_platform_config(tmp_path)
    t1 = datetime(2025, 6, 1, 10, 0, tzinfo=UTC)
    t2 = datetime(2025, 6, 2, 10, 0, tzinfo=UTC)
    clock_times = iter([t1, t2])

    with MotherDuckTableStore(config, clock=lambda: next(clock_times)) as store:
        store.write_table(
            pl.DataFrame({
                "id": [1, 2, 3],
                "email": ["a@test.com", None, "c@test.com"],
            }),
            "silver.crm.users",
            WriteSpec(strategy=WriteStrategy.UPSERT_KEYS, key_columns=("id",)),
        )

        # id=1 unchanged, id=2 NULL->value, id=3 value->NULL, id=4 inserted.
        store.write_table(
            pl.DataFrame({
                "id": [1, 2, 3, 4],
                "email": ["a@test.com", "b@test.com", None, "d@test.com"],
            }),
            "silver.crm.users",
            WriteSpec(strategy=WriteStrategy.UPSERT_KEYS, key_columns=("id",)),
        )

        result_df = store.read_table("silver.crm.users").collect().sort("id")
        assert result_df["id"].to_list() == [1, 2, 3, 4]
        assert result_df["email"].to_list() == [
            "a@test.com",
            "b@test.com",
            None,
            "d@test.com",
        ]

        created = result_df["created_date"].to_list()
        modified = result_df["last_modified_date"].to_list()
        # Unchanged row keeps both t1 timestamps.
        assert created[0] == t1 and modified[0] == t1
        # Updated rows preserve created_date=t1 and advance last_modified_date=t2.
        assert created[1] == t1 and modified[1] == t2
        assert created[2] == t1 and modified[2] == t2
        # Inserted row receives fresh t2 timestamps.
        assert created[3] == t2 and modified[3] == t2


def test_ducklake_partition_overwrite_by_columns_and_sql_filter(tmp_path: Path) -> None:
    config = build_ducklake_platform_config(tmp_path)
    with MotherDuckTableStore(config) as store:
        store.write_table(
            pl.DataFrame({
                "id": [1, 2, 3],
                "region": ["us", "eu", "us"],
                "amount": [10, 20, 30],
            }),
            "silver.sales.orders",
            WriteSpec(strategy=WriteStrategy.OVERWRITE),
        )

        store.write_table(
            pl.DataFrame({"id": [10], "region": ["us"], "amount": [99]}),
            "silver.sales.orders",
            WriteSpec(
                strategy=WriteStrategy.PARTITION_OVERWRITE,
                partition_columns=("region",),
            ),
        )
        after_col_df = store.read_table("silver.sales.orders").collect().sort("id")
        assert after_col_df["id"].to_list() == [2, 10]
        assert after_col_df["region"].to_list() == ["eu", "us"]

        store.write_table(
            pl.DataFrame({"id": [20], "region": ["eu"], "amount": [200]}),
            "silver.sales.orders",
            WriteSpec(
                strategy=WriteStrategy.PARTITION_OVERWRITE,
                partition_filter_sql="region = 'eu'",
            ),
        )
        after_sql_df = store.read_table("silver.sales.orders").collect().sort("id")
        assert after_sql_df["id"].to_list() == [10, 20]
        assert after_sql_df["amount"].to_list() == [99, 200]


def test_iceberg_rest_guardrails_block_remote_signing_and_upserts() -> None:
    with pytest.raises(ValueError, match="remote-signing"):
        MotherDuckAdapterOptions(
            mode=MotherDuckCatalogMode.ICEBERG_REST,
            iceberg_endpoint="https://catalog.example.com/iceberg",
            iceberg_access_delegation_mode="remote_signing",
        )

    with pytest.raises(ValueError, match="remote-signing"):
        build_iceberg_rest_attach_sql(
            catalog_alias="silver",
            endpoint="https://catalog.example.com/iceberg",
            access_delegation_mode="remote-signing",
        )

    attach_sql = build_iceberg_rest_attach_sql(
        catalog_alias="silver",
        endpoint="https://catalog.example.com/iceberg",
        warehouse="warehouse_1",
        secret_name="iceberg_secret",
    )
    assert "TYPE ICEBERG" in attach_sql
    assert "ACCESS_DELEGATION_MODE 'vended_credentials'" in attach_sql
    assert 'SECRET "iceberg_secret"' in attach_sql

    ducklake_sql = build_ducklake_attach_sql(
        "silver", "/tmp/silver.ducklake", data_path="/tmp/data"
    )
    assert "ATTACH IF NOT EXISTS 'ducklake:/tmp/silver.ducklake'" in ducklake_sql

    iceberg_config = PlatformConfig(
        name="iceberg-guard",
        default_environment="local",
        adapter="motherduck",
        environments={
            "local": EnvironmentConfig(
                adapter_options={
                    "mode": "iceberg_rest",
                    "database": ":memory:",
                    "iceberg_endpoint": "https://catalog.example.com/iceberg",
                }
            )
        },
    )
    with MotherDuckTableStore(iceberg_config) as store:
        assert WriteStrategy.UPSERT_KEYS not in store.capabilities()
        assert WriteStrategy.PARTITION_OVERWRITE in store.capabilities()
        with pytest.raises(UnsupportedWriteStrategyError, match="UPSERT_KEYS"):
            store.write_table(
                pl.DataFrame({"id": [1]}),
                "silver.crm.orders",
                WriteSpec(strategy=WriteStrategy.UPSERT_KEYS, key_columns=("id",)),
            )


def test_mcp_query_reads_ducklake_tables_from_a_fresh_process(tmp_path: Path) -> None:
    config = PlatformConfig(
        name="acme",
        default_environment="dev",
        adapter="motherduck",
        environments={
            "dev": EnvironmentConfig(
                catalog_prefix="dev_",
                adapter_options={
                    "mode": "ducklake",
                    "ducklake_metadata_uri": str(tmp_path / "{catalog}.ducklake"),
                    "ducklake_data_path": str(tmp_path / "data" / "{catalog}"),
                },
            )
        },
    )
    with MotherDuckTableStore(config) as writer:
        for table_name in ("silver.sales.orders", "gold.sales.revenue"):
            writer.write_table(
                pl.DataFrame({"region": ["west"]}),
                table_name,
                WriteSpec(strategy=WriteStrategy.OVERWRITE),
            )

    with MotherDuckTableStore(config) as reader:
        _, rows = CatalogInspector(config, reader).execute_read_only_query(
            "SELECT region FROM dev_gold.sales.revenue "
            "JOIN dev_silver.sales.orders USING (region)"
        )
    assert rows == [("west",)]
    assert not (tmp_path / "dev_bronze.ducklake").exists()
