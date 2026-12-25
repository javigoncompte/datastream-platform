"""Tests for LocalTableStore Parquet snapshot engine across all WriteStrategy modes."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import narwhals as nw
import polars as pl
import pyarrow as pa
import pytest

from dataplatform.adapter_local.local_table_store import LocalTableStore
from dataplatform.core.adapter_registry import create_table_store
from dataplatform.core.exceptions import TableNotFoundError
from dataplatform.core.platform_config import (
    CatalogLayersConfig,
    EnvironmentConfig,
    PlatformConfig,
)
from dataplatform.core.table_store import (
    AuditColumnsConfig,
    TableStore,
    WriteSpec,
    WriteStrategy,
)


class StepClock:
    """Deterministic UTC clock advancing by 1 hour per commit."""

    def __init__(self, start: datetime) -> None:
        self._current = start

    def __call__(self) -> datetime:
        value = self._current
        self._current = self._current + timedelta(hours=1)
        return value


def build_test_platform_config(tmp_path: Path) -> PlatformConfig:
    return PlatformConfig(
        name="acme",
        default_environment="local",
        adapter="local",
        catalog=CatalogLayersConfig(),
        environments={
            "local": EnvironmentConfig(
                catalog_prefix="",
                adapter_options={"root_dir": str(tmp_path)},
            ),
            "dev": EnvironmentConfig(
                catalog_prefix="dev_",
                shared_bronze_catalog=True,
                isolated_bronze_schemas=("custom_feed",),
                unprefixed_catalogs=("sandbox",),
                adapter_options={"root_dir": str(tmp_path)},
            ),
            "prod": EnvironmentConfig(
                catalog_prefix="",
                adapter_options={"root_dir": str(tmp_path)},
            ),
        },
    )


def test_local_table_store_satisfies_protocol_and_plugin_discovery(
    tmp_path: Path,
) -> None:
    platform_config = build_test_platform_config(tmp_path)
    store = create_table_store(platform_config, environment="local")

    assert isinstance(store, TableStore)
    assert isinstance(store, LocalTableStore)
    assert store.table_exists("silver.billing.invoice") is False
    assert store.get_latest_version("silver.billing.invoice") is None

    with pytest.raises(TableNotFoundError):
        store.read_table("silver.billing.invoice")


def test_overwrite_append_schema_evolution_and_incremental_reads(
    tmp_path: Path,
) -> None:
    t0 = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    store = LocalTableStore(
        build_test_platform_config(tmp_path),
        environment="local",
        clock=StepClock(t0),
    )

    first_batch_df = pl.DataFrame({"invoice_id": [1, 2], "amount": [100.0, 200.0]})
    v1 = store.write_table(
        first_batch_df,
        "silver.billing.invoice",
        WriteSpec(strategy=WriteStrategy.OVERWRITE),
    )
    assert v1.version == 1
    assert v1.row_count == 2
    assert store.list_tables("silver", "billing") == ["invoice"]

    # Second batch appends a new evolved column (currency) as a Narwhals LazyFrame.
    second_batch_df = nw.from_native(
        pl.DataFrame({"invoice_id": [3], "amount": [300.0], "currency": ["USD"]}).lazy()
    )
    v2 = store.write_table(
        second_batch_df,
        "silver.billing.invoice",
        WriteSpec(strategy=WriteStrategy.APPEND),
    )
    assert v2.version == 2
    assert v2.row_count == 3

    full_df = pl.DataFrame(
        store.read_table("silver.billing.invoice").collect().to_arrow()
    ).sort("invoice_id")
    assert full_df["invoice_id"].to_list() == [1, 2, 3]
    assert full_df["currency"].to_list() == [None, None, "USD"]
    assert full_df["created_date"].to_list() == [t0, t0, t0 + timedelta(hours=1)]

    # Incremental read strictly after version 1 returns only batch 2.
    delta_df = pl.DataFrame(
        store
        .read_table("silver.billing.invoice", starting_version=1)
        .collect()
        .to_arrow()
    )
    assert delta_df["invoice_id"].to_list() == [3]

    # Starting version equal to latest version yields an empty frame preserving schema.
    empty_delta_df = pl.DataFrame(
        store
        .read_table("silver.billing.invoice", starting_version=2)
        .collect()
        .to_arrow()
    )
    assert empty_delta_df.height == 0
    assert "invoice_id" in empty_delta_df.columns


def test_upsert_keys_preserves_created_date_and_detects_null_safe_changes(
    tmp_path: Path,
) -> None:
    t1 = datetime(2026, 2, 1, 0, 0, tzinfo=UTC)
    t2 = t1 + timedelta(hours=1)
    store = LocalTableStore(
        build_test_platform_config(tmp_path),
        environment="local",
        clock=StepClock(t1),
    )

    initial_df = pl.DataFrame({
        "member_id": [1, 2, 3, 4, 5],
        "status": ["active", "active", None, "active", "active"],
        "note": ["ok", "same", "initial", None, "keep_untouched"],
    })
    store.write_table(
        initial_df,
        "silver.member.subscription",
        WriteSpec(strategy=WriteStrategy.UPSERT_KEYS, key_columns=("member_id",)),
    )

    # member 1: value changed -> modified bumps to t2, created stays t1
    # member 2: identical values -> both created and modified stay t1
    # member 3: NULL -> value change -> modified bumps to t2, created stays t1
    # member 4: identical including NULL -> both timestamps stay t1
    # member 5: omitted from incoming batch -> stays untouched at t1
    # member 6: brand-new key -> both created and modified are t2
    incoming_df = pl.DataFrame({
        "member_id": [1, 2, 3, 4, 6],
        "status": ["paused", "active", "active", "active", "trial"],
        "note": ["ok", "same", "initial", None, "new_signup"],
    })
    v2 = store.write_table(
        incoming_df,
        "silver.member.subscription",
        WriteSpec(strategy=WriteStrategy.UPSERT_KEYS, key_columns=("member_id",)),
    )
    assert v2.version == 2
    assert v2.row_count == 6

    result_df = pl.DataFrame(
        store.read_table("silver.member.subscription").collect().to_arrow()
    ).sort("member_id")
    rows_by_id = {row["member_id"]: row for row in result_df.to_dicts()}

    assert rows_by_id[1]["status"] == "paused"
    assert rows_by_id[1]["created_date"] == t1
    assert rows_by_id[1]["last_modified_date"] == t2

    assert rows_by_id[2]["created_date"] == t1
    assert rows_by_id[2]["last_modified_date"] == t1

    assert rows_by_id[3]["status"] == "active"
    assert rows_by_id[3]["created_date"] == t1
    assert rows_by_id[3]["last_modified_date"] == t2

    assert rows_by_id[4]["created_date"] == t1
    assert rows_by_id[4]["last_modified_date"] == t1

    assert rows_by_id[5]["note"] == "keep_untouched"
    assert rows_by_id[5]["created_date"] == t1
    assert rows_by_id[5]["last_modified_date"] == t1

    assert rows_by_id[6]["status"] == "trial"
    assert rows_by_id[6]["created_date"] == t2
    assert rows_by_id[6]["last_modified_date"] == t2


def test_partition_overwrite_by_columns_and_by_sql_filter(tmp_path: Path) -> None:
    store = LocalTableStore(build_test_platform_config(tmp_path), environment="local")
    no_audit = AuditColumnsConfig(enabled=False)

    seed_df = pl.DataFrame({
        "event_date": ["2026-01-01", "2026-01-02", "2026-01-02", None],
        "region": ["us", "us", "eu", "us"],
        "revenue": [10, 20, 30, 40],
    })
    store.write_table(
        seed_df,
        "gold.sales.daily_revenue",
        WriteSpec(strategy=WriteStrategy.OVERWRITE, audit_columns=no_audit),
    )

    # Replace only (2026-01-02, us) partition via partition_columns.
    replacement_df = pl.DataFrame({
        "event_date": ["2026-01-02"],
        "region": ["us"],
        "revenue": [99],
    })
    store.write_table(
        replacement_df,
        "gold.sales.daily_revenue",
        WriteSpec(
            strategy=WriteStrategy.PARTITION_OVERWRITE,
            partition_columns=("event_date", "region"),
            audit_columns=no_audit,
        ),
    )

    after_col_replace_df = pl.DataFrame(
        store.read_table("gold.sales.daily_revenue").collect().to_arrow()
    )
    assert sorted(after_col_replace_df["revenue"].to_list()) == [10, 30, 40, 99]

    # Replace event_date = '2026-01-01' via SQL; NULL event_date row must remain.
    sql_replacement_df = pl.DataFrame({
        "event_date": ["2026-01-01"],
        "region": ["us"],
        "revenue": [15],
    })
    store.write_table(
        sql_replacement_df,
        "gold.sales.daily_revenue",
        WriteSpec(
            strategy=WriteStrategy.PARTITION_OVERWRITE,
            partition_filter_sql="event_date = '2026-01-01'",
            audit_columns=no_audit,
        ),
    )

    after_sql_replace_df = pl.DataFrame(
        store.read_table("gold.sales.daily_revenue").collect().to_arrow()
    )
    assert sorted(after_sql_replace_df["revenue"].to_list()) == [15, 30, 40, 99]


def test_accepts_duckdb_relation_and_pyarrow_table_with_env_isolation(
    tmp_path: Path,
) -> None:
    platform_config = build_test_platform_config(tmp_path)
    dev_store = LocalTableStore(platform_config, environment="dev")
    prod_store = LocalTableStore(platform_config, environment="prod")

    arrow_table = pa.table({"id": [1, 2], "label": ["dev_a", "dev_b"]})
    dev_store.write_table(
        arrow_table,
        "silver.analytics.metric",
        WriteSpec(strategy=WriteStrategy.OVERWRITE),
    )

    connection = duckdb.connect(":memory:")
    try:
        duckdb_relation = connection.sql("SELECT 10 AS id, 'prod_a' AS label")
        prod_store.write_table(
            duckdb_relation,
            "silver.analytics.metric",
            WriteSpec(strategy=WriteStrategy.OVERWRITE),
        )
    finally:
        connection.close()

    assert (
        dev_store.resolve_table_identifier("silver.analytics.metric").catalog
        == "dev_silver"
    )
    assert (
        prod_store.resolve_table_identifier("silver.analytics.metric").catalog
        == "silver"
    )

    dev_df = pl.DataFrame(
        dev_store.read_table("silver.analytics.metric").collect().to_arrow()
    )
    prod_df = pl.DataFrame(
        prod_store.read_table("silver.analytics.metric").collect().to_arrow()
    )
    assert dev_df["label"].to_list() == ["dev_a", "dev_b"]
    assert prod_df["label"].to_list() == ["prod_a"]
