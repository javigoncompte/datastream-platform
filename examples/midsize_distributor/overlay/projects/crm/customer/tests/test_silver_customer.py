"""Offline test for the crm.customer Silver pipeline."""

from __future__ import annotations

from pathlib import Path

import polars as pl

from dataplatform.adapter_local.local_table_store import LocalTableStore
from dataplatform.core.platform_config import EnvironmentConfig, PlatformConfig
from dataplatform.core.table_store import WriteSpec, WriteStrategy
from dataplatform.crm_customer.tasks.run_silver_customer import run_silver_customer


def test_deleted_and_unknown_region_rows_do_not_reach_silver(tmp_path: Path) -> None:
    platform_config = PlatformConfig(
        name="test",
        default_environment="local",
        adapter="local",
        environments={"local": EnvironmentConfig()},
    )
    store = LocalTableStore(platform_config, root_dir=tmp_path)
    store.write_table(
        pl.DataFrame({
            "customer_id": ["C-1", "C-2", "C-3"],
            "region": [" Midwest ", "midwest", "atlantis"],
            "segment": ["municipal"] * 3,
            "_fivetran_deleted": [False, True, False],
        }),
        "bronze.crm.customer",
        WriteSpec(strategy=WriteStrategy.OVERWRITE),
    )

    _, quarantined = run_silver_customer(store)

    silver_df = store.read_table("silver.crm.customer").collect()
    assert silver_df["customer_id"].to_list() == ["C-1"]
    assert quarantined == 1
