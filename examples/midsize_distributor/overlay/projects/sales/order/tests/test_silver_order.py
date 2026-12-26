"""Offline test for the sales.order Silver pipeline."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import polars as pl

from dataplatform.adapter_local.local_table_store import LocalTableStore
from dataplatform.core.platform_config import EnvironmentConfig, PlatformConfig
from dataplatform.core.table_store import WriteSpec, WriteStrategy
from dataplatform.sales_order.tasks.run_silver_order import run_silver_order


def test_latest_order_version_wins_and_negative_total_is_quarantined(
    tmp_path: Path,
) -> None:
    platform_config = PlatformConfig(
        name="test",
        default_environment="local",
        adapter="local",
        environments={"local": EnvironmentConfig()},
    )
    store = LocalTableStore(platform_config, root_dir=tmp_path)
    store.write_table(
        pl.DataFrame({
            "SalesOrderNo": ["SO-1", "SO-1", "SO-2"],
            "CustNo": ["C-1"] * 3,
            "Status": ["Completed", "open", "open"],
            "OrderTotal": [10.0, 10.0, -5.0],
            "OrderDate": [datetime(2026, 1, 1)] * 3,
            "LastModified": [
                datetime(2026, 1, 3),
                datetime(2026, 1, 2),
                datetime(2026, 1, 2),
            ],
        }),
        "bronze.sales.order",
        WriteSpec(strategy=WriteStrategy.OVERWRITE),
    )

    _, quarantined = run_silver_order(store)

    silver_df = store.read_table("silver.sales.order").collect()
    assert silver_df["status"].to_list() == ["completed"]
    assert quarantined == 1
