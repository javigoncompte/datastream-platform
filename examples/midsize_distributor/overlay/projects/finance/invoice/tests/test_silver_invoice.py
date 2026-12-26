"""Offline test for the finance.invoice Silver pipeline."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import polars as pl

from dataplatform.adapter_local.local_table_store import LocalTableStore
from dataplatform.core.platform_config import EnvironmentConfig, PlatformConfig
from dataplatform.core.table_store import WriteSpec, WriteStrategy
from dataplatform.finance_invoice.tasks.run_silver_invoice import run_silver_invoice


def test_latest_payment_wins_and_voided_invoice_is_skipped(tmp_path: Path) -> None:
    platform_config = PlatformConfig(
        name="test",
        default_environment="local",
        adapter="local",
        environments={"local": EnvironmentConfig()},
    )
    store = LocalTableStore(platform_config, root_dir=tmp_path)
    store.write_table(
        pl.DataFrame({
            "invoice_id": ["INV-1", "INV-1", "INV-2", "INV-3"],
            "customer_id": ["C-1"] * 4,
            "amount_usd": [10.0] * 4,
            "paid_usd": [10.0, 0.0, 0.0, 99.0],
            "due_at": [datetime(2026, 1, 1)] * 4,
            "_ab_cdc_updated_at": [
                datetime(2026, 1, 3),
                datetime(2026, 1, 2),
                datetime(2026, 1, 2),
                datetime(2026, 1, 2),
            ],
            "_ab_cdc_deleted_at": [None, None, datetime(2026, 1, 2), None],
        }),
        "bronze.finance.invoice",
        WriteSpec(strategy=WriteStrategy.OVERWRITE),
    )

    _, quarantined = run_silver_invoice(store)

    silver_df = store.read_table("silver.finance.invoice").collect()
    assert silver_df["paid_usd"].to_list() == [10.0]
    assert quarantined == 1
