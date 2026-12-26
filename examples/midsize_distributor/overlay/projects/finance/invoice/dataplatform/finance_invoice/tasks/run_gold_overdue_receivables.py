"""Unpaid balances past their due date, by customer region."""

from __future__ import annotations

import sys
from datetime import date

import narwhals as nw

from dataplatform.core.adapter_registry import create_table_store
from dataplatform.core.platform_config import load_platform_config
from dataplatform.core.table_store import TableStore, WriteSpec, WriteStrategy


def run_gold_overdue_receivables(table_store: TableStore, as_of: date) -> None:
    """Rebuild gold.finance.overdue_receivables as of a date."""
    customer_df = table_store.read_table("silver.crm.customer").select(
        "customer_id", "region"
    )
    overdue_df = (
        table_store
        .read_table("silver.finance.invoice")
        .filter(nw.col("due_date") < as_of, nw.col("paid_usd") < nw.col("amount_usd"))
        .select(
            "customer_id",
            (nw.col("amount_usd") - nw.col("paid_usd")).alias("balance_usd"),
        )
        .join(customer_df, on="customer_id", how="inner")
        .group_by("region")
        .agg(
            nw.len().alias("invoices"),
            nw.col("balance_usd").sum().alias("overdue_usd"),
        )
    )
    table_store.write_table(
        overdue_df,
        "gold.finance.overdue_receivables",
        WriteSpec(strategy=WriteStrategy.OVERWRITE),
    )


if __name__ == "__main__":
    run_gold_overdue_receivables(
        create_table_store(load_platform_config()), date.fromisoformat(sys.argv[1])
    )
