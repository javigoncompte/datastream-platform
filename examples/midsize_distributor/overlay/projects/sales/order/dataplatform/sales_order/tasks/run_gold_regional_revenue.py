"""Completed revenue by customer region."""

from __future__ import annotations

import narwhals as nw

from dataplatform.core.adapter_registry import create_table_store
from dataplatform.core.platform_config import load_platform_config
from dataplatform.core.table_store import TableStore, WriteSpec, WriteStrategy


def run_gold_regional_revenue(table_store: TableStore) -> None:
    """Rebuild gold.sales.regional_revenue."""
    customer_df = table_store.read_table("silver.crm.customer").select(
        "customer_id", "region"
    )
    revenue_df = (
        table_store
        .read_table("silver.sales.order")
        .filter(nw.col("status") == "completed")
        .select("customer_id", "total_usd")
        .join(customer_df, on="customer_id", how="inner")
        .group_by("region")
        .agg(nw.len().alias("orders"), nw.col("total_usd").sum().alias("revenue_usd"))
    )
    table_store.write_table(
        revenue_df,
        "gold.sales.regional_revenue",
        WriteSpec(strategy=WriteStrategy.OVERWRITE),
    )


if __name__ == "__main__":
    run_gold_regional_revenue(create_table_store(load_platform_config()))
