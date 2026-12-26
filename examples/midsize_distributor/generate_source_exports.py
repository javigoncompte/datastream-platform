"""Generate messy source exports and the answers the pipeline should reach.

The expected answers come from clean records in plain Python, before any mess is
added, so they do not depend on the pipeline they check.
"""

from __future__ import annotations

import json
import random
import sys
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl

AS_OF = datetime(2026, 12, 26)
REGIONS = ("northeast", "midwest", "southwest")
SEGMENTS = ("contractor", "manufacturer", "municipal")
CUSTOMER_COUNT = 1_200
ORDER_COUNT = 20_000


def generate_customers(rng: random.Random) -> list[dict[str, Any]]:
    """Build one clean record per active customer."""
    return [
        {
            "customer_id": f"C-{number:05d}",
            "region": rng.choice(REGIONS),
            "segment": rng.choice(SEGMENTS),
        }
        for number in range(CUSTOMER_COUNT)
    ]


def generate_orders(
    rng: random.Random, customers: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Build the final state of every order."""
    return [
        {
            "order_id": f"SO-{number:06d}",
            "customer_id": rng.choice(customers)["customer_id"],
            "status": rng.choices(("completed", "open", "cancelled"), (85, 10, 5))[0],
            "total_usd": rng.randint(5_000, 900_000) / 100,
            "ordered_at": AS_OF - timedelta(days=rng.randint(1, 350)),
        }
        for number in range(ORDER_COUNT)
    ]


def generate_invoices(
    rng: random.Random, orders: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Bill every completed order on 30-day terms."""
    return [
        {
            "invoice_id": order["order_id"].replace("SO", "INV"),
            "customer_id": order["customer_id"],
            "amount_usd": order["total_usd"],
            "paid_usd": order["total_usd"] if rng.random() < 0.9 else 0.0,
            "due_at": order["ordered_at"] + timedelta(days=30),
        }
        for order in orders
        if order["status"] == "completed"
    ]


def compute_expected_answers(
    customers: list[dict[str, Any]],
    orders: list[dict[str, Any]],
    invoices: list[dict[str, Any]],
) -> dict[str, dict[str, float]]:
    """Answer both business questions from the clean records."""
    region_by_customer = {row["customer_id"]: row["region"] for row in customers}
    revenue: defaultdict[str, float] = defaultdict(float)
    overdue: defaultdict[str, float] = defaultdict(float)
    for order in orders:
        if order["status"] == "completed":
            revenue[region_by_customer[order["customer_id"]]] += order["total_usd"]
    for invoice in invoices:
        if invoice["due_at"] < AS_OF:
            balance = invoice["amount_usd"] - invoice["paid_usd"]
            overdue[region_by_customer[invoice["customer_id"]]] += balance
    return {"revenue_usd": dict(revenue), "overdue_usd": dict(overdue)}


def export_customers(rng: random.Random, rows: list[dict[str, Any]]) -> pl.DataFrame:
    """Mimic Fivetran: inconsistent casing plus soft-deleted accounts."""
    exported = [
        {
            **row,
            "region": rng.choice((row["region"], f" {row['region'].title()} ")),
            "_fivetran_deleted": False,
            "_fivetran_synced": AS_OF,
        }
        for row in rows
    ]
    exported += [
        {**exported[n], "customer_id": f"C-DEL{n:03d}", "_fivetran_deleted": True}
        for n in range(45)
    ]
    return pl.DataFrame(exported)


def export_orders(rng: random.Random, rows: list[dict[str, Any]]) -> pl.DataFrame:
    """Mimic nightly ERP exports: old versions, repeats, and broken rows."""
    current = [{**row, "updated_at": AS_OF} for row in rows]
    stale = [
        {**row, "status": "open", "updated_at": AS_OF - timedelta(days=2)}
        for row in rng.sample(current, 3_000)
    ]
    repeated = rng.sample(current, 400)
    negative = [
        {**current[n], "order_id": f"SO-NEG{n}", "total_usd": -50.0} for n in range(60)
    ]
    missing_id = [{**current[n], "order_id": " "} for n in range(12)]
    exported = [*current, *stale, *repeated, *negative, *missing_id]
    rng.shuffle(exported)
    return pl.DataFrame(exported).rename({
        "order_id": "SalesOrderNo",
        "customer_id": "CustNo",
        "total_usd": "OrderTotal",
        "ordered_at": "OrderDate",
        "updated_at": "LastModified",
        "status": "Status",
    })


def export_invoices(rng: random.Random, rows: list[dict[str, Any]]) -> pl.DataFrame:
    """Mimic Airbyte CDC: unpaid versions before payment plus voided invoices."""
    current = [
        {**row, "_ab_cdc_updated_at": AS_OF, "_ab_cdc_deleted_at": None} for row in rows
    ]
    before_payment = [
        {**row, "paid_usd": 0.0, "_ab_cdc_updated_at": AS_OF - timedelta(days=5)}
        for row in rng.sample(current, 2_000)
    ]
    voided = [
        {**current[n], "invoice_id": f"INV-VOID{n}", "_ab_cdc_deleted_at": AS_OF}
        for n in range(80)
    ]
    exported = [*before_payment, *voided, *current]
    rng.shuffle(exported)
    return pl.DataFrame(exported, infer_schema_length=None)


def main() -> None:
    """Write three Parquet exports and expected_answers.json."""
    landing_dir = Path(sys.argv[1])
    landing_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(2026)
    customers = generate_customers(rng)
    orders = generate_orders(rng, customers)
    invoices = generate_invoices(rng, orders)
    export_customers(rng, customers).write_parquet(landing_dir / "crm.customer.parquet")
    export_orders(rng, orders).write_parquet(landing_dir / "sales.order.parquet")
    export_invoices(rng, invoices).write_parquet(
        landing_dir / "finance.invoice.parquet"
    )
    expected = compute_expected_answers(customers, orders, invoices)
    (landing_dir / "expected_answers.json").write_text(json.dumps(expected, indent=2))


if __name__ == "__main__":
    main()
