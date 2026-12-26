"""Query Gold through dp-mcp's inspector and compare it with the expected answers."""

from __future__ import annotations

import json
import sys
from math import isclose
from pathlib import Path

from dataplatform.mcp_catalog.server import create_inspector_from_environment

QUESTIONS = {
    "revenue_usd": "SELECT region, revenue_usd FROM gold.sales.regional_revenue",
    "overdue_usd": "SELECT region, overdue_usd FROM gold.finance.overdue_receivables",
}
EXPECTED_QUARANTINED_ORDERS = 61


def main() -> None:
    """Print each answer and exit non-zero on a mismatch."""
    expected = json.loads(Path(sys.argv[1], "expected_answers.json").read_text())
    inspector = create_inspector_from_environment()
    for question, sql in QUESTIONS.items():
        _, rows = inspector.execute_read_only_query(f"{sql} ORDER BY region")
        actual = dict(rows)
        for region, amount in actual.items():
            print(f"{question:12} {region:10} {amount:>16,.2f}")
        if actual.keys() != expected[question].keys() or not all(
            isclose(actual[region], amount, abs_tol=0.01)
            for region, amount in expected[question].items()
        ):
            sys.exit(f"{question} does not match: expected {expected[question]}")
    _, [(quarantined,)] = inspector.execute_read_only_query(
        "SELECT COUNT(*) FROM quarantine.sales.order"
    )
    print(f"quarantined orders: {quarantined}")
    if quarantined != EXPECTED_QUARANTINED_ORDERS:
        sys.exit(f"expected {EXPECTED_QUARANTINED_ORDERS} quarantined orders")
    print("All answers match the source records.")


if __name__ == "__main__":
    main()
