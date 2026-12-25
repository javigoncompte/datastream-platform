"""Unit tests for Unity Catalog Metric Views (YAML 1.1) validation and DDL."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import pytest

from dataplatform.adapter_databricks.metric_views import (
    MetricViewError,
    MetricViewMeasureSpec,
    MetricViewSpec,
    build_create_metric_view_sql,
    deploy_metric_view,
    load_metric_view_spec,
)


def test_load_metric_view_spec_normalizes_float_version_and_builds_ddl(
    tmp_path: Path,
) -> None:
    yaml_file = tmp_path / "gold_orders_metrics.yml"
    yaml_file.write_text(
        """
version: 1.1
source: silver.commerce.orders
comment: Core commerce revenue metrics.
filter: status <> 'cancelled'
joins:
  - name: customer
    source: silver.crm.customers
    on: source.customer_id = customer.customer_id
    cardinality: many_to_one
fields:
  - expr: order_date
    display_name: Order Date
  - name: region
    expr: customer.region
    synonyms:
      - geo
measures:
  - name: total_revenue
    expr: SUM(amount_usd)
    display_name: Total Revenue
    window:
      - order: order_date
        range: trailing 7 day
        semiadditive: last
materialization:
  schedule: every 1 hour
  mode: relaxed
  materialized_views:
    - name: orders_by_region
      type: aggregated
      dimensions:
        - region
      measures:
        - total_revenue
      cluster_by:
        - region
""".strip(),
        encoding="utf-8",
    )

    spec = load_metric_view_spec(yaml_file)
    assert spec.version == "1.1"
    # DBR 19 allows omitting name on fields to derive from expr.
    assert spec.fields[0].name is None
    assert spec.fields[0].expr == "order_date"
    assert spec.joins[0].cardinality == "many_to_one"
    assert spec.materialization is not None
    assert spec.materialization.materialized_views[0].cluster_by == ["region"]

    ddl = build_create_metric_view_sql("gold.commerce.orders_metrics", spec)
    assert ddl.startswith("CREATE OR REPLACE VIEW gold.commerce.orders_metrics\n")
    assert "WITH METRICS\nLANGUAGE YAML\nAS $$" in ddl
    assert "version: '1.1'" in ddl or 'version: "1.1"' in ddl
    assert "SUM(amount_usd)" in ddl

    mock_spark = MagicMock()
    executed = deploy_metric_view(mock_spark, "gold.commerce.orders_metrics", spec)
    assert executed == ddl
    mock_spark.sql.assert_called_once_with(ddl)


def test_metric_view_rejects_invalid_joins_dual_dimensions_and_delimiter(
    tmp_path: Path,
) -> None:
    bad_join = tmp_path / "bad_join.yml"
    bad_join.write_text(
        """
version: "1.1"
source: silver.commerce.orders
joins:
  - name: customer
    source: silver.crm.customers
    on: a = b
    using:
      - customer_id
measures:
  - name: n
    expr: COUNT(1)
""".strip(),
        encoding="utf-8",
    )
    with pytest.raises(MetricViewError, match="both 'on' and 'using'"):
        load_metric_view_spec(bad_join)

    bad_dims = tmp_path / "bad_dims.yml"
    bad_dims.write_text(
        """
version: "1.1"
source: silver.commerce.orders
fields:
  - expr: region
dimensions:
  - expr: status
measures:
  - name: n
    expr: COUNT(1)
""".strip(),
        encoding="utf-8",
    )
    with pytest.raises(MetricViewError, match="not both"):
        load_metric_view_spec(bad_dims)

    spec_with_dollar = MetricViewSpec(
        source="silver.commerce.orders",
        comment="unsafe $$ delimiter",
        measures=[MetricViewMeasureSpec(name="n", expr="COUNT(1)")],
    )
    with pytest.raises(MetricViewError, match="dollar-quote delimiter"):
        build_create_metric_view_sql("gold.commerce.bad_metrics", spec_with_dollar)
