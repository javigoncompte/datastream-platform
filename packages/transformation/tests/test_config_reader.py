"""Tests for typed YAML transform config and DQX-compatible QA rule loaders."""

from __future__ import annotations

from pathlib import Path

import pytest

from dataplatform.core.quality_engine import CheckSeverity
from dataplatform.transformation.config_reader import (
    load_quality_rules,
    load_transform_config,
    parse_quality_rules,
)
from dataplatform.transformation.exceptions import TransformationConfigError
from dataplatform.transformation.source_profiles import SourceIngestionProfile


def test_load_transform_config_handles_legacy_null_lists(tmp_path: Path) -> None:
    yaml_path = tmp_path / "silver_orders.yml"
    yaml_path.write_text(
        """
orders:
  table_name: "bronze.erp.orders"
  target_table_name: "silver.erp.orders"
  read_cdc: true
  source_profile: fivetran
  rename_columns:
    - original_name: "ord_id"
      new_name: "order_id"
  standardize_date_columns:
    -
  select_columns:
    - order_id
    - total_amount
  normalize_column_values: []
""".strip(),
        encoding="utf-8",
    )

    configs = load_transform_config("silver_orders.yml", config_dir=tmp_path)
    assert "orders" in configs
    order_cfg = configs["orders"]
    assert order_cfg.table_name == "bronze.erp.orders"
    assert order_cfg.source_profile == SourceIngestionProfile.FIVETRAN
    assert order_cfg.standardize_date_columns == []
    assert order_cfg.rename_columns[0].new_name == "order_id"


def test_load_quality_rules_supports_dqx_and_flat_formats(tmp_path: Path) -> None:
    qa_path = tmp_path / "silver_orders_qa.yml"
    qa_path.write_text(
        """
- criticality: error
  check:
    function: is_not_null_and_not_empty
    arguments:
      column: order_id
      trim_strings: true
- name: valid_order_status
  criticality: warn
  check:
    function: is_in_list
    arguments:
      column: status
      allowed: ["open", "closed"]
- name: non_negative_total
  severity: error
  function: is_not_less_than
  arguments:
    column: total_amount
    limit: 0
""".strip(),
        encoding="utf-8",
    )

    rules = load_quality_rules(qa_path)
    assert len(rules) == 3
    assert rules[0].name == "is_not_null_and_not_empty_order_id"
    assert rules[0].severity == CheckSeverity.ERROR
    assert rules[0].function == "is_not_null_and_not_empty"
    assert rules[1].name == "valid_order_status"
    assert rules[1].severity == CheckSeverity.WARN
    assert rules[2].name == "non_negative_total"
    assert rules[2].severity == CheckSeverity.ERROR


def test_missing_or_invalid_configs_raise_domain_error(tmp_path: Path) -> None:
    with pytest.raises(TransformationConfigError, match="not found"):
        load_transform_config(tmp_path / "does_not_exist.yml")

    with pytest.raises(TransformationConfigError, match="missing a 'function'"):
        parse_quality_rules([{"criticality": "error", "check": {"arguments": {}}}])
