"""End-to-end offline Bronze -> Silver -> Quarantine test on LocalTableStore."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import polars as pl
import pytest

from dataplatform.adapter_local.local_table_store import LocalTableStore
from dataplatform.core.platform_config import EnvironmentConfig, PlatformConfig
from dataplatform.core.table_store import WriteSpec, WriteStrategy
from dataplatform.transformation.cleanser import cleanse_tables
from dataplatform.transformation.config_reader import (
    load_quality_rules,
    load_transform_config,
)
from dataplatform.transformation.data_loader import (
    load_incremental_tables,
    load_tables_from_config,
)
from dataplatform.transformation.exceptions import TransformValidationError
from dataplatform.transformation.quality_runner import (
    DEFAULT_QUARANTINE_ERROR_COLUMN,
    NarwhalsQualityEngine,
)
from dataplatform.transformation.transform_validator import validate_transformed_frame


def test_bronze_to_silver_and_quarantine_end_to_end(tmp_path: Path) -> None:
    config_dir = tmp_path / "config"
    config_dir.mkdir()

    (config_dir / "silver_members.yml").write_text(
        """
members:
  table_name: "bronze.crm.members"
  target_table_name: "silver.crm.members"
  read_cdc: true
  source_profile: fivetran
  rename_columns:
    - original_name: "mbr_id"
      new_name: "member_id"
  standardize_date_columns:
    - original_name: "joined_at"
      new_name: "joined"
  select_columns:
    - member_id
    - email
    - state
    - joined_timestamp
    - joined_date
  normalize_column_values:
    - email
  uppercase_alpha_columns:
    - state
  deduplicate_keys:
    - member_id
  deduplicate_order_by:
    - joined_timestamp
  column_order:
    - member_id
    - email
""".strip(),
        encoding="utf-8",
    )

    (config_dir / "silver_members_qa.yml").write_text(
        """
- name: member_id_required
  criticality: error
  check:
    function: is_not_null
    arguments:
      column: member_id
- name: valid_state_code
  criticality: error
  check:
    function: is_not_null_and_not_empty
    arguments:
      column: state
- name: unique_member_id
  criticality: error
  check:
    function: is_unique
    arguments:
      column: member_id
""".strip(),
        encoding="utf-8",
    )

    platform_config = PlatformConfig(
        name="demo-platform",
        default_environment="local",
        adapter="local",
        environments={
            "local": EnvironmentConfig(
                adapter_options={"root_dir": str(tmp_path / "lakehouse")}
            )
        },
    )
    table_store = LocalTableStore(platform_config=platform_config)

    # Batch 1: duplicate active member, soft-deleted member, and invalid state row.
    batch1_df = pl.DataFrame({
        "mbr_id": [1, 1, 2, 3],
        "email": [
            "  Alice@Example.com ",
            "Alice.New@Example.com",
            "Bad@Test.com",
            "Del@Test.com",
        ],
        "state": ["co", "co", "999", "tx"],
        "joined_at": [
            datetime(2025, 1, 1, 10, 0, tzinfo=UTC),
            datetime(2025, 1, 2, 10, 0, tzinfo=UTC),
            datetime(2025, 1, 3, 10, 0, tzinfo=UTC),
            datetime(2025, 1, 4, 10, 0, tzinfo=UTC),
        ],
        "_fivetran_deleted": [False, False, False, True],
    })
    table_store.write_table(
        batch1_df,
        "bronze.crm.members",
        WriteSpec(strategy=WriteStrategy.OVERWRITE),
    )

    table_configs = load_transform_config("silver_members.yml", config_dir=config_dir)
    qa_rules = load_quality_rules("silver_members_qa.yml", config_dir=config_dir)

    loaded_tables = load_tables_from_config(table_store, table_configs)
    cleansed_tables = cleanse_tables(loaded_tables, table_configs)
    silver_candidate_df = cleansed_tables["members"]

    validate_transformed_frame(silver_candidate_df, table_configs)

    qa_result = NarwhalsQualityEngine().apply_quality_rules(
        silver_candidate_df, qa_rules
    )
    assert qa_result.total_rows == 2
    assert qa_result.valid_rows == 1
    assert qa_result.quarantine_rows == 1

    table_store.write_table(
        qa_result.valid_df,
        "silver.crm.members",
        WriteSpec(strategy=WriteStrategy.UPSERT_KEYS, key_columns=("member_id",)),
    )
    table_store.write_table(
        qa_result.quarantine_df,
        "quarantine.crm.members",
        WriteSpec(strategy=WriteStrategy.OVERWRITE),
    )

    persisted_silver_df = table_store.read_table("silver.crm.members").collect()
    assert persisted_silver_df["member_id"].to_list() == [1]
    assert persisted_silver_df["email"].to_list() == ["alice_new_example_com"]
    assert persisted_silver_df["state"].to_list() == ["CO"]

    persisted_quarantine_df = table_store.read_table("quarantine.crm.members").collect()
    assert persisted_quarantine_df["member_id"].to_list() == [2]
    assert persisted_quarantine_df[DEFAULT_QUARANTINE_ERROR_COLUMN].to_list() == [
        "valid_state_code"
    ]

    # Batch 2 appended to Bronze: incremental read fetches only new version rows.
    batch2_df = pl.DataFrame({
        "mbr_id": [4],
        "email": ["  NewUser@Example.com "],
        "state": ["ny"],
        "joined_at": [datetime(2025, 1, 5, 10, 0, tzinfo=UTC)],
        "_fivetran_deleted": [False],
    })
    table_store.write_table(
        batch2_df,
        "bronze.crm.members",
        WriteSpec(strategy=WriteStrategy.APPEND),
    )

    incremental_tables = load_incremental_tables(
        table_store, table_configs, is_bulk_load=False
    )
    incremental_cleansed = cleanse_tables(incremental_tables, table_configs)
    incremental_qa = NarwhalsQualityEngine().apply_quality_rules(
        incremental_cleansed["members"], qa_rules
    )
    assert incremental_qa.valid_rows == 1
    assert incremental_qa.quarantine_rows == 0

    table_store.write_table(
        incremental_qa.valid_df,
        "silver.crm.members",
        WriteSpec(strategy=WriteStrategy.UPSERT_KEYS, key_columns=("member_id",)),
    )

    final_silver_df = (
        table_store.read_table("silver.crm.members").collect().sort("member_id")
    )
    assert final_silver_df["member_id"].to_list() == [1, 4]
    assert final_silver_df["state"].to_list() == ["CO", "NY"]

    # Validator raises TransformValidationError when expected columns are missing.
    incomplete_df = pl.DataFrame({"member_id": [1]})
    with pytest.raises(TransformValidationError, match="Missing standardized date"):
        validate_transformed_frame(incomplete_df, table_configs)
