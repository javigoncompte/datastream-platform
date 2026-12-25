"""Multi-engine tests for Narwhals cleansing and standardization transforms."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, date, datetime
from typing import Any

import polars as pl
import pytest
from conftest import to_polars_dataframe

from dataplatform.transformation.cleanser import (
    clean_string_columns,
    cleanse_table,
    cleanse_tables,
    convert_substring_match_to_bool,
    get_cdc_columns,
    normalize_column_values,
    order_columns,
    rename_columns,
    rename_columns_to_snake_case,
    select_columns,
    standardize_date_columns,
    uppercase_alpha_columns,
)
from dataplatform.transformation.config_reader import (
    ColumnRenameRule,
    DateStandardizationRule,
    TableTransformConfig,
)
from dataplatform.transformation.source_profiles import SourceIngestionProfile


def test_clean_string_columns_trims_and_nulls_blanks(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({
        "id": [1, 2, 3, 4],
        "name": ["  Alice  ", "   ", "", None],
        "score": [10, 20, 30, 40],
    })
    frame = make_frame(seed_df)
    cleaned = clean_string_columns(frame)
    assert type(cleaned) is type(frame)

    out_df = to_polars_dataframe(cleaned).sort("id")
    assert out_df["name"].to_list() == ["Alice", None, None, None]
    assert out_df["score"].to_list() == [10, 20, 30, 40]


def test_normalize_column_values_lowercases_and_replaces_punctuation(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({
        "id": [1, 2, 3],
        "slug": ["  Hello World! ", "Foo-Bar/99", None],
    })
    out_df = to_polars_dataframe(
        normalize_column_values(make_frame(seed_df), ["slug"])
    ).sort("id")
    assert out_df["slug"].to_list() == ["hello_world_", "foo_bar_99", None]


def test_standardize_date_columns_renames_and_casts_date(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    ts1 = datetime(2025, 3, 15, 14, 30, tzinfo=UTC)
    ts2 = datetime(2025, 3, 16, 8, 0, tzinfo=UTC)
    seed_df = pl.DataFrame({
        "id": [1, 2],
        "created_at": [ts1, ts2],
        "created_timestamp": ["stale_col", "stale_col"],
    })
    rules = [DateStandardizationRule(original_name="created_at", new_name="created")]
    out_df = to_polars_dataframe(
        standardize_date_columns(make_frame(seed_df), rules)
    ).sort("id")

    assert "created_at" not in out_df.columns
    assert "created_timestamp" in out_df.columns
    assert out_df["created_date"].to_list() == [date(2025, 3, 15), date(2025, 3, 16)]


def test_standardize_date_columns_rejects_non_datetime(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({"created_at": ["2025-01-01"]})
    with pytest.raises(ValueError, match="Only timestamp"):
        standardize_date_columns(
            make_frame(seed_df),
            [{"original_name": "created_at", "new_name": "created"}],
        )


def test_uppercase_alpha_columns_nulls_non_alpha_and_empty(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({
        "id": [1, 2, 3, 4, 5],
        "state": ["co", "ny1", "CA", "", None],
    })
    out_df = to_polars_dataframe(
        uppercase_alpha_columns(make_frame(seed_df), ["state"])
    ).sort("id")
    assert out_df["state"].to_list() == ["CO", None, "CA", None, None]


def test_order_select_and_rename_columns(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({
        "Z Col": [1],
        "A-Col": [2],
        "pk": [3],
        "_fivetran_synced": ["2025-01-01"],
    })
    frame = rename_columns_to_snake_case(make_frame(seed_df))
    frame = rename_columns(
        frame, [ColumnRenameRule(original_name="z_col", new_name="zeta_col")]
    )
    frame = order_columns(frame, ["pk"])
    out_df = to_polars_dataframe(frame)
    assert out_df.columns == ["pk", "a_col", "zeta_col", "_fivetran_synced"]

    selected_df = to_polars_dataframe(select_columns(frame, ["pk", "missing_col"]))
    assert selected_df.columns == ["pk"]


def test_convert_substring_match_to_bool(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({
        "id": [1, 2, 3, 4],
        "notes": ["Has VIP access", "regular user", "vip", None],
    })
    out_df = to_polars_dataframe(
        convert_substring_match_to_bool(make_frame(seed_df), [("notes", "VIP")])
    ).sort("id")
    assert out_df["notes"].to_list() == [True, False, True, False]


def test_get_cdc_columns_matches_load_modes() -> None:
    assert get_cdc_columns([]) == ["bronze_commit_version"]
    assert get_cdc_columns(["bulk_load", "history"]) == [
        "bronze_commit_version",
        "is_active_record",
        "effective_start_date",
        "effective_end_date",
    ]
    assert get_cdc_columns(["history"]) == [
        "_change_type",
        "_commit_version",
        "_commit_timestamp",
    ]


def test_cleanse_table_and_cleanse_tables_pipeline(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    ts1 = datetime(2025, 4, 1, 9, 0, tzinfo=UTC)
    ts2 = datetime(2025, 4, 2, 9, 0, tzinfo=UTC)
    seed_df = pl.DataFrame({
        "raw_id": [1, 1, 2, 3],
        "full_name": ["  Jane Doe ", " Jane Doe Updated ", "  ", "Deleted User"],
        "state_code": ["co", "co", "ca", "tx"],
        "created_at": [ts1, ts2, ts1, ts1],
        "_fivetran_deleted": [False, False, False, True],
        "bronze_commit_version": [1, 2, 2, 2],
    })
    table_config = TableTransformConfig(
        table_name="bronze.crm.customers",
        source_profile=SourceIngestionProfile.FIVETRAN,
        rename_columns=[
            ColumnRenameRule(original_name="raw_id", new_name="customer_id")
        ],
        standardize_date_columns=[
            DateStandardizationRule(original_name="created_at", new_name="created")
        ],
        select_columns=[
            "customer_id",
            "full_name",
            "state_code",
            "created_timestamp",
            "created_date",
        ],
        normalize_column_values=["full_name"],
        uppercase_alpha_columns=["state_code"],
        deduplicate_keys=["customer_id"],
        deduplicate_order_by=["created_timestamp"],
        column_order=["customer_id", "full_name"],
    )

    loaded = {"customers": make_frame(seed_df)}
    cleansed_map = cleanse_tables(loaded, {"customers": table_config})
    assert "dataframe" not in loaded

    out_df = to_polars_dataframe(cleansed_map["customers"]).sort("customer_id")
    assert out_df["customer_id"].to_list() == [1, 2]
    assert out_df["full_name"].to_list() == ["jane_doe_updated", None]
    assert out_df["state_code"].to_list() == ["CO", "CA"]
    assert out_df.columns[:2] == ["customer_id", "full_name"]
    assert "bronze_commit_version" in out_df.columns

    # Direct single-table call works identically without extra CDC columns.
    single_df = to_polars_dataframe(
        cleanse_table(make_frame(seed_df), table_config)
    ).sort("customer_id")
    assert single_df["customer_id"].to_list() == [1, 2]
    assert "bronze_commit_version" not in single_df.columns
