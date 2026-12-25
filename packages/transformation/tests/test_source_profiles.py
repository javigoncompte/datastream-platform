"""Multi-engine tests for BYO-Bronze SourceIngestionProfile record filtering."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import polars as pl
from conftest import to_polars_dataframe

from dataplatform.transformation.source_profiles import (
    SourceIngestionProfile,
    filter_active_bronze_records,
)


def test_raw_profile_keeps_all_rows_untouched(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({"id": [1, 2], "_fivetran_deleted": [True, False]})
    frame = make_frame(seed_df)

    result_df = filter_active_bronze_records(frame, SourceIngestionProfile.RAW)
    assert type(result_df) is type(frame)

    out_df = to_polars_dataframe(result_df).sort("id")
    assert out_df["id"].to_list() == [1, 2]
    assert "_fivetran_deleted" in out_df.columns


def test_fivetran_profile_handles_boolean_and_null_flags(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({
        "id": [1, 2, 3],
        "_fivetran_deleted": [False, True, None],
        "_fivetran_synced": ["2025-01-01", "2025-01-02", "2025-01-03"],
    })
    frame = make_frame(seed_df)

    result_df = filter_active_bronze_records(frame, SourceIngestionProfile.FIVETRAN)
    assert type(result_df) is type(frame)

    out_df = to_polars_dataframe(result_df).sort("id")
    assert out_df["id"].to_list() == [1, 3]
    assert "_fivetran_deleted" not in out_df.columns
    assert "_fivetran_synced" in out_df.columns


def test_fivetran_profile_handles_string_flags(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({
        "id": [1, 2, 3, 4],
        "_fivetran_deleted": ["false", "TRUE", " true ", None],
    })
    out_df = to_polars_dataframe(
        filter_active_bronze_records(
            make_frame(seed_df), SourceIngestionProfile.FIVETRAN
        )
    ).sort("id")
    assert out_df["id"].to_list() == [1, 4]


def test_airbyte_profile_excludes_non_null_deleted_timestamps(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({
        "id": [1, 2, 3],
        "_ab_cdc_deleted_at": [None, "2025-02-01T12:00:00Z", None],
    })
    out_df = to_polars_dataframe(
        filter_active_bronze_records(
            make_frame(seed_df), SourceIngestionProfile.AIRBYTE
        )
    ).sort("id")
    assert out_df["id"].to_list() == [1, 3]
    assert "_ab_cdc_deleted_at" not in out_df.columns


def test_debezium_profile_excludes_deleted_and_delete_op(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({
        "id": [1, 2, 3, 4],
        "__deleted": ["false", "true", "false", None],
        "__op": ["c", "u", "d", "u"],
    })
    out_df = to_polars_dataframe(
        filter_active_bronze_records(
            make_frame(seed_df), SourceIngestionProfile.DEBEZIUM
        )
    ).sort("id")
    assert out_df["id"].to_list() == [1, 4]
    assert "__deleted" not in out_df.columns
    assert "__op" not in out_df.columns


def test_change_feed_profile_excludes_preimages_and_deletes(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({
        "id": [1, 2, 3, 4],
        "_change_type": ["insert", "update_preimage", "update_postimage", "delete"],
    })
    out_df = to_polars_dataframe(
        filter_active_bronze_records(
            make_frame(seed_df), SourceIngestionProfile.CHANGE_FEED
        )
    ).sort("id")
    assert out_df["id"].to_list() == [1, 3]
    assert "_change_type" in out_df.columns


def test_lakeflow_connect_profile_handles_auto_cdf_and_scd2_end_at(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({
        "id": [1, 2, 3, 4],
        "_change_type": ["insert", "update_postimage", "delete", "update_preimage"],
        "__END_AT": [None, "2026-01-01T00:00:00Z", None, None],
    })
    out_df = to_polars_dataframe(
        filter_active_bronze_records(
            make_frame(seed_df), SourceIngestionProfile.LAKEFLOW_CONNECT
        )
    ).sort("id")
    assert out_df["id"].to_list() == [1]
    assert "__END_AT" not in out_df.columns


def test_zerobus_profile_preserves_append_only_events(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({"event_id": ["e1", "e2"], "temp": [20, 25]})
    frame = make_frame(seed_df)
    result_df = filter_active_bronze_records(frame, SourceIngestionProfile.ZEROBUS)
    assert type(result_df) is type(frame)
    out_df = to_polars_dataframe(result_df).sort("event_id")
    assert out_df["event_id"].to_list() == ["e1", "e2"]
