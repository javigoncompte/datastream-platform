"""Multi-engine tests for deterministic Narwhals deduplication."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import polars as pl
import pytest
from conftest import to_polars_dataframe

from dataplatform.transformation.deduper import deduplicate_frame


def test_deduplicate_with_order_by_first_last_and_none(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({
        "id": [1, 1, 1, 2, 3, 3],
        "updated_at": [1, 2, 2, 1, 1, 2],
        "seq": [10, 5, 20, 1, 1, 2],
        "payload": [None, None, "latest", "solo", None, "three_latest"],
    })

    first_df = to_polars_dataframe(
        deduplicate_frame(
            make_frame(seed_df),
            subset=["id"],
            keep="first",
            order_by=["updated_at", "seq"],
        )
    )
    first_rows = sorted(
        zip(
            first_df["id"].to_list(),
            first_df["updated_at"].to_list(),
            first_df["seq"].to_list(),
            first_df["payload"].to_list(),
            strict=True,
        ),
        key=lambda row: row[0],
    )
    assert first_rows == [
        (1, 1, 10, None),
        (2, 1, 1, "solo"),
        (3, 1, 1, None),
    ]

    last_df = to_polars_dataframe(
        deduplicate_frame(
            make_frame(seed_df),
            subset=["id"],
            keep="last",
            order_by=["updated_at", "seq"],
        )
    )
    last_rows = sorted(
        zip(
            last_df["id"].to_list(),
            last_df["updated_at"].to_list(),
            last_df["seq"].to_list(),
            last_df["payload"].to_list(),
            strict=True,
        ),
        key=lambda row: row[0],
    )
    assert last_rows == [
        (1, 2, 20, "latest"),
        (2, 1, 1, "solo"),
        (3, 2, 2, "three_latest"),
    ]

    none_df = to_polars_dataframe(
        deduplicate_frame(
            make_frame(seed_df),
            subset=["id"],
            keep="none",
            order_by=["updated_at", "seq"],
        )
    )
    assert none_df["id"].to_list() == [2]
    assert none_df["payload"].to_list() == ["solo"]


def test_deduplicate_breaks_order_by_ties_to_single_row(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({
        "id": [1, 1, 1],
        "ts": [2, 2, 1],
        "val": ["a", "b", "c"],
    })
    out_df = to_polars_dataframe(
        deduplicate_frame(
            make_frame(seed_df), subset=["id"], keep="last", order_by=["ts"]
        )
    )
    assert out_df.height == 1
    assert out_df["ts"].to_list() == [2]


def test_deduplicate_without_order_by_supports_any_and_none(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({"id": [1, 1, 2, 3], "val": ["a", "b", "c", "d"]})
    any_df = to_polars_dataframe(
        deduplicate_frame(make_frame(seed_df), subset=["id"], keep="any")
    ).sort("id")
    assert any_df["id"].to_list() == [1, 2, 3]

    none_df = to_polars_dataframe(
        deduplicate_frame(make_frame(seed_df), subset=["id"], keep="none")
    ).sort("id")
    assert none_df["id"].to_list() == [2, 3]


def test_deduplicate_lazy_first_without_order_by_raises(
    engine_name: str,
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({"id": [1, 1, 2], "val": ["a", "b", "c"]})
    frame = make_frame(seed_df)
    if engine_name == "polars_df":
        out_df = to_polars_dataframe(
            deduplicate_frame(frame, subset=["id"], keep="first")
        ).sort("id")
        assert out_df["val"].to_list() == ["a", "c"]
    else:
        with pytest.raises(ValueError, match="requires explicit order_by"):
            deduplicate_frame(frame, subset=["id"], keep="first")


def test_deduplicate_rejects_missing_columns(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({"id": [1, 2]})
    with pytest.raises(ValueError, match="subset columns not found"):
        deduplicate_frame(make_frame(seed_df), subset=["missing"])
    with pytest.raises(ValueError, match="order_by columns not found"):
        deduplicate_frame(make_frame(seed_df), subset=["id"], order_by=["missing"])


@pytest.mark.parametrize(
    ("keep", "order_by", "expected"),
    [
        ("last", ["ts"], [20, 30, 40, 50]),
        ("first", ["ts"], [10, 30, 40, 50]),
        ("any", None, None),
        ("none", None, [30, 40, 50]),
    ],
)
def test_deduplicate_keeps_every_row_with_an_incomplete_key(
    make_frame: Callable[[pl.DataFrame], Any],
    keep: Any,
    order_by: list[str] | None,
    expected: list[int] | None,
) -> None:
    seed_df = pl.DataFrame({
        "order_id": ["a", "a", None, None, "b"],
        "line": [1, 1, 1, 1, None],
        "ts": [1, 2, 1, 1, 1],
        "amount": [10, 20, 30, 40, 50],
    })
    out_df = to_polars_dataframe(
        deduplicate_frame(
            make_frame(seed_df),
            subset=["order_id", "line"],
            keep=keep,
            order_by=order_by,
        )
    )
    amounts = sorted(out_df["amount"].to_list())
    if expected is None:
        assert amounts in ([10, 30, 40, 50], [20, 30, 40, 50])
    else:
        assert amounts == expected


def test_deduplicate_whole_rows_still_removes_repeats_containing_nulls(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({"id": [1, 1, 2], "note": [None, None, "x"]})
    out_df = to_polars_dataframe(deduplicate_frame(make_frame(seed_df)))
    assert sorted(out_df["id"].to_list()) == [1, 2]
