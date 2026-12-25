"""Engine-agnostic Narwhals deduplication for eager and lazy DataFrames."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Literal, TypeVar

import narwhals as nw

from dataplatform.core.logger import get_logger
from dataplatform.transformation.frame_bridge import (
    NarwhalsFrame,
    from_narwhals_frame,
    to_narwhals_frame,
)

logger = get_logger(__name__)

FrameT = TypeVar("FrameT")
KeepStrategy = Literal["first", "last", "any", "none"]

ROW_NUMBER_TEMP_COLUMN = "__dp_dedupe_row_number"
GROUP_SIZE_TEMP_COLUMN = "__dp_dedupe_group_size"


def deduplicate_frame(
    source_df: FrameT,
    subset: Sequence[str] | None = None,
    *,
    keep: KeepStrategy = "any",
    order_by: Sequence[str] | None = None,
) -> FrameT:
    """Deduplicate a DataFrame or LazyFrame deterministically across engines."""
    if keep not in ("first", "last", "any", "none"):
        raise ValueError(
            f"Unsupported keep strategy '{keep}'. "
            "Expected one of: 'first', 'last', 'any', 'none'."
        )

    frame, keep_narwhals = to_narwhals_frame(source_df)
    schema = frame.collect_schema()
    all_columns = list(schema.names())

    subset_columns = list(subset) if subset is not None else all_columns
    missing_subset = [col for col in subset_columns if col not in schema]
    if missing_subset:
        raise ValueError(f"Deduplication subset columns not found: {missing_subset}")

    order_columns = list(order_by) if order_by is not None else []
    missing_order = [col for col in order_columns if col not in schema]
    if missing_order:
        raise ValueError(f"Deduplication order_by columns not found: {missing_order}")

    if not subset_columns:
        return source_df

    logger.info(
        "Deduplicating frame on subset=%s keep=%s order_by=%s",
        subset_columns,
        keep,
        order_columns or None,
    )

    deduped_frame: NarwhalsFrame
    if order_columns:
        anchor_column = subset_columns[0]
        ranked_frame = frame.with_columns(
            nw
            .col(anchor_column)
            .is_null()
            .cum_count()
            .over(subset_columns, order_by=order_columns)
            .alias(ROW_NUMBER_TEMP_COLUMN),
            nw.len().over(subset_columns).alias(GROUP_SIZE_TEMP_COLUMN),
        )
        if keep in ("first", "any"):
            deduped_frame = ranked_frame.filter(nw.col(ROW_NUMBER_TEMP_COLUMN) == 1)
        elif keep == "last":
            deduped_frame = ranked_frame.filter(
                nw.col(ROW_NUMBER_TEMP_COLUMN) == nw.col(GROUP_SIZE_TEMP_COLUMN)
            )
        else:
            deduped_frame = ranked_frame.filter(nw.col(GROUP_SIZE_TEMP_COLUMN) == 1)
        deduped_frame = deduped_frame.drop([
            ROW_NUMBER_TEMP_COLUMN,
            GROUP_SIZE_TEMP_COLUMN,
        ])
    elif keep in ("any", "none"):
        deduped_frame = frame.unique(subset=subset_columns, keep=keep)
    elif isinstance(frame, nw.DataFrame):
        deduped_frame = frame.unique(subset=subset_columns, keep=keep)
    else:
        raise ValueError(
            f"Lazy deduplication with keep='{keep}' requires explicit order_by "
            "columns for deterministic results; provide order_by or use keep='any'."
        )

    return from_narwhals_frame(deduped_frame, source_df, keep_narwhals=keep_narwhals)
