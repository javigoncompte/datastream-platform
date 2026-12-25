"""Typed bridge helpers between native DataFrames and Narwhals frames."""

from __future__ import annotations

from typing import Any, TypeVar, cast

import narwhals as nw

FrameT = TypeVar("FrameT")
NarwhalsFrame = nw.DataFrame[Any] | nw.LazyFrame[Any]


def to_narwhals_frame(source_df: Any) -> tuple[NarwhalsFrame, bool]:
    """Wrap a native or Narwhals frame into a Narwhals DataFrame/LazyFrame."""
    if isinstance(source_df, (nw.DataFrame, nw.LazyFrame)):
        return source_df, True

    wrapped = nw.from_native(source_df)
    if not isinstance(wrapped, (nw.DataFrame, nw.LazyFrame)):
        raise TypeError(
            f"Expected a DataFrame or LazyFrame, got {type(source_df).__name__}."
        )
    return wrapped, False


def from_narwhals_frame(
    frame: NarwhalsFrame,
    source_template: FrameT,
    *,
    keep_narwhals: bool,
) -> FrameT:
    """Return a Narwhals frame as-is or unwrap it back to the caller's native type."""
    _ = source_template
    if keep_narwhals:
        return cast("FrameT", frame)
    return cast("FrameT", nw.to_native(frame))
