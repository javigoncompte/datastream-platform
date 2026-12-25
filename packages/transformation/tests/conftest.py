"""Multi-engine pytest fixtures covering Polars eager, Polars lazy, and DuckDB."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from typing import Any

import duckdb
import narwhals as nw
import polars as pl
import pytest


def to_polars_dataframe(frame: Any) -> pl.DataFrame:
    """Materialize any Polars, DuckDB, or Narwhals frame into a Polars DataFrame."""
    if isinstance(frame, pl.DataFrame):
        return frame
    if isinstance(frame, pl.LazyFrame):
        return frame.collect()
    if isinstance(frame, duckdb.DuckDBPyRelation):
        return pl.DataFrame(frame.to_arrow_table())
    if isinstance(frame, nw.DataFrame):
        return pl.DataFrame(frame.to_arrow())
    if isinstance(frame, nw.LazyFrame):
        return pl.DataFrame(frame.collect().to_arrow())
    wrapped = nw.from_native(frame)
    if isinstance(wrapped, nw.LazyFrame):
        return pl.DataFrame(wrapped.collect().to_arrow())
    return pl.DataFrame(wrapped.to_arrow())


@pytest.fixture(params=["polars_df", "polars_lf", "duckdb"])
def engine_name(request: pytest.FixtureRequest) -> str:
    """Parametrize tests across eager Polars, lazy Polars, and DuckDB relations."""
    return str(request.param)


@pytest.fixture
def make_frame(engine_name: str) -> Iterator[Callable[[pl.DataFrame], Any]]:
    """Factory converting a Polars seed DataFrame into the active test engine."""
    connection = duckdb.connect(":memory:")
    counter = 0

    def build_engine_frame(seed_df: pl.DataFrame) -> Any:
        nonlocal counter
        if engine_name == "polars_df":
            return seed_df
        if engine_name == "polars_lf":
            return seed_df.lazy()
        counter += 1
        table_name = f"seed_table_{counter}"
        connection.register(table_name, seed_df.to_arrow())
        return connection.sql(f"SELECT * FROM {table_name}")

    try:
        yield build_engine_frame
    finally:
        connection.close()
