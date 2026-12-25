"""Engine-agnostic table loading backed by an injected TableStore."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import narwhals as nw

from dataplatform.core.logger import get_logger
from dataplatform.core.table_store import TableStore
from dataplatform.transformation.config_reader import TableTransformConfig

logger = get_logger(__name__)


def load_tables_from_config(
    table_store: TableStore,
    table_configs: Mapping[str, TableTransformConfig],
    *,
    starting_version: int | None = None,
) -> dict[str, nw.LazyFrame[Any]]:
    """Read each configured table lazily from the injected TableStore."""
    loaded_frames: dict[str, nw.LazyFrame[Any]] = {}

    for alias, table_config in table_configs.items():
        if table_config.read_cdc and starting_version is not None:
            logger.info(
                "Loading incremental changes for '%s' (%s) after version %s",
                alias,
                table_config.table_name,
                starting_version,
            )
            loaded_frames[alias] = table_store.read_table(
                table_config.table_name,
                starting_version=starting_version,
            )
        else:
            logger.info(
                "Loading full table for '%s' (%s)",
                alias,
                table_config.table_name,
            )
            loaded_frames[alias] = table_store.read_table(table_config.table_name)

    return loaded_frames


def load_incremental_tables(
    table_store: TableStore,
    table_configs: Mapping[str, TableTransformConfig],
    *,
    is_bulk_load: bool = False,
) -> dict[str, nw.LazyFrame[Any]]:
    """Load full snapshots with bronze version metadata or target-relative deltas."""
    loaded_frames: dict[str, nw.LazyFrame[Any]] = {}

    for alias, table_config in table_configs.items():
        if is_bulk_load:
            logger.info(
                "Running bulk load for '%s' (%s)", alias, table_config.table_name
            )
            current_version = table_store.get_latest_version(table_config.table_name)
            source_df = table_store.read_table(table_config.table_name)
            loaded_frames[alias] = source_df.with_columns(
                nw.lit(current_version).alias("bronze_commit_version")
            )
        else:
            if not table_config.target_table_name:
                raise ValueError(
                    f"Incremental load for '{alias}' requires 'target_table_name'."
                )
            logger.info(
                "Running incremental load for '%s' (%s -> %s)",
                alias,
                table_config.table_name,
                table_config.target_table_name,
            )
            target_version = table_store.get_latest_version(
                table_config.target_table_name
            )
            loaded_frames[alias] = table_store.read_table(
                table_config.table_name,
                starting_version=target_version,
            )

    return loaded_frames
