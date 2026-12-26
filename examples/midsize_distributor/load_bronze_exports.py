"""Copy the generated exports to Bronze, as Fivetran, Airbyte, or an ERP job would."""

from __future__ import annotations

import sys
from pathlib import Path

import polars as pl

from dataplatform.core.adapter_registry import create_table_store
from dataplatform.core.platform_config import load_platform_config
from dataplatform.core.table_store import WriteSpec, WriteStrategy


def main() -> None:
    """Load each <domain>.<table>.parquet file unchanged."""
    table_store = create_table_store(load_platform_config())
    for export_path in sorted(Path(sys.argv[1]).glob("*.parquet")):
        table_store.write_table(
            pl.read_parquet(export_path),
            f"bronze.{export_path.stem}",
            WriteSpec(strategy=WriteStrategy.OVERWRITE),
        )


if __name__ == "__main__":
    main()
