---
name: building-medallion-pipelines
description: "Adds or changes a Bronze, Silver, or Gold table in a datastream-platform repository: maps source columns, sets data quality rules, handles duplicates and deletes, and builds business metrics. Use in a repository with platform.toml when asked to add a data source or table, clean or deduplicate data, quarantine bad rows, or create a report or metric. Not for creating a new platform repository."
---

# Building Medallion Pipelines

Bronze holds source data unchanged. Silver holds one clean row per key. Quarantine holds rows that failed a rule. Gold answers a business question. Run every command from the repository root.

## Add a table

```bash
uv run dp new-domain sales order --source-profile raw
uv sync --all-packages
```

Always pass `--all-packages`. A plain `uv sync` uninstalls the pipelines, and imports then fail with `ModuleNotFoundError`.

Choose the source profile by how the data arrives: `fivetran`, `airbyte`, `debezium`, `change_feed`, `lakeflow_connect`, `zerobus`, or `raw` for anything else. The profile decides which rows count as deleted.

## Configure Silver

Edit `config/silver_<table>.yml`:

```yaml
order:
  table_name: "bronze.sales.order"
  target_table_name: "silver.sales.order"
  source_profile: "raw"
  rename_columns:
    - {original_name: SalesOrderNo, new_name: order_id}
    - {original_name: LastModified, new_name: updated_at}
  standardize_date_columns:
    - {original_name: OrderDate, new_name: ordered}
  select_columns: [order_id, status, total_usd, ordered_date, ordered_timestamp, updated_at]
  normalize_column_values: [status]
  deduplicate_keys: [order_id]
  deduplicate_order_by: [updated_at]
```

- The steps run in this order: drop deleted rows, trim text and turn blanks into nulls, rename, standardize dates, select, normalize, deduplicate. After the rename step, use the new names.
- `standardize_date_columns` turns `OrderDate` into `ordered_timestamp` and `ordered_date`. The source column must be a timestamp, so parse text dates when you load Bronze.
- `normalize_column_values` lowercases and replaces every other character with `_`: `In Store` becomes `in_store`. Write rules and filters against the normalized value.
- Set `deduplicate_order_by` whenever a key can appear more than once. Without it, any of the duplicates may be kept. Include that column in `select_columns`.

Then replace `record_id` in `key_columns` in `tasks/run_silver_<table>.py` with the real key.

## Set quality rules

Edit `config/qa/silver_<table>_qa.yml`. An `error` rule sends the row to `quarantine.<domain>.<table>` with the rule name in `_qa_errors`. A `warn` rule only logs. Read `reference/quality-rules.md` for every function and its arguments.

Require the key, limit statuses to known values, and set a range for money. Confirm thresholds with the user when a wrong one would hide real records.

## Load Bronze

The platform does not ingest data. When Fivetran, Airbyte, or another tool already writes Bronze, set `table_name` to its table. For files, write `tasks/load_bronze_<table>.py`, which loads them unchanged. Use `OVERWRITE` when each export is complete, and `APPEND` only when each file holds new rows; appending a complete export twice doubles Bronze.

```python
import polars as pl

from dataplatform.core.adapter_registry import create_table_store
from dataplatform.core.platform_config import load_platform_config
from dataplatform.core.table_store import WriteSpec, WriteStrategy

table_store = create_table_store(load_platform_config())
table_store.write_table(
    pl.read_csv(csv_path, try_parse_dates=True),
    "bronze.sales.order",
    WriteSpec(strategy=WriteStrategy.OVERWRITE),
)
```

## Build Gold

Add `tasks/run_gold_<metric>.py` to the project that owns the metric's main table. To combine tables, read each one from Silver and `.join()` them on the shared key. Read Silver through the `TableStore`, use Narwhals expressions so that it runs on every engine, and overwrite the Gold table:

```python
revenue_df = (
    table_store
    .read_table("silver.sales.order")
    .filter(nw.col("status") == "completed")
    .group_by("region")
    .agg(nw.col("total_usd").sum().alias("revenue_usd"))
)
table_store.write_table(
    revenue_df,
    "gold.sales.regional_revenue",
    WriteSpec(strategy=WriteStrategy.OVERWRITE),
)
```

## Verify

```bash
uv run dp validate
uv run pytest projects/sales/order
uv run python -m dataplatform.sales_order.tasks.run_silver_order
```

Python modules are named `dataplatform.<domain>_<table>`.

1. Rewrite the generated test for the real columns. Include a duplicate, a bad row, and a deleted row when the source has them. The test runs offline.
2. After a run, read the quarantine counts. A rule that rejects most rows is usually wrong.
3. Compare each Gold number with one calculated directly from the source.

## Gotchas

- A row deleted at the source stays in Silver if an earlier run loaded it, because Silver writes only insert and update. When deletes matter and Bronze holds one current row per key, change the Silver task to `WriteStrategy.OVERWRITE`. When Bronze appends every version, also remove keys whose latest version is a delete; the profile filter drops only the delete row, so an older version would come back.
- A run with no bad rows leaves the previous quarantine table in place. The run's last log line gives the current count as `quarantined=N`.
- Rows with a blank key collapse into one row before the quality rules run, so the quarantine count understates them. Count blank keys in the source and report that number.
- Python transforms must not import `pyspark`, `duckdb`, or pandas. Engine-specific code belongs in an adapter.
