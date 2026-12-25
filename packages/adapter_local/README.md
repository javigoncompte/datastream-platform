# DataPlatform Local Adapter

Offline DuckDB and Polars `TableStore` plugin backed by versioned Parquet snapshots. Supports `APPEND`, `OVERWRITE`, `PARTITION_OVERWRITE`, `UPSERT_KEYS` (with NULL-safe change detection and audit timestamps), and incremental version reads without cloud credentials.
