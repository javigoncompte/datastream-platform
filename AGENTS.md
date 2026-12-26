# Repository Engineering Guidance

This repository implements a multi-engine Data Platform-in-a-Box supporting **Local (Polars + DuckDB)**, **MotherDuck (DuckLake / Iceberg REST)**, **Daft (PyIceberg v2 / S3 Tables)**, and **Databricks Runtime 19 (Unity Catalog, Auto CDF, Lakeflow Jobs/Connect, Zerobus, UC Metric Views)**.

## Architecture Rules

- Keep `packages/core` and `packages/transformation` free of cloud or JVM runtime imports (`pyspark`, `databricks`, `boto3`, `duckdb`, `dlt`).
- Express cleansing, deduplication, and quality logic with lazy **Narwhals** expressions so pipelines run identically across engines.
- Treat Bronze ingestion as BYO (`SourceIngestionProfile`: `raw`, `fivetran`, `airbyte`, `debezium`, `change_feed`, `lakeflow_connect`, `zerobus`).
- Inject `TableStore`, `QualityEngine`, and `SecretProvider` protocols into task entry points; never construct cloud clients at module import time.
- Respect format write guardrails: DuckDB/MotherDuck Iceberg REST requires `vended_credentials` (no `remote_signing`); PyIceberg Python writers stay on `format_version = 2`; Databricks Runtime 19 defaults to `delta.enableRowTracking = true` (Auto CDF).

## Guidelines

Read the matching file before you start that kind of work:

- `.agents/rules/project_architecture.md`: package layout, boundaries, and branch and commit conventions.
- `.agents/rules/python_guidelines.md`: writing or reviewing Python.
- `.agents/rules/medallion_yaml.md`: Silver, Gold, QA, and Metric View YAML.
- `.agents/rules/local_development.md`: installing, debugging imports, or connecting to Databricks locally.
- `.agents/rules/databricks_cli.md`: any `databricks` command.

Ask for confirmation before major architectural changes.

## Coding & Verification Commands

- Always run Python tooling through `uv run`:
  - `uv run ruff check` and `uv run ruff format --check`
  - `uv run ty check`
  - `uv run pytest`
  - `uv run dp validate` and `uv run dp audit`
  - `uv run dp-eval check .`
- Add complete type annotations on all public functions, suffix DataFrame variables with `_df`, raise typed `DataPlatformError` subclasses, and never include emojis or hardcoded secrets in source files.
- Scaffold new domains via `uv run dp new-domain <domain> <table_group>`, install them with `uv sync --all-packages`, and test every domain offline against `LocalTableStore`.
