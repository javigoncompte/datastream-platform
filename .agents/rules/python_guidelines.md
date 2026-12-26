# Python Engineering Guidelines

## Tooling & Runtime

- Manage dependencies and run commands with `uv` (`uv run ...`).
- Lint and format with `ruff` using root `pyproject.toml`; type-check with `ty`.
- Test with `pytest` against `LocalTableStore` and multi-engine Narwhals fixtures (`polars_df`, `polars_lf`, `duckdb`).

## Style & Design

- Add complete type annotations on every function signature and return value.
- Prefer functional programming and pure functions for data pipelines; reserve classes for adapters, models, and stateful services.
- Suffix DataFrame variables with `_df` (`bronze_df`, `valid_df`, `quarantine_df`).
- Prefer public verb-named module helpers; avoid leading underscores on module-level helpers unless resolving a real name collision.
- Never use emojis in source code.
- Raise typed custom exceptions inheriting from `DataPlatformError`; never use bare `except:`.
- Use `get_logger(__name__)` from `dataplatform.core.logger` and never log raw secrets or tokens.

## Data Pipelines & Transformations

- Write transformations using lazy **Narwhals** expressions so code executes identically across Polars, DuckDB/MotherDuck, Daft, and PySpark/Databricks.
- Inject `TableStore`, `QualityEngine`, and `SecretProvider` protocols into task entry points rather than instantiating global clients at import time.
- Keep Silver/Gold table cleansing declarative in `config/silver_<entity>.yml` and QA rules in `config/qa/silver_<entity>_qa.yml`.
- Validate all configuration files with `uv run dp validate` and compliance rules with `uv run dp-eval check`.
