---
name: auditing-lakehouse-readiness
description: "Reviews a datastream-platform repository and fixes what blocks production use: configuration errors, missing data quality rules, failing tests, and risky catalog settings. Use when asked whether a data platform is ready, healthy, or following best practices, before a release, or when dp validate, dp audit, or dp-eval fails."
---

# Auditing Lakehouse Readiness

## Run the checks

```bash
uv sync --all-packages
uv run dp validate
uv run dp audit --format json
uv run dp-eval check .
uv run pytest -q projects
```

Fix `dp validate` errors first, because the audit score includes them.

## Review what the checks miss

The audit checks structure. A new repository with no real pipeline scores 100, so do not report the score as proof that the data is right. Read every pipeline under `projects/` and check:

- Placeholder columns (`record_id`, `status`) are gone from the config, QA rules, task, and test.
- `key_columns` in the Silver task matches `deduplicate_keys` in the config.
- `deduplicate_order_by` is set when a key can appear more than once.
- An `error` rule covers the key and each value the business relies on, such as amounts and statuses.
- Rows deleted at the source are handled. Silver keeps a row that an earlier run loaded.
- The test includes a duplicate and a bad row, not only clean data.
- Something runs the pipeline on a schedule. GitHub runs only workflows in the root `.github/workflows/`, and ignores any inside `projects/`.
- No credential is in the repository. `dp-eval` checks only `packages/`.

When data exists, check null rates and quarantine counts with the `get_table_health` tool of the repository's `dp-mcp` server, or query the tables directly if your agent is not connected to it, and compare one Gold number with the source.

## Fix format errors

- `MOTHERDUCK_REMOTE_SIGNING_UNSUPPORTED`: set `iceberg_access_delegation_mode = "vended_credentials"`.
- `ICEBERG_V3_WRITE_UNSUPPORTED`: set `format_version = 2`. The Python writer does not support version 3.
- `DATABRICKS_RUNTIME_LEGACY`: set `runtime_version = "19.x"`.
- `DATABRICKS_AUTO_CDF_DISABLED`: set `enable_auto_cdf = true`.

## Report

List findings with the most serious first. For each, give the file, what could go wrong for the business, and the fix. If the user asked only for a review, stop there. Otherwise fix the findings and run the checks again. Never lower `--min-score`, delete a rule, or weaken a test to make a check pass.
