---
name: configuring-databricks-runtime-19
description: "Configures and prepares deployment of a datastream-platform repository on Databricks Runtime 19: bundle settings, Lakeflow Jobs triggers, Lakeflow Connect and Zerobus ingestion, and Unity Catalog Metric Views. Use when platform.toml has adapter = \"databricks\" and the task involves deploying, scheduling, or triggering jobs, managed ingestion, or shared metric definitions."
---

# Configuring Databricks Runtime 19

Use Databricks CLI 1.33.0 or later and Python 3.12. `databricks-connect` 19.x does not support newer Python versions.

## Connect

1. Run `databricks auth profiles` and ask which profile to use. Do not print `~/.databrickscfg`; it can contain tokens.
2. Set `workspace.host` for every target in `databricks.yml` to that workspace. The CLI refuses to authenticate when the host and profile differ.
3. Run `databricks bundle validate --target dev --profile <profile>`.

## Generate a pipeline

```bash
uv run dp new-domain sales order \
  --source-profile lakeflow_connect \
  --bronze-connector lakeflow_connect \
  --trigger-type table_update
uv sync --all-packages
```

Choose the trigger by what should start the job:

- `table_update`: new data in the Bronze table. Use this by default.
- `file_arrival`: new files in a Unity Catalog volume. Set `landing_volume_path`.
- `job_completion`: another job succeeds. Set `upstream_workspace_id` and `upstream_job_id`.
- `schedule`: a fixed time. The generated schedule is hourly in UTC.

`databricks.yml` keeps triggers paused in `dev` and turns them on in `prod`.

## Deploy

The generated job runs on serverless compute and installs the wheels that the bundle builds from this repository. The bundle target name selects the environment in `platform.toml`, so keep the two sets of names the same.

1. Check that the catalogs and schemas exist, and that the Bronze table does if the trigger is `table_update`. In `dev`, the job reads `bronze` and writes to `dev_silver` and `dev_quarantine`. It does not create catalogs or schemas.
2. Run `databricks bundle validate`, then `databricks bundle plan`. Show the user the plan and ask before you run `databricks bundle deploy`.
3. Run the job once in `dev` with `databricks bundle run silver_<domain>_<table>_job --target dev` and check the Silver table before you deploy to `prod`.

Repositories created with v0.2.0 or earlier lack the job's entry point, environment, and `include` pattern. Run `uv run dp update` for `databricks.yml` and the packages, then compare each project's `pyproject.toml`, `resources/`, and `tasks/` with a newly generated one.

When a plan revokes grants, stop and show the user. Since CLI 1.33.0, a new `grants` block removes existing grants that it does not list.

## Ingest with Zerobus

Use Zerobus for applications that send events directly to a table without a message bus. Install the extra with `uv add "adapter-databricks[zerobus]" --package <project>`, then call `push_records_to_zerobus` from `dataplatform.adapter_databricks.zerobus_ingest`. Pass a `SecretProvider`; never pass credentials as literals. Use the source profile `zerobus`.

## Define shared metrics

`config/gold_<table>_metrics.yml` defines a Metric View, so that dashboards and agents calculate a metric the same way:

```yaml
version: "1.1"
source: "silver.sales.order"
fields:
  - {name: status, expr: status}
measures:
  - {name: revenue_usd, expr: "SUM(total_usd) FILTER (WHERE status = 'completed')"}
```

- Use `fields` or `dimensions`, not both. Define at least one measure.
- Each join needs `on` or `using`, not both.
- Run `uv run dp validate`, then deploy with `load_metric_view_spec` and `deploy_metric_view` from `dataplatform.adapter_databricks.metric_views`.
