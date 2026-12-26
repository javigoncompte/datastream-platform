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

Triggers are paused until `trigger_pause_status` is `UNPAUSED`. Leave them paused in `dev`.

## Finish the generated job before you deploy

The generated job is a starting point and does not run as generated:

1. Add `projects/*/*/resources/*.yml` to `include` in `databricks.yml`. The default patterns do not reach project folders.
2. Add `[project.scripts]` to the project's `pyproject.toml`, with `run_silver_<table> = "dataplatform.<domain>_<table>.tasks.run_silver_<table>:main"`.
3. Give the task an `environment_key` whose dependencies include the project's wheel and the workspace packages it uses.
4. Run `databricks bundle validate` again, then `databricks bundle plan`. Show the user the plan and ask before you run `databricks bundle deploy`.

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
