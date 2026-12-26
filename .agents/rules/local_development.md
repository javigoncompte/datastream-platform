# Local Development

## Environment

- Run `uv sync --all-packages` from the repository root. A plain `uv sync` uninstalls the domains under `projects/`, and their imports then fail with `ModuleNotFoundError`.
- In the `datastream-platform` blueprint repository itself, use the `uv sync --package ...` command in `README.md` instead.
- Add a dependency to the package that needs it: `uv add <library> --package <package>`. The package name is the `name` field in its `pyproject.toml`.
- Domain tests run offline against `LocalTableStore`, so they need no credentials: `uv run pytest projects/<domain>/<table_group>`.

## Databricks Connect

- Databricks repositories need Python 3.12, because `databricks-connect` 19.x supports only that version.
- Select a profile with `DATABRICKS_CONFIG_PROFILE`, then check the connection with `uv run databricks-connect test`.
- For serverless compute, set `serverless_compute_id = auto` in the profile.
- On `Cannot access credentials`, check that the profile exists and its token has not expired. On a connection timeout, check that the cluster is running or switch to serverless.
