# Databricks CLI

Use Databricks CLI 1.33.0 or later. `databricks.yml` rejects older versions. Install it from <https://docs.databricks.com/en/dev-tools/cli/install.html>.

## Choose the profile first

1. Use `DATABRICKS_CONFIG_PROFILE` when it is set.
2. Otherwise run `databricks auth profiles` and ask the user which profile to use. Do not print `~/.databrickscfg`; it can contain tokens.

## Bundles

- Run bundle commands from the directory that contains `databricks.yml`.
- Pass the target and profile every time: `databricks bundle validate --target dev --profile <profile>`.
- `workspace.host` in `databricks.yml` must match the profile's host, or the CLI refuses to authenticate.
- Run `databricks bundle plan` before `databricks bundle deploy` and show the user what will change. Ask before deploying to `prod`.
- Since 1.33.0, adding a `grants` block to a resource revokes existing grants that the block does not list. The CLI asks for approval first, so do not pass `--auto-approve` without reading the plan.
- In a non-interactive shell, `databricks configure` reads the token from standard input. It has no `--token` flag.

Bundle settings reference: <https://docs.databricks.com/aws/en/dev-tools/bundles/settings>
