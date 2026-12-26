---
name: scaffolding-data-platforms
description: "Sets up a complete, working data platform for a company from a plain-language request: chooses MotherDuck, Databricks, or Daft/Iceberg, creates the repository, loads sample data, and answers a first business question. Use when someone wants to set up a data platform, data warehouse, or lakehouse, combine data from several business systems, or start with datastream-platform. Not for adding a table to an existing platform."
---

# Scaffolding Data Platforms

Set up the platform for the user. They describe their business; you make the technical choices, run every command, and show them an answer from their own data. Setup is done when a query returns a business answer you have checked against the source.

## 1. Learn what you can, then ask once

Look for facts in the current directory first: data exports, connection settings, existing `databricks.yml`, dbt, or Fivetran configuration. If `platform.toml` exists, the platform is already set up; add tables to it instead.

Ask for what is still missing in one message, in business language:

1. Which systems hold the data, such as a CRM, an ERP, or billing software?
2. How does that data arrive today: Fivetran, Airbyte, database replication, or file exports?
3. Do you already pay for Databricks, MotherDuck, or AWS?
4. What is the first question you want answered, such as "What do customers in each region owe us?"

If the user wants you to decide, use the defaults below and tell them what you assumed.

## 2. Choose the engine

- Choose `databricks` when they already use Databricks. Ask for the workspace URL.
- Choose `daft` when they require Iceberg tables in their own AWS account or REST catalog.
- Choose `motherduck` in every other case. It runs on local files with no account, so the user sees results before paying for anything.

## 3. Create the repository

Run the bundled script. It never prompts. It installs everything, creates one pipeline per table, and runs the checks. Run it with `--help` for all options.

```bash
scripts/setup_platform.sh \
  --dir ./acme-data-platform \
  --engine motherduck \
  --domain crm/customer:fivetran \
  --domain sales/order:raw \
  --domain finance/invoice:airbyte
```

Add `--orchestrator github_actions` when the user wants daily runs without Databricks. On Databricks, the script generates jobs by default.

Name each domain after a business area and each table with a singular noun. Start with the two to four tables that the first question needs. The part after the colon says how the data arrives; use `raw` for file exports.

The script needs `git` and `uv`. If `uv` is missing, ask before you install it. If the script fails, fix the cause it reports and run it again with a new or emptied directory. It uses the latest release of the public blueprint; pass `--template` and `--ref` only when the user gives you another source.

## 4. Map the real data

The generated tables use placeholder columns. For each table, inspect a real export or a sample, then:

1. Edit `projects/<domain>/<table>/dataplatform/<domain>_<table>/config/silver_<table>.yml` with the real columns.
2. Edit `config/qa/silver_<table>_qa.yml` with rules the business would agree with.
3. Replace `record_id` in `tasks/run_silver_<table>.py` with the real key.
4. Rewrite `tests/test_silver_<table>.py` with a few realistic rows, including a bad one.

Use the `building-medallion-pipelines` skill for the YAML options, loading Bronze, and Gold tables. If it is not installed, read `.agents/rules/medallion_yaml.md` in the new repository.

If the user has no data to share yet, generate a small sample in the shape of their systems and say clearly that the results are from sample data.

## 5. Answer the first question

Write a Bronze loader for each file export, then run Bronze, Silver, and Gold from the repository root. Query the Gold table, then calculate the same number directly from the source export in a separate way. If they differ, find out why before you report anything.

## 6. Connect their coding agent

The repository already configures the read-only `dp-mcp` server for Claude Code (`.mcp.json`), Cursor (`.cursor/mcp.json`), and Codex (`.codex/config.toml`). The user opens the repository in their agent and approves the server. ChatGPT on the web cannot start a local server, so it cannot use this one.

## 7. Report in business terms

Tell the user:

- the answer to their question, and how you checked it
- how many rows were set aside, and why
- what you assumed
- what is needed to run this every day

Commit the result only if they ask.

## Ask before you

- create cloud accounts, or run anything that costs money
- write to `dev` or `prod`; set `DATAPLATFORM_ENV` only after they agree
- load personal or regulated data, such as health or payment records. If the user already asked you to load the files, continue on local files only, load just the columns the question needs, and mention it in your report

Keep credentials in environment variables. MotherDuck reads `MOTHERDUCK_TOKEN`. Never write a credential to a file in the repository.

## Known limits

- Scheduled runs need setup by the user. GitHub workflows run daily against `prod` once they are on the default branch, and they fail until the credentials exist: the secret `MOTHERDUCK_TOKEN`, or for Daft on AWS the variable `AWS_ROLE_ARN`. Databricks jobs need a deployment; use the `configuring-databricks-runtime-19` skill.
- The schedule runs the Silver step only. Bronze loaders and Gold tables that you write need their own steps in the workflow or job.
- Local files are the tested path for MotherDuck. Check the `dev` settings in `platform.toml` against the user's account before the first cloud run.
