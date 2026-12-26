# DataStream Platform

A data platform you own as source code. It turns raw data from your business systems into tested, trusted tables, and runs on MotherDuck/DuckLake, Databricks, or Daft with Iceberg.

It starts on local files, so you can see results before you open a cloud account.

## Set it up with your coding agent

Install the skills for Claude Code, Codex, Cursor, or any agent that the [skills CLI](https://github.com/vercel-labs/skills) supports:

```bash
npx skills add javigoncompte/datastream-platform
```

Then describe what you need:

> Set up a data platform for our company. Customers are in Salesforce through Fivetran, orders come from our ERP as nightly exports, and invoices come through Airbyte. I want to know revenue and overdue balances by region.

The agent chooses an engine, creates the repository, maps your data, and checks the answer against the source.

| Skill | What it does |
| --- | --- |
| `scaffolding-data-platforms` | Sets up a new platform from a plain-language request |
| `building-medallion-pipelines` | Adds sources, quality rules, and business metrics |
| `configuring-databricks-runtime-19` | Prepares Databricks jobs, ingestion, and Metric Views |
| `auditing-lakehouse-readiness` | Finds and fixes what blocks production use |

## See a mid-sized company example

Harborline Supply is a fictional distributor with 1,200 customers and 20,000 orders a year across a CRM, an ERP, and billing software. This command builds its platform and checks every answer:

```bash
examples/midsize_distributor/run_example.sh /tmp/harborline
```

See [the example](examples/midsize_distributor/README.md) for the data problems it handles.

## Set it up yourself

You need [uv](https://docs.astral.sh/uv/getting-started/installation/) and Git.

```bash
uvx copier copy https://github.com/javigoncompte/datastream-platform.git my-platform
cd my-platform
git init
uv sync --all-packages
uv run dp new-domain sales order
uv sync --all-packages
uv run pytest
```

Always pass `--all-packages`. A plain `uv sync` uninstalls the pipelines under `projects/`.

| Command | What it does |
| --- | --- |
| `dp new-domain <domain> <table>` | Creates a pipeline with config, quality rules, and a test |
| `dp validate` | Checks configuration and quality rules |
| `dp audit` | Scores the repository's structure from 0 to 100 |
| `dp update` | Pulls improvements from this blueprint |
| `dp-mcp` | Gives coding agents read-only access to your tables |
| `dp-eval check .` | Checks the platform packages against the coding rules |

## How data moves

1. **Bronze** holds source data unchanged. Fivetran, Airbyte, Debezium, Lakeflow Connect, Zerobus, or your own script writes it.
2. **Silver** holds one clean row per key. Rows that fail a quality rule go to **Quarantine** with the reason.
3. **Gold** answers business questions.

Pipelines use [Narwhals](https://narwhals-dev.github.io/narwhals/), so the same code runs on every engine, and tests run offline.

## Work on this repository

```bash
uv sync --package core --package adapter-local --package transformation \
  --package adapter-motherduck --package adapter-daft --package adapter-databricks \
  --package dp-cli --package mcp-catalog --package ai-eval
uv run --no-sync ruff check .
uv run --no-sync dp-eval check .
uv run --no-sync pytest packages/{core,transformation,cli,mcp_catalog,ai_eval,adapter_*}/tests
```

[`ci.yml`](.github/workflows/ci.yml) has the full list of checks, including type checking.

`AGENTS.md` holds the rules for contributors and coding agents, and points to the detailed guidelines in `.agents/rules/`.

| Folder | Contents |
| --- | --- |
| `packages/` | Core contracts, transformations, engine adapters, CLI, and MCP server |
| `templates/domain_project/` | Template behind `dp new-domain` |
| `skills/` | Skills that `npx skills add` installs |
| `examples/` | Runnable examples |

### Deploy to Databricks

Deployments need [Databricks CLI](https://docs.databricks.com/en/dev-tools/cli/install.html) 1.33.0 or later.

```bash
databricks bundle validate --target dev --profile <profile>
databricks bundle plan --target dev --profile <profile>
databricks bundle deploy --target dev --profile <profile>
```
