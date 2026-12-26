# Project Architecture

This repository is a multi-engine **Data Platform-in-a-Box** monorepo managed with `uv` workspaces and Copier (`dp init` / `dp update` / `dp new-domain`).

## Workspace Layout

```text
datastream-platform/
├── AGENTS.md                         # Coding-agent guardrails (shipped to customer repos)
├── .agents/rules/                    # Guidelines that AGENTS.md points to
├── skills/                           # Skills customers install with `npx skills add`
├── platform.toml                     # Declarative environments, catalog prefixes, adapter config
├── copier.yml                        # Upstream blueprint configuration with conditional _exclude
├── packages/
│   ├── core/                         # Zero-cloud protocols: TableStore, QualityEngine, SecretProvider
│   ├── transformation/               # Narwhals lazy cleanser, SourceIngestionProfile, NarwhalsQualityEngine
│   ├── adapter_local/                # Polars + DuckDB Parquet TableStore for <200ms offline tests
│   ├── adapter_motherduck/           # MotherDuck + DuckLake / Iceberg REST adapter plugin
│   ├── adapter_daft/                 # Daft + PyIceberg v2 / S3 Tables adapter plugin
│   ├── adapter_databricks/           # Databricks Runtime 19 (Auto CDF, Zerobus, UC Metric Views, DQX)
│   ├── cli/                          # `dp` CLI: init, update, new-domain, validate, audit
│   ├── mcp_catalog/                  # `dp-mcp` multi-catalog read-only MCP server
│   └── ai_eval/                      # `dp-eval` deterministic coding-agent compliance gate
├── templates/
│   └── domain_project/               # Copier sub-template for projects/<domain>/<table_group>
└── projects/
    └── <domain>/<table_group>/       # Deployable domain pipelines (configs, tasks, transforms, tests)
```

## Core Boundaries

1. **Zero-cloud `packages/core` and `packages/transformation`:** Never import `pyspark`, `databricks`, `boto3`, `duckdb`, or `dlt` at top level in `core` or `transformation`.
2. **BYO-Bronze:** Bronze ingestion lives outside SDK core (Fivetran, Airbyte, Debezium, Delta Auto CDF, Lakeflow Connect, or Zerobus Ingest) and is consumed through `SourceIngestionProfile`.
3. **Offline-first testing:** Every domain pipeline must run end-to-end against `LocalTableStore` via `uv run pytest` with zero cloud credentials.
4. **Copier lifecycle:** Use `dp new-domain <domain> <table_group>` to scaffold new domains and `dp validate` / `dp audit` / `dp-eval check` before pushing.

## Trunk-Based Development

- Branch from `origin/main` using `feature/<name>`, `fix/<name>`, or `task/<name>`.
- Use semantic commit messages (`feat(scope):`, `fix(scope):`, `refactor(scope):`, `ci(scope):`).
- Verify with `uv run ruff check`, `uv run ruff format --check`, `uv run ty check`, `uv run pytest`, `uv run dp validate`, and `uv run dp-eval check`.
