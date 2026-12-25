# dp-cli

Command-line toolkit for the data platform blueprint:

- `dp init <dest>`: scaffold a new owned-source monorepo via Copier (`motherduck`, `daft`, or `databricks`).
- `dp update`: pull upstream template updates into a customer repo via `.copier-answers.yml`.
- `dp new-domain <domain> <table_group>`: scaffold a new engine-agnostic medallion domain package.
- `dp validate`: validate `platform.toml`, format/catalog guardrails, Silver/Gold YAMLs, and QA YAMLs.
- `dp audit`: score repository data-platform readiness (0-100) in terminal, Markdown, or JSON format.
