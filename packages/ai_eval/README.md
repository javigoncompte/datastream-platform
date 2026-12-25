# `ai-eval`

Deterministic coding-agent compliance gate for `datastream-platform`. Runs in
CI with zero external API keys to enforce engineering guardrails across SDK
packages and agent-generated diffs:

- Zero emojis in source code and agent outputs.
- Zero cloud/JVM runtime imports in `packages/core` and `packages/transformation`.
- Narwhals portability in `packages/transformation` (no direct `pyspark.sql` or `pandas_api`).
- Type annotations on public functions and zero bare `except:` clauses or leaked tokens.

## Usage

```bash
uv run dp-eval check .
```
