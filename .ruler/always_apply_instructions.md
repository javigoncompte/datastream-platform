# Always-Apply Agent Rules

- Ask for confirmation before implementing major architectural changes unless no clarification is needed.
- Never use emojis in source code, docstrings, comments, or commit messages.
- Write engine-agnostic transformations with Narwhals lazy expressions and injected `TableStore` / `QualityEngine` / `SecretProvider` protocols instead of hardcoded PySpark or cloud SDK globals.
- Always run Python, `pytest`, `ruff`, and `ty` through `uv run`.
