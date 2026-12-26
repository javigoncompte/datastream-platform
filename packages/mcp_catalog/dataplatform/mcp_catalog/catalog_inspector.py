"""Multi-catalog table inspector and strictly read-only SQL query service."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from dataplatform.core.exceptions import DataPlatformError, TableNotFoundError
from dataplatform.core.logger import get_logger
from dataplatform.core.platform_config import (
    PlatformConfig,
    parse_table_identifier,
)
from dataplatform.core.table_store import TableStore

logger = get_logger(__name__)

DEFAULT_MAX_QUERY_ROWS = 100
HARD_MAX_QUERY_ROWS = 500
MAX_SAMPLE_ROWS = 20

ALLOWED_READ_ONLY_PREFIXES: frozenset[str] = frozenset({
    "SELECT",
    "WITH",
    "SHOW",
    "DESCRIBE",
    "DESC",
    "EXPLAIN",
    "SUMMARIZE",
})

FORBIDDEN_SQL_KEYWORDS: tuple[str, ...] = (
    "INSERT",
    "UPDATE",
    "DELETE",
    "DROP",
    "ALTER",
    "CREATE",
    "MERGE",
    "TRUNCATE",
    "GRANT",
    "REVOKE",
    "COPY",
    "ATTACH",
    "DETACH",
    "CALL",
    "PRAGMA",
    "SET",
    "REPLACE",
    "VACUUM",
)

SQL_LINE_COMMENT_RE = re.compile(r"--[^\n]*")
SQL_BLOCK_COMMENT_RE = re.compile(r"/\*.*?\*/", re.DOTALL)
SQL_STRING_LITERAL_RE = re.compile(r"'(?:''|[^'])*'")


class CatalogQueryError(DataPlatformError):
    """Raised when a query violates read-only guardrails or fails execution."""


@dataclass(frozen=True)
class ColumnNullStat:
    """Null count and percentage for one column in a table health report."""

    column_name: str
    dtype: str
    null_count: int
    null_rate: float


@dataclass(frozen=True)
class TableHealthReport:
    """Health summary for a medallion table and its optional quarantine table."""

    logical_name: str
    resolved_name: str
    latest_version: int | None
    row_count: int
    columns: tuple[ColumnNullStat, ...]
    quarantine_table: str | None
    quarantine_row_count: int | None


def strip_sql_comments_and_literals(sql: str) -> str:
    """Strip SQL comments and single-quoted literals before keyword inspection."""
    no_blocks = SQL_BLOCK_COMMENT_RE.sub(" ", sql)
    no_lines = SQL_LINE_COMMENT_RE.sub(" ", no_blocks)
    return SQL_STRING_LITERAL_RE.sub("''", no_lines).strip()


def validate_read_only_sql(sql: str) -> str:
    """Verify SQL is a single strictly read-only statement; return trimmed SQL."""
    trimmed = sql.strip().rstrip(";").strip()
    if not trimmed:
        raise CatalogQueryError("SQL query must be non-empty.")

    sanitized = strip_sql_comments_and_literals(trimmed)
    if ";" in sanitized:
        raise CatalogQueryError(
            "Multiple SQL statements separated by ';' are not allowed."
        )

    tokens = re.findall(r"[A-Za-z_]+", sanitized.upper())
    if not tokens:
        raise CatalogQueryError("SQL query contains no recognizable SQL statement.")

    first_keyword = tokens[0]
    if first_keyword not in ALLOWED_READ_ONLY_PREFIXES:
        raise CatalogQueryError(
            f"Only read-only statements ({sorted(ALLOWED_READ_ONLY_PREFIXES)}) "
            f"are permitted; got '{first_keyword}'."
        )

    token_set = set(tokens)
    for forbidden in FORBIDDEN_SQL_KEYWORDS:
        if forbidden in token_set:
            raise CatalogQueryError(
                f"Forbidden mutating or administrative keyword '{forbidden}' "
                "detected in read-only query."
            )

    return trimmed


def format_cell_value(value: Any, *, max_length: int = 80) -> str:
    """Format a scalar or nested cell value cleanly for Markdown tables."""
    if value is None:
        return "NULL"
    text = str(value).replace("\n", " ").replace("|", "\\|")
    if len(text) > max_length:
        return text[: max_length - 3] + "..."
    return text


def format_markdown_table(
    columns: Sequence[str],
    rows: Sequence[Sequence[Any]],
) -> str:
    """Render tabular query output as a GitHub-flavored Markdown table."""
    if not columns:
        return "_Query returned no columns._"
    header = "| " + " | ".join(columns) + " |"
    separator = "| " + " | ".join("---" for _ in columns) + " |"
    if not rows:
        return f"{header}\n{separator}\n_0 rows returned._"
    body_lines = [
        "| " + " | ".join(format_cell_value(val) for val in row) + " |" for row in rows
    ]
    return "\n".join([header, separator, *body_lines])


class CatalogInspector:
    """Engine-agnostic catalog inspector wrapping any TableStore adapter."""

    def __init__(
        self,
        platform_config: PlatformConfig,
        table_store: TableStore,
        *,
        environment: str | None = None,
    ) -> None:
        self._platform_config = platform_config
        self._table_store = table_store
        self._environment, self._env_config = platform_config.get_environment_config(
            environment
        )

    @property
    def environment(self) -> str:
        """Return the active environment name."""
        return self._environment

    def list_catalogs_markdown(self) -> str:
        """Return configured medallion catalogs and environment resolution rules."""
        catalogs = self._platform_config.catalog
        prefix = self._env_config.catalog_prefix or "(none)"
        rows: list[tuple[str, str, str]] = []
        for layer_name, logical_catalog in (
            ("bronze", catalogs.bronze),
            ("silver", catalogs.silver),
            ("gold", catalogs.gold),
            ("quarantine", catalogs.quarantine),
        ):
            resolved = self._table_store.resolve_table_identifier(
                f"{logical_catalog}._schema._table"
            )
            rows.append((layer_name, logical_catalog, resolved.catalog))

        lines = [
            f"### Catalogs (`{self._platform_config.name}`)",
            "",
            f"- **Adapter:** `{self._platform_config.adapter}`",
            f"- **Environment:** `{self._environment}` (prefix: `{prefix}`)",
            "",
            format_markdown_table(
                ["Layer", "Logical Catalog", "Resolved Catalog"], rows
            ),
        ]
        if self._env_config.unprefixed_catalogs:
            unprefixed = ", ".join(
                f"`{name}`" for name in self._env_config.unprefixed_catalogs
            )
            lines.append(f"\nUnprefixed catalogs: {unprefixed}")
        return "\n".join(lines)

    def describe_schema_markdown(self, catalog: str, schema: str) -> str:
        """List all tables in the specified logical catalog and schema."""
        tables = self._table_store.list_tables(catalog, schema)
        resolved = self._table_store.resolve_table_identifier(
            f"{catalog}.{schema}._placeholder"
        )
        header = f"### Schema `{resolved.catalog}.{resolved.schema}`"
        if not tables:
            return f"{header}\n\n_No tables found._"
        bullet_lines = [f"- `{catalog}.{schema}.{table}`" for table in tables]
        return "\n".join([header, "", *bullet_lines])

    def describe_table_markdown(
        self,
        table_name: str,
        *,
        sample_rows: int = 0,
    ) -> str:
        """Describe schema, version, and optional sample rows for a table."""
        identifier = self._table_store.resolve_table_identifier(table_name)
        lazy_df = self._table_store.read_table(table_name)
        schema = lazy_df.collect_schema()
        version = self._table_store.get_latest_version(table_name)

        schema_rows = [(name, str(dtype)) for name, dtype in schema.items()]
        lines = [
            f"### Table `{identifier.fully_qualified_name}`",
            "",
            f"- **Logical name:** `{table_name}`",
            f"- **Latest version:** `{version if version is not None else 'N/A'}`",
            f"- **Column count:** {len(schema_rows)}",
            "",
            format_markdown_table(["Column", "Type"], schema_rows),
        ]

        capped_sample = max(0, min(sample_rows, MAX_SAMPLE_ROWS))
        if capped_sample > 0:
            sample_df = lazy_df.head(capped_sample).collect()
            col_names = list(sample_df.columns)
            rows = [
                [sample_df[col][row_idx] for col in col_names]
                for row_idx in range(len(sample_df))
            ]
            lines.extend([
                "",
                f"#### Sample Rows (up to {capped_sample})",
                "",
                format_markdown_table(col_names, rows),
            ])
        return "\n".join(lines)

    def inspect_table_health(self, table_name: str) -> TableHealthReport:
        """Compute row count, per-column null stats, and quarantine row count."""
        parsed = parse_table_identifier(table_name)
        resolved = self._table_store.resolve_table_identifier(table_name)
        eager_df = self._table_store.read_table(table_name).collect()
        version = self._table_store.get_latest_version(table_name)
        row_count = len(eager_df)

        column_stats: list[ColumnNullStat] = []
        for col_name, dtype in eager_df.schema.items():
            null_count = int(eager_df[col_name].null_count())
            null_rate = (null_count / row_count) if row_count > 0 else 0.0
            column_stats.append(
                ColumnNullStat(
                    column_name=col_name,
                    dtype=str(dtype),
                    null_count=null_count,
                    null_rate=round(null_rate, 4),
                )
            )

        quarantine_catalog = self._platform_config.catalog.quarantine
        quarantine_logical = f"{quarantine_catalog}.{parsed.schema}.{parsed.table}"
        quarantine_table: str | None = None
        quarantine_rows: int | None = None
        if parsed.catalog != quarantine_catalog and self._table_store.table_exists(
            quarantine_logical
        ):
            quarantine_table = self._table_store.resolve_table_identifier(
                quarantine_logical
            ).fully_qualified_name
            quarantine_rows = len(
                self._table_store.read_table(quarantine_logical).collect()
            )

        return TableHealthReport(
            logical_name=table_name,
            resolved_name=resolved.fully_qualified_name,
            latest_version=version,
            row_count=row_count,
            columns=tuple(column_stats),
            quarantine_table=quarantine_table,
            quarantine_row_count=quarantine_rows,
        )

    def get_table_health_markdown(self, table_name: str) -> str:
        """Format table health metrics and quarantine status as Markdown."""
        report = self.inspect_table_health(table_name)
        version_str = (
            str(report.latest_version) if report.latest_version is not None else "N/A"
        )
        lines = [
            f"### Table Health: `{report.resolved_name}`",
            "",
            f"- **Row count:** {report.row_count}",
            f"- **Latest version:** `{version_str}`",
        ]
        if report.quarantine_table is not None:
            lines.append(
                f"- **Quarantine table:** `{report.quarantine_table}` "
                f"({report.quarantine_row_count} row(s))"
            )
        else:
            lines.append("- **Quarantine table:** None")

        stat_rows = [
            (col.column_name, col.dtype, col.null_count, f"{col.null_rate:.1%}")
            for col in report.columns
        ]
        lines.extend([
            "",
            format_markdown_table(
                ["Column", "Type", "Null Count", "Null Rate"], stat_rows
            ),
        ])
        return "\n".join(lines)

    def find_referenced_catalogs(self, sql: str) -> list[str]:
        """Return configured physical catalogs whose names appear in the SQL."""
        layers = self._platform_config.catalog
        logical_catalogs = (
            layers.bronze,
            layers.silver,
            layers.gold,
            layers.quarantine,
            *self._env_config.unprefixed_catalogs,
        )
        schemas = ("_schema", *self._env_config.isolated_bronze_schemas)
        configured_catalogs = {
            self._table_store.resolve_table_identifier(
                f"{catalog}.{schema}._table"
            ).catalog
            for catalog in logical_catalogs
            for schema in schemas
        }
        sql_words = set(re.findall(r"\w+", strip_sql_comments_and_literals(sql)))
        return sorted(configured_catalogs & sql_words)

    def execute_read_only_query(
        self,
        sql: str,
        *,
        max_rows: int = DEFAULT_MAX_QUERY_ROWS,
    ) -> tuple[list[str], list[tuple[Any, ...]]]:
        """Run a validated read-only SQL query against the active TableStore engine."""
        safe_sql = validate_read_only_sql(sql)
        capped_rows = max(1, min(max_rows, HARD_MAX_QUERY_ROWS))
        store: Any = self._table_store
        store_cls = type(store)

        # DuckLake and Iceberg catalogs are invisible to SQL until attached.
        if hasattr(store_cls, "ensure_catalog_attached"):
            for catalog in self.find_referenced_catalogs(safe_sql):
                store.ensure_catalog_attached(catalog)

        # DuckDB-backed stores (LocalTableStore, MotherDuckTableStore).
        if hasattr(store_cls, "connection") or "connection" in vars(store):
            relation = store.connection.sql(safe_sql)
            if relation is None:
                return [], []
            columns = list(relation.columns)
            rows = [tuple(row) for row in relation.limit(capped_rows).fetchall()]
            return columns, rows

        # Spark-backed stores (DatabricksTableStore).
        if hasattr(store_cls, "spark") or "spark" in vars(store):
            spark_df = store.spark.sql(safe_sql).limit(capped_rows)
            columns = list(spark_df.columns)
            rows = [tuple(row) for row in spark_df.collect()]
            return columns, rows

        # Daft-backed stores (DaftTableStore).
        if hasattr(store_cls, "session") or "session" in vars(store):
            daft_df = store.session.sql(safe_sql).limit(capped_rows)
            arrow_table = daft_df.to_arrow()
            columns = list(arrow_table.column_names)
            py_dict = arrow_table.to_pydict()
            num_rows = arrow_table.num_rows
            rows = [
                tuple(py_dict[col][idx] for col in columns) for idx in range(num_rows)
            ]
            return columns, rows

        raise CatalogQueryError(
            f"Active TableStore '{type(store).__name__}' does not expose a SQL "
            "query execution backend."
        )

    def execute_query_markdown(
        self,
        sql: str,
        *,
        max_rows: int = DEFAULT_MAX_QUERY_ROWS,
    ) -> str:
        """Execute a read-only SQL query and format results as Markdown."""
        try:
            columns, rows = self.execute_read_only_query(sql, max_rows=max_rows)
        except DataPlatformError:
            raise
        except Exception as exc:
            # Engine errors name the bad column or table, so agents can fix the SQL.
            raise CatalogQueryError(str(exc)) from exc
        table_md = format_markdown_table(columns, rows)
        if len(rows) >= max(1, min(max_rows, HARD_MAX_QUERY_ROWS)):
            return f"{table_md}\n\n_Results capped at {len(rows)} row(s)._"
        return table_md

    def safe_table_exists(self, table_name: str) -> bool:
        """Check table existence without surfacing backend-specific errors."""
        try:
            return self._table_store.table_exists(table_name)
        except TableNotFoundError:
            return False
