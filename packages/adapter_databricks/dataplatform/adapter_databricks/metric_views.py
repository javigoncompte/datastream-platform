"""Unity Catalog Metric Views (YAML 1.1) models, DDL builder, and deployer."""

from __future__ import annotations

from io import StringIO
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator
from ruamel.yaml import YAML

from dataplatform.core.exceptions import DataPlatformError
from dataplatform.core.logger import get_logger
from dataplatform.core.platform_config import parse_table_identifier

logger = get_logger(__name__)

SUPPORTED_METRIC_VIEW_VERSION = "1.1"


class MetricViewError(DataPlatformError):
    """Raised when a Unity Catalog Metric View specification or DDL fails."""


class MetricViewJoinSpec(BaseModel):
    """Join specification inside a Unity Catalog Metric View YAML 1.1 document."""

    model_config = ConfigDict(extra="allow")

    name: str
    source: str
    on: str | None = None
    using: list[str] | None = None
    cardinality: Literal["many_to_one", "one_to_many"] | None = None
    joins: list[MetricViewJoinSpec] = Field(default_factory=list)

    @model_validator(mode="after")
    def validate_join_predicate(self) -> MetricViewJoinSpec:
        """Require either 'on' or 'using' join keys, never both."""
        if self.on and self.using:
            raise ValueError(
                f"Metric view join '{self.name}' cannot specify both 'on' and 'using'."
            )
        if not self.on and not self.using:
            raise ValueError(
                f"Metric view join '{self.name}' must specify 'on' or 'using'."
            )
        return self


class MetricViewFieldSpec(BaseModel):
    """Dimension/field specification; DBR 19+ allows omitting name to derive expr."""

    model_config = ConfigDict(extra="allow")

    name: str | None = None
    expr: str
    display_name: str | None = None
    comment: str | None = None
    synonyms: list[str] = Field(default_factory=list)
    format: dict[str, Any] | None = None


class MetricViewWindowSpec(BaseModel):
    """Window specification for rolling, cumulative, or semi-additive measures."""

    model_config = ConfigDict(extra="allow")

    order: str
    range: str
    semiadditive: Literal["first", "last"] | None = None


class MetricViewMeasureSpec(BaseModel):
    """Aggregated measure specification inside a Unity Catalog Metric View."""

    model_config = ConfigDict(extra="allow")

    name: str | None = None
    expr: str
    display_name: str | None = None
    comment: str | None = None
    synonyms: list[str] = Field(default_factory=list)
    format: dict[str, Any] | None = None
    window: list[MetricViewWindowSpec] = Field(default_factory=list)


class MetricViewMaterializedEntry(BaseModel):
    """Single materialized view entry in a Metric View materialization block."""

    model_config = ConfigDict(extra="allow")

    name: str
    type: Literal["aggregated", "unaggregated"]
    dimensions: list[str] = Field(default_factory=list)
    measures: list[str] = Field(default_factory=list)
    cluster_by: list[str] = Field(default_factory=list)
    partition_by: list[str] = Field(default_factory=list)


class MetricViewMaterializationSpec(BaseModel):
    """Optional materialization schedule and definitions for Metric Views."""

    model_config = ConfigDict(extra="allow")

    schedule: str
    mode: Literal["relaxed"] = "relaxed"
    materialized_views: list[MetricViewMaterializedEntry] = Field(default_factory=list)


class MetricViewSpec(BaseModel):
    """Typed Databricks Unity Catalog Metric View YAML 1.1 specification."""

    model_config = ConfigDict(extra="forbid")

    version: Literal["1.1"] = SUPPORTED_METRIC_VIEW_VERSION
    source: str
    comment: str | None = None
    filter: str | None = None
    joins: list[MetricViewJoinSpec] = Field(default_factory=list)
    fields: list[MetricViewFieldSpec] = Field(default_factory=list)
    dimensions: list[MetricViewFieldSpec] = Field(default_factory=list)
    measures: list[MetricViewMeasureSpec] = Field(default_factory=list)
    materialization: MetricViewMaterializationSpec | None = None

    @model_validator(mode="after")
    def validate_metric_view_invariants(self) -> MetricViewSpec:
        """Require non-empty source, at least one measure, and non-duplicate keys."""
        if not self.source.strip():
            raise ValueError("Metric view 'source' must be a non-empty table or SQL.")
        if self.fields and self.dimensions:
            raise ValueError(
                "Specify either 'fields' or 'dimensions' in a Metric View, not both."
            )
        if not self.measures:
            raise ValueError("Metric view must define at least one measure.")
        return self


def load_metric_view_spec(path: Path | str) -> MetricViewSpec:
    """Load and validate a Unity Catalog Metric View YAML 1.1 specification."""
    file_path = Path(path)
    if not file_path.is_file():
        raise MetricViewError(f"Metric view YAML file not found: {file_path}")

    yaml_parser = YAML(typ="safe")
    try:
        raw_data = yaml_parser.load(file_path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise MetricViewError(
            f"Failed to parse Metric View YAML '{file_path}': {exc}"
        ) from exc

    if not isinstance(raw_data, dict):
        raise MetricViewError(
            f"Metric View YAML '{file_path}' must contain a mapping at the root."
        )

    # Allow numeric YAML 1.1 (float 1.1) to normalize cleanly to string "1.1".
    normalized = dict(raw_data)
    if "version" in normalized and normalized["version"] is not None:
        normalized["version"] = str(normalized["version"])

    try:
        return MetricViewSpec.model_validate(normalized)
    except Exception as exc:
        raise MetricViewError(
            f"Invalid Unity Catalog Metric View specification in '{file_path}': {exc}"
        ) from exc


def dump_metric_view_yaml(spec: MetricViewSpec) -> str:
    """Serialize a MetricViewSpec into clean YAML suitable for WITH METRICS DDL."""
    payload = spec.model_dump(exclude_none=True, exclude_defaults=False)
    # Remove empty optional collections for compact UC Metric View YAML.
    for key in ("joins", "fields", "dimensions"):
        if not payload.get(key):
            payload.pop(key, None)
    for collection_key in ("fields", "dimensions", "measures"):
        for item in payload.get(collection_key, []):
            if not item.get("synonyms"):
                item.pop("synonyms", None)
            if not item.get("window"):
                item.pop("window", None)
    if "joins" in payload:
        for join_item in payload["joins"]:
            if not join_item.get("joins"):
                join_item.pop("joins", None)

    yaml_writer = YAML()
    yaml_writer.default_flow_style = False
    yaml_writer.sort_base_mapping_type_on_output = False
    buffer = StringIO()
    yaml_writer.dump(payload, buffer)
    return buffer.getvalue().strip()


def build_create_metric_view_sql(
    view_name: str,
    spec: MetricViewSpec,
) -> str:
    """Build Databricks CREATE OR REPLACE VIEW ... WITH METRICS LANGUAGE YAML DDL."""
    identifier = parse_table_identifier(view_name)
    yaml_body = dump_metric_view_yaml(spec)
    if "$$" in yaml_body:
        raise MetricViewError(
            "Metric View YAML body cannot contain the dollar-quote delimiter '$$'."
        )
    return (
        f"CREATE OR REPLACE VIEW {identifier.fully_qualified_name}\n"
        "WITH METRICS\n"
        "LANGUAGE YAML\n"
        "AS $$\n"
        f"{yaml_body}\n"
        "$$"
    )


def deploy_metric_view(
    spark: Any,
    view_name: str,
    spec: MetricViewSpec,
) -> str:
    """Deploy a Unity Catalog Metric View via Spark SQL and return the executed DDL."""
    ddl_sql = build_create_metric_view_sql(view_name, spec)
    spark.sql(ddl_sql)
    logger.info("Deployed Unity Catalog Metric View '%s'.", view_name)
    return ddl_sql
