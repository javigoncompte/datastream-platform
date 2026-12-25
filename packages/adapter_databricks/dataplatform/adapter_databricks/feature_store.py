"""Databricks Feature Engineering YAML lookup and training-set helpers."""

from __future__ import annotations

import importlib
from datetime import timedelta
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field
from ruamel.yaml import YAML


class FeatureLookupSpec(BaseModel):
    """Typed specification for one Databricks FeatureLookup entry in YAML."""

    model_config = ConfigDict(extra="forbid")

    table_name: str
    lookup_key: str | list[str]
    feature_names: list[str] | None = None
    timestamp_lookup_key: str | None = None
    rename_outputs: dict[str, str] | None = None
    lookback_window_days: int | None = None
    default_values: dict[str, Any] | None = None


class FeatureTrainingConfig(BaseModel):
    """Top-level feature store YAML configuration for building a training set."""

    model_config = ConfigDict(extra="forbid")

    label_column: str
    exclude_columns: list[str] = Field(default_factory=list)
    feature_lookups: list[FeatureLookupSpec] = Field(default_factory=list)


def load_feature_training_config(yaml_path: Path | str) -> FeatureTrainingConfig:
    """Load and validate a Feature Store YAML configuration without monkey-patching."""
    resolved_path = Path(yaml_path).expanduser().resolve()
    if not resolved_path.is_file():
        raise FileNotFoundError(f"Feature training YAML not found: '{resolved_path}'.")
    yaml_parser = YAML(typ="safe")
    with resolved_path.open("r", encoding="utf-8") as handle:
        raw_config = yaml_parser.load(handle)
    return FeatureTrainingConfig.model_validate(raw_config)


def build_feature_lookups(
    config: FeatureTrainingConfig,
    *,
    feature_lookup_cls: Any | None = None,
) -> list[Any]:
    """Instantiate Databricks FeatureLookup objects from a validated config."""
    lookup_cls = (
        feature_lookup_cls
        or importlib.import_module(
            "databricks.ml_features.entities.feature_lookup"
        ).FeatureLookup
    )
    lookups: list[Any] = []
    for spec in config.feature_lookups:
        lookback = (
            timedelta(days=spec.lookback_window_days)
            if spec.lookback_window_days is not None
            else None
        )
        lookups.append(
            lookup_cls(
                table_name=spec.table_name,
                lookup_key=spec.lookup_key,
                feature_names=spec.feature_names,
                timestamp_lookup_key=spec.timestamp_lookup_key,
                rename_outputs=spec.rename_outputs,
                lookback_window=lookback,
                default_values=spec.default_values,
            )
        )
    return lookups


def create_feature_training_set(
    label_df: Any,
    yaml_path: Path | str,
    *,
    feature_engineering_client: Any | None = None,
    feature_lookup_cls: Any | None = None,
) -> Any:
    """Build and load a Databricks Feature Engineering training DataFrame."""
    config = load_feature_training_config(yaml_path)
    lookups = build_feature_lookups(config, feature_lookup_cls=feature_lookup_cls)
    client = (
        feature_engineering_client
        or importlib.import_module(
            "databricks.feature_engineering.client"
        ).FeatureEngineeringClient()
    )
    training_set = client.create_training_set(
        df=label_df,
        label=config.label_column,
        feature_lookups=lookups,
        exclude_columns=config.exclude_columns,
    )
    return training_set.load_df()
