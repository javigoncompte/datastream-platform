"""Databricks Labs DQX QualityEngine adapter implementing core.QualityEngine."""

from __future__ import annotations

import importlib
from collections.abc import Sequence
from typing import Any, TypeVar

from dataplatform.adapter_databricks.workspace import create_workspace_client
from dataplatform.core.quality_engine import (
    QualityRule,
    QualitySplitResult,
)

FrameT = TypeVar("FrameT")


def serialize_rules_for_dqx(rules: Sequence[QualityRule]) -> list[dict[str, Any]]:
    """Convert core QualityRule models into Databricks Labs DQX metadata dicts."""
    return [
        {
            "name": rule.name,
            "criticality": rule.severity.value,
            "check": {
                "function": rule.function,
                "arguments": dict(rule.arguments),
            },
        }
        for rule in rules
    ]


class DatabricksQualityEngine:
    """QualityEngine delegating rule execution to Databricks Labs DQEngine."""

    def __init__(
        self,
        *,
        dq_engine: Any | None = None,
        workspace_client: Any | None = None,
    ) -> None:
        self._dq_engine = dq_engine
        self._workspace_client = workspace_client

    def _get_dq_engine(self) -> Any:
        if self._dq_engine is None:
            dqx_module = importlib.import_module("databricks.labs.dqx.engine")
            client = self._workspace_client or create_workspace_client()
            self._dq_engine = dqx_module.DQEngine(client)
        return self._dq_engine

    def apply_quality_rules(
        self,
        source_df: FrameT,
        rules: Sequence[QualityRule],
    ) -> QualitySplitResult[FrameT]:
        """Apply rules via DQEngine.apply_checks_by_metadata_and_split."""
        dq_engine = self._get_dq_engine()
        checks = serialize_rules_for_dqx(rules)
        valid_df, quarantine_df = dq_engine.apply_checks_by_metadata_and_split(
            source_df, checks
        )
        valid_rows = int(valid_df.count())
        quarantine_rows = int(quarantine_df.count())
        return QualitySplitResult(
            valid_df=valid_df,
            quarantine_df=quarantine_df,
            total_rows=valid_rows + quarantine_rows,
            valid_rows=valid_rows,
            quarantine_rows=quarantine_rows,
        )
