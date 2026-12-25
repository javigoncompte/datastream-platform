"""Engine-agnostic data quality rule contracts and valid/quarantine split protocol."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import Generic, Protocol, TypeVar, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field

FrameT = TypeVar("FrameT")


class CheckSeverity(StrEnum):
    """Criticality level for a declarative data quality check."""

    WARN = "warn"
    ERROR = "error"


class QualityRule(BaseModel):
    """Engine-agnostic representation of a single YAML data quality check."""

    model_config = ConfigDict(extra="forbid")

    name: str
    function: str
    arguments: dict[str, object] = Field(default_factory=dict)
    severity: CheckSeverity = CheckSeverity.ERROR


@dataclass(frozen=True)
class QualitySplitResult(Generic[FrameT]):
    """Outcome of applying quality rules and splitting valid vs quarantined rows."""

    valid_df: FrameT
    quarantine_df: FrameT
    total_rows: int
    valid_rows: int
    quarantine_rows: int

    @property
    def has_quarantined_rows(self) -> bool:
        """Return True when at least one row failed a blocking quality rule."""
        return self.quarantine_rows > 0


@runtime_checkable
class QualityEngine(Protocol):
    """Protocol for data quality engines such as Narwhals/Pandera or Databricks DQX."""

    def apply_quality_rules(
        self,
        source_df: FrameT,
        rules: Sequence[QualityRule],
    ) -> QualitySplitResult[FrameT]:
        """Evaluate rules and split source_df into valid and quarantined DataFrames."""
        ...
