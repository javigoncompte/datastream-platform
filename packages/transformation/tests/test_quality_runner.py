"""Multi-engine tests for NarwhalsQualityEngine across Polars and DuckDB."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

import narwhals as nw
import polars as pl
import pytest
from conftest import to_polars_dataframe

from dataplatform.core.quality_engine import (
    CheckSeverity,
    QualityEngine,
    QualityRule,
)
from dataplatform.transformation.exceptions import UnknownQualityRuleError
from dataplatform.transformation.quality_runner import (
    DEFAULT_QUARANTINE_ERROR_COLUMN,
    NarwhalsQualityEngine,
)


def test_narwhals_quality_engine_implements_core_protocol() -> None:
    engine = NarwhalsQualityEngine()
    assert isinstance(engine, QualityEngine)


def test_split_valid_and_quarantine_records_with_multi_error_reasons(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({
        "order_id": ["ORD-1", "ORD-2", "  ", "ORD-4", "ORD-5"],
        "status": ["open", "invalid", "closed", "open", None],
        "amount": [100, 50, -10, 5000, 25],
        "discount": [10, 5, 0, 6000, 0],
    })
    rules = [
        QualityRule(
            name="order_id_present",
            function="is_not_null_and_not_empty",
            arguments={"column": "order_id", "trim_strings": True},
            severity=CheckSeverity.ERROR,
        ),
        QualityRule(
            name="order_id_pattern",
            function="regex_match",
            arguments={"column": "order_id", "regex": r"^ORD-\d+$"},
            severity=CheckSeverity.ERROR,
        ),
        QualityRule(
            name="status_allowed",
            function="is_in_list",
            arguments={"column": "status", "allowed": ["open", "closed"]},
            severity=CheckSeverity.ERROR,
        ),
        QualityRule(
            name="amount_range",
            function="is_in_range",
            arguments={"column": "amount", "min_limit": 0, "max_limit": 10000},
            severity=CheckSeverity.ERROR,
        ),
        QualityRule(
            name="discount_le_amount",
            function="col_comparison",
            arguments={
                "left_column": "discount",
                "right_column": "amount",
                "operator": "<=",
            },
            severity=CheckSeverity.ERROR,
        ),
        QualityRule(
            name="high_amount_warn",
            function="is_not_greater_than",
            arguments={"column": "amount", "limit": 50},
            severity=CheckSeverity.WARN,
        ),
    ]

    frame = make_frame(seed_df)
    result = NarwhalsQualityEngine().apply_quality_rules(frame, rules)

    assert type(result.valid_df) is type(frame)
    assert type(result.quarantine_df) is type(frame)
    assert result.total_rows == 5
    assert result.valid_rows == 1
    assert result.quarantine_rows == 4
    assert result.has_quarantined_rows is True

    valid_df = to_polars_dataframe(result.valid_df)
    assert valid_df["order_id"].to_list() == ["ORD-1"]
    assert DEFAULT_QUARANTINE_ERROR_COLUMN not in valid_df.columns

    quarantine_df = to_polars_dataframe(result.quarantine_df).sort("amount")
    reasons_by_amount = dict(
        zip(
            quarantine_df["amount"].to_list(),
            quarantine_df[DEFAULT_QUARANTINE_ERROR_COLUMN].to_list(),
            strict=True,
        )
    )
    assert (
        reasons_by_amount[-10]
        == "order_id_present; order_id_pattern; amount_range; discount_le_amount"
    )
    assert reasons_by_amount[25] == "status_allowed"
    assert reasons_by_amount[50] == "status_allowed"
    assert reasons_by_amount[5000] == "discount_le_amount"


def test_is_unique_rule_handles_composite_keys_and_null_modes(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({
        "tenant_id": [1, 1, 2, None],
        "user_id": [10, 10, 20, 30],
    })
    strict_rule = QualityRule(
        name="unique_tenant_user",
        function="is_unique",
        arguments={"columns": ["tenant_id", "user_id"], "allow_null": False},
    )
    strict_result = NarwhalsQualityEngine().apply_quality_rules(
        make_frame(seed_df), [strict_rule]
    )
    assert strict_result.valid_rows == 1
    assert strict_result.quarantine_rows == 3
    assert to_polars_dataframe(strict_result.valid_df)["tenant_id"].to_list() == [2]

    null_tolerant_rule = QualityRule(
        name="unique_tenant_user_nullable",
        function="is_unique",
        arguments={"columns": ["tenant_id", "user_id"], "allow_null": True},
    )
    tolerant_result = NarwhalsQualityEngine().apply_quality_rules(
        make_frame(seed_df), [null_tolerant_rule]
    )
    assert tolerant_result.valid_rows == 2
    assert tolerant_result.quarantine_rows == 2


def test_warn_only_and_empty_frames_preserve_schema(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    seed_df = pl.DataFrame({"id": [1, 2], "country": ["US", "CA"]})
    warn_rules = [
        QualityRule(
            name="prefer_us",
            function="is_equal_to",
            arguments={"column": "country", "value": "US"},
            severity=CheckSeverity.WARN,
        )
    ]
    result = NarwhalsQualityEngine().apply_quality_rules(
        make_frame(seed_df), warn_rules
    )
    assert result.total_rows == 2
    assert result.valid_rows == 2
    assert result.quarantine_rows == 0
    assert result.has_quarantined_rows is False
    quarantine_df = to_polars_dataframe(result.quarantine_df)
    assert quarantine_df.height == 0
    assert DEFAULT_QUARANTINE_ERROR_COLUMN in quarantine_df.columns

    empty_df = pl.DataFrame({
        "id": pl.Series([], dtype=pl.Int64),
        "country": pl.Series([], dtype=pl.String),
    })
    empty_result = NarwhalsQualityEngine().apply_quality_rules(
        make_frame(empty_df),
        [
            QualityRule(
                name="id_not_null",
                function="is_not_null",
                arguments={"column": "id"},
            )
        ],
    )
    assert empty_result.total_rows == 0
    assert empty_result.valid_rows == 0
    assert empty_result.quarantine_rows == 0


def test_custom_rule_builder_and_unknown_rule_error(
    make_frame: Callable[[pl.DataFrame], Any],
) -> None:
    def build_is_even_failure(rule: QualityRule, schema: Mapping[str, Any]) -> nw.Expr:
        column = str(rule.arguments["column"])
        return (nw.col(column) % 2) != 0

    engine = NarwhalsQualityEngine(
        custom_rule_builders={"is_even": build_is_even_failure}
    )
    seed_df = pl.DataFrame({"num": [2, 3, 4]})
    res = engine.apply_quality_rules(
        make_frame(seed_df),
        [
            QualityRule(
                name="even_only",
                function="is_even",
                arguments={"column": "num"},
            )
        ],
    )
    assert res.valid_rows == 2
    assert res.quarantine_rows == 1

    with pytest.raises(UnknownQualityRuleError, match="Unsupported quality check"):
        engine.apply_quality_rules(
            make_frame(seed_df),
            [QualityRule(name="bad", function="nonexistent_check")],
        )
