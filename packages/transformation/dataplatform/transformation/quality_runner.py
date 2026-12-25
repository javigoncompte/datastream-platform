"""Portable Narwhals QualityEngine supporting DQX-compatible YAML rules."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import Any, TypeVar

import narwhals as nw

from dataplatform.core.logger import get_logger
from dataplatform.core.quality_engine import (
    CheckSeverity,
    QualityRule,
    QualitySplitResult,
)
from dataplatform.transformation.exceptions import UnknownQualityRuleError
from dataplatform.transformation.frame_bridge import (
    NarwhalsFrame,
    from_narwhals_frame,
    to_narwhals_frame,
)

logger = get_logger(__name__)

FrameT = TypeVar("FrameT")
RuleFailureBuilder = Callable[[QualityRule, Mapping[str, Any]], nw.Expr]

DEFAULT_QUARANTINE_ERROR_COLUMN = "_qa_errors"
HAS_ERROR_TEMP_COLUMN = "__dp_qa_has_error"


def require_column_argument(
    rule: QualityRule,
    schema: Mapping[str, Any],
    key: str = "column",
) -> str:
    """Validate that a required column argument exists in both rule and schema."""
    column_name = rule.arguments.get(key)
    if not isinstance(column_name, str) or not column_name.strip():
        raise UnknownQualityRuleError(
            f"Quality rule '{rule.name}' ({rule.function}) requires string "
            f"argument '{key}'."
        )
    if column_name not in schema:
        raise UnknownQualityRuleError(
            f"Quality rule '{rule.name}' references missing column '{column_name}'."
        )
    return column_name


def require_columns_argument(
    rule: QualityRule,
    schema: Mapping[str, Any],
) -> list[str]:
    """Extract and validate one or more target columns from rule arguments."""
    raw_columns = rule.arguments.get("columns")
    if raw_columns is None and "column" in rule.arguments:
        raw_columns = [rule.arguments["column"]]

    if isinstance(raw_columns, str):
        columns = [raw_columns]
    elif isinstance(raw_columns, Sequence) and not isinstance(
        raw_columns, (str, bytes)
    ):
        columns = [str(item) for item in raw_columns]
    else:
        raise UnknownQualityRuleError(
            f"Quality rule '{rule.name}' ({rule.function}) requires 'column' or "
            "'columns' argument."
        )

    if not columns:
        raise UnknownQualityRuleError(
            f"Quality rule '{rule.name}' ({rule.function}) received empty columns."
        )
    missing = [col for col in columns if col not in schema]
    if missing:
        raise UnknownQualityRuleError(
            f"Quality rule '{rule.name}' references missing columns: {missing}."
        )
    return columns


def build_is_not_null_failure(
    rule: QualityRule,
    schema: Mapping[str, Any],
) -> nw.Expr:
    """Return True when any target column is null."""
    columns = require_columns_argument(rule, schema)
    if len(columns) == 1:
        return nw.col(columns[0]).is_null()
    return nw.any_horizontal(
        [nw.col(col).is_null() for col in columns], ignore_nulls=False
    )


def build_is_not_null_and_not_empty_failure(
    rule: QualityRule,
    schema: Mapping[str, Any],
) -> nw.Expr:
    """Return True when a column is null or an empty (optionally trimmed) string."""
    column_name = require_column_argument(rule, schema)
    trim_strings = bool(rule.arguments.get("trim_strings", True))
    col_expr = nw.col(column_name)

    if schema[column_name] != nw.String:
        return col_expr.is_null()

    value_expr = col_expr.str.strip_chars() if trim_strings else col_expr
    return col_expr.is_null() | (value_expr == "").fill_null(True)


def build_is_in_list_failure(
    rule: QualityRule,
    schema: Mapping[str, Any],
) -> nw.Expr:
    """Return True when a value falls outside the allowed set."""
    column_name = require_column_argument(rule, schema)
    allowed = rule.arguments.get("allowed")
    if not isinstance(allowed, Sequence) or isinstance(allowed, (str, bytes)):
        raise UnknownQualityRuleError(
            f"Quality rule '{rule.name}' (is_in_list) requires a sequence 'allowed'."
        )
    allow_null = bool(rule.arguments.get("allow_null", False))
    col_expr = nw.col(column_name)
    not_in_allowed = ~col_expr.is_in(list(allowed))

    if allow_null:
        return (~col_expr.is_null()) & not_in_allowed.fill_null(False)
    return col_expr.is_null() | not_in_allowed.fill_null(True)


def build_is_in_range_failure(
    rule: QualityRule,
    schema: Mapping[str, Any],
) -> nw.Expr:
    """Return True when a value falls outside [min_limit, max_limit]."""
    column_name = require_column_argument(rule, schema)
    min_limit = rule.arguments.get("min_limit")
    max_limit = rule.arguments.get("max_limit")
    if min_limit is None and max_limit is None:
        raise UnknownQualityRuleError(
            f"Quality rule '{rule.name}' (is_in_range) requires 'min_limit' "
            "and/or 'max_limit'."
        )

    inclusive_min = bool(rule.arguments.get("inclusive_min", True))
    inclusive_max = bool(rule.arguments.get("inclusive_max", True))
    allow_null = bool(rule.arguments.get("allow_null", False))
    col_expr = nw.col(column_name)

    checks: list[nw.Expr] = []
    if min_limit is not None:
        checks.append(col_expr >= min_limit if inclusive_min else col_expr > min_limit)
    if max_limit is not None:
        checks.append(col_expr <= max_limit if inclusive_max else col_expr < max_limit)

    within_bounds = checks[0] if len(checks) == 1 else (checks[0] & checks[1])
    out_of_bounds = ~within_bounds
    if allow_null:
        return (~col_expr.is_null()) & out_of_bounds.fill_null(False)
    return col_expr.is_null() | out_of_bounds.fill_null(True)


def build_is_not_less_than_failure(
    rule: QualityRule,
    schema: Mapping[str, Any],
) -> nw.Expr:
    """Return True when a column value is strictly less than limit."""
    column_name = require_column_argument(rule, schema)
    limit = rule.arguments.get("limit")
    if limit is None:
        raise UnknownQualityRuleError(
            f"Quality rule '{rule.name}' (is_not_less_than) requires 'limit'."
        )
    allow_null = bool(rule.arguments.get("allow_null", False))
    col_expr = nw.col(column_name)
    is_below = col_expr < limit

    if allow_null:
        return (~col_expr.is_null()) & is_below.fill_null(False)
    return col_expr.is_null() | is_below.fill_null(True)


def build_is_not_greater_than_failure(
    rule: QualityRule,
    schema: Mapping[str, Any],
) -> nw.Expr:
    """Return True when a column value is strictly greater than limit."""
    column_name = require_column_argument(rule, schema)
    limit = rule.arguments.get("limit")
    if limit is None:
        raise UnknownQualityRuleError(
            f"Quality rule '{rule.name}' (is_not_greater_than) requires 'limit'."
        )
    allow_null = bool(rule.arguments.get("allow_null", False))
    col_expr = nw.col(column_name)
    is_above = col_expr > limit

    if allow_null:
        return (~col_expr.is_null()) & is_above.fill_null(False)
    return col_expr.is_null() | is_above.fill_null(True)


def build_regex_match_failure(
    rule: QualityRule,
    schema: Mapping[str, Any],
) -> nw.Expr:
    """Return True when a string column fails to match (or matches if negated) regex."""
    column_name = require_column_argument(rule, schema)
    pattern = rule.arguments.get("regex")
    if not isinstance(pattern, str) or not pattern:
        raise UnknownQualityRuleError(
            f"Quality rule '{rule.name}' (regex_match) requires non-empty 'regex'."
        )
    negate = bool(rule.arguments.get("negate", False))
    allow_null = bool(rule.arguments.get("allow_null", False))
    col_expr = nw.col(column_name)
    matches = col_expr.str.contains(pattern, literal=False)
    failed = matches if negate else (~matches)

    if allow_null:
        return (~col_expr.is_null()) & failed.fill_null(False)
    return col_expr.is_null() | failed.fill_null(True)


def build_is_unique_failure(
    rule: QualityRule,
    schema: Mapping[str, Any],
) -> nw.Expr:
    """Return True for rows sharing a duplicate key tuple (lazy SQL-safe window)."""
    columns = require_columns_argument(rule, schema)
    allow_null = bool(rule.arguments.get("allow_null", False))
    any_null = (
        nw.col(columns[0]).is_null()
        if len(columns) == 1
        else nw.any_horizontal(
            [nw.col(col).is_null() for col in columns], ignore_nulls=False
        )
    )
    has_duplicate = nw.len().over(columns) > 1

    if allow_null:
        return (~any_null) & has_duplicate
    return any_null | has_duplicate


def build_is_equal_to_failure(
    rule: QualityRule,
    schema: Mapping[str, Any],
) -> nw.Expr:
    """Return True when column does not equal the expected constant value."""
    column_name = require_column_argument(rule, schema)
    if "value" not in rule.arguments:
        raise UnknownQualityRuleError(
            f"Quality rule '{rule.name}' (is_equal_to) requires 'value'."
        )
    expected_value = rule.arguments["value"]
    allow_null = bool(rule.arguments.get("allow_null", False))
    col_expr = nw.col(column_name)
    not_equal = col_expr != expected_value

    if allow_null:
        return (~col_expr.is_null()) & not_equal.fill_null(False)
    return col_expr.is_null() | not_equal.fill_null(True)


def build_column_comparison_failure(
    rule: QualityRule,
    schema: Mapping[str, Any],
) -> nw.Expr:
    """Return True when left_column <operator> right_column evaluates to False."""
    left_col = require_column_argument(rule, schema, key="left_column")
    right_col = require_column_argument(rule, schema, key="right_column")
    operator = str(rule.arguments.get("operator", "")).strip()
    allow_null = bool(rule.arguments.get("allow_null", False))

    left_expr = nw.col(left_col)
    right_expr = nw.col(right_col)

    if operator == "==":
        passed = left_expr == right_expr
    elif operator == "!=":
        passed = left_expr != right_expr
    elif operator == "<":
        passed = left_expr < right_expr
    elif operator == "<=":
        passed = left_expr <= right_expr
    elif operator == ">":
        passed = left_expr > right_expr
    elif operator == ">=":
        passed = left_expr >= right_expr
    else:
        raise UnknownQualityRuleError(
            f"Quality rule '{rule.name}' has unsupported operator '{operator}'. "
            "Expected one of: ==, !=, <, <=, >, >=."
        )

    either_null = left_expr.is_null() | right_expr.is_null()
    failed = ~passed
    if allow_null:
        return (~either_null) & failed.fill_null(False)
    return either_null | failed.fill_null(True)


BUILTIN_QUALITY_RULE_BUILDERS: dict[str, RuleFailureBuilder] = {
    "is_not_null": build_is_not_null_failure,
    "is_not_null_and_not_empty": build_is_not_null_and_not_empty_failure,
    "is_in_list": build_is_in_list_failure,
    "is_in_range": build_is_in_range_failure,
    "is_not_less_than": build_is_not_less_than_failure,
    "is_not_greater_than": build_is_not_greater_than_failure,
    "regex_match": build_regex_match_failure,
    "is_unique": build_is_unique_failure,
    "is_equal_to": build_is_equal_to_failure,
    "col_comparison": build_column_comparison_failure,
}


def extract_scalar_int(counts_df: nw.DataFrame[Any], column_name: str) -> int:
    """Read a non-null integer scalar from row 0 of an aggregate Narwhals frame."""
    value = counts_df[column_name][0]
    if value is None:
        return 0
    if isinstance(value, (int, float)):
        return int(value)
    return int(str(value))


class NarwhalsQualityEngine:
    """Portable QualityEngine splitting valid and quarantined rows via Narwhals."""

    def __init__(
        self,
        *,
        error_column: str = DEFAULT_QUARANTINE_ERROR_COLUMN,
        error_separator: str = "; ",
        custom_rule_builders: Mapping[str, RuleFailureBuilder] | None = None,
    ) -> None:
        self._error_column = error_column
        self._error_separator = error_separator
        self._rule_builders: dict[str, RuleFailureBuilder] = {
            **BUILTIN_QUALITY_RULE_BUILDERS,
            **(dict(custom_rule_builders) if custom_rule_builders else {}),
        }

    def _build_failure_expression(
        self,
        rule: QualityRule,
        schema: Mapping[str, Any],
    ) -> nw.Expr:
        builder = self._rule_builders.get(rule.function)
        if builder is None:
            supported = ", ".join(sorted(self._rule_builders))
            raise UnknownQualityRuleError(
                f"Unsupported quality check function '{rule.function}' in rule "
                f"'{rule.name}'. Supported functions: {supported}"
            )
        return builder(rule, schema)

    def _count_rows(
        self, annotated_frame: NarwhalsFrame, has_error_col: str
    ) -> tuple[int, int]:
        agg = annotated_frame.select(
            nw.len().alias("total_rows"),
            nw.col(has_error_col).cast(nw.Int64).sum().alias("quarantine_rows"),
        )
        counts_df = agg.collect() if isinstance(agg, nw.LazyFrame) else agg
        total_rows = extract_scalar_int(counts_df, "total_rows")
        quarantine_rows = extract_scalar_int(counts_df, "quarantine_rows")
        return total_rows, quarantine_rows

    def _log_warning_counts(
        self,
        frame: NarwhalsFrame,
        warn_rules: Sequence[QualityRule],
        schema: Mapping[str, Any],
    ) -> None:
        if not warn_rules:
            return
        warn_exprs = [
            self
            ._build_failure_expression(rule, schema)
            .cast(nw.Int64)
            .sum()
            .alias(f"__dp_warn_{index}")
            for index, rule in enumerate(warn_rules)
        ]
        warn_agg = frame.select(warn_exprs)
        warn_df = warn_agg.collect() if isinstance(warn_agg, nw.LazyFrame) else warn_agg
        for index, rule in enumerate(warn_rules):
            failed_count = extract_scalar_int(warn_df, f"__dp_warn_{index}")
            if failed_count > 0:
                logger.warning(
                    "Quality warning '%s' (%s) flagged %d row(s).",
                    rule.name,
                    rule.function,
                    failed_count,
                )

    def apply_quality_rules(
        self,
        source_df: FrameT,
        rules: Sequence[QualityRule],
    ) -> QualitySplitResult[FrameT]:
        """Evaluate rules and return valid and quarantined frames with row counts."""
        frame, keep_narwhals = to_narwhals_frame(source_df)
        schema = frame.collect_schema()
        original_columns = list(schema.names())

        error_rules = [rule for rule in rules if rule.severity == CheckSeverity.ERROR]
        warn_rules = [rule for rule in rules if rule.severity == CheckSeverity.WARN]

        # Validate warning rule definitions and log warning counts without quarantining.
        self._log_warning_counts(frame, warn_rules, schema)

        if not error_rules:
            count_agg = frame.select(nw.len().alias("total_rows"))
            count_df = (
                count_agg.collect()
                if isinstance(count_agg, nw.LazyFrame)
                else count_agg
            )
            total_rows = extract_scalar_int(count_df, "total_rows")
            empty_quarantine_frame = frame.head(0).with_columns(
                nw.lit("", dtype=nw.String).alias(self._error_column)
            )
            return QualitySplitResult(
                valid_df=from_narwhals_frame(
                    frame, source_df, keep_narwhals=keep_narwhals
                ),
                quarantine_df=from_narwhals_frame(
                    empty_quarantine_frame, source_df, keep_narwhals=keep_narwhals
                ),
                total_rows=total_rows,
                valid_rows=total_rows,
                quarantine_rows=0,
            )

        failure_exprs = [
            self._build_failure_expression(rule, schema) for rule in error_rules
        ]
        has_error_expr = (
            failure_exprs[0]
            if len(failure_exprs) == 1
            else nw.any_horizontal(failure_exprs, ignore_nulls=False)
        )
        error_label_exprs = [
            nw
            .when(failure_expr)
            .then(nw.lit(rule.name, dtype=nw.String))
            .otherwise(nw.lit(None, dtype=nw.String))
            for rule, failure_expr in zip(error_rules, failure_exprs, strict=True)
        ]
        joined_errors_expr = nw.concat_str(
            error_label_exprs,
            separator=self._error_separator,
            ignore_nulls=True,
        )

        annotated_frame = frame.with_columns(
            has_error_expr.alias(HAS_ERROR_TEMP_COLUMN),
            joined_errors_expr.alias(self._error_column),
        )
        total_rows, quarantine_rows = self._count_rows(
            annotated_frame, HAS_ERROR_TEMP_COLUMN
        )

        valid_frame = annotated_frame.filter(~nw.col(HAS_ERROR_TEMP_COLUMN)).select(
            original_columns
        )
        quarantine_columns = [*original_columns, self._error_column]
        quarantine_frame = annotated_frame.filter(nw.col(HAS_ERROR_TEMP_COLUMN)).select(
            quarantine_columns
        )

        return QualitySplitResult(
            valid_df=from_narwhals_frame(
                valid_frame, source_df, keep_narwhals=keep_narwhals
            ),
            quarantine_df=from_narwhals_frame(
                quarantine_frame, source_df, keep_narwhals=keep_narwhals
            ),
            total_rows=total_rows,
            valid_rows=total_rows - quarantine_rows,
            quarantine_rows=quarantine_rows,
        )
