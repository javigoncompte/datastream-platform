"""Deterministic coding-agent compliance gate and rule evaluation harness."""

from dataplatform.ai_eval.compliance_checks import (
    ComplianceFinding,
    ComplianceReport,
    RuleEvalResult,
    check_function_type_annotations,
    check_narwhals_portability,
    check_no_bare_except_or_secrets,
    check_no_emojis,
    check_zero_cloud_imports,
    evaluate_agent_response,
    evaluate_repository_compliance,
)

__version__ = "0.1.0"

__all__ = [
    "ComplianceFinding",
    "ComplianceReport",
    "RuleEvalResult",
    "check_function_type_annotations",
    "check_narwhals_portability",
    "check_no_bare_except_or_secrets",
    "check_no_emojis",
    "check_zero_cloud_imports",
    "evaluate_agent_response",
    "evaluate_repository_compliance",
]
