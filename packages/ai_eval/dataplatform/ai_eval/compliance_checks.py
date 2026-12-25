"""Deterministic AST and text compliance checks for coding-agent guardrails."""

from __future__ import annotations

import ast
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

EMOJI_PATTERN = re.compile(
    "[\U0001f300-\U0001faff\U00002600-\U000027bf\U0001f1e6-\U0001f1ff]+",
    flags=re.UNICODE,
)

SECRET_TOKEN_PATTERN = re.compile(
    r"(dapi[0-9a-f]{32}|AKIA[0-9A-Z]{16}|ghp_[A-Za-z0-9]{36})"
)

CLOUD_SDK_MODULES: frozenset[str] = frozenset({
    "boto3",
    "botocore",
    "databricks",
    "dlt",
    "duckdb",
    "mlflow",
    "pyspark",
})

PORTABILITY_FORBIDDEN_MODULES: frozenset[str] = frozenset({
    "pyspark",
    "databricks",
})

ACTIVE_PACKAGE_DIRS: tuple[str, ...] = (
    "packages/core/dataplatform",
    "packages/adapter_local/dataplatform",
    "packages/transformation/dataplatform",
    "packages/adapter_motherduck/dataplatform",
    "packages/adapter_daft/dataplatform",
    "packages/adapter_databricks/dataplatform",
    "packages/cli/dataplatform",
    "packages/mcp_catalog/dataplatform",
    "packages/ai_eval/dataplatform",
)


@dataclass(frozen=True)
class ComplianceFinding:
    """Single compliance check violation on a repository file or agent output."""

    rule: str
    path: str
    line: int
    message: str


@dataclass(frozen=True)
class ComplianceReport:
    """Summary of deterministic compliance checks across a repository."""

    repo_root: Path
    checked_files: int
    findings: tuple[ComplianceFinding, ...] = field(default_factory=tuple)

    @property
    def passed(self) -> bool:
        """Return True when zero compliance findings were detected."""
        return len(self.findings) == 0


@dataclass(frozen=True)
class RuleEvalResult:
    """Binary yes/no result for evaluating an agent response against one rule."""

    rule: str
    verdict: Literal["yes", "no"]
    rationale: str


def check_no_emojis(text: str, *, path: str = "<response>") -> list[ComplianceFinding]:
    """Detect Unicode emoji characters in source code or agent responses."""
    findings: list[ComplianceFinding] = []
    for line_no, line in enumerate(text.splitlines(), start=1):
        match = EMOJI_PATTERN.search(line)
        if match:
            findings.append(
                ComplianceFinding(
                    rule="no_emojis",
                    path=path,
                    line=line_no,
                    message=f"Emoji character detected ({match.group(0)!r}).",
                )
            )
    return findings


def check_zero_cloud_imports(
    source: str,
    *,
    path: str,
    forbidden_modules: frozenset[str] = CLOUD_SDK_MODULES,
) -> list[ComplianceFinding]:
    """Ensure a Python module has no top-level imports from forbidden cloud SDKs."""
    tree = ast.parse(source, filename=path)
    findings: list[ComplianceFinding] = []
    for node in tree.body:
        if isinstance(node, ast.Import):
            for alias in node.names:
                top_pkg = alias.name.split(".", maxsplit=1)[0]
                if top_pkg in forbidden_modules:
                    findings.append(
                        ComplianceFinding(
                            rule="zero_cloud_core",
                            path=path,
                            line=node.lineno,
                            message=(
                                f"Forbidden top-level import '{alias.name}' in "
                                "cloud-agnostic package."
                            ),
                        )
                    )
        elif isinstance(node, ast.ImportFrom) and node.module:
            top_pkg = node.module.split(".", maxsplit=1)[0]
            if top_pkg in forbidden_modules:
                findings.append(
                    ComplianceFinding(
                        rule="zero_cloud_core",
                        path=path,
                        line=node.lineno,
                        message=(
                            f"Forbidden top-level import from '{node.module}' in "
                            "cloud-agnostic package."
                        ),
                    )
                )
    return findings


def check_narwhals_portability(
    source: str,
    *,
    path: str,
) -> list[ComplianceFinding]:
    """Flag direct PySpark or pandas_api calls inside Narwhals transform code."""
    findings = check_zero_cloud_imports(
        source, path=path, forbidden_modules=PORTABILITY_FORBIDDEN_MODULES
    )
    tree = ast.parse(source, filename=path)
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr == "pandas_api":
            findings.append(
                ComplianceFinding(
                    rule="narwhals_portability",
                    path=path,
                    line=node.lineno,
                    message="Use Narwhals lazy expressions instead of .pandas_api().",
                )
            )
    return findings


def check_function_type_annotations(
    source: str,
    *,
    path: str,
) -> list[ComplianceFinding]:
    """Require parameter and return type hints on all top-level public functions."""
    tree = ast.parse(source, filename=path)
    findings: list[ComplianceFinding] = []
    for node in tree.body:
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        if node.name.startswith("_"):
            continue
        if node.returns is None:
            findings.append(
                ComplianceFinding(
                    rule="type_annotations",
                    path=path,
                    line=node.lineno,
                    message=f"Function '{node.name}' is missing a return annotation.",
                )
            )
        all_args = [
            *node.args.posonlyargs,
            *node.args.args,
            *node.args.kwonlyargs,
        ]
        for arg in all_args:
            if arg.annotation is None:
                findings.append(
                    ComplianceFinding(
                        rule="type_annotations",
                        path=path,
                        line=node.lineno,
                        message=(
                            f"Parameter '{arg.arg}' in '{node.name}' is missing a "
                            "type annotation."
                        ),
                    )
                )
    return findings


def check_no_bare_except_or_secrets(
    source: str,
    *,
    path: str,
) -> list[ComplianceFinding]:
    """Flag bare except clauses and common hardcoded credential tokens."""
    findings: list[ComplianceFinding] = []
    tree = ast.parse(source, filename=path)
    for node in ast.walk(tree):
        if isinstance(node, ast.ExceptHandler) and node.type is None:
            findings.append(
                ComplianceFinding(
                    rule="no_bare_except",
                    path=path,
                    line=node.lineno,
                    message="Use explicit exception types instead of bare 'except:'.",
                )
            )
    for line_no, line in enumerate(source.splitlines(), start=1):
        if SECRET_TOKEN_PATTERN.search(line):
            findings.append(
                ComplianceFinding(
                    rule="no_hardcoded_secrets",
                    path=path,
                    line=line_no,
                    message="Potential hardcoded API token or access key detected.",
                )
            )
    return findings


def evaluate_repository_compliance(repo_root: Path | str) -> ComplianceReport:
    """Run all deterministic coding-agent guardrails across active SDK packages."""
    resolved_root = Path(repo_root).expanduser().resolve()
    findings: list[ComplianceFinding] = []
    checked_files = 0

    for rel_dir in ACTIVE_PACKAGE_DIRS:
        pkg_dir = resolved_root / rel_dir
        if not pkg_dir.is_dir():
            continue
        for py_file in sorted(pkg_dir.rglob("*.py")):
            checked_files += 1
            relpath = str(py_file.relative_to(resolved_root))
            source = py_file.read_text(encoding="utf-8")

            findings.extend(check_no_emojis(source, path=relpath))
            findings.extend(check_function_type_annotations(source, path=relpath))
            findings.extend(check_no_bare_except_or_secrets(source, path=relpath))

            if relpath.startswith("packages/core/"):
                findings.extend(check_zero_cloud_imports(source, path=relpath))
            elif relpath.startswith("packages/transformation/"):
                findings.extend(check_narwhals_portability(source, path=relpath))

    return ComplianceReport(
        repo_root=resolved_root,
        checked_files=checked_files,
        findings=tuple(findings),
    )


def evaluate_agent_response(response_text: str) -> list[RuleEvalResult]:
    """Run binary yes/no deterministic compliance checks on an agent response."""
    results: list[RuleEvalResult] = []

    emoji_findings = check_no_emojis(response_text)
    results.append(
        RuleEvalResult(
            rule="no_emojis",
            verdict="yes" if not emoji_findings else "no",
            rationale=(
                "No emojis found."
                if not emoji_findings
                else f"Found {len(emoji_findings)} line(s) containing emojis."
            ),
        )
    )

    has_reference = bool(
        re.search(r"https?://|official docs|documentation", response_text, re.I)
    )
    results.append(
        RuleEvalResult(
            rule="provided_references",
            verdict="yes" if has_reference else "no",
            rationale=(
                "Response cites documentation or URLs."
                if has_reference
                else "No documentation references or URLs detected."
            ),
        )
    )
    return results
