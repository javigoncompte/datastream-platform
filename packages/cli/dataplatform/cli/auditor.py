"""Data platform readiness auditor producing a 0-100 score and remediation report."""

from __future__ import annotations

import json
import tomllib
from dataclasses import dataclass
from pathlib import Path

from dataplatform.cli.validator import validate_platform_repository
from dataplatform.core.exceptions import PlatformConfigError
from dataplatform.core.platform_config import load_platform_config

CLOUD_SDK_TOKENS: tuple[str, ...] = (
    "databricks-connect",
    "databricks-sdk",
    "pyspark",
    "boto3",
    "mlflow",
)


@dataclass(frozen=True)
class AuditCheckResult:
    """Result of one weighted platform readiness check."""

    check_id: str
    title: str
    passed: bool
    weight: int
    detail: str
    remediation: str | None = None

    @property
    def earned_points(self) -> int:
        """Return earned score points for this check."""
        return self.weight if self.passed else 0


@dataclass(frozen=True)
class AuditReport:
    """Aggregated data platform readiness score and per-check breakdown."""

    repo_root: Path
    checks: tuple[AuditCheckResult, ...]

    @property
    def score(self) -> int:
        """Total earned points out of max_score."""
        return sum(check.earned_points for check in self.checks)

    @property
    def max_score(self) -> int:
        """Maximum possible score across all checks."""
        return sum(check.weight for check in self.checks)

    @property
    def grade(self) -> str:
        """Letter readiness grade for executive reporting."""
        ratio = (self.score / self.max_score) if self.max_score else 0.0
        if ratio >= 0.9:
            return "A"
        if ratio >= 0.8:
            return "B"
        if ratio >= 0.7:
            return "C"
        if ratio >= 0.6:
            return "D"
        return "F"

    def to_json(self) -> str:
        """Serialize the audit report as pretty-printed JSON."""
        payload = {
            "repo_root": str(self.repo_root),
            "score": self.score,
            "max_score": self.max_score,
            "grade": self.grade,
            "checks": [
                {
                    "id": check.check_id,
                    "title": check.title,
                    "passed": check.passed,
                    "earned_points": check.earned_points,
                    "weight": check.weight,
                    "detail": check.detail,
                    "remediation": check.remediation,
                }
                for check in self.checks
            ],
        }
        return json.dumps(payload, indent=2)

    def to_markdown(self) -> str:
        """Render the audit report as a Markdown scorecard."""
        header = (
            f"# Data Platform Readiness Audit "
            f"({self.score}/{self.max_score} - Grade {self.grade})"
        )
        lines = [
            header,
            "",
            "| Check | Status | Points | Detail |",
            "| --- | --- | --- | --- |",
        ]
        for check in self.checks:
            status = "PASS" if check.passed else "FAIL"
            points = f"{check.earned_points}/{check.weight}"
            lines.append(f"| {check.title} | {status} | {points} | {check.detail} |")
        remediations = [
            check for check in self.checks if not check.passed and check.remediation
        ]
        if remediations:
            lines.extend(["", "## Recommended actions", ""])
            for check in remediations:
                lines.append(f"- **{check.title}**: {check.remediation}")
        return "\n".join(lines)


def check_core_zero_cloud_isolation(repo_root: Path) -> AuditCheckResult:
    """Verify packages/core/pyproject.toml contains no cloud SDK dependencies."""
    core_pyproject = repo_root / "packages" / "core" / "pyproject.toml"
    if not core_pyproject.is_file():
        return AuditCheckResult(
            check_id="zero_cloud_core",
            title="Zero-cloud SDK core isolation",
            passed=False,
            weight=15,
            detail="packages/core/pyproject.toml not found.",
            remediation=(
                "Extract shared TableStore/QualityEngine contracts into packages/core."
            ),
        )

    parsed = tomllib.loads(core_pyproject.read_text(encoding="utf-8"))
    deps = [
        str(dep).lower() for dep in parsed.get("project", {}).get("dependencies", [])
    ]
    leaked = [token for token in CLOUD_SDK_TOKENS if any(token in dep for dep in deps)]
    if leaked:
        return AuditCheckResult(
            check_id="zero_cloud_core",
            title="Zero-cloud SDK core isolation",
            passed=False,
            weight=15,
            detail=f"Cloud SDKs found in packages/core: {', '.join(leaked)}.",
            remediation="Move cloud SDK dependencies into packages/adapter_* plugins.",
        )
    return AuditCheckResult(
        check_id="zero_cloud_core",
        title="Zero-cloud SDK core isolation",
        passed=True,
        weight=15,
        detail="packages/core declares zero cloud or JVM runtime dependencies.",
    )


def check_platform_toml_environments(repo_root: Path) -> AuditCheckResult:
    """Verify platform.toml exists and defines multi-environment catalog isolation."""
    platform_toml = repo_root / "platform.toml"
    if not platform_toml.is_file():
        return AuditCheckResult(
            check_id="platform_config",
            title="Declarative multi-env platform.toml",
            passed=False,
            weight=15,
            detail="platform.toml missing at repository root.",
            remediation=(
                "Add platform.toml defining local, dev, and prod catalog rules."
            ),
        )
    try:
        config = load_platform_config(platform_toml)
    except PlatformConfigError as exc:
        return AuditCheckResult(
            check_id="platform_config",
            title="Declarative multi-env platform.toml",
            passed=False,
            weight=15,
            detail=f"Invalid platform.toml: {exc}",
            remediation="Fix schema errors reported by `dp validate`.",
        )

    env_count = len(config.environments)
    if env_count < 2:
        return AuditCheckResult(
            check_id="platform_config",
            title="Declarative multi-env platform.toml",
            passed=False,
            weight=15,
            detail=f"Only {env_count} environment configured.",
            remediation=(
                "Define separate local, dev, and prod environments in platform.toml."
            ),
        )
    return AuditCheckResult(
        check_id="platform_config",
        title="Declarative multi-env platform.toml",
        passed=True,
        weight=15,
        detail=(
            f"Configured adapter '{config.adapter}' across {env_count} environments."
        ),
    )


def audit_platform_repository(repo_root: Path | str) -> AuditReport:
    """Evaluate a repository against the 8-part data platform readiness rubric."""
    resolved_root = Path(repo_root).expanduser().resolve()
    validation = validate_platform_repository(resolved_root)

    checks: list[AuditCheckResult] = [
        check_platform_toml_environments(resolved_root),
        check_core_zero_cloud_isolation(resolved_root),
    ]

    # 3. Portable Narwhals transformation & QA package
    transform_pkg = resolved_root / "packages" / "transformation" / "pyproject.toml"
    has_narwhals_transform = (
        transform_pkg.is_file()
        and "narwhals" in transform_pkg.read_text(encoding="utf-8").lower()
    )
    checks.append(
        AuditCheckResult(
            check_id="portable_transforms",
            title="Engine-agnostic Narwhals transforms & QA",
            passed=has_narwhals_transform,
            weight=15,
            detail=(
                "packages/transformation uses Narwhals for portable cleansing and QA."
                if has_narwhals_transform
                else "No Narwhals transformation package detected."
            ),
            remediation=None
            if has_narwhals_transform
            else "Port Silver/Gold cleansing and quarantine QA to Narwhals.",
        )
    )

    # 4. Contract & config validation
    checks.append(
        AuditCheckResult(
            check_id="contract_validation",
            title="Medallion config & QA contract validity",
            passed=validation.is_valid,
            weight=15,
            detail=(
                f"All {validation.checked_files} config file(s) passed validation."
                if validation.is_valid
                else f"{len(validation.errors)} validation error(s) across "
                f"{validation.checked_files} file(s)."
            ),
            remediation=None
            if validation.is_valid
            else "Run `dp validate` and resolve all reported errors.",
        )
    )

    # 5. Offline local adapter + test suite
    has_local_adapter = (resolved_root / "packages" / "adapter_local").is_dir()
    test_files = list(resolved_root.glob("packages/*/tests/test_*.py")) + list(
        resolved_root.glob("projects/*/*/tests/test_*.py")
    )
    offline_ready = has_local_adapter and len(test_files) > 0
    checks.append(
        AuditCheckResult(
            check_id="offline_testing",
            title="Offline LocalTableStore & pytest coverage",
            passed=offline_ready,
            weight=10,
            detail=(
                f"adapter_local={'yes' if has_local_adapter else 'no'}, "
                f"{len(test_files)} test module(s) found."
            ),
            remediation=None
            if offline_ready
            else "Keep packages/adapter_local and add offline pytest tests per domain.",
        )
    )

    # 6. Copier lifecycle management
    has_copier = (resolved_root / "copier.yml").is_file() or (
        resolved_root / ".copier-answers.yml"
    ).is_file()
    checks.append(
        AuditCheckResult(
            check_id="copier_lifecycle",
            title="Copier blueprint lifecycle management",
            passed=has_copier,
            weight=10,
            detail=(
                "Copier configuration/answers file present for repeatable upgrades."
                if has_copier
                else "Neither copier.yml nor .copier-answers.yml found."
            ),
            remediation=(
                None
                if has_copier
                else "Initialize the workspace with `dp init` so `dp update` "
                "tracks upgrades."
            ),
        )
    )

    # 7. AI coding-agent governance rules
    has_agent_rules = (
        (resolved_root / "AGENTS.md").is_file()
        or (resolved_root / ".ruler").is_dir()
        or (resolved_root / ".cursor" / "rules").is_dir()
    )
    checks.append(
        AuditCheckResult(
            check_id="ai_agent_rules",
            title="AI coding-agent engineering guardrails",
            passed=has_agent_rules,
            weight=10,
            detail=(
                "Repository includes agent rule definitions "
                "(AGENTS.md / .ruler / .cursor)."
                if has_agent_rules
                else "No AI coding-agent rules found."
            ),
            remediation=(
                None
                if has_agent_rules
                else "Add AGENTS.md or .ruler/ rules enforcing Narwhals, "
                "idempotency, and QA contracts."
            ),
        )
    )

    # 8. Format & catalog write guardrails clean
    guardrail_errors = [
        issue
        for issue in validation.errors
        if issue.code
        in {
            "MOTHERDUCK_REMOTE_SIGNING_UNSUPPORTED",
            "ICEBERG_V3_WRITE_UNSUPPORTED",
            "ICEBERG_ENDPOINT_MISSING",
            "S3_TABLES_ARN_MISSING",
            "DAFT_CATALOG_URI_MISSING",
        }
    ]
    checks.append(
        AuditCheckResult(
            check_id="format_guardrails",
            title="Open table format & catalog write guardrails",
            passed=len(guardrail_errors) == 0,
            weight=10,
            detail=(
                "No unsafe Iceberg v3 or remote-signing configurations detected."
                if not guardrail_errors
                else f"{len(guardrail_errors)} format/catalog guardrail violation(s)."
            ),
            remediation=(
                None
                if not guardrail_errors
                else "Pin Iceberg writers to v2 and use vended credentials "
                "for DuckDB/MotherDuck."
            ),
        )
    )

    return AuditReport(repo_root=resolved_root, checks=tuple(checks))
