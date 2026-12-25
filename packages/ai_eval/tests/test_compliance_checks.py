"""Unit tests for deterministic coding-agent compliance gate checks."""

from __future__ import annotations

from pathlib import Path

from typer.testing import CliRunner

from dataplatform.ai_eval.cli import app
from dataplatform.ai_eval.compliance_checks import (
    check_function_type_annotations,
    check_narwhals_portability,
    check_no_bare_except_or_secrets,
    check_no_emojis,
    check_zero_cloud_imports,
    evaluate_agent_response,
    evaluate_repository_compliance,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
runner = CliRunner()


def test_compliance_checks_catch_emojis_cloud_imports_untyped_and_bare_except() -> None:
    emoji_hits = check_no_emojis("status = 'done \U0001f680'", path="sample.py")
    assert len(emoji_hits) == 1
    assert emoji_hits[0].rule == "no_emojis"

    cloud_hits = check_zero_cloud_imports(
        "import pyspark.sql\nfrom databricks.sdk import WorkspaceClient\n",
        path="packages/core/dataplatform/core/bad.py",
    )
    assert len(cloud_hits) == 2

    port_hits = check_narwhals_portability(
        "def f(df):\n    return df.pandas_api()\n",
        path="packages/transformation/dataplatform/transformation/bad.py",
    )
    assert any(hit.rule == "narwhals_portability" for hit in port_hits)

    type_hits = check_function_type_annotations(
        "def untyped(x, y: int):\n    return x + y\n",
        path="sample.py",
    )
    assert len(type_hits) == 2

    sec_hits = check_no_bare_except_or_secrets(
        "try:\n    token = 'AKIA1234567890ABCDEF'\nexcept:\n    pass\n",
        path="sample.py",
    )
    rules = {hit.rule for hit in sec_hits}
    assert rules == {"no_bare_except", "no_hardcoded_secrets"}


def test_evaluate_agent_response_returns_binary_verdicts() -> None:
    good = evaluate_agent_response(
        "According to https://docs.databricks.com/aws/en/release-notes/runtime/19, "
        "Auto CDF uses row tracking."
    )
    assert {r.rule: r.verdict for r in good} == {
        "no_emojis": "yes",
        "provided_references": "yes",
    }

    bad = evaluate_agent_response("Done! \u2705")
    assert {r.rule: r.verdict for r in bad} == {
        "no_emojis": "no",
        "provided_references": "no",
    }


def test_repository_compliance_gate_passes_on_active_sdk() -> None:
    report = evaluate_repository_compliance(REPO_ROOT)
    assert report.passed, report.findings
    assert report.checked_files >= 30

    cli_res = runner.invoke(app, ["check", str(REPO_ROOT)])
    assert cli_res.exit_code == 0, cli_res.output
