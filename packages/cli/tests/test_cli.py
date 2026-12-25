"""End-to-end Copier rendering, domain scaffolding, validate, and audit CLI tests."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

from typer.testing import CliRunner

from dataplatform.cli.auditor import audit_platform_repository
from dataplatform.cli.main import app
from dataplatform.cli.validator import validate_platform_repository
from dataplatform.core.platform_config import load_platform_config

REPO_ROOT = Path(__file__).resolve().parents[3]
runner = CliRunner()


def test_dp_init_motherduck_prunes_other_adapters_and_runs_new_domain(
    tmp_path: Path,
) -> None:
    target = tmp_path / "acme-motherduck"
    result = runner.invoke(
        app,
        [
            "init",
            str(target),
            "--template",
            str(REPO_ROOT),
            "--name",
            "acme-analytics",
            "--engine",
            "motherduck",
            "--catalog",
            "ducklake",
            "--defaults",
        ],
    )
    assert result.exit_code == 0, result.output

    # Chosen adapter & core packages present; unchosen cloud packages pruned.
    assert (target / "packages" / "core").is_dir()
    assert (target / "packages" / "transformation").is_dir()
    assert (target / "packages" / "adapter_local").is_dir()
    assert (target / "packages" / "adapter_motherduck").is_dir()
    assert (target / "packages" / "cli").is_dir()
    assert (target / "templates" / "domain_project" / "copier.yml").is_file()
    assert (target / ".copier-answers.yml").is_file()

    assert not (target / "packages" / "adapter_databricks").exists()
    assert not (target / "packages" / "adapter_daft").exists()
    assert not (target / "databricks.yml").exists()
    assert not (target / "dab_templates").exists()
    assert not (target / "terraform").exists()

    config = load_platform_config(target / "platform.toml")
    assert config.name == "acme_analytics"
    assert config.adapter == "motherduck"

    pyproject_text = (target / "pyproject.toml").read_text(encoding="utf-8")
    assert "adapter-motherduck" in pyproject_text
    assert "adapter-databricks" not in pyproject_text
    assert "adapter-daft" not in pyproject_text

    # Scaffold a brand-new domain inside the rendered customer repo.
    domain_result = runner.invoke(
        app,
        [
            "new-domain",
            "billing",
            "invoices",
            "--source-profile",
            "fivetran",
            "--orchestrator",
            "github_actions",
            "--repo-root",
            str(target),
        ],
    )
    assert domain_result.exit_code == 0, domain_result.output

    domain_dir = target / "projects" / "billing" / "invoices"
    assert (
        domain_dir
        / "dataplatform"
        / "billing_invoices"
        / "config"
        / "silver_invoices.yml"
    ).is_file()
    assert (
        domain_dir
        / "dataplatform"
        / "billing_invoices"
        / "config"
        / "qa"
        / "silver_invoices_qa.yml"
    ).is_file()
    assert (domain_dir / ".github" / "workflows" / "billing_invoices.yml").is_file()
    assert not (domain_dir / "resources").exists()

    # Validate and audit the rendered customer repo including the new domain.
    val_result = runner.invoke(app, ["validate", str(target)])
    assert val_result.exit_code == 0, val_result.output

    audit_report = audit_platform_repository(target)
    assert audit_report.score == 100
    assert audit_report.grade == "A"

    # Execute the scaffolded domain's own offline pytest test!
    test_proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            str(domain_dir / "tests" / "test_silver_invoices.py"),
        ],
        cwd=target,
        env={
            "PYTHONPATH": str(domain_dir),
            "PATH": "",
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert test_proc.returncode == 0, test_proc.stdout + test_proc.stderr


def test_dp_init_daft_and_databricks_pruning_matrix(tmp_path: Path) -> None:
    daft_target = tmp_path / "acme-daft"
    daft_res = runner.invoke(
        app,
        [
            "init",
            str(daft_target),
            "--template",
            str(REPO_ROOT),
            "--name",
            "acme-daft",
            "--engine",
            "daft",
            "--catalog",
            "s3_tables",
            "--defaults",
        ],
    )
    assert daft_res.exit_code == 0, daft_res.output
    assert (daft_target / "packages" / "adapter_daft").is_dir()
    assert not (daft_target / "packages" / "adapter_databricks").exists()
    assert not (daft_target / "packages" / "adapter_motherduck").exists()
    assert not (daft_target / "databricks.yml").exists()
    assert validate_platform_repository(daft_target).is_valid

    dbx_target = tmp_path / "acme-dbx"
    dbx_res = runner.invoke(
        app,
        [
            "init",
            str(dbx_target),
            "--template",
            str(REPO_ROOT),
            "--name",
            "acme-dbx",
            "--engine",
            "databricks",
            "--catalog",
            "unity_catalog",
            "--defaults",
        ],
    )
    assert dbx_res.exit_code == 0, dbx_res.output
    assert (dbx_target / "packages" / "adapter_databricks").is_dir()
    assert (dbx_target / "databricks.yml").is_file()
    assert not (dbx_target / "packages" / "adapter_motherduck").exists()
    assert not (dbx_target / "packages" / "adapter_daft").exists()
    assert validate_platform_repository(dbx_target).is_valid


def test_dp_validate_catches_format_guardrails_and_bad_yamls(tmp_path: Path) -> None:
    # 1. MotherDuck remote_signing violation.
    (tmp_path / "platform.toml").write_text(
        """
[platform]
name = "bad-md"
default_environment = "dev"
adapter = "motherduck"

[environments.dev.adapter_options]
mode = "iceberg_rest"
iceberg_access_delegation_mode = "remote_signing"
""".strip(),
        encoding="utf-8",
    )
    bad_md = validate_platform_repository(tmp_path)
    codes = {issue.code for issue in bad_md.errors}
    assert "MOTHERDUCK_REMOTE_SIGNING_UNSUPPORTED" in codes
    assert "ICEBERG_ENDPOINT_MISSING" in codes

    # 2. Daft Iceberg v3 violation + invalid QA YAML.
    daft_dir = tmp_path / "bad_daft"
    qa_dir = (
        daft_dir
        / "projects"
        / "crm"
        / "users"
        / "dataplatform"
        / "crm_users"
        / "config"
        / "qa"
    )
    qa_dir.mkdir(parents=True)
    (daft_dir / "platform.toml").write_text(
        """
[platform]
name = "bad-daft"
default_environment = "dev"
adapter = "daft"

[environments.dev.adapter_options]
catalog_kind = "iceberg_rest"
format_version = 3
""".strip(),
        encoding="utf-8",
    )
    (qa_dir / "silver_users_qa.yml").write_text(
        """
- name: broken_rule
  criticality: error
  check:
    arguments:
      column: id
""".strip(),
        encoding="utf-8",
    )
    bad_daft = validate_platform_repository(daft_dir)
    daft_codes = {issue.code for issue in bad_daft.errors}
    assert "ICEBERG_V3_WRITE_UNSUPPORTED" in daft_codes
    assert "DAFT_CATALOG_URI_MISSING" in daft_codes
    assert "QA_YAML_INVALID" in daft_codes


def test_dp_audit_outputs_json_markdown_and_enforces_min_score(
    tmp_path: Path,
) -> None:
    json_res = runner.invoke(
        app, ["audit", str(REPO_ROOT), "--format", "json", "--min-score", "90"]
    )
    assert json_res.exit_code == 0, json_res.output
    parsed = json.loads(json_res.output)
    assert parsed["score"] == 100
    assert parsed["grade"] == "A"

    md_res = runner.invoke(app, ["audit", str(REPO_ROOT), "--format", "markdown"])
    assert md_res.exit_code == 0
    assert "# Data Platform Readiness Audit" in md_res.output

    # Empty repo fails audit threshold.
    fail_res = runner.invoke(
        app, ["audit", str(tmp_path), "--format", "json", "--min-score", "80"]
    )
    assert fail_res.exit_code == 1
    empty_parsed = json.loads(fail_res.output)
    assert empty_parsed["score"] < 80
