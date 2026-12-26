"""End-to-end Copier rendering, domain scaffolding, validate, and audit CLI tests."""

from __future__ import annotations

import json
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest
from ruamel.yaml import YAML
from typer.testing import CliRunner

from dataplatform.cli.auditor import audit_platform_repository
from dataplatform.cli.main import app
from dataplatform.cli.validator import validate_platform_repository
from dataplatform.core.platform_config import load_platform_config

REPO_ROOT = Path(__file__).resolve().parents[3]
runner = CliRunner()
yaml = YAML(typ="safe")
requires_blueprint = pytest.mark.skipif(
    not (REPO_ROOT / "copier.yml").is_file(),
    reason="Rendered customer repositories do not contain the root blueprint.",
)


@requires_blueprint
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
            "--ref",
            "HEAD",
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
    assert not (
        domain_dir
        / "dataplatform"
        / "billing_invoices"
        / "config"
        / "gold_invoices_metrics.yml"
    ).exists()
    assert not (domain_dir / ".github").exists()
    workflow = yaml.load(target / ".github" / "workflows" / "billing_invoices.yml")
    assert workflow["on"]["schedule"][0]["cron"]
    assert "MOTHERDUCK_TOKEN" in workflow["jobs"]["run"]["env"]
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


@requires_blueprint
def test_dp_init_daft_and_databricks_pruning_matrix(tmp_path: Path) -> None:
    daft_target = tmp_path / "acme-daft"
    daft_res = runner.invoke(
        app,
        [
            "init",
            str(daft_target),
            "--template",
            str(REPO_ROOT),
            "--ref",
            "HEAD",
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
            "--ref",
            "HEAD",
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
    dbx_pyproject = (dbx_target / "pyproject.toml").read_text(encoding="utf-8")
    assert 'requires-python = ">=3.12,<3.13"' in dbx_pyproject
    dbx_platform_toml = (dbx_target / "platform.toml").read_text(encoding="utf-8")
    assert 'runtime_version = "19.x"' in dbx_platform_toml
    assert "enable_auto_cdf = true" in dbx_platform_toml
    assert validate_platform_repository(dbx_target).is_valid

    # Scaffold a Databricks domain with Lakeflow triggers, Lakeflow Connect
    # Bronze pipeline, and Unity Catalog Metric View (YAML 1.1).
    dbx_domain = runner.invoke(
        app,
        [
            "new-domain",
            "commerce",
            "orders",
            "--source-profile",
            "lakeflow_connect",
            "--orchestrator",
            "databricks_bundles",
            "--trigger-type",
            "table_update",
            "--bronze-connector",
            "lakeflow_connect",
            "--include-metric-view",
            "--repo-root",
            str(dbx_target),
        ],
    )
    assert dbx_domain.exit_code == 0, dbx_domain.output

    dbx_domain_dir = dbx_target / "projects" / "commerce" / "orders"
    job_yaml = (dbx_domain_dir / "resources" / "commerce_orders_job.yml").read_text(
        encoding="utf-8"
    )
    job = yaml.load(job_yaml)["resources"]["jobs"]["silver_commerce_orders_job"]
    environment = job["environments"][0]
    task = job["tasks"][0]
    assert task["environment_key"] == environment["environment_key"]
    wheels = [Path(path).name for path in environment["spec"]["dependencies"]]
    assert wheels == [
        "core-*.whl",
        "transformation-*.whl",
        "adapter_databricks-*.whl",
        "commerce_orders-*.whl",
    ]
    scripts = tomllib.loads((dbx_domain_dir / "pyproject.toml").read_text())["project"][
        "scripts"
    ]
    module, function = scripts[task["python_wheel_task"]["entry_point"]].split(":")
    entry_file = dbx_domain_dir / Path(*module.split(".")).with_suffix(".py")
    assert f"def {function}(" in entry_file.read_text(encoding="utf-8")

    bundle = yaml.load(dbx_target / "databricks.yml")
    included = {path for glob in bundle["include"] for path in dbx_target.glob(glob)}
    assert dbx_domain_dir / "resources" / "commerce_orders_job.yml" in included
    assert set(bundle["targets"]) <= set(
        load_platform_config(dbx_target / "platform.toml").environments
    )
    assert not (dbx_target / "resources").exists()

    assert "max_concurrent_runs: 1" in job_yaml
    assert "table_update:" in job_yaml
    assert "condition: ALL_UPDATED" in job_yaml

    connector_yaml = (
        dbx_domain_dir / "resources" / "commerce_orders_bronze_connector.yml"
    ).read_text(encoding="utf-8")
    assert "ingestion_definition:" in connector_yaml
    assert 'scd_type: "SCD_TYPE_1"' in connector_yaml

    metric_view_path = (
        dbx_domain_dir
        / "dataplatform"
        / "commerce_orders"
        / "config"
        / "gold_orders_metrics.yml"
    )
    assert metric_view_path.is_file()
    assert 'version: "1.1"' in metric_view_path.read_text(encoding="utf-8")

    # Validate the entire Databricks repo including the new UC Metric View.
    dbx_val = validate_platform_repository(dbx_target)
    assert dbx_val.is_valid, dbx_val.errors
    assert dbx_val.checked_files >= 4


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

    # 3. Databricks legacy runtime warning + invalid Metric View YAML errors.
    dbx_dir = tmp_path / "bad_dbx"
    cfg_dir = (
        dbx_dir
        / "projects"
        / "commerce"
        / "orders"
        / "dataplatform"
        / "commerce_orders"
        / "config"
    )
    cfg_dir.mkdir(parents=True)
    (dbx_dir / "platform.toml").write_text(
        """
[platform]
name = "bad-dbx"
default_environment = "dev"
adapter = "databricks"

[environments.dev.adapter_options]
serverless = true
runtime_version = "16.4"
enable_auto_cdf = false
""".strip(),
        encoding="utf-8",
    )
    (cfg_dir / "gold_orders_metrics.yml").write_text(
        """
version: "0.1"
source: ""
joins:
  - name: bad_join
    source: silver.crm.customers
    cardinality: many_to_many
measures: []
""".strip(),
        encoding="utf-8",
    )
    bad_dbx = validate_platform_repository(dbx_dir)
    dbx_error_codes = {issue.code for issue in bad_dbx.errors}
    dbx_warn_codes = {issue.code for issue in bad_dbx.warnings}
    assert "METRIC_VIEW_VERSION_UNSUPPORTED" in dbx_error_codes
    assert "METRIC_VIEW_SOURCE_MISSING" in dbx_error_codes
    assert "METRIC_VIEW_MEASURES_MISSING" in dbx_error_codes
    assert "METRIC_VIEW_JOIN_INVALID" in dbx_error_codes
    assert "DATABRICKS_RUNTIME_LEGACY" in dbx_warn_codes
    assert "DATABRICKS_AUTO_CDF_DISABLED" in dbx_warn_codes


@pytest.mark.parametrize(
    ("qa_yaml", "uncovered"),
    [
        (None, ["order_id", "line"]),
        ("[]", ["order_id", "line"]),
        (
            "- {function: is_not_null, criticality: warn, "
            "arguments: {column: order_id}}\n"
            "- {function: is_not_null, arguments: {column: line}}",
            ["order_id"],
        ),
        (
            "- {function: is_unique, "
            "arguments: {columns: [order_id, line], allow_null: true}}",
            ["order_id", "line"],
        ),
        ("- {function: is_unique, arguments: {columns: [order_id, line]}}", []),
    ],
)
def test_dp_validate_requires_blocking_rule_for_each_deduplicate_key(
    tmp_path: Path, qa_yaml: str | None, uncovered: list[str]
) -> None:
    (tmp_path / "platform.toml").write_text(
        '[platform]\nname = "acme"\ndefault_environment = "local"\n'
        'adapter = "local"\n[environments.local]\n',
        encoding="utf-8",
    )
    config_dir = tmp_path / "projects" / "sales" / "order" / "config"
    (config_dir / "qa").mkdir(parents=True)
    (config_dir / "silver_order.yml").write_text(
        "order: {table_name: bronze.sales.order, deduplicate_keys: [order_id, line]}",
        encoding="utf-8",
    )
    if qa_yaml is not None:
        (config_dir / "qa" / "silver_order_qa.yml").write_text(
            qa_yaml, encoding="utf-8"
        )

    errors = validate_platform_repository(tmp_path).errors
    assert {error.code for error in errors} <= {"DEDUPLICATE_KEY_NOT_REQUIRED"}
    assert [
        key
        for key in ("order_id", "line")
        if any(f"'{key}'" in e.message for e in errors)
    ] == uncovered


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
