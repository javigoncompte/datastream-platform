"""Typer CLI entry point for `dp` (`init`, `update`, `new-domain`, `validate`)."""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Annotated, Any

import copier
import typer
from rich.console import Console
from rich.table import Table

from dataplatform.cli.auditor import audit_platform_repository
from dataplatform.cli.template_locator import (
    find_repository_root,
    resolve_blueprint_template,
    resolve_domain_template,
)
from dataplatform.cli.validator import validate_platform_repository
from dataplatform.core.exceptions import PlatformConfigError
from dataplatform.core.platform_config import load_platform_config

app = typer.Typer(
    name="dp",
    help=(
        "Data Platform-in-a-Box CLI for scaffolding, validating, "
        "and auditing lakehouse repos."
    ),
    no_args_is_help=True,
)
console = Console()


@app.command("init")
def init_platform(
    destination: Annotated[
        Path,
        typer.Argument(help="Target directory for the new data platform repository."),
    ],
    template: Annotated[
        str | None,
        typer.Option(
            "--template", "-t", help="Local path or Git URL of the blueprint."
        ),
    ] = None,
    ref: Annotated[
        str | None,
        typer.Option("--ref", help="Blueprint tag or branch (default: latest tag)."),
    ] = None,
    project_name: Annotated[
        str | None,
        typer.Option("--name", help="Project name override."),
    ] = None,
    engine: Annotated[
        str | None,
        typer.Option(
            "--engine",
            "-e",
            help="Primary lakehouse engine: motherduck, daft, or databricks.",
        ),
    ] = None,
    catalog_backend: Annotated[
        str | None,
        typer.Option("--catalog", "-c", help="Catalog backend override."),
    ] = None,
    orchestrator: Annotated[
        str | None,
        typer.Option("--orchestrator", help="Default orchestrator override."),
    ] = None,
    defaults: Annotated[
        bool,
        typer.Option("--defaults", help="Accept default answers non-interactively."),
    ] = False,
    overwrite: Annotated[
        bool,
        typer.Option("--overwrite", help="Overwrite existing files in destination."),
    ] = False,
) -> None:
    """Scaffold a new owned-source data platform repository with Copier."""
    template_src = resolve_blueprint_template(template)
    answers: dict[str, Any] = {}
    if project_name is not None:
        answers["project_name"] = project_name
    if engine is not None:
        answers["engine"] = engine
    if catalog_backend is not None:
        answers["catalog_backend"] = catalog_backend
    if orchestrator is not None:
        answers["orchestrator"] = orchestrator

    copier.run_copy(
        src_path=template_src,
        dst_path=destination,
        vcs_ref=ref,
        data=answers,
        defaults=defaults,
        overwrite=overwrite,
    )
    console.print(
        f"[green]Initialized data platform at[/green] {destination.resolve()}"
    )


@app.command("update")
def update_platform(
    project_dir: Annotated[
        Path,
        typer.Argument(help="Existing Copier-managed platform repository directory."),
    ] = Path("."),
    defaults: Annotated[
        bool,
        typer.Option("--defaults", help="Reuse existing answers non-interactively."),
    ] = False,
    overwrite: Annotated[
        bool,
        typer.Option("--overwrite", help="Allow Copier to update tracked files."),
    ] = True,
) -> None:
    """Pull upstream blueprint updates into an existing Copier-managed repository."""
    resolved_dir = project_dir.expanduser().resolve()
    answers_file = resolved_dir / ".copier-answers.yml"
    if not answers_file.is_file():
        console.print(
            f"[red]No .copier-answers.yml found in {resolved_dir}.[/red] "
            "Run `dp init` first."
        )
        raise typer.Exit(code=1)

    copier.run_update(
        dst_path=resolved_dir,
        defaults=defaults,
        overwrite=overwrite,
    )
    console.print(f"[green]Updated platform repository at[/green] {resolved_dir}")


@app.command("new-domain")
def new_domain(
    domain: Annotated[str, typer.Argument(help="Business domain name (e.g. billing).")],
    table_group: Annotated[
        str, typer.Argument(help="Table group / entity name (e.g. invoices).")
    ],
    source_profile: Annotated[
        str,
        typer.Option(
            "--source-profile",
            help=(
                "BYO-Bronze profile: raw, fivetran, airbyte, debezium, "
                "change_feed, lakeflow_connect, or zerobus."
            ),
        ),
    ] = "raw",
    orchestrator: Annotated[
        str | None,
        typer.Option(
            "--orchestrator",
            help="Workflow scaffold: none, github_actions, or databricks_bundles.",
        ),
    ] = None,
    trigger_type: Annotated[
        str | None,
        typer.Option(
            "--trigger-type",
            help=(
                "Lakeflow Jobs trigger for databricks_bundles: table_update, "
                "file_arrival, job_completion, schedule, or none."
            ),
        ),
    ] = None,
    bronze_connector: Annotated[
        str,
        typer.Option(
            "--bronze-connector",
            help=(
                "Optional Databricks Bronze scaffold: none, lakeflow_connect, "
                "or zerobus."
            ),
        ),
    ] = "none",
    include_metric_view: Annotated[
        bool | None,
        typer.Option(
            "--include-metric-view/--no-metric-view",
            help="Scaffold a Unity Catalog Metric View (YAML 1.1) config.",
        ),
    ] = None,
    repo_root: Annotated[
        Path | None,
        typer.Option("--repo-root", help="Target repository root directory."),
    ] = None,
    template: Annotated[
        str | None,
        typer.Option("--template", help="Custom domain_project Copier template path."),
    ] = None,
    overwrite: Annotated[
        bool,
        typer.Option("--overwrite", help="Overwrite an existing domain directory."),
    ] = False,
) -> None:
    """Scaffold an engine-agnostic domain under projects/<domain>/<table_group>."""
    resolved_root = (
        repo_root.expanduser().resolve()
        if repo_root is not None
        else find_repository_root()
    )
    try:
        engine = load_platform_config(resolved_root / "platform.toml").adapter
    except PlatformConfigError:
        engine = "local"
    resolved_orchestrator = orchestrator or (
        "databricks_bundles" if engine == "databricks" else "none"
    )

    workflow_name = Path(".github") / "workflows" / f"{domain}_{table_group}.yml"
    root_workflow = resolved_root / workflow_name
    if (
        resolved_orchestrator == "github_actions"
        and root_workflow.exists()
        and not overwrite
    ):
        console.print(
            f"[red]{root_workflow} already exists.[/red] "
            "Pass --overwrite to replace it."
        )
        raise typer.Exit(code=1)

    domain_template = resolve_domain_template(resolved_root, explicit_template=template)
    destination = resolved_root / "projects" / domain / table_group
    template_data: dict[str, Any] = {
        "domain": domain,
        "table_group": table_group,
        "source_profile": source_profile,
        "engine": engine,
        "orchestrator": resolved_orchestrator,
        "bronze_connector": bronze_connector,
    }
    if trigger_type is not None:
        template_data["trigger_type"] = trigger_type
    if include_metric_view is not None:
        template_data["include_metric_view"] = include_metric_view

    copier.run_copy(
        src_path=domain_template,
        dst_path=destination,
        data=template_data,
        defaults=True,
        overwrite=overwrite,
    )
    if resolved_orchestrator == "github_actions":
        # GitHub only runs workflows from the repository root.
        root_workflow.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(destination / workflow_name, root_workflow)
        shutil.rmtree(destination / ".github")
        console.print(f"[green]Scheduled in[/green] {root_workflow}")
    console.print(f"[green]Scaffolded domain project at[/green] {destination}")
    console.print("Next: run `uv sync --all-packages` to install it.")


@app.command("validate")
def validate_command(
    repo_root: Annotated[
        Path,
        typer.Argument(help="Platform repository root to validate."),
    ] = Path("."),
) -> None:
    """Validate platform.toml, format guardrails, Silver/Gold YAMLs, and QA YAMLs."""
    report = validate_platform_repository(repo_root)
    if report.issues:
        table = Table(title="Validation Findings")
        table.add_column("Severity")
        table.add_column("Code")
        table.add_column("Path")
        table.add_column("Message")
        for issue in report.issues:
            style = "red" if issue.severity == "error" else "yellow"
            table.add_row(
                f"[{style}]{issue.severity.upper()}[/{style}]",
                issue.code,
                issue.path,
                issue.message,
            )
        console.print(table)

    if not report.is_valid:
        console.print(
            f"[red]Validation failed with {len(report.errors)} error(s) "
            f"across {report.checked_files} file(s).[/red]"
        )
        raise typer.Exit(code=1)

    console.print(
        f"[green]Validation passed across {report.checked_files} file(s).[/green]"
    )


@app.command("audit")
def audit_command(
    repo_root: Annotated[
        Path,
        typer.Argument(help="Platform repository root to audit."),
    ] = Path("."),
    output_format: Annotated[
        str,
        typer.Option(
            "--format",
            "-f",
            help="Output format: table, markdown, or json.",
        ),
    ] = "table",
    min_score: Annotated[
        int,
        typer.Option(
            "--min-score",
            help="Exit non-zero when the audit score falls below this threshold.",
        ),
    ] = 0,
) -> None:
    """Score repository data platform readiness (0-100) with actionable checks."""
    report = audit_platform_repository(repo_root)
    normalized_format = output_format.strip().lower()

    if normalized_format == "json":
        typer.echo(report.to_json())
    elif normalized_format == "markdown":
        typer.echo(report.to_markdown())
    else:
        title = (
            f"Data Platform Readiness Audit: "
            f"{report.score}/{report.max_score} (Grade {report.grade})"
        )
        table = Table(title=title)
        table.add_column("Check")
        table.add_column("Status")
        table.add_column("Points")
        table.add_column("Detail")
        for check in report.checks:
            status = "[green]PASS[/green]" if check.passed else "[red]FAIL[/red]"
            table.add_row(
                check.title,
                status,
                f"{check.earned_points}/{check.weight}",
                check.detail,
            )
        console.print(table)

    if report.score < min_score:
        raise typer.Exit(code=1)


def main() -> None:
    """Console script entry point for `dp`."""
    app()
