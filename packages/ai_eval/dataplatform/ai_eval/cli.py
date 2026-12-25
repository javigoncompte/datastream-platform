"""Typer CLI entry point for the deterministic coding-agent compliance gate."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated

import typer
from rich.console import Console
from rich.table import Table

from dataplatform.ai_eval.compliance_checks import evaluate_repository_compliance

app = typer.Typer(
    name="dp-eval",
    help="Deterministic coding-agent compliance gate for Data Platform repositories.",
    no_args_is_help=True,
)
console = Console()


@app.callback()
def cli_root() -> None:
    """Deterministic coding-agent compliance gate CLI."""


@app.command("check")
def check_repository(
    repo_root: Annotated[
        Path,
        typer.Argument(help="Repository root directory to check."),
    ] = Path("."),
) -> None:
    """Run deterministic coding-agent compliance checks across active SDK packages."""
    report = evaluate_repository_compliance(repo_root)
    if report.findings:
        table = Table(title="Compliance Gate Findings")
        table.add_column("Rule")
        table.add_column("Path")
        table.add_column("Line")
        table.add_column("Message")
        for finding in report.findings:
            table.add_row(
                finding.rule,
                finding.path,
                str(finding.line),
                finding.message,
            )
        console.print(table)
        console.print(
            f"[red]Compliance gate failed with {len(report.findings)} finding(s) "
            f"across {report.checked_files} file(s).[/red]"
        )
        raise typer.Exit(code=1)

    console.print(
        f"[green]Compliance gate passed across {report.checked_files} file(s).[/green]"
    )


def main() -> None:
    """Console entry point for `dp-eval`."""
    app()
