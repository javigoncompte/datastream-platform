"""Template and repository root discovery for Copier-backed dp CLI commands."""

from __future__ import annotations

from pathlib import Path

DOMAIN_TEMPLATE_RELATIVE_PATH = Path("templates") / "domain_project"


def find_repository_root(start_dir: Path | None = None) -> Path:
    """Locate the enclosing data platform repository root."""
    origin = (start_dir or Path.cwd()).resolve()
    for candidate in (origin, *origin.parents):
        if (candidate / "platform.toml").is_file() or (
            candidate / "copier.yml"
        ).is_file():
            return candidate
    return origin


def resolve_blueprint_template(
    explicit_template: str | None = None,
    *,
    start_dir: Path | None = None,
) -> str:
    """Resolve the root Copier template path or remote Git URL."""
    if explicit_template:
        return explicit_template

    for candidate_root in (
        find_repository_root(start_dir),
        Path(__file__).resolve().parents[4],
    ):
        if (candidate_root / "copier.yml").is_file():
            return str(candidate_root)

    raise FileNotFoundError(
        "Could not locate a local 'copier.yml' template. Pass --template with a "
        "local path or Git URL."
    )


def resolve_domain_template(
    repo_root: Path | None = None,
    *,
    explicit_template: str | None = None,
) -> str:
    """Resolve the templates/domain_project Copier sub-template path."""
    if explicit_template:
        return explicit_template

    search_roots = [
        find_repository_root(repo_root),
        Path(__file__).resolve().parents[4],
    ]
    for root in search_roots:
        candidate = root / DOMAIN_TEMPLATE_RELATIVE_PATH
        if (candidate / "copier.yml").is_file():
            return str(candidate)

    raise FileNotFoundError(
        "Could not locate 'templates/domain_project/copier.yml'. Pass --template."
    )
