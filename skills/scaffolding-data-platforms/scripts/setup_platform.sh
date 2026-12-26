#!/usr/bin/env bash
# Create a working data platform repository without prompts.
set -euo pipefail

usage() {
  cat <<'USAGE'
Usage: setup_platform.sh --dir PATH --engine ENGINE --domain SPEC [options]

Required:
  --dir PATH              New or empty directory for the platform repository
  --engine ENGINE         motherduck | daft | databricks
  --domain SPEC           <domain>/<table>[:<source_profile>]; repeat per table
                          Example: --domain crm/customer:fivetran

Options:
  --name NAME             Project name (default: directory name)
  --catalog CATALOG       ducklake | iceberg_rest | s3_tables | unity_catalog
  --orchestrator NAME     github_actions | databricks_bundles | none
                          (default: databricks_bundles on databricks, else none)
  --databricks-host URL   Workspace URL; required for --engine databricks
  --template SOURCE       Blueprint path or Git URL
  --ref REF               Blueprint tag or branch (default: latest release)
  --help                  Show this help

Source profiles: raw, fivetran, airbyte, debezium, change_feed,
lakeflow_connect, zerobus. The default is raw.
USAGE
}

fail() { echo "error: $1" >&2; exit 1; }

target_dir="" engine="" project_name="" catalog="" databricks_host="" orchestrator="" ref=""
template="https://github.com/javigoncompte/datastream-platform.git"
domains=()
while [ $# -gt 0 ]; do
  case "$1" in
    --help) usage; exit 0 ;;
    --dir|--engine|--name|--catalog|--orchestrator|--databricks-host|--template|--ref|--domain)
      [ $# -ge 2 ] || fail "$1 needs a value"
      case "$1" in
        --dir) target_dir="$2" ;;
        --engine) engine="$2" ;;
        --name) project_name="$2" ;;
        --catalog) catalog="$2" ;;
        --orchestrator) orchestrator="$2" ;;
        --databricks-host) databricks_host="$2" ;;
        --template) template="$2" ;;
        --ref) ref="$2" ;;
        --domain) domains+=("$2") ;;
      esac
      shift 2 ;;
    *) fail "unknown option '$1'; run with --help" ;;
  esac
done

[ -n "$target_dir" ] || fail "--dir is required"
[ "${#domains[@]}" -gt 0 ] || fail "pass at least one --domain, such as sales/order:raw"
case "$engine" in motherduck|daft|databricks) ;; *) fail "--engine must be motherduck, daft, or databricks" ;; esac
case "$orchestrator" in ""|github_actions|databricks_bundles|none) ;; *) fail "--orchestrator must be github_actions, databricks_bundles, or none" ;; esac
[ "$orchestrator" != databricks_bundles ] || [ "$engine" = databricks ] || fail "databricks_bundles needs --engine databricks"
if [ "$engine" = databricks ]; then
  case "$databricks_host" in https://*) ;; *) fail "--databricks-host https://... is required for databricks" ;; esac
fi
for spec in "${domains[@]}"; do
  printf '%s' "$spec" | grep -Eq '^[a-z][a-z0-9_]*/[a-z][a-z0-9_]*(:(raw|fivetran|airbyte|debezium|change_feed|lakeflow_connect|zerobus))?$' \
    || fail "invalid --domain '$spec'; use <domain>/<table>[:<source_profile>] in snake_case"
done
command -v git >/dev/null || fail "git is not installed"
command -v uv >/dev/null || fail "uv is not installed; see https://docs.astral.sh/uv/getting-started/installation/"
if [ -d "$target_dir" ] && [ -n "$(ls -A "$target_dir")" ]; then
  fail "'$target_dir' is not empty; choose a new directory"
fi

# An active environment from another project would shadow the new one.
unset VIRTUAL_ENV
project_name="${project_name:-$(basename "$target_dir")}"

echo "==> Creating $project_name ($engine) in $target_dir"
copier_args=(copy --quiet --defaults --data "project_name=$project_name" --data "engine=$engine")
[ -z "$catalog" ] || copier_args+=(--data "catalog_backend=$catalog")
[ -z "$ref" ] || copier_args+=(--vcs-ref "$ref")
uvx copier "${copier_args[@]}" "$template" "$target_dir"
cd "$target_dir"
git init -q
if [ "$engine" = databricks ]; then
  sed -i.bak -E "s#^( *host:) .*#\\1 ${databricks_host%/}#" databricks.yml && rm databricks.yml.bak
fi

echo "==> Installing packages"
uv sync --all-packages --quiet
for spec in "${domains[@]}"; do
  table_path="${spec%%:*}"
  profile=raw
  [ "$spec" = "$table_path" ] || profile="${spec#*:}"
  echo "==> Adding $table_path ($profile)"
  if ! output=$(uv run --no-sync dp new-domain "${table_path%%/*}" "${table_path##*/}" \
    --source-profile "$profile" ${orchestrator:+--orchestrator "$orchestrator"} 2>&1); then
    printf '%s\n' "$output" >&2
    fail "dp new-domain failed for $spec"
  fi
done
uv sync --all-packages --quiet
uv run --no-sync ruff check --quiet --fix --select I projects

echo "==> Checking the platform"
uv run --no-sync dp validate
uv run --no-sync dp-eval check .
uv run --no-sync pytest -q projects

echo "==> Ready: $(pwd)"
echo "The tables still use placeholder columns (record_id, status). Map the real ones next."
