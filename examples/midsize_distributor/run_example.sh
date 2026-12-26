#!/usr/bin/env bash
# Build the Harborline Supply platform in a new directory and check its answers.
set -euo pipefail
unset VIRTUAL_ENV
example_dir="$(cd "$(dirname "$0")" && pwd)"
repo_root="$(cd "$example_dir/../.." && pwd)"
target_dir="${1:?usage: run_example.sh NEW_DIRECTORY}"

"$repo_root/skills/scaffolding-data-platforms/scripts/setup_platform.sh" \
  --dir "$target_dir" --name harborline-supply --engine motherduck \
  --template "$repo_root" --ref HEAD \
  --domain crm/customer:fivetran --domain sales/order:raw --domain finance/invoice:airbyte

cp -R "$example_dir/overlay/." "$target_dir/"
cd "$target_dir"
for table in crm/customer sales/order finance/invoice; do
  entity="${table#*/}"
  task="projects/$table/dataplatform/${table/\//_}/tasks/run_silver_$entity.py"
  sed -i.bak "s/\"record_id\"/\"${entity}_id\"/" "$task" && rm "$task.bak"
done

run() { uv run --no-sync python "$@"; }
run "$example_dir/generate_source_exports.py" landing
run "$example_dir/load_bronze_exports.py" landing
run -m dataplatform.crm_customer.tasks.run_silver_customer
run -m dataplatform.sales_order.tasks.run_silver_order
run -m dataplatform.finance_invoice.tasks.run_silver_invoice
run -m dataplatform.sales_order.tasks.run_gold_regional_revenue
run -m dataplatform.finance_invoice.tasks.run_gold_overdue_receivables 2026-12-26
uv run --no-sync dp validate
uv run --no-sync pytest -q projects
run "$example_dir/check_answers.py" landing
