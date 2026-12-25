# Medallion YAML & Metric View Configuration Guide

## Silver / Gold Transform Config (`config/silver_<entity>.yml`)

```yaml
table_name: "bronze.billing.invoices"
read_cdc: false
source_profile: "fivetran"  # raw | fivetran | airbyte | debezium | change_feed | lakeflow_connect | zerobus
rename_columns:
  - original_name: "inv_id"
    new_name: "invoice_id"
standardize_date_columns:
  - original_name: "created_at"
    new_name: "created"
select_columns:
  - "invoice_id"
  - "status"
normalize_column_values:
  - "status"
order_columns:
  - "invoice_id"
```

## Quarantine QA Rules (`config/qa/silver_<entity>_qa.yml`)

```yaml
- name: invoice_id_present
  criticality: error
  check:
    function: is_not_null
    arguments:
      column: invoice_id
- name: invoice_id_unique
  criticality: error
  check:
    function: is_unique
    arguments:
      columns:
        - invoice_id
```

Valid rows write to `silver.<domain>.<table>`; rows failing `error` checks route to `quarantine.<domain>.<table>` with `_qa_errors`.

## Unity Catalog Metric Views (`config/gold_<entity>_metrics.yml`, Databricks DBR 19+)

```yaml
version: "1.1"
source: "silver.commerce.orders"
fields:
  - expr: status
    display_name: "Status"
measures:
  - name: total_orders
    expr: "COUNT(1)"
    display_name: "Total Orders"
```

Validate all YAML configs and format write guardrails with `uv run dp validate`.
