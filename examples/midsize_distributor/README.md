# Harborline Supply: a mid-sized distributor

Harborline Supply is a fictional industrial-parts distributor that sells in three regions. Its leaders want two numbers they can trust:

1. How much completed revenue does each region bring in?
2. How much do customers in each region owe past the due date?

The answers need three systems that do not agree with each other:

| System | Arrives through | Problems in the data |
| --- | --- | --- |
| CRM customers | Fivetran | Inconsistent region names, deleted accounts |
| ERP orders | Nightly exports | Old versions, repeated rows, negative totals, a missing ID |
| Billing invoices | Airbyte | Unpaid versions sent before the payment, voided invoices |

Run it in a new directory:

```bash
examples/midsize_distributor/run_example.sh /tmp/harborline
```

The script creates the platform with the `scaffolding-data-platforms` skill's setup script, adds the company's configuration from `overlay/`, runs the pipelines on local DuckLake files, and compares both answers with `expected_answers.json`. The generator calculates those answers from the clean records before it adds the problems, so the check does not depend on the pipeline.

To ask your own questions, open the new directory in a coding agent and approve the `dataplatform-catalog` MCP server.
