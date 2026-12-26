# Quality rule functions

Every rule has this form:

```yaml
- name: total_not_negative
  criticality: error  # or warn
  check:
    function: is_not_less_than
    arguments: {column: total_usd, limit: 0}
```

- `is_not_null`: `column`
- `is_not_null_and_not_empty`: `column`, optional `trim_strings` (default true)
- `is_in_list`: `column`, `allowed`
- `is_in_range`: `column`, `min_limit` and/or `max_limit`, optional `inclusive_min` and `inclusive_max` (default true)
- `is_not_less_than`: `column`, `limit`
- `is_not_greater_than`: `column`, `limit`
- `regex_match`: `column`, `regex`, optional `negate`
- `is_unique`: `column` or `columns`; quarantines every row that shares the key, not only the extras
- `is_equal_to`: `column`, `value`
- `col_comparison`: `left_column`, `right_column`, `operator` (`==`, `!=`, `<`, `<=`, `>`, `>=`)

A null fails every rule. For all functions except the first two, add `allow_null: true` to let nulls pass.
