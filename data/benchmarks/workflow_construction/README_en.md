# ETLFLowBench Workflow Construction

[English](README_en.md) · [简体中文](README_zh.md)

This package contains 251 workflow construction tasks. Each target column's `description` gives the business requirements used in the experiment. Compare workflow outputs with the annotated target tables.

MySQL-only tasks map VARCHAR to LONGTEXT unless `preserve_mysql_varchar` is set. A source may specify an `input_order_key` whose unique integer values the loader reads in CSV order.

## File structure

```text
workflow_construction/
├── README_en.md
├── README_zh.md
├── operators.json
├── statistics.json
├── splits/
│   ├── train.jsonl
│   ├── validation.jsonl
│   ├── test.jsonl
│   └── split_report.json
└── tasks/
    └── task_000102/
        ├── task.json
        ├── source_tables/
        │   ├── source_01.csv
        │   ├── source_02.csv
        │   └── source_03.csv
        ├── expected_tables/
        │   └── target_01.csv
        ├── plan.json
        └── workflow.json
```

`operators.json` lists operator IDs, parameters, and descriptions. See `splits/split_report.json` and `statistics.json` for split details, task counts, and distributions.

| Split | Tasks | ID list |
| --- | ---: | --- |
| Training | 0 | `splits/train.jsonl` |
| Validation | 0 | `splits/validation.jsonl` |
| Test | 251 | `splits/test.jsonl` |

Each JSONL record contains one `task_id`. For example, `{"task_id":"task_000102"}` corresponds to `tasks/task_000102/`. The training and validation lists are empty.

## Reading a task

1. Use an ID from the split list to open `tasks/<task_id>/task.json`. The `task_id` matches the directory name. The `source_schema` lists input tables, and the `target_schema` lists target tables. Each `table_id` identifies a table within the task.
2. Load each file named in `source_schema[].csv.file_name` from `source_tables/`. The `columns` list defines the logical column order, names, and types. The `storage_type` records the original storage format. An optional `stream_name` specifies the field name used by operators. When it is absent, use `name`.
3. Read `target_schema[].columns` and each column's `description` to build and run a workflow that meets the target requirements. For scoring, load the file named in `target_schema[].csv.file_name` from `expected_tables/`. The reference transformation plan is in `plan.json`, and the reference operator workflow is in `workflow.json`.

## CSV encoding and integrity

The package contains 472 source CSVs and 251 annotated target CSVs.

- The source table's `csv.encoding` is either `native_csv` or `typed_csv_v1`. The `native_csv` format preserves the original CSV bytes. Under the benchmark's import rules, empty fields and `<null>` represent null values. The `typed_csv_v1` format uses UTF-8 and represents null with `\N`. Values that begin with a backslash have an additional leading backslash. Identify nulls first, then remove the additional escape and parse each value according to its column type.
- When `csv.has_header` is `true`, the first row is a header. The optional `csv.field_order` gives the logical column name for each position. When it is absent, use the order in `columns`. The `csv.row_count` counts data rows, excluding the header.
- Annotated target CSVs begin with a header, and their column order follows `target_schema[].columns`. For both source and target tables, `csv.sha256` verifies the bytes of the published CSV file.
