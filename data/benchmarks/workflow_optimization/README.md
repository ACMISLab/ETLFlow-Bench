# ETLFLowBench Workflow Optimization Sample

[简体中文](README_zh.md)

This sample contains 10 ETLFLowBench workflow optimization tasks constructed using the Prep2ETL method. The task IDs are listed in splits/test.jsonl.

## Task layout

    tasks/<task_id>/
    ├── task.json
    ├── source_tables/
    │   └── <source>.csv
    ├── expected_tables/
    │   └── target_01.csv
    └── workflow.json

## Task inputs

The optimization task starts from the initial workflow. Improve its execution time while preserving the output. task.json contains the task ID, the original per-task `instruction`, source tables, target columns, and initial workflow. Each source table gives its table_name, storage_type, and ordered columns. Read its CSV at source_tables/<table_name>.csv. Locate the corresponding input node by its SQL table, MongoDB collection, or input file name. The target columns are listed in target_columns.

Sources originally stored as CSV retain their original bytes. Read their header setting and field order from the matching input node in the initial workflow. Other source types are archived as UTF-8 CSV with a header in schema order. In these files, \N denotes null and a non-null value that starts with a backslash has one extra leading backslash. MongoDB field bindings are recorded in the corresponding input node.

## Reference answers

The expected output is stored in expected_tables/target_01.csv. The reference optimized workflow is stored in workflow.json. The experiment code uses task.json and source_tables/ as inputs. The evaluation code reads both reference files from the same task directory.
