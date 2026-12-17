# ETLFLowBench 工作流构建

[English](README_en.md) · [简体中文](README_zh.md)

本包包含 251 个工作流构建任务。目标列的 `description` 给出实验使用的业务要求。评测时，将工作流输出与标注目标表比较。

纯 MySQL 任务默认把变长文本映射到 LONGTEXT。只有需要保留原始 VARCHAR 长度的任务标记 `preserve_mysql_varchar`。源表可通过 `input_order_key` 指定唯一整数键，加载器按 CSV 行序读取键值。

## 文件结构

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

`operators.json` 记录算子 ID、参数和说明。划分、规模与分布见 `splits/split_report.json` 和 `statistics.json`。

| 划分 | 任务数 | ID 清单 |
| --- | ---: | --- |
| 训练 | 0 | `splits/train.jsonl` |
| 验证 | 0 | `splits/validation.jsonl` |
| 测试 | 251 | `splits/test.jsonl` |

每行 JSONL 记录包含一个 `task_id`。例如，`{"task_id":"task_000102"}` 对应 `tasks/task_000102/`。训练与验证清单为空。

## 读取一个任务

1. 用划分清单中的 ID 打开 `tasks/<task_id>/task.json`。`task_id` 与目录名对应，`source_schema` 列出输入表，`target_schema` 列出目标表。每张表的 `table_id` 是任务内的表编号。
2. 按 `source_schema[].csv.file_name` 从 `source_tables/` 读取文件。`columns` 声明逻辑列的顺序、名称和类型，`storage_type` 记录源表原生存储类型。列的可选 `stream_name` 给出实际算子引用的字段名，缺省时使用 `name`。
3. 从 `target_schema[].columns` 读取目标列及其 `description`，按字段要求构建并执行工作流。评分时按 `target_schema[].csv.file_name` 从 `expected_tables/` 读取标注目标表。参考转换计划与参考算子工作流分别位于 `plan.json` 和 `workflow.json`。

## CSV 编码与完整性

数据集共有 472 份源表 CSV 和 251 份标注目标表 CSV。

- 源表的 `csv.encoding` 为 `native_csv` 或 `typed_csv_v1`。`native_csv` 保留原始 CSV 字节，按评测导入约定将空字段和 `<null>` 视为空值。`typed_csv_v1` 使用 UTF-8，以 `\N` 表示空值，原本以反斜杠开头的值会额外加一个反斜杠。先识别空值，再处理转义并按列类型解析。
- 源表的 `csv.has_header` 为 `true` 时，首行是表头。可选的 `csv.field_order` 指定各位置对应的逻辑字段名，缺省时使用 `columns` 的顺序。`csv.row_count` 记录数据行数，表头不计入。
- 标注目标表的首行是表头，列顺序与 `target_schema[].columns` 一致。源表和标注目标表的 `csv.sha256` 均校验实际发布的 CSV 文件字节。
