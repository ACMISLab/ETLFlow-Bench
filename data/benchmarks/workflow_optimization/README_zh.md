# ETLFLowBench 工作流优化样例

[English](README.md)

本样例包含 10 个 ETLFLowBench 工作流优化任务，使用 Prep2ETL 方法构造。任务 ID 见 splits/test.jsonl。

## 任务目录

    tasks/<task_id>/
    ├── task.json
    ├── source_tables/
    │   └── <source>.csv
    ├── expected_tables/
    │   └── target_01.csv
    └── workflow.json

## 任务输入

优化任务从初始工作流出发，在保持输出一致的前提下缩短执行时间。task.json 保存任务 ID、原实验逐题指令 `instruction`、源表、目标列和初始工作流。每个源表用 table_name、storage_type 和 columns 记录名称、原生存储类型和有序列定义。源表 CSV 位于 source_tables/<table_name>.csv。按读取节点的 SQL 表名、MongoDB 集合名或输入文件名匹配源表。目标列定义见 target_columns。

原生 CSV 保留原始字节，读取时从初始工作流中对应的输入节点取得表头设置和列顺序。其他存储类型使用 UTF-8 CSV 归档，表头按源表列定义的顺序排列。此类归档用 \N 表示空值，以反斜杠开头的非空值会多一个前导反斜杠。MongoDB 字段映射见对应的输入节点。

## 参考答案

每个任务的标准输出位于 expected_tables/target_01.csv，参考优化工作流位于 workflow.json。实验代码以 task.json 和 source_tables/ 为输入，评测代码从同一个任务目录读取这两份答案文件。
