# ETLFlowBench

[English](README.md) · 简体中文 · [下载数据集](#数据集与下载) · [启动实验](#启动实验)

**ETLFlowBench** 是面向大语言模型和智能体的端到端 ETL（抽取、转换、加载）工作流评测基准。它包含 **25,066 道工作流构建任务**和 **4,200 道工作流优化任务**，覆盖 5 类数据源、45 种 ETL 算子和 8 类优化机会。

## 论文与评测框架

论文 *ETLFlowBench: How Far Are Large Language Models from Generating Correct and Efficient End-to-End ETL Workflows?* 研究了两个问题。模型能否根据异构数据源和目标表要求构建正确的工作流？给定一条正确的工作流，模型能否在保持输出一致的前提下缩短执行时间？

我们评测了 12 个大语言模型和 5 个智能体。表现最好的智能体在构建任务上的准确率为 **52.21%**。实验还发现，在构建时明确要求模型考虑效率，仍不能保证生成的工作流高效。单独评测工作流优化，可以进一步衡量模型发现和利用优化机会的能力。

![ETLFlowBench 框架图，展示任务输入、工作流构建与优化、Apache Hop 执行和结果评测](assets/02-ETLFlowBench-overview.png)

图中的任务要求合并 MySQL 客户表和 CSV 订单表，计算每位客户的消费总额。

- **工作流构建**需要选择算子、配置参数并连接各个步骤。图中的工作流先按客户编号连接两张表，再汇总订单金额。
- **工作流优化**从已有工作流出发。图中的优化方案先汇总同一客户的订单，再连接客户表，减少了参与排序和连接的数据行数。
- **执行评测**在 Apache Hop 上运行工作流，核对输出表结构、数据行及重复次数，忽略行序。构建任务还评估工作流图与参考图的相似度。优化任务只有在输出正确且耗时低于初始工作流时才算成功。

## 数据集特点

<table>
  <tr>
    <th width="33%">异构数据源</th>
    <th width="34%">工作流复杂度与算子多样性</th>
    <th width="33%">执行时间与优化空间</th>
  </tr>
  <tr>
    <td align="center"><a href="assets/03-source-storage-types.png"><img src="assets/03-source-storage-types.png" width="100%" alt="DAG 构建任务中五类数据源的占比"></a></td>
    <td align="center"><a href="assets/04-workflow-complexity-and-operator-diversity.png"><img src="assets/04-workflow-complexity-and-operator-diversity.png" width="100%" alt="上排为链式工作流，下排为 DAG 工作流，依次比较步骤数、算子种类数和各阶段算子覆盖情况"></a></td>
    <td align="center"><a href="assets/05-execution-times-and-optimization-potential.png"><img src="assets/05-execution-times-and-optimization-potential.png" width="100%" alt="工作流执行时间分布、逐题节省时间和加速比的累积分布，以及八类优化机会的加速比"></a></td>
  </tr>
</table>

- 链式工作流使用单个 MySQL 数据源。多分支有向无环图（DAG）工作流共使用 37,521 个数据源实例，其中 MySQL 占 39.69%，CSV、JSON、PostgreSQL 和 MongoDB 各占约 15%。
- 链式工作流的步骤数中位数为 12，使用的算子种类数中位数为 7。DAG 工作流的这两项中位数分别为 22 和 10。所有 DAG 工作流合计覆盖 4 种抽取算子、40 种转换算子和 1 种加载算子。
- 在 4,200 道优化任务中，初始工作流与参考优化工作流的执行时间中位数分别为 18.33 秒和 12.76 秒。逐题计算后，节省时间的中位数为 4.42 秒，加速比中位数为 **1.42 倍**。在 8 类优化机会中，消除冗余扩展（REE）的加速比中位数最高。

## 项目介绍

本仓库提供任务数据、参考工作流、可执行的基线方法、评测代码、逐题实验结果和联合监督微调数据。

### 目录结构

```text
ETLFlow-Bench/
├── assets/                              # 论文框架图和数据集统计图
├── data/
│   ├── benchmarks/
│   │   ├── workflow_construction/         # 工作流构建任务
│   │   └── workflow_optimization/         # 工作流优化任务
│   ├── experiments/
│   │   ├── tasks/                        # 测试任务索引
│   │   ├── construction/                 # 构建结果
│   │   ├── optimization/                 # 优化结果
│   │   └── efficiency_aware_construction/ # 面向执行效率的构建结果
│   └── sft/                              # 联合训练集与验证集
├── src/
│   ├── agents/                           # 模型调用与智能体公共组件
│   │   └── baseline/                     # 直接提示和三种数据准备智能体
│   ├── storage.py                        # 读取任务和还原源表
│   ├── operations_local/                 # 本地执行平台客户端与算子定义
│   ├── run.py                            # 工作流构建入口
│   ├── optimize.py                       # 工作流优化和效率感知构建入口
│   ├── evaluation.py                     # 输出比对和工作流图匹配
│   ├── results.py                        # 导出逐题结果
│   ├── score.py                          # 汇总评测指标
│   └── sft/                              # 联合监督微调脚本与教程
├── requirements.txt
├── README.md
└── README_zh.md
```

### 数据集与下载

- [工作流构建完整数据集](https://drive.google.com/drive/folders/1CfVFGM_tJSQReCqKn3eGTBNFrOi018VD?usp=sharing)（Google Drive）
- [工作流优化完整数据集（4,200 题）](https://drive.google.com/drive/folders/1vpkwfYGACLa0YJyFNteRCEIC036uW6bB?usp=sharing)（Google Drive）。包含训练集 3,360 题、验证集 420 题和测试集 420 题。请下载全部 152 个分卷（12.32 GB），按文件夹中的 `FULL_DATASET.md` 校验并解压。解压后约占 755.84 GB。

如果只运行优化评测，下载 `workflow_optimization.tar.zst.001` 至 `.015` 这 15 个测试集分卷，按 `EXTRACT.md` 操作即可。已有测试集的用户只需补充训练集和验证集。

论文中的完整数据集按以下方式划分。同一类任务中，共享原始任务或源数据的样本划入同一集合，避免数据泄漏。

| 任务 | 训练集 | 验证集 | 测试集 | 合计 |
|---|---:|---:|---:|---:|
| 工作流构建（链式） | 8,032 | 985 | 1,025 | 10,042 |
| 工作流构建（DAG） | 12,020 | 1,522 | 1,482 | 15,024 |
| 工作流优化 | 3,360 | 420 | 420 | 4,200 |
| **合计** | **23,412** | **2,927** | **2,927** | **29,266** |

仓库随附三类数据，可按用途选择。

| 用途 | 目录 | 数据范围 |
|---|---|---|
| 运行模型 | [基准任务](data/benchmarks/) | 251 道构建题、10 道优化题，含源表、标准输出和参考工作流 |
| 查看实验结果 | [逐题实验结果](data/experiments/) | 53 组配置。构建实验每组 2,507 题，优化和面向执行效率的构建实验每组 420 题 |
| 联合微调 | [监督微调数据](data/sft/) | 22,655 条训练样本和 2,725 条验证样本，采用 XZ 压缩的 JSONL 格式。详见[解压与训练说明](src/sft/README_zh.md)。 |

下载后，将对应任务目录放在 `data/benchmarks/` 下，或通过 `--dataset` 指定包含 `splits/test.jsonl` 和 `tasks/` 的目录。数据格式见[构建任务说明](data/benchmarks/workflow_construction/README_zh.md)和[优化任务说明](data/benchmarks/workflow_optimization/README_zh.md)。

### 查看任务示例

- [构建任务 `task_001277`](data/benchmarks/workflow_construction/tasks/task_001277/) 按字段名合并 PostgreSQL 和 JSON 两份缺失值报告。对照 [task.json](data/benchmarks/workflow_construction/tasks/task_001277/task.json) 和[标准输出](data/benchmarks/workflow_construction/tasks/task_001277/expected_tables/target_01.csv)，可以看到 `company_city` 在两份报告中的缺失数分别为 70 和 42。
- [优化任务 `task_00476_1`](data/benchmarks/workflow_optimization/tasks/task_00476_1/) 在 `task.json` 中提供 `initial_workflow`。对照 [workflow.json](data/benchmarks/workflow_optimization/tasks/task_00476_1/workflow.json) 中的参考优化方案，两条工作流应输出相同的 61 行数据。

## 启动实验

以下命令在仓库根目录使用 Bash 和 Python 3.11 或更高版本运行。

### 1. 安装评测依赖

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

### 2. 配置模型、执行平台和数据库

先启动兼容 OpenAI 接口的模型服务、本地 UDI / Apache Hop 执行服务及数据库。仓库提供这些服务的客户端。请在仓库根目录创建以下三个 JSON 文件，将示例值换成实际配置，并将凭据保存在本地。

**`qwen.json`**供构建和优化共用。设置环境变量 `LLM_API_KEY`。构建实验通过 `/tokenize` 检查输入长度，接口须返回 `count` 和 `max_model_len`，后者必须与配置一致。Qwen 默认关闭思考模式。

```json
{
  "model": "Qwen3.8-27B",
  "api_base": "http://127.0.0.1:8000/v1",
  "api_key_env": "LLM_API_KEY",
  "context": {
    "tokenize_url": "http://127.0.0.1:8000/tokenize",
    "max_model_len": 131072
  }
}
```

**`platform.json`**指定本地平台项目和已注册的数据库连接名。设置环境变量 `ETL_LOCAL_ACCOUNT` 和 `ETL_LOCAL_PASSWORD` 供平台登录。

```json
{
  "backend": "local",
  "connection": {"base_url": "http://127.0.0.1:3100/api-udi"},
  "context": {"project": "etlflowbench"},
  "database_connections": {
    "MySQL": "mysql_local",
    "PostgreSQL": "postgres_local",
    "MongoDB": "mongo_local"
  }
}
```

**`database.json`**用于还原源表和读取执行结果。`database` 必须与平台的 `context.project` 一致。请为实验准备同名的专用数据库，允许实验账户创建、读写和清理表或集合。平台和数据库地址均须使用本机回环地址。

```json
{
  "database": "etlflowbench",
  "mysql": {"host": "127.0.0.1", "port": 3306, "user": "etl", "password": "REPLACE_ME"},
  "postgresql": {"host": "127.0.0.1", "port": 5432, "user": "etl", "password": "REPLACE_ME"},
  "mongodb": {"host": "127.0.0.1", "port": 27017, "username": "etl", "password": "REPLACE_ME", "authSource": "admin"}
}
```

### 3. 工作流构建评测

以下命令使用直接提示评测一道构建题。

```bash
python -m src.run --agent direct_prompt --task-id task_001277 \
  --llm-config qwen.json --platform-config platform.json --database-config database.json
```

将 `--agent` 换成 `pipeline_agent`、`deepprep` 或 `flowetl`，即可分别运行 Text-to-Pipeline、DeepPrep（不含 PAT）或 FlowETL。

省略 `--task-id task_001277` 可评测整个构建测试集。逐题结果写入 `data/experiments/construction/`。

### 4. 工作流优化评测

以下命令评测一道优化题，检查输出是否正确，并比较初始工作流、模型生成的工作流和参考优化工作流的执行时间。

```bash
python -m src.optimize --task-id task_00476_1 \
  --llm-config qwen.json --platform-config platform.json --database-config database.json
```

省略 `--task-id task_00476_1` 可评测整个优化测试集。逐题结果写入 `data/experiments/optimization/`。
