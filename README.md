# ETLFlowBench

English · [简体中文](README_zh.md) · [Download datasets](#dataset-and-downloads) · [Run experiments](#run-experiments)

**ETLFlowBench** evaluates how well large language models and agents build and optimize end-to-end extract, transform, and load (ETL) workflows. Its **25,066 construction tasks** and **4,200 optimization tasks** cover five data source types, 45 ETL operators, and eight types of optimization opportunities.

## Paper and evaluation framework

Our paper *ETLFlowBench: How Far Are Large Language Models from Generating Correct and Efficient End-to-End ETL Workflows?* asks two questions. Can a model build a correct workflow from heterogeneous sources and a target specification? Given a correct workflow, can it reduce execution time while preserving the output?

We evaluated 12 language models and five agents. The best agent achieved **52.21% construction accuracy**. Explicitly asking models to consider efficiency during construction did not consistently yield efficient workflows. A separate optimization task tests whether models can identify and exploit opportunities to speed up an existing workflow.

![ETLFlowBench task inputs, workflow construction and optimization, Apache Hop execution, and evaluation](assets/02-ETLFlowBench-overview.png)

In the example above, the task is to compute each customer's total spending from a MySQL customer table and a CSV file of orders.

- **Construction** requires selecting operators, configuring their parameters, and connecting them. The workflow joins customers and orders by customer ID, then sums the order amounts.
- **Optimization** starts from a working solution. Aggregating orders by customer before the join reduces the number of rows that need sorting and joining.
- **Evaluation** runs the workflow in Apache Hop and checks the output schema, rows, and duplicate counts, ignoring row order. Construction metrics also measure graph similarity to the reference. Optimization succeeds only if the output is correct and execution is faster than the initial workflow.

## Dataset characteristics

<table>
  <tr>
    <th width="33%">Heterogeneous data sources</th>
    <th width="34%">Workflow complexity and operator diversity</th>
    <th width="33%">Execution time and optimization potential</th>
  </tr>
  <tr>
    <td align="center"><a href="assets/03-source-storage-types.png"><img src="assets/03-source-storage-types.png" width="100%" alt="Shares of the five source types in DAG construction tasks"></a></td>
    <td align="center"><a href="assets/04-workflow-complexity-and-operator-diversity.png"><img src="assets/04-workflow-complexity-and-operator-diversity.png" width="100%" alt="Step counts, distinct operator types, and operator coverage by stage for chain workflows above and DAG workflows below"></a></td>
    <td align="center"><a href="assets/05-execution-times-and-optimization-potential.png"><img src="assets/05-execution-times-and-optimization-potential.png" width="100%" alt="Runtime distributions, cumulative distributions of time saved and speedup, and speedups by optimization opportunity"></a></td>
  </tr>
</table>

- Each chain workflow uses one MySQL source. The branching directed acyclic graph (DAG) workflows use 37,521 source instances in total. MySQL accounts for 39.69%, with CSV, JSON, PostgreSQL, and MongoDB each contributing about 15%.
- Chain workflows have a median of 12 steps and seven distinct operator types. The corresponding medians for DAG workflows are 22 and 10. Together, the DAG workflows cover four extraction operators, 40 transformation operators, and one loading operator.
- Across the 4,200 optimization tasks, median runtime was 18.33 seconds for the initial workflows and 12.76 seconds for the optimized references. Computing savings per task gives a median of 4.42 seconds saved and a **median speedup of 1.42×**. Redundant expansion elimination (REE) had the highest median speedup among the eight opportunity types.

## Project overview

This repository includes benchmark tasks, reference workflows, runnable baselines, evaluation code, per-task results, and joint supervised fine-tuning data.

### Repository structure

```text
ETLFlow-Bench/
├── assets/                              # Framework and dataset figures
├── data/
│   ├── benchmarks/
│   │   ├── workflow_construction/         # Construction tasks
│   │   └── workflow_optimization/         # Optimization tasks
│   ├── experiments/
│   │   ├── tasks/                        # Test task indexes
│   │   ├── construction/                 # Construction results
│   │   ├── optimization/                 # Optimization results
│   │   └── efficiency_aware_construction/ # Efficiency-aware construction results
│   └── sft/                              # Joint training and validation sets
├── src/
│   ├── agents/                           # Model client and shared agent components
│   │   └── baseline/                     # Direct prompting and three data preparation agents
│   ├── tasks.py                          # Task readers and column bindings
│   ├── operations_remote.py              # Authenticated workflow execution client
│   ├── run.py                            # Construction entry point
│   ├── optimize.py                       # Optimization and efficiency-aware construction
│   ├── evaluation.py                     # Output comparison and workflow graph matching
│   ├── results.py                        # Per-task CSV export
│   ├── score.py                          # Metric aggregation
│   └── sft/                              # Joint fine-tuning script and tutorial
├── API.md
├── platform.example.json
├── requirements.txt
├── README.md
└── README_zh.md
```

### Dataset and downloads

[Workflow construction (25,066 tasks)](https://drive.google.com/drive/folders/1CfVFGM_tJSQReCqKn3eGTBNFrOi018VD?usp=sharing) · [Workflow optimization (4,200 tasks)](https://drive.google.com/drive/folders/1vpkwfYGACLa0YJyFNteRCEIC036uW6bB?usp=sharing)

The full benchmark in the paper uses the following splits. Within each task family, examples that share an original task or source data stay in the same split to prevent leakage.

| Task | Train | Validation | Test | Total |
|---|---:|---:|---:|---:|
| Construction (chain) | 8,032 | 985 | 1,025 | 10,042 |
| Construction (DAG) | 12,020 | 1,522 | 1,482 | 15,024 |
| Optimization | 3,360 | 420 | 420 | 4,200 |
| **Total** | **23,412** | **2,927** | **2,927** | **29,266** |

The repository ships with three kinds of data.

| Use | Directory | Coverage |
|---|---|---|
| Run a model | [Benchmark tasks](data/benchmarks/) | 251 construction and 10 optimization tasks with source tables, expected outputs, and reference workflows |
| Inspect results | [Per-task results](data/experiments/) | 53 configurations with 2,507 tasks per construction run and 420 per optimization or efficiency-aware construction run |
| Fine-tune a model | [Supervised fine-tuning data](data/sft/) | 22,655 training examples and 2,725 validation examples in XZ-compressed JSONL files. See the [unpacking instructions](src/sft/README.md). |

After downloading, place each task family under `data/benchmarks/` or pass `--dataset` the directory containing `splits/test.jsonl` and `tasks/`. See the [construction format](data/benchmarks/workflow_construction/README_en.md) and [optimization format](data/benchmarks/workflow_optimization/README.md).

### Explore a task

- [Construction task `task_001277`](data/benchmarks/workflow_construction/tasks/task_001277/) joins two reports of missing values from PostgreSQL and JSON by field name. Compare [task.json](data/benchmarks/workflow_construction/tasks/task_001277/task.json) with the [expected output](data/benchmarks/workflow_construction/tasks/task_001277/expected_tables/target_01.csv). The two reports give missing counts of 70 and 42 for `company_city`.
- [Optimization task `task_00476_1`](data/benchmarks/workflow_optimization/tasks/task_00476_1/) provides an `initial_workflow` in `task.json`. Compare it with the optimized reference in [workflow.json](data/benchmarks/workflow_optimization/tasks/task_00476_1/workflow.json). Both should produce the same 61 rows.

## Run experiments

Both workflow construction and optimization use the bundled Python SDK to call the ETLFlowBench execution service. You provide the model endpoint. The service runs workflows, and the local evaluation code scores the results.

Copyright restrictions involving Uniplore Co. Ltd. and China Mobile (Suzhou) Software Technology Co. Ltd. prevent us from releasing the source code for the execution service.

**The hosted service requires an API key.** Email [gs.ytxu25@gzu.edu.cn](mailto:gs.ytxu25@gzu.edu.cn) to request your key and the service URL. You can download and inspect the dataset without a key.

Run the following commands in Bash from the repository root with Python 3.11 or later.

### 1. Install evaluation dependencies

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

### 2. Configure the execution service and model

#### Execution service

Copy the [configuration template](platform.example.json) and enter the execution API key when prompted. This sets the key for the current shell session.

```bash
cp platform.example.json platform.json
read -rsp 'ETLFlowBench API Key: ' ETLFLOWBENCH_API_KEY
echo
export ETLFLOWBENCH_API_KEY
```

In `platform.json`, set `base_url` to the HTTPS URL ending in `/v1` that we sent by email. The SDK sends the task ID, metadata digest, and candidate workflow. Use the same task version as the service. See the [execution API](API.md) for a Python example and operator restrictions.

#### Model endpoint

Set the model key in the same Bash session.

```bash
read -rsp 'Model API Key: ' LLM_API_KEY
echo
export LLM_API_KEY
```

Save the following as `qwen.json` for both tasks. Adjust the model name, endpoint URLs and context length to match your model service. Construction checks input length through `/tokenize`, which must return `count` and a `max_model_len` matching the configuration. Thinking is disabled by default for Qwen.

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

### 3. Evaluate workflow construction

Evaluate one construction task using direct prompting.

```bash
python -m src.run --agent direct_prompt --task-id task_001277 \
  --llm-config qwen.json --platform-config platform.json
```

Set `--agent` to `pipeline_agent`, `deepprep`, or `flowetl` to run Text-to-Pipeline, DeepPrep (without PAT), or FlowETL, respectively.

Omit `--task-id task_001277` to evaluate the entire construction test split. Per-task results are saved to `data/experiments/construction/`.

### 4. Evaluate workflow optimization

Evaluate one optimization task to check output correctness and compare the runtimes of the initial workflow, the model’s proposal, and the optimized reference.

```bash
python -m src.optimize --task-id task_00221_1 \
  --llm-config qwen.json --platform-config platform.json
```

Omit `--task-id task_00221_1` to evaluate the entire optimization test split. Per-task results are saved to `data/experiments/optimization/`.
