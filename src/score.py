"""Recompute the paper's experiment metrics from the released task-level CSVs."""

import argparse
import csv
import json
import math
from collections import Counter
from decimal import Decimal
from pathlib import Path
from statistics import fmean, median

if __package__:
    from .evaluation import workflow_graph_f1
    from .results import EAC_DIRECTORY
else:
    from evaluation import workflow_graph_f1
    from results import EAC_DIRECTORY


EXPERIMENTS = Path(__file__).resolve().parents[1] / "data/experiments"
LLMS = {
    "Proprietary": ["GLM-5.3", "Qwen4-Max", "GPT-6 Luna", "Claude Haiku 5.5"],
    "100B-scale": ["GLM-5.3-Flash", "Qwen3.8-Flash", "DeepSeek-V4.1-Flash-1017"],
    "10B-scale": ["Gemma-4-31B-it", "Qwen3.8-27B", "Llama-3.3-70B-Instruct"],
    "1B-scale": ["Qwen3.5-9B", "Qwen3.5-9B-SFT", "Qwen3.5-4B", "Qwen3.5-4B-SFT"],
}
DATA_AGENTS = ("DeepPrep", "FlowETL", "Text-to-Pipeline")
AGENTS = {
    "GPT-6 Luna": ("Codex",),
    "Claude Haiku 5.5": ("Claude Code",),
    "Gemma-4-31B-it": DATA_AGENTS,
    "Qwen3.8-27B": DATA_AGENTS,
    "Qwen3.5-9B": DATA_AGENTS,
}
OPPORTUNITIES = {
    "FP": "Filter Pushdown",
    "PP": "Projection Pushdown",
    "DO": "Deduplication Optimization",
    "SR": "Sort Reuse",
    "AO": "Aggregation Optimization",
    "REE": "Redundant Expansion Elimination",
    "JR": "Join Reordering",
    "CCR": "Common Computation Reuse",
}
BINS = {
    "steps": [(4, 11), (12, 15), (16, 19), (20, 23), (24, None)],
    "operators": [(3, 5), (6, 7), (8, 8), (9, 9), (10, None)],
}
OUTCOMES = ("execution_failure", "incorrect_result", "correct")
TIMINGS = ("initial_seconds", "candidate_seconds", "reference_seconds")


def configuration_stem(name):
    if " / " in name:
        return name.replace(" / ", "_").replace(" ", "-")
    if name.endswith("-SFT"):
        return "sft_joint_" + name.removesuffix("-SFT")
    return "direct_prompt_" + name.replace(" ", "-")


def read_tasks(path, expected):
    csv.field_size_limit(2**31 - 1)
    with path.open(encoding="utf-8", newline="") as stream:
        records = list(csv.DictReader(stream))
    rows = {row["task_id"]: row for row in records}
    if "" in rows or len(rows) != len(records):
        raise ValueError(f"Missing or duplicate task ID in {path}")
    if isinstance(expected, int):
        complete = len(rows) == expected
    elif expected is not None:
        complete = rows.keys() == expected.keys()
    else:
        complete = bool(rows)
    if not complete:
        raise ValueError(f"Incomplete or unexpected test tasks in {path}")
    return rows


def rate(count, total):
    return 100 * count / total if total else None


def correctness(rows):
    counts = Counter(row["outcome"] for row in rows)
    if counts.keys() - set(OUTCOMES):
        raise ValueError(f"Unknown outcomes: {counts.keys() - set(OUTCOMES)}")
    n = sum(counts.values())
    correct = counts["correct"]
    executable = n - counts["execution_failure"]
    return {"n": n, "correct": correct, "executable": executable,
            "ca": rate(correct, n), "esr": rate(executable, n),
            "execution_failure": rate(n - executable, n),
            "incorrect_result": rate(executable - correct, executable)}


def timings(row):
    values = tuple(Decimal(row[field]) if row[field] else None for field in TIMINGS)
    if any(value is not None and (not value.is_finite() or value <= 0) for value in values):
        raise ValueError(f"Expected positive engine times for {row['task_id']}")
    return values


def optimization(rows):
    metrics = correctness(rows)
    initial_pairs = []
    reference_pairs = []
    for row in rows:
        if row["outcome"] != "correct":
            continue
        initial, candidate, reference = timings(row)
        if candidate is not None and initial is not None:
            initial_pairs.append((candidate, initial))
        if candidate is not None and reference is not None:
            reference_pairs.append((candidate, reference))
    faster = sum(candidate < initial for candidate, initial in initial_pairs)
    beats_reference = sum(candidate < reference for candidate, reference in reference_pairs)
    n = metrics["n"]
    return {**metrics, "initial_pairs": len(initial_pairs), "reference_pairs": len(reference_pairs),
            "faster": faster, "beats_reference": beats_reference,
            "osr": rate(faster, n), "ror": rate(beats_reference, n),
            "gms": math.exp(fmean(math.log(initial / candidate) for candidate, initial in initial_pairs))
            if initial_pairs else None,
            "ineffective_optimization": rate(len(initial_pairs) - faster, len(initial_pairs))}


def efficiency_aware_construction(rows):
    speedups = {"initial": [], "reference": []}
    correct = 0
    for row in rows:
        if "correct" in row:
            if row["correct"] not in {"0", "1"}:
                raise ValueError(f"Invalid correctness for {row['task_id']}")
            correct += int(row["correct"])
        else:
            initial, candidate, reference = timings(row)
            if initial is not None and candidate is not None and reference is not None:
                correct += 1
                speedups["initial"].append(float(initial / candidate))
                speedups["reference"].append(float(reference / candidate))
            elif any(value is not None for value in (initial, candidate, reference)):
                raise ValueError(f"Incomplete efficiency-aware timings for {row['task_id']}")
    n = len(rows)
    return {"n": n, "correct": correct, "ca": rate(correct, n),
            "speedups": {role: sorted(values) for role, values in speedups.items()}}


def token_summary(rows):
    usage = [(int(row["input_tokens"]), int(row["output_tokens"])) for row in rows
             if row.get("input_tokens") and row.get("output_tokens")]
    return {"n": len(usage), "planned": len(rows),
            "input": fmean(pair[0] for pair in usage) if usage else None,
            "output": fmean(pair[1] for pair in usage) if usage else None,
            "total": fmean(sum(pair) for pair in usage) if usage else None}


def construction_strata(rows, groups):
    def ca(tasks):
        correct = sum(rows[task]["outcome"] == "correct" for task in tasks)
        return {"n": len(tasks), "correct": correct, "ca": rate(correct, len(tasks))}

    result = {}
    for topology, tasks in {**groups, "overall": [*groups["chain"], *groups["dag"]]}.items():
        strata = {"all": ca([task for task, _, _ in tasks])}
        for column, (key, bins) in enumerate(BINS.items(), start=1):
            strata[key] = []
            for low, high in bins:
                members = [row[0] for row in tasks
                           if low <= row[column] and (high is None or row[column] <= high)]
                strata[key].append({"range": [low, high], **ca(members)})
        result[topology] = strata
    return result


def reference_topology(workflow):
    nodes, edges = workflow["node"], workflow["edges"]
    sources = {edge["source_node_id"] for edge in edges}
    targets = {edge["target_node_id"] for edge in edges}
    chain = len(nodes) - len(targets) == 1 and len(edges) == len(sources) == len(targets)
    return "chain" if chain else "dag"


def collect_wgf1(rows, groups, reference_graphs, scores):
    for topology, tasks in groups.items():
        for task, _, _ in tasks:
            row = rows[task]
            if row["outcome"] == "execution_failure":
                continue
            label = "correct" if row["outcome"] == "correct" else "incorrect"
            group = scores[topology][label]
            group["eligible"] += 1
            candidate = json.loads(row["predicted_workflow"])
            group["values"].append(workflow_graph_f1(candidate, reference_graphs[task])["wgf1"])


def outcome_distribution(results, *, optimization_task):
    metrics = [result["metrics"] for result in results.values()]
    n, executable, correct = (sum(row[key] for row in metrics)
                              for key in ("n", "executable", "correct"))
    counts = {"execution_failure": n - executable, "incorrect_result": executable - correct}
    if optimization_task:
        comparable = sum(row["initial_pairs"] for row in metrics)
        faster = sum(row["faster"] for row in metrics)
        counts.update(ineffective_optimization=comparable - faster,
                      missing_timing=correct - comparable, success=faster)
    else:
        counts["success"] = correct
    return {"configurations": list(results), "n": n,
            "outcomes": {key: {"count": value, "rate": rate(value, n)} for key, value in counts.items()}}


def pooled_rate(cells, numerator):
    return rate(sum(cell[numerator] for cell in cells), sum(cell["n"] for cell in cells))


def construction_by_category(runs, categories):
    result = {}
    for category, group in categories.items():
        strata = [runs[name]["strata"] for name in group["configurations"]]
        metrics = {topology: pooled_rate([entry[topology]["all"] for entry in strata], "correct")
                   for topology in ("chain", "dag")}
        for key, bins in BINS.items():
            cells_by_bin = zip(*(entry["overall"][key] for entry in strata), strict=True)
            metrics[key] = [{"range": bounds, "ca": pooled_rate(list(cells), "correct")}
                            for bounds, cells in zip(bins, cells_by_bin, strict=True)]
        result[category] = metrics
    return result


def optimization_by_category(runs, categories):
    result = {}
    for category, group in categories.items():
        result[category] = {}
        for code in OPPORTUNITIES:
            cells = [runs[name]["by_opportunity"][code] for name in group["configurations"]]
            result[category][code] = {"osr": pooled_rate(cells, "faster"),
                                      "ror": pooled_rate(cells, "beats_reference")}
    return result


def summarize(root=EXPERIMENTS):
    construction_tasks = read_tasks(root / "tasks/construction.csv", 2507)
    optimization_tasks = read_tasks(root / "tasks/optimization.csv", 420)
    constructions = {"chain": [], "dag": []}
    reference_graphs = {}
    for task, row in sorted(construction_tasks.items()):
        reference = json.loads(row["reference_workflow"])
        reference_graphs[task] = reference
        nodes = reference["node"]
        operators = {node["operation_id"] for node in nodes}
        constructions[reference_topology(reference)].append((task, len(nodes), len(operators)))
    opportunities = {code: [] for code in OPPORTUNITIES}
    for task, row in optimization_tasks.items():
        opportunities[row["opportunity"]].append(task)

    models = [name for group in LLMS.values() for name in group]
    agent_runs = [(f"{agent} / {model}", agent, model) for model, agents in AGENTS.items() for agent in agents]
    names = {"construction": [*models, *(name for name, _, _ in agent_runs)],
             "optimization": [*models, *(name for name, agent, _ in agent_runs if agent not in DATA_AGENTS)]}
    data = {"llms": LLMS, "agents": AGENTS,
            "opportunities": [{"code": code, "name": label, "n": len(opportunities[code])}
                              for code, label in OPPORTUNITIES.items()],
            "construction": {}, "optimization": {}, "eac": {}, "tradeoff": []}
    scores = {topology: {outcome: {"eligible": 0, "values": []} for outcome in ("correct", "incorrect")}
              for topology in constructions}
    for name in names["construction"]:
        rows = read_tasks(root / "construction" / f"{configuration_stem(name)}.csv", construction_tasks)
        result = {"metrics": correctness(rows.values()), "strata": construction_strata(rows, constructions)}
        if "input_tokens" in next(iter(rows.values())):
            result["tokens"] = token_summary(rows.values())
        collect_wgf1(rows, constructions, reference_graphs, scores)
        data["construction"][name] = result
    for groups in scores.values():
        for group in groups.values():
            group["median"] = median(group["values"])
    data["wgf1_by_outcome"] = scores

    for name in names["optimization"]:
        rows = read_tasks(root / "optimization" / f"{configuration_stem(name)}.csv", optimization_tasks)
        result = {"metrics": optimization(rows.values()),
                  "by_opportunity": {code: optimization([rows[task] for task in tasks])
                                     for code, tasks in opportunities.items()}}
        if "input_tokens" in next(iter(rows.values())):
            result["tokens"] = token_summary(rows.values())
        data["optimization"][name] = result

    data["table_4_1"] = {"rows": [
        {"category": category, "llm": name, "ca_pct": round(data["construction"][name]["metrics"]["ca"], 2),
         "osr_pct": round(data["optimization"][name]["metrics"]["osr"], 2),
         "gms_ratio": round(data["optimization"][name]["metrics"]["gms"], 3),
         "ror_pct": round(data["optimization"][name]["metrics"]["ror"], 2)}
        for category, group in LLMS.items() for name in group
    ]}

    categories = {f"{scale} LLMs": [name for name in group if not name.endswith("-SFT")]
                  for scale, group in LLMS.items()}
    categories["Fine-tuned LLMs"] = [name for name in models if name.endswith("-SFT")]
    categories["Data Preparation Agents"] = [name for name, agent, _ in agent_runs if agent in DATA_AGENTS]
    categories["General-purpose Agents"] = [name for name, agent, _ in agent_runs if agent not in DATA_AGENTS]
    data["outcomes_by_category"] = {}
    for kind, configurations in names.items():
        distributions = {}
        for category, members in categories.items():
            results = {name: data[kind][name] for name in members if name in configurations}
            if results:
                distributions[category] = outcome_distribution(results, optimization_task=kind == "optimization")
        data["outcomes_by_category"][kind] = distributions
    data["construction_by_category"] = construction_by_category(
        data["construction"], data["outcomes_by_category"]["construction"])
    data["optimization_by_category"] = optimization_by_category(
        data["optimization"], data["outcomes_by_category"]["optimization"])

    for name, agent, model in agent_runs:
        direct, assisted = (data["construction"][key] for key in (model, name))
        base_ca = Decimal(f"{direct['metrics']['ca']:.1f}")
        agent_ca = Decimal(f"{assisted['metrics']['ca']:.1f}")
        ratio = assisted["tokens"]["total"] / direct["tokens"]["total"]
        data["tradeoff"].append({"agent": agent, "backbone": model, "ca_gain_pp": float(agent_ca - base_ca),
                                 "tokens": {"total": {"ratio": ratio}}})

    for model in models:
        if not model.endswith("-SFT"):
            rows = read_tasks(root / EAC_DIRECTORY / f"{configuration_stem(model)}.csv", optimization_tasks)
            data["eac"][model] = efficiency_aware_construction(rows.values())
    ranked = sorted(data["eac"], key=lambda name: data["eac"][name]["ca"], reverse=True)[:5]
    data["eac_curves"] = [name for name in models if name in ranked]
    if {name for name, run in data["eac"].items() if run["speedups"]["initial"]} != set(ranked):
        raise ValueError("Efficiency-aware timings must cover the five highest-accuracy models")
    return data


def score_csv(path):
    """Score one run without requiring the full paper matrix."""
    rows = read_tasks(path, None).values()
    fields = next(iter(rows))
    if "outcome" not in fields:
        return efficiency_aware_construction(rows)
    metrics = optimization(rows) if "initial_seconds" in fields else correctness(rows)
    if "input_tokens" in fields:
        metrics["tokens"] = token_summary(rows)
    return metrics


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--data-dir", type=Path, default=EXPERIMENTS)
    source.add_argument("--csv", type=Path, help="Score one construction, optimization or EAC CSV")
    parser.add_argument("--output", type=Path, help="Write JSON here instead of standard output")
    args = parser.parse_args()
    metrics = score_csv(args.csv) if args.csv else summarize(args.data_dir)
    result = json.dumps(metrics, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
    if args.output:
        args.output.write_text(result, encoding="utf-8")
    else:
        print(result, end="")


if __name__ == "__main__":
    main()
