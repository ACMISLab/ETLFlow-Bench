"""Read and write experiment JSON files and export task-level CSVs."""
import csv
import json
import re
from datetime import datetime
from pathlib import Path

EXPERIMENTS = Path(__file__).resolve().parents[1] / 'data/experiments'
EAC_DIRECTORY = 'efficiency_aware_construction'
METHODS = {'direct_prompt': 'direct_prompt', 'pipeline_agent': 'Text-to-Pipeline',
           'deepprep': 'DeepPrep', 'flowetl': 'FlowETL'}
TIMES = ['initial_seconds', 'candidate_seconds', 'reference_seconds']
TOKENS = ['input_tokens', 'output_tokens']
TOKEN_MODELS = {'GPT-6-Luna', 'Claude-Haiku-5.5'}
EAC_TIMED = {'Claude-Haiku-5.5', 'GLM-5.3', 'GLM-5.3-Flash', 'Qwen3.8-Flash', 'Qwen4-Max'}


def read_json(path):
    return json.loads(Path(path).read_text(encoding='utf-8-sig'))


def save_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + '\n', encoding='utf-8')
    temporary.replace(path)


def fields(kind, method, model):
    if kind == 'construction':
        usage = method not in ('direct_prompt', 'sft_joint') or (
            method == 'direct_prompt' and model in TOKEN_MODELS | {'Gemma-4-31B-it', 'Qwen3.5-9B', 'Qwen3.8-27B'})
        return ['task_id', 'outcome', 'predicted_workflow'] + (TOKENS if usage else [])
    if kind == 'optimization':
        return ['task_id', 'outcome', *TIMES] + (TOKENS if model in TOKEN_MODELS else []) + ['predicted_workflow']
    if kind == 'eac':
        return ['task_id'] + (TIMES if model in EAC_TIMED else ['correct']) + ['predicted_workflow']
    raise ValueError(kind)


def output_paths(kind, agent, model, output=None):
    method = METHODS[agent]
    name = re.sub(r'[^\w.-]+', '-', model.split('/')[-1]).strip('-')
    if not name:
        raise ValueError('Missing model name')
    stem = f'{method}_{name}'
    stamp = datetime.now().strftime('%Y%m%d-%H%M%S-%f')
    directory = EAC_DIRECTORY if kind == 'eac' else kind
    root = output.resolve() if output else EXPERIMENTS / 'runs' / directory / f'{stem}__{stamp}'
    root.mkdir(parents=True, exist_ok=False)
    path = EXPERIMENTS / directory / f'{stem}.csv'
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        path = path.with_name(f'{stem}__{stamp}.csv')
    return root, path, fields(kind, method, name)


def export_results(root, path, columns, results):
    rows = []
    for result in results:
        if result['status'] == 'infrastructure_error' or (
                result['status'] == 'error' and not result.get('invalid_proposal')):
            continue
        row = {'task_id': result['task_id']}
        flow = root / row['task_id'] / 'workflow.json'
        if flow.is_file():
            row['predicted_workflow'] = json.dumps(read_json(flow),
                                                   ensure_ascii=False, separators=(',', ':'))
        candidate = result.get('candidate', {})
        correct = candidate.get('correct', result.get('correct', False))
        executed = candidate.get('executable', result.get('execution_success', False))
        if 'outcome' in columns:
            row['outcome'] = 'correct' if correct else 'incorrect_result' if executed else 'execution_failure'
        if 'correct' in columns:
            row['correct'] = int(correct)
        if correct and 'initial_seconds' in columns:
            for field, key in zip(TIMES, ('baseline', 'candidate', 'reference')):
                measurement = result.get(key, {})
                seconds = measurement.get('seconds')
                if measurement.get('correct') and seconds and seconds > 0:
                    row[field] = seconds
            if 'outcome' not in columns and not all(k in row for k in TIMES):
                continue  # Missing timing would turn a correct EAC result into a failure.
        if 'input_tokens' in columns:
            calls = result.get('calls', result.get('usage', []))
            if calls and all(c.get('usage_available', True) for c in calls):
                for key in TOKENS:
                    row[key] = sum(c[key] for c in calls)
        rows.append(row)
    if len(rows) != len(results):
        print(f'Excluded {len(results)-len(rows)} incomplete records. See {root}/summary.json')
    if rows:
        with path.open('x', encoding='utf-8', newline='') as handle:
            writer = csv.DictWriter(handle, fieldnames=columns)
            writer.writeheader()
            writer.writerows(rows)
        print(f'CSV: {path} ({len(rows)} tasks)')
    return len(rows)
