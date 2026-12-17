"""Run a published ETLFLowBench split with the original native agents."""
import argparse
import hashlib
import json
import os
import time
from pathlib import Path
from urllib.parse import urlsplit

from src.agents.common.execution import ExecutionRuntime, RuntimeUnavailable
from src.agents.common.budget import BudgetAccountingError
from src.agents.common.operators import contracts
from src.agents.llm import LLMClient, default_thinking_options
from src.agents.baseline.direct_prompt import DirectPromptAgent
from src.agents.baseline.pipeline_agent import NativePipelineAgent
from src.agents.baseline.flowetl import FlowETLAgent, PLANNER_PROMPT, VALIDATOR_PROMPT
from src.agents.base import PLATFORM_CONTRACT
from src.agents.baseline.deepprep import DeepPrepAgent
from src.evaluation import score, summarize, ScoringError, workflow_graph_f1
from src.results import export_results, output_paths, read_json, save_json as save

ROOT = Path(__file__).resolve().parents[1]
AGENTS = {'direct_prompt': DirectPromptAgent, 'pipeline_agent': NativePipelineAgent,
          'flowetl': FlowETLAgent, 'deepprep': DeepPrepAgent}


class RecordingClient:
    """Count every returned API response, including responses in failed attempts."""
    def __init__(self, client, directory, context=None, system_prompts=None):
        self.client, self.directory = client, Path(directory)
        self.events = []
        self.context = context
        self.context_checks = 0
        self.system_prompts = system_prompts

    def messages_for_request(self, messages):
        if not self.system_prompts:
            return messages
        system = self.system_prompts[messages[0]['content']]
        return [dict(messages[0], content=system), *messages[1:]]

    def preflight(self, messages, options):
        """Exact deployed chat-tokenizer admission; never truncate or generate text."""
        if self.context is None:
            return
        import requests
        messages = self.messages_for_request(messages)
        self.context_checks += 1
        evidence = {'stage': 'context_admission', 'generation_requested': False,
                    'policy': 'exact_chat_tokenizer_stop_without_truncation',
                    'messages_sha256': hashlib.sha256(json.dumps(messages, ensure_ascii=False,
                        sort_keys=True, separators=(',', ':')).encode()).hexdigest()}
        try:
            url = self.context['tokenize_url']
            headers = {}
            if urlsplit(url)[:2] == urlsplit(self.client.api_base)[:2]:
                headers['Authorization'] = 'Bearer ' + self.client.api_key
            response = requests.post(url, headers=headers, json={
                'model': self.client.model, 'messages': messages, 'add_generation_prompt': True,
                'chat_template_kwargs': default_thinking_options(self.client.model,
                    options.get('extra_body')).get('chat_template_kwargs', {})},
                timeout=30)
            response.raise_for_status()
            data = response.json()
            count, capacity = data['count'], data['max_model_len']
            if type(count) is not int or type(capacity) is not int or count < 0 or capacity <= 0:
                raise ValueError('Tokenizer did not return valid count and context capacity')
            if capacity != self.context['max_model_len']:
                raise ValueError('Deployed context capacity differs from frozen configuration')
            evidence.update(input_tokens=count, context_capacity=capacity, admitted=count < capacity,
                            terminal='accepted' if count < capacity else 'context_capacity_exceeded')
            if count >= capacity:
                raise RuntimeUnavailable('Context capacity exceeded before model request; no generation or truncation')
        except Exception as exc:
            evidence.setdefault('terminal', 'tokenizer_service_error')
            evidence['error'] = str(exc)
            raise RuntimeUnavailable('Context admission failed; inspect context_checks evidence') from exc
        finally:
            save(self.directory.parent/'context_checks'/f'{self.context_checks:03d}.json', evidence)

    def predict(self, messages, **options):
        messages = self.messages_for_request(messages)
        path = self.directory/f'call_{len(self.events)+1:03d}.json'
        started = time.monotonic()
        offset = len(self.client.usage_events)
        save(path, {'status':'running','messages':messages,'request_options':options})
        result = None
        error = None
        try:
            result = self.client.predict(messages, **options)
            return result
        except BaseException as exc:
            error = exc
            if not isinstance(exc, Exception):
                raise
            raise RuntimeUnavailable('Model API request failed; inspect the recorded call') from exc
        finally:
            usage = self.client.usage_events[offset:]
            event = {'input_tokens':sum(x['input_tokens'] for x in usage) if usage else (result[2] if result else 0),
                     'output_tokens':sum(x['output_tokens'] for x in usage) if usage else (result[3] if result else 0),
                     'usage_available':error is None and all(x.get('usage_available',True) for x in usage),
                     'seconds':time.monotonic()-started, 'status':'error' if error else 'complete'}
            self.events.append(event)
            save(path, {**event,'messages':messages,'request_options':options,'usage_events':usage,
                 'response':result[1] if result else None,
                 'metadata':self.client.last_response_meta if result else {},
                 'error':str(error) if error else None})


def experiment_prompts(agent):
    if agent != 'flowetl':
        return None
    # The recorded experiment used these versions of the FlowETL system messages.
    planner = PLANNER_PROMPT + """Emit one JSON object without Markdown fences, comments or code expressions outside strings.
Before writing it, trace each input stream through renames, projections and aggregations.
Append inputs must have identical field names, order and types. Join inputs must name the
direct predecessors and satisfy their catalog ordering rules. At each writer, match the
actual incoming fields to the destination names and types. If using explicit field mapping,
verify every mapped stream field exists; with implicit mapping, project only destination
columns before writing. Match reader SQL to the source database dialect and quote identifiers
accordingly. Use JSON syntax for MongoDB query parameters and the documented Hop syntax
for Formula expressions.
"""
    validator = """
You are FlowETL's independent Validator. Statically examine the proposed workflow
against the task and operator documentation. Check unique node IDs/names, acyclic
dependencies, exact operator parameter contracts, source/target bindings, referenced
columns, column order and data types. Verify that each field exists before it is used,
that joins refer to the correct input fields, and that required ordering is respected.
Report only critical syntax or logic errors that break correctness. Do not execute the
workflow or request target data. Return JSON only: {"errors":["short critical error",...]}.
An empty errors array means that the plan is syntactically and logically valid.
Every reader and writer must explicitly specify its catalog operator and native parameters.
Check SQL, connection identifiers, field mappings and destinations against public access
metadata. The executor will not supply missing readers, writers or mapping nodes.
Compare type families, not SQL/native spellings: Integer is compatible with BIGINT,
String with TEXT/VARCHAR/CHAR. Trace actual field changes through the graph before
reporting a missing field. Report a concrete failing node and reason, not a speculative
alternative transformation. If no critical error exists, return {"errors":[]} exactly;
never put success messages such as "No critical errors" inside the errors array.
The controller already enforces parameter_contract_errors. Do not repeat them. If they
show the pipeline cannot be parsed, return {"errors":[]} for your additional checks;
the controller will reject the plan using the original parse error.
Otherwise, report additional errors only when supported by the task, the actual graph
and the operator contract. For each, identify the failing node, field or parameter and
the incompatible value or stream. Do not treat an unknown layout as a proven mismatch.
For semantic checks, trace field lineage and row cardinality: an append combines rows,
whereas a join combines related records by keys. Do not invent missing filter thresholds
or reject an assumption solely because target values are unavailable.
"""
    return {PLATFORM_CONTRACT + PLANNER_PROMPT: PLATFORM_CONTRACT + planner,
            PLATFORM_CONTRACT + VALIDATOR_PROMPT: PLATFORM_CONTRACT + validator}


def construction_task(folder):
    task = read_json(folder / 'task.json')
    task['_directory'] = str(folder)
    if task['task_id'] != folder.name:
        raise ValueError('Mismatched task ID')
    map_mysql = not task.get('preserve_mysql_varchar') and all(
        s['storage_type'] == 'mysql' for s in task['source_schema'])
    for table in task['source_schema'] + task['target_schema']:
        columns = table['columns']
        if map_mysql:
            unsafe = any(len(c['name']) > 64 or c.get('stream_name', c['name']) != c['name'] for c in columns)
            table['column_binding'] = [
                dict(logical_name=c['name'], physical_name=f'parrot_field_{i:04d}' if unsafe else c['name'],
                     stream_name=c.get('stream_name', c['name']), logical_type=c['type'],
                     physical_type='LONGTEXT' if c['type'].upper().startswith(('VARCHAR(', 'CHAR(')) else c['type'])
                for i, c in enumerate(columns, 1)]
        if table.get('storage_type') == 'mongodb':
            table['physical_field_mapping'] = {c['name']: f'field_{i:05d}' for i, c in enumerate(columns)}
            table['mongo_integer_read_policy'] = 'aggregation_string_then_hop_int64'
        if table.get('storage_type') == 'csv':
            archive = table['csv']
            table['csv_header_present'] = archive['has_header']
            table['csv_field_order'] = archive.get('field_order', [c['name'] for c in columns])
    return task


def run(args):
    dataset = args.dataset.resolve()
    split = dataset / 'splits/test.jsonl'
    allowed = [json.loads(line)['task_id'] for line in split.read_text(encoding='utf-8-sig').splitlines()]
    ids = args.task_id or allowed
    if not ids or len(ids) != len(set(ids)) or not set(ids) <= set(allowed):
        raise ValueError('Invalid task selection')
    agent_name = args.agent
    prompts = experiment_prompts(agent_name)
    config = read_json(args.llm_config)
    context = config['context']
    if not context.get('tokenize_url') or context.get('max_model_len', 0) <= 0:
        raise ValueError('Expected tokenize_url and a positive max_model_len')
    key = os.environ[config['api_key_env']] if config.get('api_key_env') else config['api_key']
    client = LLMClient(config['model'], api_base=config['api_base'], api_key=key)
    options = {'temperature': 1, 'timeout': 900, **config.get('options', {}), 'max_retries': 1}
    if options.pop('max_tokens', None) is not None:
        raise ValueError('The original agents run without an output token limit')
    options['extra_body'] = default_thinking_options(config['model'], options.get('extra_body'))
    root, csv_path, columns = output_paths('construction', agent_name, config['model'], args.output)
    operators = list(contracts().values())
    save(root / 'manifest.json', {'agent': agent_name, 'model': config['model'], 'task_ids': ids,
         'dataset': str(dataset), 'model_options': options, 'context_policy': context, 'csv': str(csv_path)})
    save(root / 'operator_context.json', operators)
    results = []
    for ident in ids:
        folder = root / ident
        result = {'agent': agent_name, 'task_id': ident, 'status': 'running', 'correct': False, 'execution_success': False}
        save(folder / 'state.json', result)
        recorder = RecordingClient(client, folder / 'llm_calls', context, prompts)
        runtime, started = None, None
        agent = None
        try:
            task = construction_task(dataset / 'tasks' / ident)
            runtime = ExecutionRuntime(args.platform_config, folder / 'runtime', args.database_config)
            bound = runtime.prepare(task)
            bound['business_requirements_mode'] = True
            agent = AGENTS[agent_name](client=recorder, catalog=operators, observe=runtime.observe,
                                       llm_options=options, max_tokens=None, max_total_tokens=None)
            started = time.monotonic()
            answer = agent.build_workflow(bound)
            result['agent_seconds'] = time.monotonic() - started
            save(folder / 'agent_output.json', answer)
            result['agent_status'] = answer['status']
            result['budget'] = answer.get('budget')
            flow = answer['workflow']
            save(folder / 'workflow.json', flow)
            if answer['status'] == 'invalid_workflow' or (
                answer['status'].endswith('budget_exhausted') and answer['status'] != 'attempt_budget_exhausted'
            ):
                result['status'] = 'invalid_workflow' if answer['status'] == 'invalid_workflow' else 'budget_exhausted'
                save(folder / 'rejected_workflow.json', flow)
            else:
                last = getattr(runtime, 'last_result', None)
                observation = (last['observation'] if last and last['final'] and last['workflow'] == flow
                               else runtime.observe(flow, final=True))
                save(folder / 'final_execution.json', observation)
                result.update(status='complete', execution_success=bool(observation.get('success')),
                              schema_match=observation.get('schema_match'), error=observation.get('error'))
                if observation.get('success'):
                    actual = observation['output_tables']
                    save(folder / 'actual_tables.json', actual)
                    comparison = score(task, actual)
                    save(folder / 'score.json', comparison)
                    result['correct'] = comparison['correct']
                    reference = read_json(dataset / 'tasks' / ident / 'workflow.json')
                    result.update(workflow_graph_f1(flow, reference))
        except KeyboardInterrupt:
            save(folder / 'interrupted.json', {'status': 'interrupted', 'calls': recorder.events})
            raise
        except Exception as error:
            result.update(status='infrastructure_error' if isinstance(error, (RuntimeUnavailable, BudgetAccountingError, ScoringError)) or started is None else 'method_error',
                          error_type=type(error).__name__, error=str(error))
        finally:
            if runtime:
                result['unresolved_execution'] = runtime.unresolved
                try:
                    runtime.close()
                except Exception as error:
                    result['cleanup_error'] = type(error).__name__
                    save(folder / 'cleanup_error.json', {'error_type': type(error).__name__})
        if started is not None:
            result.setdefault('agent_seconds', time.monotonic() - started)
        result['calls'] = recorder.events
        result.update(input_tokens=sum(c['input_tokens'] for c in recorder.events if c['usage_available']),
                      output_tokens=sum(c['output_tokens'] for c in recorder.events if c['usage_available']),
                      llm_calls=len(recorder.events), usage_complete=all(c['usage_available'] for c in recorder.events))
        save(folder / 'result.json', result)
        results.append(result)
        save(root / 'summary.json', summarize(results, planned=len(ids)))
        print(json.dumps({k: v for k, v in result.items() if k not in ('calls', 'budget', 'error')}, ensure_ascii=False), flush=True)
        if result.get('unresolved_execution'):
            break
    summary = summarize(results, planned=len(ids))
    summary['exported'] = export_results(root, csv_path, columns, results)
    save(root / 'summary.json', summary)
    return summary


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dataset', type=Path, default=ROOT / 'data/benchmarks/workflow_construction')
    parser.add_argument('--agent', required=True, choices=AGENTS)
    parser.add_argument('--task-id', action='append')
    parser.add_argument('--output', type=Path, help='New directory for detailed execution records')
    for name in ('llm-config', 'platform-config', 'database-config'):
        parser.add_argument('--' + name, type=Path, required=True)
    summary = run(parser.parse_args())
    raise SystemExit(int(not summary['is_final'] or summary['infrastructure_failures'] > 0))
