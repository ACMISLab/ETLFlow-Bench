"""Optimize a supplied workflow with the original single-proposal prompt."""
from __future__ import annotations

import argparse
from copy import deepcopy
import hashlib
import json
import math
import os
from pathlib import Path
import re
import statistics
import time
import traceback

from src.agents.base import dumps, validate_workflow
from src.agents.baseline.direct_prompt import DirectPromptAgent
from src.agents.common.operators import catalog_for_prompt, contracts
from src.results import export_results, output_paths, read_json, save_json as save

# SelectMetadataChange's constructor uses false for both flags; unset string
# conversion options are serialized as empty native XML values.
META_DEFAULTS = {'date_format_lenient': False, 'lenient_string_to_number': False,
                 **dict.fromkeys(('storage_type', 'conversion_mask', 'date_format_locale',
                    'date_format_timezone', 'decimal_symbol', 'grouping_symbol', 'currency_symbol', 'encoding'), '')}


class DirectPromptOptimizeAgent(DirectPromptAgent):
    name = "direct_prompt_optimize"
    prompt = DirectPromptAgent.prompt + "Consider the workflow's execution efficiency while preserving the required result.\n"


PROMPT = """Edit the verified Apache Hop initial_workflow to reduce engine time while
preserving the complete target result. Start from that workflow. Make the smallest
local change that removes expensive work. Copy unchanged nodes, parameters and edges
exactly. Copy all source readers and the target writer unchanged, including SQL,
MongoDB queries and field mappings, file settings, names and storage bindings.
Do not read targets or private reference data, hard-code results, or limit rows.

Before returning, check every edited edge and its adjacent operators. Edges use
node_id. Named input parameters use the node_name of the immediate predecessor,
not the name of an earlier reader or of a removed step. If you bypass or replace a
node, update both the edge and every affected named input. Respect each operator's
input count. Append has exactly two inputs, named by head_name and tail_name, with
the same field layout and types. A unary transform or writer has exactly one input.
Preserve required join sorting, key order and compatible key types. Verify that the
writer receives the required field names and types and the same rows, including
duplicates, NULLs and any required choice of surviving rows.

Return one JSON object with exactly node and edges, containing the full workflow.
Each node has node_id, node_name, operation_id, operation_name and params. Each edge
has edge_id, source_node_id and target_node_id. Include all required parameters in
the operator contracts. Do not output Markdown, an explanation, or a patch.
"""


def artifact(root, relative):
    root = Path(root).resolve()
    path = (root / relative).resolve()
    if not path.is_relative_to(root) or not path.is_file():
        raise ValueError(f'Invalid task artifact: {relative}')
    return path


def digest(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def parse_proposal(content):
    """Extract an unambiguous workflow from a model reply without editing the graph."""
    if not isinstance(content, str) or not content.strip():
        raise ValueError('LLM returned empty text')

    def object_from_pairs(pairs):
        result = {}
        for key, value in pairs:
            if key in result and dumps(result[key]) != dumps(value):
                raise ValueError(f'Conflicting duplicate JSON key: {key}')
            result[key] = value
        return result

    def dumps(value):
        return json.dumps(value, sort_keys=True, ensure_ascii=False)

    def reject_constant(value):
        raise ValueError(f'Non-JSON numeric constant: {value}')

    content = content.strip()
    fenced = re.fullmatch(r'```json[ \t]*\r?\n(.*?)\r?\n```', content, re.I | re.S)
    if fenced:
        content = fenced[1].strip()

    decoder = json.JSONDecoder(object_pairs_hook=object_from_pairs, parse_constant=reject_constant)
    opener = re.compile(r'[\[{]')
    workflow_opener = re.compile(r'\{\s*"(?:node|edges)"\s*:')
    start = opener.search(content)
    workflow = None
    syntax_error = None
    while start:
        try:
            candidate, end = decoder.raw_decode(content, start.start())
        except json.JSONDecodeError as error:
            if syntax_error is None:
                syntax_error = error
            # A broken fragment can sit beside a complete copy in the same reply.
            start = workflow_opener.search(content, start.start() + 1)
            continue
        if not isinstance(candidate, dict):
            raise ValueError('LLM JSON top level must be an object')
        if start.start() == 0 and end == len(content):
            return candidate
        if set(candidate) != {'node', 'edges'} or not all(isinstance(v, list) for v in candidate.values()):
            raise ValueError('Embedded JSON must contain exactly node and edges arrays')
        if workflow is not None and dumps(candidate) != dumps(workflow):
            raise ValueError('LLM returned multiple different workflow objects')
        workflow = candidate
        start = opener.search(content, end)
    if workflow is None:
        if syntax_error is not None:
            raise syntax_error
        raise ValueError('LLM returned no JSON object')
    return workflow


def matches_reader(node, source):
    op, params = node['operation_id'], node['params']
    name, kind = source['table_name'], source['storage_type']
    if op == 'tableinput' and kind in ('mysql', 'postgresql'):
        return re.search(r'(?<!\w)' + re.escape(name) + r'(?!\w)', params['sql'])
    if op == 'mongodbinput' and kind == 'mongodb':
        return params['collection'] == name
    if op == 'csvinput' and kind == 'csv':
        return Path(params['filename']).stem == name
    if op == 'jsoninput' and kind == 'json':
        return any(Path(f['name']).stem == name for f in params['file']['fileObject'])
    return False


def prepare_task(package):
    task = read_json(package / 'task.json')
    if task['task_id'] != package.name:
        raise ValueError('Mismatched task ID')
    task['target_schema'] = [{'table_id': 'target', 'columns': task['target_columns']}]
    sources = []
    for index, source in enumerate(task['source_tables']):
        reader, = [n for n in task['initial_workflow']['node'] if matches_reader(n, source)]
        params = reader['params']
        kind = source['storage_type']
        filename = source['table_name'] + '.csv'
        artifact(package / 'source_tables', filename)
        metadata = dict(source, table_id=f'source_{index}',
                        csv={'file_name': filename, 'encoding': 'native_csv' if kind == 'csv' else 'typed_csv_v1'})
        if kind == 'csv':
            metadata['csv_header_present'] = params['header']
            metadata['csv_field_order'] = [f['name'] for f in params['fields']['field']]
        if kind == 'mongodb':
            metadata['mongo_integer_read_policy'] = 'aggregation_string_then_hop_int64'
            metadata['physical_field_mapping'] = {f['field_name']: f['field_path']
                                                  for f in params['mongo_fields']['mongo_field']}
        sources.append(metadata)
    return task, {'task_id': task['task_id'], '_directory': str(package),
                  'source_schema': sources, 'target_schema': task['target_schema']}


def adapt_workflow(flow):
    """Apply the execution platform's defaults to a private copy of a published graph."""
    definitions = contracts()
    for node in flow['node']:
        op, params = node['operation_id'], node['params']
        definition = definitions[op]
        for spec in definition['parameters']:
            key = spec['name']
            if key not in params and 'default' in spec:
                params[key] = deepcopy(spec['default'])
        if op == 'selectvalues':
            for field in params['fields'].get('meta', []):
                for key, value in META_DEFAULTS.items():
                    field.setdefault(key, value)
        if op == 'calculator':
            for calculation in params['calculation']:
                if calculation['calc_type'] == 'A + B':
                    calculation['calc_type'] = 'ADD'

    # Old implicit fan-in becomes an explicit concatenation with the same edge
    # order. Java multi-input programs are not rewritten mechanically.
    for node in list(flow['node']):
        incoming = [e for e in flow['edges'] if e['target_node_id'] == node['node_id']]
        if len(incoming) <= 1 or definitions[node['operation_id']]['graph']['input_count'] != 1:
            continue
        if node['operation_id'] == 'userdefinedjavaclass':
            continue
        by_id = {n['node_id']: n for n in flow['node']}
        previous = incoming[0]['source_node_id']
        flow['edges'] = [e for e in flow['edges'] if e not in incoming]
        for i, edge in enumerate(incoming[1:], 1):
            ident = f'sft_append_{node["node_id"]}_{i}'
            if ident in by_id:
                raise ValueError('Migration node ID collision')
            added = {'node_id': ident, 'node_name': ident, 'operation_id': 'append', 'operation_name': 'Append',
                     'params': {'head_name': by_id[previous]['node_name'],
                                'tail_name': by_id[edge['source_node_id']]['node_name'], 'distribute': True}}
            flow['node'].append(added)
            by_id[ident] = added
            for suffix, parent in (('head', previous), ('tail', edge['source_node_id'])):
                flow['edges'].append({'edge_id': ident+'_'+suffix, 'source_node_id': parent, 'target_node_id': ident})
            previous = ident
        flow['edges'].append({'edge_id': previous+'_out', 'source_node_id': previous, 'target_node_id': node['node_id']})
    validate_workflow(flow, {})


def bind_workflow(workflow, task, public):
    """Migrate a published graph, then bind isolated reader/writer addresses."""
    flow = deepcopy(workflow)
    if task['task_id'] == 'task_01491_1':
        # Both published graphs rely on MySQL casting prestige from String to INT.
        # Make that conversion explicit after the join.
        project = next(node for node in flow['node'] if node['node_id'] == 'project_1')
        project['params']['fields'].setdefault('meta', []).append(
            {'name': 'prestige', 'rename': '', 'type': 'Integer', 'length': -1, 'precision': -1})
    adapt_workflow(flow)
    for source, bound in zip(task['source_tables'], public['source_tables']):
        node, = [n for n in flow['node'] if matches_reader(n, source)]
        params, access = node['params'], bound['access']
        kind = source['storage_type']
        if kind in {'mysql', 'postgresql'}:
            name = source['table_name']
            params['sql'], count = re.subn(r'(?<![\w])' + re.escape(name) + r'(?![\w])',
                                           access['table'], params['sql'])
            if not count:
                raise ValueError('Published reader does not reference its source')
            params['connection'] = access['connection']
        elif kind == 'mongodb':
            params.update(connection=access['connection'], collection=access['collection'])
        elif kind == 'csv':
            params['filename'] = access['path']
        elif kind == 'json':
            files = params['file']['fileObject']
            if len(files) != 1:
                raise ValueError('Expected one assigned file per JSON source')
            files[0]['name'] = access['path']
    target = public['target_schema'][0]['access']
    writers = [n for n in flow['node'] if n['operation_id'] == 'tableoutput']
    if len(writers) != 1:
        raise ValueError('Expected one published writer')
    writers[0]['params'].update(connection=target['connection'], table=target['table'], schema='')
    return flow


def measure(runtime, flow, task, package, directory):
    from src.evaluation import read_csv, compare_results
    observation = runtime.observe(flow, final=True)
    result = {'executable': observation['success'], 'correct': False, 'seconds': None,
              'stage': observation['stage']}
    if observation.get('error'):
        result['error'] = observation['error']
    execution_path = runtime.directory / 'executions' / f'{runtime.observation_number:03d}' / 'execution.json'
    if execution_path.exists():
        execution = read_json(execution_path)
        seconds = execution.get('duration_seconds')
        if isinstance(seconds, (int, float)) and math.isfinite(seconds) and seconds > 0:
            result['seconds'] = seconds
        result['execution_id'] = execution.get('execution_id')
    if observation['success']:
        fields, rows = read_csv(artifact(package, 'expected_tables/target_01.csv'))
        actual = observation['output_tables']['target']
        if actual['row_count'] != len(actual['rows']):
            raise ValueError('Incomplete actual target result')
        check = compare_results(fields, rows, actual,
                                [(c['name'], c['type']) for c in task['target_schema'][0]['columns']])
        result.update(comparison=check, correct=bool(observation['schema_match'] and check['row_multiset_match']))
        if check['row_multiset_match'] and not observation['schema_match']:
            result['schema_checks'] = observation['schema_checks']
            result['writer_input_schema'] = observation['observations'][0]['schema']
    save(directory / 'measurement.json', result)
    return result


def published_target_cast(flow, result):
    """Make a legacy writer's implicit text and numeric casts explicit."""
    checks = result.get('schema_checks', [])
    if (not result.get('comparison', {}).get('row_multiset_match') or len(checks) != 1
            or not checks[0]['type_mismatches']):
        return None
    check = checks[0]
    if sorted(check['actual_fields']) != sorted(check['expected_fields']):
        return None
    names = {c['name'].strip('`'): c['name'] for c in result['writer_input_schema']}
    conversions = []
    for mismatch in check['type_mismatches']:
        actual = str(mismatch['actual_type']).lower()
        sql = mismatch['target_type'].upper()
        text_input = actual in {'string', 'text', 'varchar'}
        if text_input and sql.startswith(('INT', 'BIGINT', 'SMALLINT', 'TINYINT')):
            operation = 'Integer'
        elif text_input and sql.startswith(('DOUBLE', 'FLOAT', 'REAL')):
            operation = 'Number'
        elif text_input and sql.startswith(('DECIMAL', 'NUMERIC')):
            operation = 'BigNumber'
        elif actual in {'integer', 'int', 'bigint', 'long'} and sql.startswith(('CHAR', 'VARCHAR', 'TEXT')):
            operation = 'String'
        else:
            return None
        conversions.append({'name': names[mismatch['field']], 'rename': '', 'type': operation,
                            'length': -1, 'precision': -1, **META_DEFAULTS})
    adjusted = deepcopy(flow)
    writer = next(n for n in adjusted['node'] if n['operation_id'] == 'tableoutput')
    incoming, = (e for e in adjusted['edges'] if e['target_node_id'] == writer['node_id'])
    ident = 'published_target_cast'
    if any(n['node_id'] == ident or n['node_name'] == ident for n in adjusted['node']):
        raise ValueError('Published target cast node already exists')
    adjusted['node'].append({'node_id': ident, 'node_name': ident, 'operation_id': 'selectvalues',
                             'operation_name': 'SelectValues',
                             'params': {'distribute': True, 'fields': {'select_unspecified': True,
                                                                     'field': [], 'meta': conversions}}})
    incoming['target_node_id'] = ident
    adjusted['edges'].append({'edge_id': ident + '_out', 'source_node_id': ident,
                              'target_node_id': writer['node_id']})
    return adjusted


def measure_published(runtime, flow, task, package, directory):
    result = measure(runtime, flow, task, package, directory)
    adjusted = published_target_cast(flow, result)
    if adjusted is None:
        return flow, result
    save(directory / 'before_target_cast.json', result)
    rematched = measure(runtime, adjusted, task, package, directory)
    rematched['published_target_cast'] = True
    save(directory / 'measurement.json', rematched)
    return adjusted, rematched


def confirmed_execution_timeout(directory, error):
    """Classify an elapsed engine deadline only with a matching terminal stop."""
    deadline = re.search(r'Workflow execution did not finish within ([0-9.]+) seconds; execution_id=([^,\s]+)', error)
    if not deadline or not (directory / 'infrastructure_error.json').is_file() or not (directory / 'stop.json').is_file():
        return None
    failure = read_json(directory / 'infrastructure_error.json')
    stop = read_json(directory / 'stop.json')
    if (failure.get('unresolved') is not False
            or failure.get('error_type') not in {'ExecutionDeadlineExceeded', 'TimeoutError'}
            or stop.get('success') is not True or stop.get('terminal_confirmed') is not True
            or stop.get('stop_confirmed') is not True or stop.get('execution_id') != deadline[2]):
        return None
    return {'executable': False, 'correct': False, 'seconds': None, 'stage': 'execution_timeout',
            'execution_id': deadline[2], 'timeout_seconds': float(deadline[1])}


def measure_candidate(runtime, flow, task, package, directory):
    from src.agents.common.execution import RuntimeUnavailable
    try:
        return measure(runtime, flow, task, package, directory)
    except RuntimeUnavailable as exc:
        execution = runtime.directory / 'executions' / f'{runtime.observation_number:03d}'
        timeout = confirmed_execution_timeout(execution, str(exc.__cause__))
        if runtime.unresolved or timeout is None:
            raise
        save(directory / 'measurement.json', timeout)
        return timeout


def structure_signature(flow):
    """Represent the directed workflow graph by node ID, operator type and edges."""
    return (sorted((node['node_id'], node['operation_id']) for node in flow['node']),
            sorted((edge['source_node_id'], edge['target_node_id']) for edge in flow['edges']))


def compare_reference(reference, candidate, invalid_proposal):
    """Return (beats_reference, reference time / candidate time) where measurable."""
    if not reference['correct'] or reference['seconds'] is None:
        return None, None
    if candidate is None:
        return (False if invalid_proposal else None), None
    if not candidate['correct']:
        return False, None
    if candidate['seconds'] is None:
        return None, None
    return candidate['seconds'] < reference['seconds'], reference['seconds'] / candidate['seconds']


def summarize(results, planned):
    ratios = [r['speedup'] for r in results if r.get('speedup') is not None]
    improved = sum(r.get('improved', False) for r in results)
    structural_improved = sum(bool(r.get('improved') and r.get('structure_changed')) for r in results)
    reference_comparable = sum(r.get('beats_reference') is not None for r in results)
    reference_beaten = sum(r.get('beats_reference') is True for r in results)
    return {'planned': planned, 'completed': len(results), 'is_final': len(results) == planned,
            'correct': sum(r.get('candidate', {}).get('correct', False) for r in results),
            'improved': improved, 'optimization_success_rate': improved / planned,
            'structural_improved': structural_improved,
            'structural_optimization_success_rate': structural_improved / planned,
            'reference_comparable': reference_comparable, 'reference_beaten': reference_beaten,
            'reference_beat_rate': reference_beaten / reference_comparable if reference_comparable else None,
            'failures': sum(r['status'] != 'complete' for r in results),
            'geometric_mean_speedup': statistics.geometric_mean(ratios) if ratios else None,
            'timing_scope': 'platform_pipeline_engine_only', 'results': results}


def task_selection(args):
    dataset = args.dataset.resolve()
    split = None if args.task_id else args.task_list or dataset / 'splits/test.jsonl'
    ids = args.task_id or [json.loads(line)['task_id'] for line in
                          split.read_text(encoding='utf-8-sig').splitlines() if line.strip()]
    if args.limit is not None:
        if args.limit < 1:
            raise ValueError('--limit must be positive')
        ids = ids[:args.limit]
    if not ids or len(set(ids)) != len(ids) or any(not re.fullmatch(r'task_\d+_\d+', i) for i in ids):
        raise ValueError('Empty, duplicate or invalid task selection')
    for ident in ids:
        artifact(dataset, f'tasks/{ident}/task.json')
    return ids, split


def propose(client, options, public, task, initial, folder, result, eac):
    operators = list(contracts().values())
    if eac:
        from src.run import RecordingClient
        agent = DirectPromptOptimizeAgent(RecordingClient(client, folder / 'llm_calls'),
                                          operators, None, llm_options=options)
        requirements = task['instruction'].partition('\n\nTarget requirements:\n')[2].strip()
        if not requirements:
            raise ValueError('Missing EAC target requirements')
        answer = agent.generate_workflow(public, target_requirements=requirements)
        save(folder / 'agent_output.json', answer)
        if answer['status'] != 'generated':
            result['invalid_proposal'] = True
            raise ValueError(answer['status'])
        return answer['workflow']
    for source in public['source_tables']:
        source.pop('sample_values', None)
    public.update(task_id=task['task_id'], instruction=task['instruction'], initial_workflow=initial)
    messages = [{'role': 'system', 'content': PROMPT + '\nOPERATOR_CATALOG\n' + dumps(catalog_for_prompt(operators))},
                {'role': 'user', 'content': dumps(public)}]
    save(folder / 'request.json', {'messages': messages, 'options': options})
    response = client.predict(messages, **options)
    save(folder / 'response.json', {'message': response[1], 'metadata': client.last_response_meta})
    try:
        return parse_proposal(response[0])
    except ValueError:
        result['invalid_proposal'] = True
        raise


def run(args):
    from src.agents.llm import LLMClient, default_thinking_options
    from src.agents.common.execution import ExecutionRuntime, RuntimeUnavailable

    dataset = args.dataset.resolve()
    ids, split = task_selection(args)
    config = read_json(args.llm_config)
    model = config['model']
    key = os.environ[config['api_key_env']] if config.get('api_key_env') else config['api_key']
    options = {'temperature': 0, 'timeout': 900, 'max_retries': 1, **config.get('options', {})}
    options['extra_body'] = default_thinking_options(model, options.get('extra_body'))
    client = LLMClient(model, api_base=config['api_base'], api_key=key)
    kind = 'eac' if args.eac else 'optimization'
    root, csv_path, columns = output_paths(kind, 'direct_prompt', model, args.output)
    metadata = {'api_base': config['api_base'], 'options': options, 'protocol': kind, 'csv': str(csv_path)}
    save(root / 'run.json', {'model': model, 'task_ids': ids, 'dataset': str(dataset),
         'code_sha256': digest(__file__), 'reference_timing': 'same_runtime_after_candidate', **metadata})
    results = []
    for ident in ids:
        folder, package = root / ident, dataset / 'tasks' / ident
        result = {'task_id': ident, 'status': 'running', 'speedup': None, 'improved': False,
                  'structure_changed': None, 'beats_reference': None, 'reference_speedup': None}
        runtime = None
        started = time.monotonic()
        try:
            print(f'{ident}: preparing full native sources', flush=True)
            task, adapted = prepare_task(package)
            runtime = ExecutionRuntime(args.platform_config, folder / 'runtime', args.database_config)
            public = runtime._prepare(adapted)
            runtime.original_targets = {'target': adapted['target_schema'][0]}
            initial = bind_workflow(task['initial_workflow'], task, public)
            print(f'{ident}: measuring initial workflow', flush=True)
            initial, result['baseline'] = measure_published(runtime, initial, task, package, folder / 'baseline')
            save(folder / 'initial_workflow.json', initial)
            if not result['baseline']['correct']:
                raise RuntimeUnavailable('Initial workflow failed independent correctness check')
            called = time.monotonic()
            offset = len(client.usage_events)
            try:
                flow = propose(client, options, public, task, initial, folder, result, args.eac)
            finally:
                result['model_seconds'] = time.monotonic() - called
                result['usage'] = client.usage_events[offset:]
            save(folder / 'workflow.json', flow)
            print(f'{ident}: measuring proposed workflow', flush=True)
            candidate = measure_candidate(runtime, flow, task, package, folder / 'candidate')
            result['candidate'] = candidate
            baseline = result['baseline']
            if candidate['executable']:
                result['structure_changed'] = structure_signature(initial) != structure_signature(flow)
            if candidate['correct'] and baseline['seconds'] and candidate['seconds']:
                result.update(speedup=baseline['seconds'] / candidate['seconds'],
                              improved=candidate['seconds'] < baseline['seconds'])
            result['status'] = ('incorrect' if not candidate['correct'] else
                                'timing_unavailable' if result['speedup'] is None else 'complete')
        except Exception as exc:
            result.update(status='infrastructure_error' if isinstance(exc, RuntimeUnavailable) else 'error',
                          error=f'{type(exc).__name__}: {str(exc).replace(key, "[REDACTED]") if key else exc}')
            trace = traceback.format_exc()
            save(folder / 'error.json', {'traceback': trace.replace(key, '[REDACTED]') if key else trace})
        finally:
            try:
                if (result['status'] != 'running' and result.get('baseline', {}).get('correct')
                        and not runtime.unresolved):
                    reference_started = time.monotonic()
                    try:
                        reference_flow = bind_workflow(read_json(package / 'workflow.json'), task, public)
                        print(f'{ident}: measuring private reference workflow', flush=True)
                        reference_flow, result['reference'] = measure_published(
                            runtime, reference_flow, task, package, folder / 'reference')
                        save(folder / 'reference_workflow.json', reference_flow)
                        result['beats_reference'], result['reference_speedup'] = compare_reference(
                            result['reference'], result.get('candidate'), result.get('invalid_proposal', False))
                    except Exception as exc:
                        message = str(exc).replace(key, '[REDACTED]') if key else str(exc)
                        result['reference_error'] = f'{type(exc).__name__}: {message}'
                    finally:
                        result['reference_wall_seconds'] = time.monotonic() - reference_started
            finally:
                if runtime is not None:
                    runtime.close()
            result['total_seconds'] = time.monotonic() - started - result.get('reference_wall_seconds', 0)
            save(folder / 'result.json', result)
            results.append(result)
            save(root / 'summary.json', summarize(results, len(ids)))
            print(f'{ident}: {result["status"]}; speedup={result["speedup"]}; '
                  f'beats_reference={result["beats_reference"]}', flush=True)
        if runtime is not None and runtime.unresolved:
            break
    summary = summarize(results, len(ids))
    summary['exported'] = export_results(root, csv_path, columns, results)
    save(root / 'summary.json', summary)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dataset', type=Path, default=Path(__file__).resolve().parents[1] / 'data/benchmarks/workflow_optimization')
    parser.add_argument('--llm-config', required=True, type=Path)
    parser.add_argument('--platform-config', required=True, type=Path)
    parser.add_argument('--database-config', required=True, type=Path)
    parser.add_argument('--output', type=Path, help='New directory for detailed execution records')
    parser.add_argument('--eac', action='store_true', help='Construct with an efficiency objective, hiding the initial workflow')
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument('--task-id', action='append')
    selection.add_argument('--task-list', type=Path)
    parser.add_argument('--limit', type=int)
    result = run(parser.parse_args())
    print(json.dumps({k: v for k, v in result.items() if k != 'results'}, ensure_ascii=False))
    return 0 if result['is_final'] and not result['failures'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
