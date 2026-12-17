"""Local-only native ETL execution, isolated resources, and gold-free observations."""
from __future__ import annotations

from copy import deepcopy
from graphlib import TopologicalSorter
import hashlib
import json
from pathlib import Path
import re
import uuid

from src.agents.base import column_samples, validate_workflow
from src.agents.common.access import validate_access, validate_native_io
from src.agents.common.feedback import error_feedback, execution_details, graph_diagnostics, input_stream_evidence
from src.agents.common.operators import ContractError, workflow_contract_errors
from src.benchmark.prep2etl.storage import (
    LocalDatabase, bindings, compare_source_roundtrip, physical_metadata, restore_source,
)
from src.benchmark.prep2etl.tasks import read_source, source_archive
from src.operations_local.etl_platform import ETLPlatform, ExecutionDeadlineExceeded, _require_success, _UdiApiError
from src.operations_local.isolation import validate_config
from src.results import read_json, save_json as save


class RuntimeUnavailable(RuntimeError):
    """Infrastructure failure, distinct from an invalid proposed workflow."""


def submission_integrity(flow, native):
    """Compare authored semantics with the actual native request, without editing either."""
    pipeline = native['pipeline']
    transforms = pipeline['transform']
    by_name = {n['name']: n for n in transforms}
    names = {n['node_id']: n['node_name'] for n in flow['node']}
    if len(by_name) != len(transforms) or set(by_name) != set(names.values()):
        raise RuntimeUnavailable('Native submission changed the node set')
    error_routes = {e['source_transform']: e['target_transform']
                    for e in pipeline.get('transform_error_handling', {}).get('error', [])}
    expected, actual = [], []
    for node in flow['node']:
        sent = by_name[node['node_name']]
        expected.append({'name': node['node_name'], 'type': node['operation_name'], 'params': node['params']})
        values = {key: error_routes.get(sent['name']) if key == 'error_target' else sent.get(key)
                  for key in node['params']}
        if any(key not in sent for key in node['params'] if key != 'error_target'):
            raise RuntimeUnavailable('Native submission dropped an authored parameter')
        actual.append({'name': sent['name'], 'type': sent['type'], 'params': values})
    wanted_edges = [(names[e['source_node_id']], names[e['target_node_id']]) for e in flow['edges']]
    sent_edges = [(e['from'], e['to']) for e in pipeline['order'] if e.get('enabled') is True]
    def digest(nodes, edges):
        return hashlib.sha256(json.dumps({'nodes': nodes, 'edges': edges}, sort_keys=True,
            ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()
    wanted, received = digest(expected, wanted_edges), digest(actual, sent_edges)
    if wanted != received:
        raise RuntimeUnavailable('Native submission changed authored parameters, operators or edges')
    return {'authored_canonical_sha256': wanted, 'submitted_canonical_sha256': received,
            'authored_semantics_unchanged': True}


def _observation_infrastructure_error(exc):
    if isinstance(exc, (RuntimeUnavailable, TimeoutError, ConnectionError)):
        return True
    if isinstance(exc, _UdiApiError):
        if getattr(exc, 'error_category', None):
            return True
        if (getattr(exc, 'http_status', None) == 200
                and getattr(exc, 'method', None) == 'POST'
                and getattr(exc, 'endpoint', None) == '/pipeline/save'
                and str(exc).strip().startswith(('请移除sql语句中的非查询语句',
                                                 'Expected one read-only SELECT query:'))):
            return False  # Known workflow validation rejection, not a service failure.
        payload = getattr(exc, 'payload', None)
        if isinstance(payload, dict) and payload.get('status') is False:
            return False  # A completed preview returned a concrete engine failure.
        http = getattr(exc, 'http_status', None)
        return (http is None or http in {401, 403, 408, 429} or http >= 500
                or isinstance(exc.status, int) and exc.status >= 500)
    return False




def schema_check(actual, expected):
    """Compare real upstream metadata, never a pre-created destination schema."""
    names = [str(c.get('name', '')).strip('`') for c in actual]
    expected_names = [c['name'] for c in expected]
    mismatches = []
    actual_by_name = dict(zip(names, actual))
    for want in expected:
        got = actual_by_name.get(want['name'])
        if got is None:
            continue
        raw = str(got.get('type', '')).lower().replace(' ', '')
        sql = want['type'].upper()
        if sql.startswith(('INT', 'BIGINT', 'SMALLINT', 'TINYINT')):
            ok = raw in {'integer', 'int', 'bigint', 'long', 'bignumber', 'decimal'}
        elif sql.startswith(('DOUBLE', 'FLOAT', 'REAL', 'DECIMAL', 'NUMERIC')):
            ok = raw in {'integer', 'number', 'bignumber', 'double', 'float', 'decimal', 'numeric'}
        elif sql.startswith(('DATE', 'TIME')):
            ok = raw in {'date', 'timestamp'}
        elif sql.startswith('BOOL'):
            ok = raw == 'boolean'
        else:
            ok = raw in {'string', 'text', 'varchar'}
        if not ok:
            mismatches.append({'field': want['name'], 'actual_type': got.get('type'), 'target_type': want['type']})
    return {'match': (len(names) == len(set(names)) and
                     len(expected_names) == len(set(expected_names)) and
                     set(names) == set(expected_names) and not mismatches),
            'actual_fields': names, 'expected_fields': expected_names, 'type_mismatches': mismatches}


def physical_columns(table):
    """Preserve explicitly published MySQL types, without inventing wider types."""
    bindings=table.get('column_binding')
    if not bindings:return deepcopy(table['columns'])
    by_name={b['logical_name']:b for b in bindings}
    result=[]
    for column in table['columns']:
        binding=by_name[column['name']]
        if binding['physical_name']!=column['name']:
            raise RuntimeUnavailable("Prepare physical storage metadata before initialization")
        result.append({'name':column['name'],'type':binding['physical_type']})
    return result




class ExecutionRuntime:
    def __init__(self, config, directory, database_config, *, deadline_feedback=False, platform_class=None):
        self.directory = Path(directory)
        self.deadline_feedback = deadline_feedback
        config = Path(config).resolve()
        cfg = read_json(config)
        validate_config(cfg)
        if not cfg.get('context',{}).get('project'): raise ValueError('Expected explicit project')
        # Explicit local imports and config; the global cloud backend is never consulted.
        self.platform = (platform_class or ETLPlatform)(config_file=config, execution_records_dir=self.directory/'platform_records')
        self.platform.strict_workflow = True
        self.connections = {k:cfg['database_connections'][v] for k,v in
                            [('mysql','MySQL'),('postgresql','PostgreSQL'),('mongodb','MongoDB')]}
        self.database_config = database_config
        self._closed = False
        self.db = LocalDatabase(self.directory, database_config)
        if self.db.database != cfg['context']['project']:
            self.db.close()
            raise ValueError('Platform project and native database must match')
        self.sources = {}
        self.targets = {}
        self.observation_number = 0
        self.unresolved = False
        self.last_result = None

    def _prepare(self, task, *, namespace=None):
        namespace = namespace if namespace is not None else uuid.uuid4().hex[:12]
        if not re.fullmatch(r'[a-f0-9]{12}', namespace):
            raise ValueError('Invalid native task namespace')
        public = {'source_tables':[], 'target_schema':[]}
        for i,s in enumerate(task['source_schema']):
            source = deepcopy(s)
            rows = read_source(task, source)
            if 'input_order_key' in source:
                key = source['input_order_key']
                source['input_row_order'] = {'mode': 'original_csv_unique_integer_key',
                                             'key': key, 'values': [row[key] for row in rows]}
            if s['storage_type'] == 'mysql' and s.get('column_binding'):
                mapping = {b['logical_name']: b['physical_name'] for b in bindings(s)}
                if any(k != v for k, v in mapping.items()):
                    rows = [{mapping[k]: v for k, v in row.items()} for row in rows]
                source = physical_metadata(s)
            name = f'bench_{namespace}_s{i}'
            columns = source['columns']
            source.update(schema=columns, relation_name=name)
            kind = source['storage_type']
            artifact = Path(task['_directory']) / 'source_tables' / s['csv']['file_name']
            remote = ''
            if kind in self.connections:
                self.db.create(name,kind,physical_columns(source) if kind=='mysql' else columns,rows,source)
                actual = self.db.read(name,columns,kind,source.get('physical_field_mapping'))
                check = compare_source_roundtrip([c['name'] for c in columns],rows,actual,[(c['name'],c['type']) for c in columns],storage_type=kind)
                save(self.directory/'source_verification'/f'{s["table_id"]}.json',
                     {'storage_type':kind,'columns':columns,'comparison':check})
                if not check['row_multiset_match']: raise ValueError('Source roundtrip mismatch')
            else:
                if kind == 'json':
                    csv_path, archive = source_archive(task, s)
                    artifact = self.directory / 'source_artifacts' / (artifact.stem + '.json')
                    restore_source(csv_path, artifact, s, archive)
                uploaded = self.platform.upload_file(artifact, f'baseline/{namespace}')
                remote = uploaded['platform_path']
            access = {'storage_type': kind}
            if kind in self.connections:
                access.update(connection=self.connections[kind], database=self.db.database)
                access['collection' if kind == 'mongodb' else 'table'] = name
                if kind == 'postgresql':
                    access['schema'] = self.db.postgres().execute(
                        'SELECT table_schema FROM information_schema.tables WHERE table_name=%s '
                        'AND table_catalog=current_database()', (name,)).fetchone()[0]
                elif kind == 'mysql':
                    access['schema'] = ''
            else:
                access['path'] = remote
                if kind == 'csv':
                    access['null_values'] = deepcopy(s.get('csv_null_values', ['', '<null>']))
                if kind == 'json':
                    access['json_root'] = 'array_of_objects'
                    access['row_path'] = '$.*'
                    access['field_path_syntax'] = "$.*['escaped exact field name']"
            for key in ('column_binding', 'physical_field_mapping', 'csv_header_present',
                        'csv_field_order', 'input_row_order', 'mongo_integer_read_policy'):
                if key in source:
                    access[key] = deepcopy(source[key])
            ref = s['table_id']
            self.sources[ref] = access
            public['source_tables'].append({'table_id': ref, 'columns': columns,
                'storage_type': kind, 'row_count': len(rows), 'sample_values': column_samples(rows, columns),
                'access': deepcopy(access)})
        for i,t in enumerate(task['target_schema']):
            name = f'bench_{namespace}_t{i}'
            self.db.create(name, 'mysql', physical_columns(t), [])
            ref = t['table_id']
            access = {'storage_type': 'mysql', 'connection': self.connections['mysql'],
                      'database': self.db.database, 'schema': '', 'table': name}
            self.targets[ref] = {'name': name, 'columns': t['columns'], 'access': access}
            public['target_schema'].append({'table_id': ref, 'columns': t['columns'],
                                           'access': deepcopy(access)})
        save(self.directory/'public_task.json',public)
        return public

    def validate(self, flow):
        value = validate_workflow(flow, {})
        validate_native_io(value)
        nodes, edges = self.platform._validate_workflow(value)
        if {'node': nodes, 'edges': edges} != value:
            raise ValueError('Workflow JSON must use exact native identifiers and edge fields')
        contract_errors = workflow_contract_errors(value, graph=True)
        if contract_errors:
            raise ContractError(contract_errors)
        validate_access(value, list(self.sources.values()), list(self.targets.values()))
        return value

    def fields(self, ident, node_name, before=False):
        value = self.platform._response_value(self.platform._client.post('/pipeline/inputOutputFields',
            data={'path':ident,'stepName':node_name,'before':str(before).lower(),'isPublic':'false'}))
        if isinstance(value,str): value=json.loads(value)
        if not isinstance(value,list) or any(not isinstance(x,dict) or 'name' not in x or 'type' not in x for x in value):
            raise RuntimeError('Platform did not return typed stream metadata')
        return [{key: x[key] for key in ('name', 'type', 'length', 'precision', 'storageType')
                 if key in x} for x in value]

    def prefix_observations(self, ident, flow, failed_ids, focus_ids):
        """Preview failed-node ancestors on the exact saved DAG, without repairing it."""
        nodes = {n['node_id']: n for n in flow['node']}
        parents = {key: set() for key in nodes}
        for edge in flow['edges']:
            parents[edge['target_node_id']].add(edge['source_node_id'])
        ancestors, pending = set(), list(failed_ids)
        while pending:
            for parent in parents[pending.pop()]:
                if parent not in ancestors:
                    ancestors.add(parent)
                    pending.append(parent)
        focus = set(focus_ids) if focus_ids is not None else ancestors
        # Never preview a writer, a failed node, or a path depending on either.
        blocked = set(failed_ids) | {key for key, n in nodes.items()
                                    if n['operation_id'] == 'tableoutput'}
        observations, errors = [], []
        for key in TopologicalSorter(parents).static_order():
            if parents[key] & blocked:
                blocked.add(key)
            if key not in ancestors & focus or key in blocked:
                continue
            name = nodes[key]['node_name']
            try:
                fields = self.fields(ident, name)
                preview = self.platform.preview_workflow_node(ident, name, limit=5)
                observations.append({'node_id': key, 'schema': fields, 'rows': preview['dataList'],
                                     'evidence': 'native_prefix_preview'})
            except Exception as exc:
                if _observation_infrastructure_error(exc):
                    raise RuntimeUnavailable('Prefix preview infrastructure unavailable') from exc
                blocked.add(key)
                errors.append({'node_id': key, 'error': str(exc)[:1000]})
        return observations, errors

    def observe(self, flow, focus_ids=None, final=False, *, exploration=False):
        self.observation_number += 1
        directory = self.directory/'executions'/f'{self.observation_number:03d}'
        save(directory/'submitted.json',flow)
        ident = None
        execution = None
        execution_succeeded = False
        submitted = False
        stage = 'validation'
        try:
            expanded = self.validate(flow)
            # Intermediate graphs are explicitly authored by the method as well.
            # Never strip writers or rewrite a graph for observation.
            written = [n['params']['table'] for n in expanded['node'] if n['operation_id'] == 'tableoutput']
            final = final or (not exploration and set(written) == {t['name'] for t in self.targets.values()})
            if final:
                focus_ids = None
                outputs = [n for n in expanded['node'] if n['operation_id']=='tableoutput']
                if sorted(written) != sorted(t['name'] for t in self.targets.values()):
                    raise ValueError('Submit exactly one output node per target')
                incoming = {e['target_node_id'] for e in expanded['edges']}
                if any(n['node_id'] not in incoming for n in outputs):
                    raise ValueError('Every output must have an incoming edge')
            if written:
                self.db.reset(written)
            if expanded != flow:
                raise RuntimeError('Execution must preserve the submitted workflow exactly')
            save(directory/'workflow-integrity.json', {'submitted_sha256': hashlib.sha256(json.dumps(flow, sort_keys=True, ensure_ascii=False, separators=(',', ':')).encode()).hexdigest(), 'executed_sha256': hashlib.sha256(json.dumps(expanded, sort_keys=True, ensure_ascii=False, separators=(',', ':')).encode()).hexdigest(), 'unchanged': True})
            save(directory/'workflow.json',expanded)
            stage = 'platform_build'
            ident = self.platform.build_workflow(expanded, 'baseline_'+uuid.uuid4().hex[:16])
            save(directory/'platform_id.json',{'workflow_id':ident,'state':'built'})
            stage = 'platform_integrity'
            save(directory/'native-submission.json', self.platform._submitted_graph)
            submission_check = submission_integrity(flow, self.platform._submitted_graph)
            def native_snapshot():
                payload = self.platform._response_value(self.platform._client.open_pipeline(ident))
                return json.loads(payload) if isinstance(payload, str) else payload
            def digest(value):
                return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False,
                                                 separators=(',', ':')).encode()).hexdigest()
            saved_graph = native_snapshot()
            if not isinstance(saved_graph, dict) or 'pipeline' not in saved_graph:
                raise RuntimeUnavailable('Native saved workflow evidence is unavailable')
            save(directory/'native-saved-before.json', saved_graph)
            submitted = True
            stage = 'execution'
            execution = self.platform.execute_workflow(ident)
            submitted = False
            save(directory/'execution.json',execution)
            stage = 'platform_integrity'
            saved_after = native_snapshot()
            save(directory/'native-saved-after.json', saved_after)
            integrity = {'workflow_id':ident, 'execution_id':execution.get('execution_id'),
                         **submission_check,
                         'agent_sha256':digest(flow), 'native_submission_sha256':digest(self.platform._submitted_graph),
                         'native_saved_before_sha256':digest(saved_graph), 'native_saved_after_sha256':digest(saved_after),
                         'execution_record_sha256':digest(execution), 'saved_definition_unchanged':saved_graph==saved_after,
                         'transport':'exact supplied parameters; only graph identity, GUI and declared edge routing are serialized'}
            save(directory/'workflow-integrity.json', integrity)
            if saved_graph != saved_after:
                raise RuntimeUnavailable('Native saved definition changed during this execution')
            _require_success(execution,'Baseline workflow')
            execution_succeeded = True
            stage = 'observation'
            observations=[]; checks=[]
            if final:
                for n in outputs:
                    fields=self.fields(ident,n['node_name'],before=True)
                    t=next(t for t in self.targets.values() if t['name']==n['params']['table'])
                    checks.append(schema_check(fields,t['columns']))
                    observations.append({'node_id':n['node_id'],'schema':fields})
            else:
                focus = set(focus_ids if focus_ids is not None else
                            [n['node_id'] for n in expanded['node'] if n['node_id'] not in {e['source_node_id'] for e in expanded['edges']}])
                for n in expanded['node']:
                    if n['node_id'] in focus and not (exploration and n['operation_id'] == 'tableoutput'):
                        fields=self.fields(ident,n['node_name'])
                        preview=self.platform.preview_workflow_node(ident,n['node_name'],limit=5)
                        observations.append({'node_id':n['node_id'],'schema':fields,'rows':preview['dataList']})
            result={'success':True,'schema_match':all(c['match'] for c in checks) if final else False,
                    'stage':'complete',
                    'schema_checked':bool(final),
                    'schema_checks':checks,'observations':observations,'workflow':expanded}
            if exploration and written:
                result['output_summary'] = [
                    {'table': table, 'fields': [c['name'] for c in target['columns']],
                     'row_count': self.db.row_count(table)}
                    for target in self.targets.values() if (table := target['name']) in written
                ]
        except Exception as exc:
            if submitted:
                stopped = {}
                current = getattr(self.platform, '_current_execution', None)
                if current and current[1] == ident:
                    try:
                        stopped = self.platform.stop_workflow(current[0], ident, timeout_seconds=45)
                        save(directory/'stop.json', stopped)
                        self.unresolved = not stopped.get('success', False)
                    except Exception:
                        self.unresolved = True
                else:
                    self.unresolved = True
                if not (isinstance(exc, ExecutionDeadlineExceeded) and self.deadline_feedback
                        and not self.unresolved and stopped.get('stop_confirmed') is True):
                    save(directory/'infrastructure_error.json', {'workflow_id':ident,
                         'error_type':type(exc).__name__, 'unresolved':self.unresolved})
                    raise RuntimeUnavailable('Platform execution outcome unavailable; inspect execution records') from exc
                execution = {**stopped['last_execution'], 'terminal_confirmed': True,
                             'deadline_exceeded': True}
                save(directory/'execution.json', execution)
            elif _observation_infrastructure_error(exc):
                save(directory/'infrastructure_error.json', {
                    'stage': stage, 'workflow_id': ident,
                    'execution_id': execution.get('execution_id') if isinstance(execution, dict) else None,
                    'method': getattr(exc, 'method', None), 'endpoint': getattr(exc, 'endpoint', None),
                    'http_status': getattr(exc, 'http_status', None),
                    'error_category': getattr(exc, 'error_category', None),
                    'error_type': type(exc).__name__, 'message': str(exc),
                    'terminal': 'request_failed', 'closed': not self.unresolved})
                raise RuntimeUnavailable('Platform request failed; inspect infrastructure evidence') from exc
            result={'success':execution_succeeded,'schema_match':False,
                    'stage':stage,
                    'schema_checked':bool(final),
                    'error':f'{type(exc).__name__}: {str(exc)}'}
            result['error_details'] = error_feedback(exc, workflow=flow, stage=stage)['error_details']
            result['error_summary'] = str(exc)
            if not execution_succeeded and isinstance(execution, dict):
                result.update(execution_details(execution.get('log', ''), flow))
                if result['engine_errors']:
                    result['error'] += '\nEngine causes:\n' + '\n'.join(result['engine_errors'])
                # Read native metadata while this exact failed definition still exists.
                # Failures of this optional diagnostic never replace the execution error.
                failed_ids = {n['node_id'] for n in result['failed_nodes'] if n.get('node_id')}
                diagnostic_ids = set(failed_ids)
                diagnostic_ids.update(e['source_node_id'] for e in flow.get('edges', [])
                                      if e.get('target_node_id') in failed_ids)
                result['graph_diagnostics'] = graph_diagnostics(flow, diagnostic_ids)
                streams, errors = input_stream_evidence(flow, failed_ids,
                    lambda name: self.fields(ident, name, before=False))
                result['input_stream_diagnostics'] = streams
                result['metadata_diagnostic_errors'] = errors
                if exploration and not final and execution.get('terminal_confirmed') is True:
                    result['observations'], result['prefix_observation_errors'] = self.prefix_observations(
                        ident, flow, failed_ids, focus_ids)
            elif stage == 'validation':
                result['graph_diagnostics'] = graph_diagnostics(flow)
            if execution_succeeded:
                result['observation_error'] = True

        finally:
            if ident and not self.unresolved:
                try:
                    # This is the exact newly-created diagnostic/experiment definition.
                    # Recycling fails on this deployment; direct removal is supported.
                    self.platform.delete_workflow(ident, recycle=False)
                except Exception as exc:
                    save(directory/'cleanup_error.json', {'workflow_id':ident,'error_type':type(exc).__name__})
        if self.unresolved:
            raise RuntimeUnavailable('Execution unresolved; halt before further submissions')
        if isinstance(execution, dict):
            log = execution.get('log') or ''
            details = execution_details(log, flow)
            if execution.get('deadline_exceeded') and not details.get('error_summary'):
                details['error_summary'] = result['error']
            result.update(execution_log=log, **details)
            result['execution_evidence'] = {
                'workflow_id': ident,
                **{key: execution.get(key) for key in ('execution_id', 'status',
                    'terminal_confirmed', 'status_source', 'status_reason')},
                'closed': execution.get('terminal_confirmed') is True,
            }
        if result.get('success') and final:
            result['output_tables'] = self.outputs()
        save(directory/'observation.json',result)
        # Agent observations always execute as requested. The evaluator can reuse
        # only this latest, exact, fully observed candidate after the Agent returns.
        self.last_result = {'workflow': deepcopy(flow), 'final': final, 'observation': deepcopy(result)}
        return result



    def close(self):
        if not self._closed:
            self.db.close()
            self._closed = True

    def prepare(self, task):
        original = deepcopy(task)
        native = deepcopy(task)
        native['target_schema'] = [physical_metadata(t) for t in task['target_schema']]
        public = self._prepare(native)
        self.original_targets = {t['table_id']: t for t in original['target_schema']}
        for source, visible in zip(original['source_schema'], public['source_tables']):
            physical_samples = visible.get('sample_values', {})
            visible['sample_values'] = {b['logical_name']: deepcopy(physical_samples.get(b['physical_name'], []))
                                       for b in bindings(source)}
            visible['access']['column_binding'] = bindings(source)
            # Storage metadata describes names; it does not generate SELECT aliases.
            visible['columns'] = deepcopy(source['columns'])
        for target, visible in zip(original['target_schema'], public['target_schema']):
            self.targets[target['table_id']]['columns'] = deepcopy(target['columns'])
            visible['columns'] = deepcopy(target['columns'])
            visible['access']['column_binding'] = bindings(target)
            self.targets[target['table_id']]['access']['column_binding'] = bindings(target)
            self.targets[target['table_id']]['columns'] = [{'name': b['physical_name'], 'type': b['logical_type']} for b in bindings(target)]
        return public

    def outputs(self):
        result = {}
        for ref, target in self.targets.items():
            table = self.original_targets[ref]
            bs = bindings(table)
            actual = self.db.read(target['name'], [{'name': b['physical_name'], 'type': b['physical_type']} for b in bs])
            result[ref] = {**actual, 'fields': [b['logical_name'] for b in bs],
                           'rows': [{b['logical_name']: row[b['physical_name']] for b in bs} for row in actual['rows']]}
        return result
