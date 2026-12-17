"""Read-only authorization checks for agent-authored native workflows.

This module rejects out-of-scope access. It never edits SQL or operator parameters.
"""
import json


def validate_access(flow, sources, targets):
    from sqlglot import parse, exp
    from sqlglot.errors import ParseError
    for node in flow['node']:
        op, p = node['operation_id'], node['params']
        if op == 'tableinput':
            allowed = [s for s in sources if s.get('connection') == p.get('connection')
                       and s['storage_type'] in {'mysql', 'postgresql'}]
            if not allowed:
                raise ValueError('Reader connection is not an assigned source connection')
            dialect = 'postgres' if allowed[0]['storage_type'] == 'postgresql' else 'mysql'
            try:
                trees = parse(p['sql'], read=dialect)
            except ParseError as exc:
                raise ValueError('Source SQL cannot be parsed as a read-only query: ' + str(exc)) from exc
            if len(trees) != 1 or not isinstance(trees[0], exp.Query):
                raise ValueError('Source SQL must be one read-only query')
            tree = trees[0]
            aliases = {c.alias for c in tree.find_all(exp.CTE)}
            tables = list(tree.find_all(exp.Table))
            names = {s['table'] for s in allowed}
            if not tables or not any(t.name in names for t in tables):
                raise ValueError('Reader SQL must read a supplied source table')
            for t in tables:
                qualifiers = {s.get('schema', 'public') for s in allowed} if dialect == 'postgres' else {s.get('database') for s in allowed}
                if t.catalog or (t.db and t.db not in qualifiers):
                    raise ValueError('Cross-database reads are forbidden')
                if t.name not in names | aliases:
                    raise ValueError('Reader SQL references an unassigned table')
            forbidden = {'INSERT', 'UPDATE', 'DELETE', 'CREATE', 'DROP', 'COMMAND', 'INTO', 'LOCK'}
            for part in tree.walk():
                if part.key.upper() in forbidden:
                    raise ValueError('Source SQL may not modify storage or lock tables')
                if isinstance(part, exp.Func) and part.sql_name().upper() == 'ANONYMOUS':
                    if part.name.lower() in {'load_file', 'sleep', 'benchmark', 'sys_exec', 'sys_eval', 'pg_read_file', 'dblink'}:
                        raise ValueError('External or side-effect SQL function is forbidden')
        elif op == 'mongodbinput':
            if not any(s['storage_type'] == 'mongodb' and s.get('connection') == p.get('connection')
                       and s.get('collection') == p.get('collection') for s in sources):
                raise ValueError('Mongo reader must use an assigned source collection')
            try:
                query = json.loads(p.get('json_query') or '{}')
            except json.JSONDecodeError as exc:
                from src.agents.common.feedback import AgentFormatError, error_feedback
                detail = error_feedback(exc, stage='source_query_json')['error_details']
                detail.update(node_id=node['node_id'], node_name=node['node_name'], operation_id=op,
                              parameter_path=f"{node['node_name']}.params.json_query")
                raise AgentFormatError(f"{node['node_name']}.params.json_query: {exc}", detail) from exc
            def check(value):
                if isinstance(value, dict):
                    if {'$out', '$merge', '$lookup', '$unionWith', '$function', '$accumulator', '$where'} & value.keys():
                        raise ValueError('Mongo query may only read this source collection')
                    for item in value.values():
                        check(item)
                elif isinstance(value, list):
                    for item in value:
                        check(item)
            check(query)
        elif op in {'csvinput', 'jsoninput'}:
            paths = [s['path'] for s in sources if s['storage_type'] == ('csv' if op == 'csvinput' else 'json')]
            requested = [p.get('filename')] if op == 'csvinput' else [f.get('name') for f in p.get('file', {}).get('fileObject', [])]
            if op == 'jsoninput':
                for index, entry in enumerate(p.get('file', {}).get('fileObject', [])):
                    for key, expected in [('filemask', ''), ('exclude_filemask', ''), ('include_subfolders', 'N')]:
                        if entry.get(key) != expected:
                            raise ValueError(f"{node['node_name']}.params.file.fileObject[{index}].{key}: "
                                             f"actual={entry.get(key)!r}; expected={expected!r}. "
                                             'JSON reader must use explicit assigned files without directory scans')
            if not requested or any(path not in paths for path in requested):
                key = 'filename' if op == 'csvinput' else 'file.fileObject[].name'
                raise ValueError(f"{node['node_name']}.params.{key}: actual={requested!r}; allowed={paths!r}. "
                                 'File reader must use an assigned restored source path')
        elif op == 'tableoutput':
            if not any(p.get('table') == t['name'] and p.get('connection') == t['access']['connection']
                       and p.get('schema', '') in {'', t['access']['database']} for t in targets):
                raise ValueError('Writer must use an assigned target table and connection')
        elif op in {'execsql', 'delete', 'update', 'insertupdate', 'setvariable', 'dblookup', 'dbjoin', 'getfilename', 'getvariable'}:
            raise ValueError('Operator accesses storage outside the declared readers/writers')

def validate_native_io(flow):
    for node in flow['node']:
        if node.get('operation_id') != 'mongodbinput':
            continue
        params=node['params']
        if params.get('output_json', True):
            continue
        container=params.get('mongo_fields',{})
        if not isinstance(container,dict):
            raise ValueError(node['node_name']+'.params.mongo_fields must be an object')
        fields=container.get('mongo_field',[])
        if not isinstance(fields,list):
            raise ValueError(node['node_name']+'.params.mongo_fields.mongo_field must be an array')
        required={'field_name','field_path','field_type','disparateType'}
        allowed=required | {'indexed_vals','arrayIndex','occur'}
        for index,field in enumerate(fields):
            path=f"{node['node_name']}.params.mongo_fields.mongo_field[{index}]"
            if not isinstance(field,dict):
                raise ValueError(path+' must be an object')
            missing=required-field.keys();extra=field.keys()-allowed
            if missing or extra:
                raise ValueError(f'{path} has invalid native MongoDbInput fields: missing={sorted(missing)}, unexpected={sorted(extra)}. '
                    'Each mapping uses field_name (output name), field_path (Mongo document path), field_type (Hop type), '
                    'and disparateType (boolean). Optional keys: indexed_vals, arrayIndex, occur.')
            if not isinstance(field['disparateType'],bool):
                raise ValueError(path+'.disparateType must be a boolean')
            for key in ('field_name','field_path','field_type'):
                if not isinstance(field[key],str):
                    raise ValueError(path+'.'+key+' must be a string')
