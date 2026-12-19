"""Shared benchmark task readers and physical column mappings."""
import hashlib
import json
from pathlib import Path
import re

from src.results import read_json


def artifact(root, relative):
    root = Path(root).resolve()
    path = (root / relative).resolve()
    if not path.is_relative_to(root) or not path.is_file():
        raise ValueError(f'Invalid task artifact: {relative}')
    return path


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


def task_digest(task):
    data = json.dumps(task, sort_keys=True, ensure_ascii=False, separators=(',', ':'))
    return hashlib.sha256(data.encode()).hexdigest()
