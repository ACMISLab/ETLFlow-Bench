"""Durable per-execution evidence, independent of disposable platform workflows."""
from datetime import datetime, timezone
import copy
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile

from .workflow_timing import execution_metrics, merge_execution_timing, normalize_execution


def save_execution_record(directory, execution, *, context=None):
    """Save one file per execution ID, not one file per polling request.

    Retain previous measured timings when a later query is incomplete. Failed or
    interrupted runs are evidence too; they are never declared successful here.
    Credentials/settings are deliberately not part of the record.
    """
    ident = execution.get('execution_id')
    if not ident:
        return None
    directory = Path(directory)
    from .isolation import bind_record_directory, resolve_config
    marker = directory / '.platform-identity.json'
    if marker.exists():
        identity = json.loads(marker.read_text(encoding='utf-8'))
        if identity.get('backend') != 'local':
            raise ValueError('Local execution records cannot use another platform identity')
    else:
        config = json.loads(resolve_config().read_text(encoding='utf-8-sig'))
        identity = {'backend': 'local', 'base_url': config['connection']['base_url'],
                    'project': config.get('context', {}).get('project'),
                    'environment': config.get('context', {}).get('environment', '')}
    bind_record_directory(directory, identity)
    directory.mkdir(parents=True, exist_ok=True)
    name = str(ident)
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', name):
        name = hashlib.sha256(name.encode('utf-8')).hexdigest()
    path = directory / f'{name}.json'
    value = normalize_execution(execution)
    previous = json.loads(path.read_text(encoding='utf-8')) if path.exists() else {}
    if previous.get('execution', {}).get('execution_id') == ident:
        old = previous['execution']
        merged = merge_execution_timing(old, value)
        value = {**old, **value}
        for key in ('workflow_id', 'execution_wall_seconds'):
            if value.get(key) is None and old.get(key) is not None:
                value[key] = old[key]
        for key in ('duration_seconds', 'duration_source', 'duration_unavailable_reason', 'step_timings',
                    'log', 'measures', 'engine'):
            value[key] = merged[key]
    record = {'version': 'execution-timing-v1', 'recorded_at': datetime.now(timezone.utc).isoformat(),
              'context': {**previous.get('context', {}), **copy.deepcopy(context or {})},
              'execution': value, 'metrics': execution_metrics(value)}
    descriptor, temporary = tempfile.mkstemp(prefix=name + '_', suffix='.tmp', dir=directory)
    try:
        with os.fdopen(descriptor, 'w', encoding='utf-8') as handle:
            json.dump(record, handle, ensure_ascii=False, indent=2)
            handle.write('\n')
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)
    return path
