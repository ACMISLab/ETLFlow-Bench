"""Client for the ETLFlowBench v1 execution service."""
from copy import deepcopy
from http.client import HTTPConnection, HTTPSConnection, HTTPException
import json
import os
from pathlib import Path
import time
from urllib.parse import urlsplit
import uuid

from src.agents.common.operators import contracts
from src.tasks import task_digest
from src.results import read_json, save_json


class RuntimeUnavailable(RuntimeError):
    """Infrastructure or authorization problem, independent of workflow quality."""


class ExecutionRuntime:
    def __init__(self, config, directory, dataset):
        cfg = read_json(config)
        url = urlsplit(cfg['base_url'])
        if (cfg.get('backend') != 'remote' or not url.hostname or url.username is not None
                or url.query or url.fragment or url.path.rstrip('/') != '/v1'
                or not (url.scheme == 'https' or url.scheme == 'http'
                        and url.hostname in {'localhost', '127.0.0.1', '::1'})):
            raise RuntimeUnavailable('Expected an HTTPS /v1 service or HTTP loopback')
        self.url = url
        self.key = os.environ.get(cfg.get('api_key_env', 'ETLFLOWBENCH_API_KEY'))
        if not self.key or not self.key.isascii() or not self.key.isprintable():
            raise RuntimeUnavailable('Missing or invalid execution API key')
        self.dataset = dataset
        self.directory = Path(directory)
        self.session_id = None
        self.unresolved = False
        self.halted = False
        self.last_result = None
        self.observation_number = 0

    def _request(self, method, path, body=None):
        headers = {'Authorization': 'Bearer ' + self.key}
        data = None
        if body is not None:
            data = json.dumps(body, ensure_ascii=False, allow_nan=False).encode()
            headers['Content-Type'] = 'application/json'
            headers['Idempotency-Key'] = uuid.uuid4().hex
        transport = HTTPSConnection if self.url.scheme == 'https' else HTTPConnection
        for attempt in range(2):
            conn = transport(self.url.hostname, self.url.port, timeout=60)
            try:
                conn.request(method, '/v1/' + path, data, headers)
                response = conn.getresponse()
                if not 200 <= response.status < 300:
                    if response.status < 500 and method == 'POST':
                        self.unresolved = False
                    if response.status in (401, 429, 503):
                        self.halted = True
                    code = ''
                    try:
                        error = json.loads(response.read(1024)).get('error')
                        if isinstance(error, str) and error.isidentifier() and len(error) <= 64:
                            code = ' ' + error
                    except (ValueError, AttributeError):
                        pass
                    raise RuntimeUnavailable(f'Execution API HTTP {response.status}{code} on {method} {path}')
                value = json.loads(response.read())
                if not isinstance(value, dict):
                    raise RuntimeUnavailable('Invalid API response')
                return value
            except (OSError, HTTPException, ValueError):
                if attempt:
                    self.halted = True
                    raise RuntimeUnavailable('Execution API transport or response error') from None
                time.sleep(0.5)
            finally:
                conn.close()

    def _wait(self, path, state):
        deadline = time.monotonic() + 3600
        while state.get('status') in {'preparing', 'queued', 'running', 'cancelling'}:
            if time.monotonic() >= deadline:
                raise RuntimeUnavailable('Execution API wait deadline exceeded')
            time.sleep(0.5)
            state = self._request('GET', path)
        if state.get('status') not in {'ready', 'completed'}:
            self.unresolved = bool(state.get('unresolved'))
            raise RuntimeUnavailable(f"Remote task {path} ended with status {state.get('status')}")
        return state

    def prepare(self, task):
        if self.session_id:
            raise RuntimeUnavailable('One task per session')
        raw = read_json(Path(task['_directory']) / 'task.json')
        state = self._request('POST', 'sessions', {
            'dataset': self.dataset, 'task_id': task['task_id'],
            'task_sha256': task_digest(raw),
        })
        self.session_id = state['session_id']
        state = self._wait(f'sessions/{self.session_id}', state)
        save_json(self.directory / 'session.json', state)
        public = state['public_task']
        enabled = set(public.pop('operator_ids'))
        self.operators = [op for key, op in contracts().items() if key in enabled]
        return public

    def observe(self, flow, focus_ids=None, final=False, *, exploration=False):
        if not self.session_id or self.unresolved or self.halted:
            raise RuntimeUnavailable('No active execution session')
        self.observation_number += 1
        self.last_result = None
        self.unresolved = True
        state = self._request('POST', f'sessions/{self.session_id}/executions', {
            'workflow': flow, 'focus_ids': focus_ids, 'final': final, 'exploration': exploration,
        })
        path = 'executions/' + state['execution_id']
        self._wait(path, state)
        self.unresolved = False
        result = self._request('GET', path + '/result')
        if (result.get('execution_id') != state['execution_id']
                or result.get('workflow_sha256') != task_digest(flow)
                or result.get('timing_scope') != 'platform_pipeline_engine_only'):
            raise RuntimeUnavailable('Mismatched execution identity, workflow or timing scope')
        save_json(self.directory / 'executions' / f'{self.observation_number:03d}' / 'observation.json', result)
        self.last_result = {'workflow': deepcopy(flow), 'final': result.get('schema_checked', final),
                            'observation': deepcopy(result)}
        return result

    def close(self):
        if self.session_id:
            self._request('DELETE', f'sessions/{self.session_id}')
            self.session_id = None
