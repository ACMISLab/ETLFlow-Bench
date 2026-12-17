"""Evidence-based execution watchdog. Never resubmit or infer termination."""
from __future__ import annotations

import hashlib
import json
import math

from src.operations_local.execution_status import classify_execution


class ExecutionStalledError(TimeoutError):
    # Callers must reconcile/isolate, not retry a write or renew polling forever.
    execution_recovery_required = True

    def __init__(self, execution_id, detail, observation):
        self.execution_id = execution_id
        self.detail = detail
        self.observation = observation
        super().__init__(f'Execution made no observable progress; execution_id={execution_id}; '
                         f'reason={observation["kind"]}; termination is NOT confirmed')


def progress_fingerprint(detail):
    counters = []
    for row in detail.get('measures') or []:
        if isinstance(row, list) and row:
            # Engine duration/rate are not processed-data progress.
            counters.append((str(row[0]), row[1:6] + row[8:9] if len(row) == 9 else row[1:10]))
    counters.sort(key=lambda row: row[0])
    return hashlib.sha256(json.dumps({'log': str(detail.get('log') or ''),
        'counters': counters}, sort_keys=True).encode()).hexdigest()


def inspection_health(pending, detail):
    """Read-only health: earlier accepted tasks cannot mask a current recovery.

    Never authorizes stop, isolation, deletion or replay. The constructor's
    persisted intent and strict recovery policy remain the only authority.
    """
    pending, detail = pending or {}, detail or {}
    ident = pending.get('execution_id')
    if ident and detail.get('execution_id') not in (None, ident):
        return {'phase': 'exact_execution_snapshot_mismatch', 'needs_diagnosis': True,
                'execution_id': ident, 'workflow_id': pending.get('workflow_id')}
    state = classify_execution(detail)
    base = {'execution_id': ident or detail.get('execution_id'),
            'workflow_id': pending.get('workflow_id') or detail.get('workflow_id'),
            'needs_diagnosis': False, 'terminal_confirmed': state['terminal_confirmed']}
    if pending and not ident:
        # An older completed execution is not evidence for the new submission.
        return {**base, 'execution_id': None, 'terminal_confirmed': False,
                'phase': 'submission_in_progress', 'termination_inferred': False}
    if state['terminal_confirmed']:
        return {**base, 'phase': 'terminal_execution'}
    if pending.get('monitor_abort'):
        abort = pending['monitor_abort']
        return {**base, 'phase': 'recovering_stalled_execution', 'needs_diagnosis': True,
                'recovery_reason': abort.get('reason'),
                'stop_requested_at': abort.get('stop_requested_at'),
                'termination_inferred': False}
    if state['status_conflict'] or detail.get('status_conflict'):
        return {**base, 'phase': 'execution_status_conflict', 'needs_diagnosis': True}
    return {**base, 'phase': 'monitoring_execution', 'termination_inferred': False}


def isolated_execution_diagnostic(record):
    """Describe persisted recovery evidence, not a live status or mutation grant.

    QuarantinedExecution is raised after the pending file has been retired.
    Diagnostics must retain its exact ID and reason from the durable record,
    without guessing an engine error from the generic exception message.
    """
    abort = record.get('monitor_abort') or {}
    detail = abort.get('latest_evidence') or {}
    ident = record.get('execution_id')
    matching = bool(ident) and detail.get('execution_id') == ident
    empty_prepare = (matching and abort.get('reason') == 'execution_status_unresolved'
        and str(detail.get('status', '')).lower() in ('prepare', 'preparing')
        and detail.get('finished') is False and not detail.get('log')
        and not detail.get('measures') and not detail.get('engine')
        and not detail.get('status_conflict'))
    return {'evidence_kind': 'durable_isolation_not_live_status',
            'category': 'unobservable_prepare_stall' if empty_prepare else 'persisted_isolation',
            'execution_id': ident, 'workflow_id': record.get('workflow_id'),
            'task_number': record.get('task_number'),
            'recovery_reason': abort.get('reason'),
            'unchanged_seconds': abort.get('unchanged_seconds'),
            'stop_requested_at': abort.get('stop_requested_at'),
            'execution_termination_confirmed': record.get('execution_termination_confirmed') is True,
            'safe_to_replay': False, 'acceptance_credit': False}


def observe_progress(previous, detail, *, now, allow_silent_running=False):
    """Return a serializable observation; caller persists across restarts.

    Missing counters cannot prove a Running stall. Silent Running is opt-in for
    a caller-reviewed workload (never blanket-applied to large SQL imports).
    """
    state = classify_execution(detail)
    rows = detail.get('measures') or []
    valid = bool(rows) and all(isinstance(r, list) and len(r) in (9, 13)
        and all(isinstance(v, (int, float)) and not isinstance(v, bool)
                and math.isfinite(v) and v >= 0
                for v in (r[2:6] if len(r) == 9 else r[2:9])) for r in rows)
    kind = None
    if not state['terminal_confirmed']:
        if state['normalized_status'] == 'Unknown':
            kind = 'execution_status_unresolved'
        elif str(detail.get('status', '')).lower() in ('prepare', 'preparing'):
            kind = 'prepare_no_progress'
        elif (str(detail.get('status', '')).lower() == 'running'
              and detail.get('finished') is False and valid
              and (allow_silent_running or 'ERROR:' in str(detail.get('log') or ''))):
            kind = 'workflow_no_progress'
    if kind is None:
        return {}
    current = {'execution_id': detail.get('execution_id'), 'kind': kind,
               'fingerprint': progress_fingerprint(detail), 'status': detail.get('status'),
               'finished': detail.get('finished'), 'unchanged_since': now}
    previous = previous or {}
    keys = ('execution_id', 'kind', 'fingerprint', 'status', 'finished')
    since = previous.get('unchanged_since')
    if (all(previous.get(k) == current[k] for k in keys)
            and isinstance(since, (int, float)) and math.isfinite(since) and since <= now):
        current['unchanged_since'] = since
    return current


def isolated_resource_observation(previous, detail, *, now, stale_seconds):
    """Opt-in tracking: stale empty Prepare is not proof of active resource use.

    Only a caller with durable exclusive isolation may use this assessment.
    Errors, changed fingerprints, conflicting status and observable Running
    retain capacity protection. Nothing here proves execution termination.
    """
    state = classify_execution(detail)
    previous = previous or {}
    fingerprint = progress_fingerprint(detail)
    same = (previous.get('fingerprint') == fingerprint
            and all(key not in previous or previous[key] == detail.get(key)
                    for key in ('status', 'finished', 'engine')))
    since = previous.get('unchanged_since', now) if same else now
    if not isinstance(since, (float, int)) or not math.isfinite(since) or since > now:
        since = now
    empty_prepare = (str(detail.get('status', '')).lower() in ('prepare', 'preparing')
        and detail.get('finished') is False and not detail.get('log')
        and not detail.get('measures') and not detail.get('engine')
        and not state['status_conflict'] and not detail.get('status_conflict'))
    stale = empty_prepare and same and now-since >= stale_seconds
    return {'checked_at': now, 'fingerprint': fingerprint, 'unchanged_since': since,
        'status': detail.get('status'), 'finished': detail.get('finished'),
        'engine': detail.get('engine'),
        'state': 'stale_unobservable_prepare' if stale else 'activity_unconfirmed',
        'active_capacity_required': not stale, 'execution_termination_confirmed': False}


def isolated_capacity_observation(record, detail, *, now, stale_seconds):
    """Construction opt-in: assess one fresh exact-ID resource snapshot once.

    Callers must separately prove durable exclusive scope. Retain the existing
    stale Running and empty Prepare policies without a second network read.
    Changed/invalid/conflicting evidence keeps capacity; no replay is authorized.
    """
    ident = record.get('execution_id')
    if (not ident or detail.get('execution_id') != ident
            or detail.get('workflow_id') not in (None, record.get('workflow_id'))):
        return {'checked_at': now, 'state': 'exact_execution_snapshot_mismatch',
                'active_capacity_required': True, 'execution_termination_confirmed': False}
    state = classify_execution(detail)
    if state['terminal_confirmed'] and not detail.get('status_conflict'):
        return {'checked_at': now, 'state': 'confirmed_terminal',
                'active_capacity_required': False, 'execution_termination_confirmed': True}
    previous = record.get('resource_observation') or {}
    baseline = record.get('unconfirmed_execution_evidence') or {}
    # A saved exact-ID baseline may supply the first continuous observation,
    # but isolation age alone is never sufficient.
    if (not previous.get('fingerprint') and baseline.get('execution_id') == ident
            and baseline.get('workflow_id') in (None, record.get('workflow_id'))
            and progress_fingerprint(baseline) == progress_fingerprint(detail)
            and all(baseline.get(k) == detail.get(k) for k in ('status', 'finished', 'engine'))):
        previous = {'fingerprint': progress_fingerprint(baseline),
                    'unchanged_since': record.get('isolated_at', now),
                    **{k: baseline.get(k) for k in ('status', 'finished', 'engine')}}
    observation = isolated_resource_observation(previous, detail, now=now,
                                                 stale_seconds=stale_seconds)
    rows = detail.get('measures') or []
    valid = bool(rows) and all(isinstance(r, list) and len(r) in (9, 13)
        and all(isinstance(v, (int, float)) and not isinstance(v, bool)
                and math.isfinite(v) and v >= 0
                for v in (r[2:6] if len(r) == 9 else r[2:9])) for r in rows)
    same = (previous.get('fingerprint') == observation['fingerprint']
            and all(k not in previous or previous[k] == detail.get(k)
                    for k in ('status', 'finished', 'engine')))
    stale_running = (same and valid and str(detail.get('status', '')).lower() == 'running'
        and detail.get('finished') is False and not state['status_conflict']
        and not detail.get('status_conflict')
        and now - observation['unchanged_since'] >= stale_seconds)
    if stale_running:
        observation.update(state='stale_unconfirmed', active_capacity_required=False)
    return observation
