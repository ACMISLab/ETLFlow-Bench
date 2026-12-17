"""Conservative execution-state interpretation shared by all API consumers."""
from __future__ import annotations

from typing import Any, Mapping


TERMINAL_STATUSES = frozenset({
    'finished', 'finished (with errors)', 'stopped (with errors)',
    'completed', 'complete', 'succeeded', 'success', 'failed', 'error',
    'stopped', 'cancelled', 'canceled',
})
ACTIVE_STATUSES = frozenset({'prepare', 'preparing', 'running', 'halting', 'waiting', 'queued'})


def finished_flag(value: Any):
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        value = value.strip().lower()
        if value in {'true', '1', 'yes'}:
            return True
        if value in {'false', '0', 'no'}:
            return False
    return None


def classify_execution(detail: Mapping[str, Any]) -> dict:
    """Keep raw fields intact; absence and contradictions are NOT termination.

    logDetail returns an empty Prepare object even for an unsubmitted random ID.
    Status-only terminal history is supported, but an explicit false flag or an
    active status with finished=true requires reconciliation, never a guess.
    """
    status = str(detail.get('status') or '').strip()
    key = status.lower()
    flag = finished_flag(detail.get('finished'))
    evidence = bool(detail.get('log') or detail.get('measures') or detail.get('engine'))
    invalid_flag = ('finished' in detail and detail['finished'] is not None and flag is None)
    conflict = (invalid_flag or (key in TERMINAL_STATUSES and flag is False)
                or (key in ACTIVE_STATUSES and flag is True))
    terminal = key in TERMINAL_STATUSES and not conflict
    empty_prepare = key in {'', 'unknown', 'prepare', 'preparing'} and not evidence and not terminal
    normalized = 'Unknown' if conflict or empty_prepare or key not in ACTIVE_STATUSES | TERMINAL_STATUSES else status
    reason = ('status_finished_conflict' if conflict else 'terminal_status' if terminal
              else 'execution_not_observable' if empty_prepare else 'active_status'
              if key in ACTIVE_STATUSES else 'unrecognized_status')
    return {
        'normalized_status': normalized,
        'terminal_confirmed': terminal,
        'execution_observable': not empty_prepare and bool(status or evidence),
        'status_conflict': conflict,
        'status_reason': reason,
    }
