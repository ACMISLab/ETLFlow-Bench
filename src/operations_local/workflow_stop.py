"""Send one stop request and confirm an exact execution within one budget."""
import math
import time

from src.operations_local.execution_status import classify_execution


def stop_workflow(platform, execution_id, workflow_id, timeout_seconds, poll_interval_seconds):
    for name, value in [('timeout_seconds', timeout_seconds), ('poll_interval_seconds', poll_interval_seconds)]:
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
            raise ValueError(f'{name} must be a finite positive number')
    started = time.monotonic()
    result = {'execution_id': execution_id, 'workflow_id': workflow_id,
        'success': False, 'stop_confirmed': False, 'terminal_confirmed': False,
        'timed_out': False, 'stop_request_accepted': False,
        'reason': 'timeout', 'status': None, 'last_execution': None}

    def error_detail(exc):
        return {'type': type(exc).__name__, 'http_status': getattr(exc, 'http_status', None),
                'endpoint': getattr(exc, 'endpoint', None)}

    with platform.request_budget(timeout_seconds) as deadline:
        platform._before_execution_poll()
        try:
            # Never retry a lost stop response here. Its effect may be observable
            # even when this request times out or returns an error.
            if time.monotonic() >= deadline:
                raise TimeoutError('Caller request budget exhausted')
            platform._client.post('/pipeline/stop', data={'executionId': execution_id})
            result['stop_request_accepted'] = True
        except Exception as exc:
            result['stop_request_error'] = error_detail(exc)
        while time.monotonic() < deadline:
            platform._before_execution_poll()
            try:
                detail = platform.get_execution_status(execution_id, workflow_id)
                if str(detail.get('execution_id')) != execution_id:
                    raise ValueError('Status response belongs to another execution')
                state = classify_execution(detail)
                result.update(last_execution=detail, status=detail.get('status'))
                # Do not accept a contradictory snapshot or a late response.
                if (time.monotonic() < deadline and state['terminal_confirmed']
                        and not detail.get('status_conflict')):
                    stopped = str(detail.get('status', '')).strip().lower() in {
                        'stopped', 'stopped (with errors)', 'cancelled', 'canceled'}
                    result.update(success=True, terminal_confirmed=True,
                        stop_confirmed=stopped,
                        reason='stopped' if stopped else 'execution_already_finished')
                    break
            except Exception as exc:
                result['last_query_error'] = error_detail(exc)
            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(min(poll_interval_seconds, remaining))
        result['timed_out'] = not result['success']
    result['elapsed_seconds'] = round(time.monotonic() - started, 6)
    return result
