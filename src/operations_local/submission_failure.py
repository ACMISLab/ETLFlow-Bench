"""Sanitized run failures and bounded pacing, never a mutation replay policy."""
import math
import re
import time


def classify_submission_failure(message, *, status, method, endpoint, http_status=None):
    """An inner routing rejection is NOT an end-to-end negative acknowledgement.

    The gateway may have registered a task before invoking the engine. Keep the
    outer submission unknown even for the exact Feign no-instance signature.
    Do not search arbitrary data/SQL fields for a retry permission.
    """
    route_rejected = (method == 'POST' and endpoint == '/pipeline/run'
        and status in {500, 503} and re.search(
            r'\[503\] during \[POST\] to '
            r'\[http://uniplore-udi-server/udi-server/pipeline/run\] '
            r'\[ServerFeignClient#runPipeline\([^\]\r\n]*\)\]: '
            r'\[Load balancer does not contain an instance for the service uniplore-udi-server\]',
            str(message)) is not None)
    transport = status if http_status is None else http_status
    gateway_category = ({502: 'submission_gateway_bad_response',
                         504: 'submission_gateway_timeout'}.get(transport)
                        if method == 'POST' and endpoint == '/pipeline/run' else None)
    return {
        'submission_outcome': 'unknown', 'safe_to_replay': False,
        'backend_dispatch': 'no_available_instance' if route_rejected else 'unknown',
        'upstream_status': 503 if route_rejected else None,
        'error_category': 'backend_service_unavailable' if route_rejected else gateway_category,
    }


def failure_summary(error):
    """Only fixed diagnostic fields; never credentials, SQL or response bodies."""
    return {
        'http_status': getattr(error, 'http_status', getattr(error, 'status', None)),
        'platform_status': getattr(error, 'status', None),
        'error_category': getattr(error, 'error_category', None),
        'submission_outcome': getattr(error, 'submission_outcome', 'unknown'),
        'safe_to_replay': False,
        'backend_dispatch': getattr(error, 'backend_dispatch', 'unknown'),
        'upstream_status': getattr(error, 'upstream_status', None),
    }


def wait_for_submission_backoff(platform, *, failed_at, delay_seconds):
    """Pace a NEW submission; no request, probe or replay. Persist failed_at.

    Restart cannot renew elapsed cooldown. Clock rollback cannot extend one
    wait beyond delay_seconds. STOP and enclosing request budgets win.
    """
    failed_at, delay_seconds = float(failed_at), float(delay_seconds)
    if not math.isfinite(failed_at) or not math.isfinite(delay_seconds) or delay_seconds < 0:
        raise ValueError('Submission backoff requires finite time and nonnegative delay')
    remaining = min(delay_seconds, max(0, failed_at + delay_seconds - time.time()))
    end = time.monotonic() + remaining
    while True:
        platform._before_execution_poll()
        now = time.monotonic()
        budget = getattr(platform._client, '_request_deadline', None)
        if budget is not None and now >= budget:
            raise TimeoutError('Submission backoff exceeded caller request budget; no run submitted')
        if now >= end:
            return
        time.sleep(min(0.25, end - now, max(0, budget - now) if budget is not None else 0.25))
