"""Execution timing shared by dataset construction and evaluation.

Engine duration excludes workflow creation, environment setup, LLM calls and
result comparison. Client wall time includes submission, polling and transport;
it is a separate measurement and never substitutes for engine duration.
"""
import copy
import math
import re


def _seconds(value):
    if isinstance(value, bool) or value is None:
        return None
    try:
        value = float(value)
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) and value >= 0 else None


def _measure_seconds(value):
    """Parse the seconds display reported by UDI (for example ``0.003\"``)."""
    if not isinstance(value, str):
        return _seconds(value)
    text = value.strip()
    hms = re.fullmatch(r'(\d+):([0-5]?\d):([0-5]?\d(?:\.\d+)?)', text)
    if hms:
        hours, minutes, seconds = map(float, hms.groups())
        return _seconds(hours * 3600 + minutes * 60 + seconds)
    # Hop switches to minute/second notation for long node measurements.
    # Observed platform examples: 3' 39" and 3' 45".
    minute_seconds = re.fullmatch(r"(\d+)\s*'\s*([0-5]?\d(?:\.\d+)?)\s*\"", text)
    if minute_seconds:
        minutes, seconds = map(float, minute_seconds.groups())
        return _seconds(minutes * 60 + seconds)
    match = re.fullmatch(
        r'(\d+(?:\.\d+)?)\s*(milliseconds?|ms|seconds?|secs?|s|'
        r'minutes?|mins?|hours?|hrs?|毫秒|秒|分钟|小时|")?', text, re.IGNORECASE)
    if not match:
        return None
    number, unit = match.groups()
    factor = {'millisecond': .001, 'milliseconds': .001, 'ms': .001,
              '毫秒': .001, 'minute': 60, 'minutes': 60, 'min': 60,
              'mins': 60, '分钟': 60, 'hour': 3600, 'hours': 3600,
              'hr': 3600, 'hrs': 3600, '小时': 3600}.get((unit or '').lower(), 1)
    return _seconds(float(number) * factor)


def step_execution_timings(measures, engine=None):
    """Normalize ``/task/logDetail`` rows, preserving each node copy separately.

    The platform frontend maps local-engine time/status to indices 10/9 and
    direct-engine time/status to 6/8. UI column order is NOT response order.
    Missing/invalid measurements stay None, never zero or a log estimate.
    """
    if not isinstance(measures, (list, tuple)):
        return []
    time_index, status_index = (6, 8) if str(engine).lower() == 'direct' else (10, 9)
    timings = []
    for row in measures:
        if not isinstance(row, (list, tuple)) or not row or not isinstance(row[0], str) or not row[0].strip():
            continue
        raw = row[time_index] if len(row) > time_index else None
        seconds = _measure_seconds(raw)
        timings.append({
            'node_name': row[0],
            'copy_index': row[1] if len(row) > 1 else None,
            'duration_seconds': seconds,
            'status': row[status_index] if len(row) > status_index else None,
            'duration_source': 'platform_measures' if seconds is not None else None,
            'duration_unavailable_reason': None if seconds is not None else 'step_duration_not_reported_or_invalid',
            'raw_duration': copy.deepcopy(raw),
        })
    return timings


def step_execution_metrics(measures, engine=None, log=None):
    """Decode a raw node-copy snapshot; unknown engines retain raw values only."""
    if not isinstance(measures, (list, tuple)):
        return []
    engine_key = str(engine or '').lower()
    mapping = {
        'local': {'lines_input': 2, 'lines_output': 3, 'lines_read': 4,
                  'lines_written': 5, 'lines_updated': 6, 'lines_rejected': 7,
                  'errors': 8, 'status': 9, 'duration_seconds': 10,
                  'speed_rows_per_second': 11, 'activation': 12},
        'direct': {'initialization': 2, 'lines_input': 3, 'lines_read': 4,
                   'lines_written': 5, 'duration_seconds': 6,
                   'speed_rows_per_second': 7, 'status': 8},
    }.get(engine_key, {})
    fields = ('lines_input', 'lines_output', 'lines_read', 'lines_written',
              'lines_updated', 'lines_rejected', 'errors', 'status',
              'duration_seconds', 'speed_rows_per_second', 'activation', 'initialization')
    result = []
    for row in measures:
        if not isinstance(row, (list, tuple)) or not row or not isinstance(row[0], str) or not row[0].strip():
            continue
        step = {'node_name': row[0], 'copy_index': row[1] if len(row) > 1 else None,
                'engine': engine, 'metrics_source': 'platform_measures',
                'raw_measure': copy.deepcopy(row), 'unavailable_fields': {}}
        for field in fields:
            index = mapping.get(field)
            raw = row[index] if index is not None and index < len(row) else None
            if field in ('status', 'activation', 'initialization'):
                value = copy.deepcopy(raw)
            elif field == 'duration_seconds':
                value = _measure_seconds(raw)
            else:
                value = _seconds(raw.strip().replace(',', '') if isinstance(raw, str) else raw)
                if field != 'speed_rows_per_second' and value is not None:
                    value = int(value) if value.is_integer() else None
            step[field] = value
            if value is None:
                step['unavailable_fields'][field] = (
                    'unsupported_engine' if not mapping else
                    'not_reported_by_engine' if index is None else 'not_reported_or_invalid')
        # These two fields are frontend labels, not documented timing/count units.
        step['activation_semantics'] = 'platform_defined_unverified'
        step['initialization_semantics'] = 'platform_defined_unverified'
        marker = f" - {step['node_name']}.{step['copy_index']} - "
        step['log_lines'] = [line for line in (log or '').splitlines() if marker in line] if isinstance(log, str) and step['copy_index'] is not None else []
        step['log_source'] = 'execution_log_filtered_by_node_copy'
        result.append(step)
    return result


def execution_metrics(execution=None):
    execution = execution or {}
    seconds = _seconds(execution.get('duration_seconds'))
    source = (execution.get('duration_source') or 'platform_duration') if seconds is not None else None
    engine_ms = _seconds(execution.get('engineDurationMs'))
    if engine_ms is not None:
        seconds, source = engine_ms / 1000, 'platform_engine_timestamps'
    if seconds is None and execution.get('log'):
        from src.operations_local.etl_platform import ETLPlatform
        seconds = _seconds(ETLPlatform._extract_duration_seconds(execution['log']))
        source = 'platform_log' if seconds is not None else None
    steps = copy.deepcopy(execution['step_timings']) if isinstance(execution.get('step_timings'), list) else []
    if not steps:
        steps = step_execution_timings(execution.get('measures'), execution.get('engine'))
    return {'workflow_execution_seconds': seconds,
            'workflow_execution_wall_seconds': _seconds(execution.get('execution_wall_seconds')),
            'workflow_execution_time_source': source,
            'workflow_execution_id': execution.get('execution_id'),
            'workflow_execution_time_unavailable_reason': None if seconds is not None else
                ('engine_duration_not_reported' if execution else 'not_executed'),
            'workflow_execution_status': execution.get('status'),
            'workflow_step_timings': steps,
            'workflow_step_timings_unavailable_reason': None if steps else 'node_measures_not_reported',
            'workflow_step_count': len(steps),
            'workflow_step_measured_count': sum(_seconds(s.get('duration_seconds')) is not None for s in steps)}


def reference_timing_defaults(metrics=None):
    """Normalize historical answer metadata without executing or inventing time.

    Existing total timing/provenance is unchanged. Empty step lists mean not
    collected, not zero runtime. Existing node measurements are preserved.
    """
    result = copy.deepcopy(metrics or {})
    if not isinstance(result.get('workflow_step_timings'), list):
        result['workflow_step_timings'] = []
    steps = result['workflow_step_timings']
    result['workflow_step_count'] = len(steps)
    result['workflow_step_measured_count'] = sum(
        _seconds(step.get('duration_seconds')) is not None for step in steps)
    result['workflow_step_timings_unavailable_reason'] = (
        None if steps else result.get('workflow_step_timings_unavailable_reason') or 'legacy_node_timings_not_collected')
    return result


def normalize_execution(execution):
    """Preserve API fields and normalize reported timing without inventing it."""
    value = copy.deepcopy(execution)
    metrics = execution_metrics(value)
    value.update(duration_seconds=metrics['workflow_execution_seconds'],
                 duration_source=metrics['workflow_execution_time_source'],
                 duration_unavailable_reason=metrics['workflow_execution_time_unavailable_reason'],
                 step_timings=metrics['workflow_step_timings'],
                 step_metrics=step_execution_metrics(value.get('measures'), value.get('engine'), value.get('log')))
    return value


def merge_execution_timing(execution, detail):
    """Merge a same-execution timing refresh, never changing execution status.

    Some late responses omit measured copies or lose individual durations. Keep
    the earlier evidence for those copies; preserve the latest raw API response
    separately. Status/finished remain the caller's authoritative observation.
    """
    result = normalize_execution(execution)
    ident = result.get('execution_id')
    response_id = detail.get('execution_id', detail.get('executionId', detail.get('fireId')))
    if ident and response_id is not None and str(response_id) != str(ident):
        raise ValueError('Timing response belongs to another execution')
    later = normalize_execution(detail)
    if later['duration_seconds'] is not None and (
            result.get('duration_source') != 'platform_engine_timestamps' or
            later.get('duration_source') == 'platform_engine_timestamps'):
        if _seconds(later.get('engineDurationMs')) is not None:
            result['engineDurationMs'] = later['engineDurationMs']
        for key in ('duration_seconds', 'duration_source', 'duration_unavailable_reason'):
            result[key] = later[key]
    if later.get('log'):
        result['log'] = later['log']
    if later.get('measures'):
        result['measures'] = copy.deepcopy(later['measures'])
    if later.get('engine'):
        result['engine'] = later['engine']
    result['raw_execution_detail'] = copy.deepcopy(detail.get('raw_execution_detail', detail))
    steps = {(s['node_name'], str(s.get('copy_index'))): s for s in result['step_timings']}
    for step in later['step_timings']:
        key = (step['node_name'], str(step.get('copy_index')))
        if key not in steps or _seconds(step.get('duration_seconds')) is not None:
            steps[key] = step
    result['step_timings'] = list(steps.values())
    for key in ('log', 'measures', 'engine'):
        result.setdefault(key, None)
    result['step_metrics'] = step_execution_metrics(result['measures'], result['engine'], result['log'])
    return result
