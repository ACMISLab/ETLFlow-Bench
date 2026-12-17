import csv
import math
from graphlib import TopologicalSorter
from collections import Counter
from decimal import Decimal, InvalidOperation
from pathlib import Path



class CsvRowLimitExceeded(ValueError):
    pass


def read_csv(path: Path, *, max_rows: int | None = None) -> tuple[list[str], list[dict[str, str | None]]]:
    with path.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        fields = list(reader.fieldnames or [])
        if len(fields) != len(set(fields)):
            raise ValueError(f"CSV 字段名重复：{path}")
        rows = []
        for row in reader:
            if max_rows is not None and len(rows) >= max_rows:
                raise CsvRowLimitExceeded(f"CSV 超过离线读取上限 {max_rows} 行：{path}")
            if None in row:
                raise ValueError(f"CSV 数据列数多于表头：{path}")
            rows.append(row)
        return fields, rows


SCORING_POLICY = 'typed_bags_v2_native_nulls_decimal_exact_float_12g'


class ScoringError(RuntimeError):
    """Unusable reference or incomplete observation, never a model-generation error."""


def workflow_graph_f1(predicted, reference):
    """Compare native DAGs by operator ID and pairwise directed reachability.

    Return WGF1 and the node counts used to distinguish operator and dependency
    differences. Pass None for an observed missing submission, not a missing
    archive. Missing or malformed references raise ScoringError.
    """
    def graph(workflow):
        if (not isinstance(workflow, dict) or not isinstance(workflow.get('node'), list)
                or not isinstance(workflow.get('edges'), list) or not workflow['node']):
            raise ValueError('Expected a nonempty node array and an edges array')
        operators = {}
        for node in workflow['node']:
            node_id, operation_id = node['node_id'], node['operation_id']
            if (not isinstance(node_id, str) or not node_id.strip() or node_id in operators
                    or not isinstance(operation_id, str) or not operation_id.strip()):
                raise ValueError('Expected a unique node ID and a nonempty operator ID')
            operators[node_id] = operation_id

        parents = {node_id: set() for node_id in operators}
        for edge in workflow['edges']:
            source, target = edge['source_node_id'], edge['target_node_id']
            if source not in parents or target not in parents:
                raise ValueError('Edge references an unknown node')
            parents[target].add(source)

        ancestors = {}
        for node_id in TopologicalSorter(parents).static_order():
            ancestors[node_id] = parents[node_id].union(*(ancestors[parent] for parent in parents[node_id]))
        return operators, ancestors

    try:
        reference_ops, reference_ancestors = graph(reference)
    except (KeyError, TypeError, ValueError) as error:
        raise ScoringError('Invalid reference workflow graph') from error
    try:
        predicted_ops, predicted_ancestors = graph(predicted)
    except (KeyError, TypeError, ValueError):
        predicted_ops, predicted_ancestors = {}, {}

    operator_matches = sum((Counter(predicted_ops.values()) & Counter(reference_ops.values())).values())
    reference_by_operator = {}
    for node_id, operation_id in reference_ops.items():
        reference_by_operator.setdefault(operation_id, []).append(node_id)
    pairs = [(candidate, gold) for candidate, operation_id in predicted_ops.items()
             for gold in reference_by_operator.get(operation_id, ())]

    # Each clique is a one-to-one mapping whose members agree on reachability.
    compatible = [0] * len(pairs)
    for right, (predicted_right, reference_right) in enumerate(pairs):
        for left in range(right):
            predicted_left, reference_left = pairs[left]
            if (predicted_left != predicted_right and reference_left != reference_right
                    and (predicted_left in predicted_ancestors[predicted_right])
                    == (reference_left in reference_ancestors[reference_right])
                    and (predicted_right in predicted_ancestors[predicted_left])
                    == (reference_right in reference_ancestors[reference_left])):
                compatible[left] |= 1 << right
                compatible[right] |= 1 << left

    matched_nodes = 0

    def search(remaining, size):
        nonlocal matched_nodes
        matched_nodes = max(matched_nodes, size)
        if matched_nodes == operator_matches:
            return

        # Each color is an independent set, so a clique uses at most one of
        # its pairs. The color count bounds extensions in each search prefix.
        ordered = []
        uncolored = remaining
        colors = 0
        while uncolored:
            colors += 1
            available = uncolored
            while available:
                bit = available & -available
                vertex = bit.bit_length() - 1
                ordered.append((bit, vertex, colors))
                uncolored ^= bit
                available &= ~(bit | compatible[vertex])

        for bit, vertex, upper_bound in reversed(ordered):
            if size + upper_bound <= matched_nodes or matched_nodes == operator_matches:
                break
            search(remaining & compatible[vertex], size + 1)
            remaining ^= bit

    search((1 << len(pairs)) - 1, 0)
    predicted_nodes, reference_nodes = len(predicted_ops), len(reference_ops)
    return {'wgf1': 2 * matched_nodes / (predicted_nodes + reference_nodes),
            'predicted_nodes': predicted_nodes, 'reference_nodes': reference_nodes,
            'operator_matches': operator_matches, 'matched_nodes': matched_nodes}


def compare_results(fields, expected, actual, columns):
    """Decode legacy gold markers once; never collapse native output strings."""
    types = dict(columns)
    valid = (len(fields) == len(set(fields)) and set(fields) == set(types)
             and len(actual['fields']) == len(set(actual['fields']))
             and set(actual['fields']) == set(fields))
    if not valid:
        return {'fields_match': False, 'row_multiset_match': False}
    if any(set(row) != set(fields) for row in expected + actual['rows']):
        raise ScoringError('Result row fields differ from declared schema')

    def value(cell, kind, gold):
        if cell is None or gold and cell in ('', '<null>'):
            return ('null',)
        if kind.startswith(('INT', 'BIGINT', 'SMALLINT', 'TINYINT', 'DECIMAL', 'NUMERIC')):
            number = Decimal(str(cell))
            if not number.is_finite():
                raise ValueError('Non-finite numeric result')
            if kind.startswith(('INT', 'BIGINT', 'SMALLINT', 'TINYINT')) and number != number.to_integral_value():
                raise ValueError('Fractional value in integer result')
            return ('number', number)
        if kind.startswith(('DOUBLE', 'FLOAT', 'REAL')):
            # Preserve the established float comparison while its tolerance is
            # audited. Exact IEEE equality mislabels equivalent aggregate orders.
            number = float(cell)
            if not math.isfinite(number):
                raise ValueError('Non-finite floating result')
            return ('float', format(0.0 if number == 0 else number, '.12g'))
        if kind.startswith('BOOL'):
            text = str(cell).lower()
            if text not in ('true', 'false', '1', '0', 'y', 'n'):
                raise ValueError('Invalid boolean in result')
            return ('bool', text in ('true', '1', 'y'))
        return ('text', str(cell))

    def bag(rows, gold):
        return Counter(tuple(value(row[name], types[name].upper(), gold) for name in fields) for row in rows)

    try:
        wanted = bag(expected, True)
    except (ValueError, TypeError, InvalidOperation, OverflowError) as error:
        raise ScoringError('Reference value is incompatible with declared target type') from error
    try:
        observed = bag(actual['rows'], False)
    except (ValueError, TypeError, InvalidOperation, OverflowError) as error:
        return {'fields_match': True, 'row_multiset_match': False,
                'expected_rows': len(expected), 'actual_rows': len(actual['rows']),
                'invalid_actual_value': str(error)}
    return {'fields_match': True, 'row_multiset_match': wanted == observed,
            'expected_rows': len(expected), 'actual_rows': len(actual['rows']),
            'missing_rows': sum((wanted-observed).values()),
            'unexpected_rows': sum((observed-wanted).values())}


def score(task, actual_by_target):
    """Compare complete result bags; this evaluator is never a model tool."""
    wanted = {t['table_id'] for t in task['target_schema']}
    missing = sorted(wanted - set(actual_by_target))
    extra = sorted(set(actual_by_target) - wanted)
    results = {}
    for target in task['target_schema']:
        ref = target['table_id']
        if ref not in actual_by_target:
            results[ref] = {'row_multiset_match': False, 'error': 'missing_target'}
            continue
        try:
            fields, rows = read_csv(Path(task['_directory']) / 'expected_tables' / target['csv']['file_name'])
        except (ValueError, OSError) as error:
            raise ScoringError('Independent reference artifact cannot be read') from error
        actual = actual_by_target[ref]
        if actual.get('row_count') != len(actual.get('rows', [])):
            raise ScoringError('Actual target row_count differs from complete rows')
        results[ref] = compare_results(fields, rows, actual,
                                      [(c['name'], c['type']) for c in target['columns']])
    correct = not missing and not extra and all(r['row_multiset_match'] for r in results.values())
    return {'correct': correct, 'accuracy': int(correct), 'targets': results, 'scoring_policy': SCORING_POLICY,
            'missing_targets': missing, 'unexpected_targets': extra}

def summarize(results, planned=None):
    count = len(results)
    denominator = count if planned is None else planned
    if not isinstance(denominator, int) or denominator < count or denominator < 0:
        raise ValueError('Planned task count must be an integer at least completed count')
    calls = [call for result in results for call in result['calls']]
    known_input = sum(c['input_tokens'] for c in calls if c['usage_available'])
    known_output = sum(c['output_tokens'] for c in calls if c['usage_available'])
    return {
        'usage_complete': all(r['usage_complete'] for r in results),
        'completed': count,
        'planned': denominator,
        'is_final': count == denominator,
        'correct': sum(result.get('correct', False) for result in results),
        'executable': sum(result.get('execution_success', False) for result in results),
        'accuracy': sum(result.get('correct', False) for result in results) / denominator if denominator else None,
        'execution_success_rate': sum(result.get('execution_success', False) for result in results) / denominator if denominator else None,
        'mean_agent_seconds': sum(result.get('agent_seconds', 0) for result in results) / count if count else None,
        'known_input_tokens': known_input,
        'known_output_tokens': known_output,
        'mean_known_input_tokens': known_input / count if count else None,
        'mean_known_output_tokens': known_output / count if count else None,
        'unknown_usage_calls': sum(not c['usage_available'] for c in calls),
        'model_calls': len(calls),
        'infrastructure_failures': sum(r['status'] == 'infrastructure_error' for r in results),
    }


