"""Concrete diagnostics from submitted text, graph and real platform feedback."""
from copy import deepcopy
import json
import re
from .operators import ContractError


class AgentFormatError(ValueError):
    def __init__(self, message, detail):
        super().__init__(message)
        self.detail = detail


def json_structure_context(text, position):
    """Describe the original prefix only; do not parse, fix or emit replacement JSON."""
    stack, quoted, escaped, mismatch = [], False, False, None
    for offset, char in enumerate(text[:position + 1]):
        if quoted:
            if escaped:
                escaped = False
            elif char == '\\':
                escaped = True
            elif char == '"':
                quoted = False
            continue
        if char == '"':
            quoted = True
        elif char in '{[':
            stack.append({'container': 'object' if char == '{' else 'array', 'opened_at': offset})
        elif char in '}]':
            expected = 'object' if char == '}' else 'array'
            if not stack or stack[-1]['container'] != expected:
                mismatch = {'character': offset, 'actual': char,
                            'open_container': stack[-1] if stack else None}
                break
            stack.pop()
    return {'open_containers_at_error': stack[-12:], 'inside_string': quoted,
            'first_mismatched_closer': mismatch,
            'diagnostic_only': 'Positions refer to the parsed original JSON text; no corrected JSON is generated.'}


def graph_diagnostics(workflow, node_ids=None):
    """Read submitted wiring and declared field lifecycle, never infer a new graph."""
    def entries(value):
        return [item for item in value if isinstance(item, dict)] if isinstance(value, list) else []
    def mapping(value):
        return value if isinstance(value, dict) else {}
    if not isinstance(workflow, dict):
        return []
    nodes = entries(workflow.get('node'))
    by_id = {n.get('node_id'): n for n in nodes}
    rows = []
    for n in nodes:
        if node_ids is not None and n.get('node_id') not in node_ids:
            continue
        op, params = n.get('operation_id'), mapping(n.get('params'))
        incoming = [e.get('source_node_id') for e in entries(workflow.get('edges'))
                    if e.get('target_node_id') == n.get('node_id')]
        actual = [by_id.get(i, {}).get('node_name') for i in incoming]
        row = {'node_id': n.get('node_id'), 'node_name': n.get('node_name'),
               'operation_id': op, 'incoming_node_ids': incoming, 'incoming_node_names': actual}
        if op in {'rowsjoin', 'append', 'rowsmerge'}:
            keys = ('head_name', 'tail_name') if op == 'append' else (('reference', 'compare') if op == 'rowsmerge' else ('transform1', 'transform2'))
            row['declared_inputs'] = {key: params.get(key) for key in keys}
            if op in {'rowsjoin', 'append'}:
                row['input_reference_matches_edges'] = (len(incoming) == 2 and
                    len(set(incoming)) == 2 and sorted(str(x) for x in actual) ==
                    sorted(str(params.get(key)) for key in keys))
                row['contract'] = 'Two distinct direct upstream node_names must match the two configured inputs. Parameters do not create edges.'
        elif op == 'selectvalues':
            fields = mapping(params.get('fields'))
            selected = entries(fields.get('field'))
            row['selected_input_fields'] = [f.get('name') for f in selected]
            row['selected_output_fields'] = [f.get('rename') or f.get('name') for f in selected]
            row['meta_input_fields'] = [f.get('name') for f in entries(fields.get('meta'))]
            row['select_unspecified'] = fields.get('select_unspecified')
            row['contract'] = 'Selection/rename precedes meta conversion. Meta cannot restore a removed field. Multiple incoming streams are not a key join.'
        elif op in {'groupby', 'memorygroupby'}:
            row['group_fields'] = [f.get('name') for f in entries(mapping(params.get('group')).get('field'))]
            row['aggregate_output_fields'] = [f.get('aggregate') for f in entries(mapping(params.get('fields')).get('field'))]
            row['all_rows'] = params.get('all_rows', False)
            row['contract'] = 'Normal grouped output contains group keys and named aggregate outputs; subject fields are not retained automatically.'
        elif op == 'mongodbinput':
            row['output_json'] = params.get('output_json')
            row['declared_output_fields'] = ([params.get('json_field_name')] if params.get('output_json') else
                [f.get('field_name') for f in entries(mapping(params.get('mongo_fields')).get('mongo_field'))])
        rows.append(row)
    return rows


def error_feedback(error, *, raw=None, workflow=None, stage="validation"):
    """Read evidence only. Never repair JSON or modify the submitted graph."""
    detail = {"stage": stage, "error_type": type(error).__name__, "message": str(error)}
    if isinstance(error, ContractError):
        return {"error": str(error), "error_details": deepcopy(error.errors)}
    if isinstance(error, AgentFormatError):
        detail.update(deepcopy(error.detail))
    elif isinstance(error, json.JSONDecodeError):
        pos = error.pos
        detail.update(stage=stage, line=error.lineno, column=error.colno, character=pos,
                      source_excerpt=error.doc[max(0, pos-100):pos+160], excerpt_start=max(0, pos-100))
        detail['json_structure'] = json_structure_context(error.doc, pos)
    if isinstance(workflow, dict):
        nodes = workflow.get("node")
        for node in nodes if isinstance(nodes, list) else ():
            if not isinstance(node, dict):
                continue
            name = node.get("node_name", "")
            if isinstance(name, str) and name and (name + ".params" in str(error) or "'" + name + "'" in str(error)):
                detail.update(node_id=node.get("node_id"), node_name=name, operation_id=node.get("operation_id"))
                break
        match = re.search(r"([\w .-]+\.params(?:\.[\w]+|\[\d+\])*)", str(error))
        if match:
            detail["parameter_path"] = match[1].strip()
    return {"error": str(error), "error_details": detail}


def ordered_execution_feedback(observation):
    """Put the actionable error first; retain full actual logs and output evidence."""
    order = ("stage", "execution_evidence", "error_summary", "failed_nodes", "engine_errors", "graph_diagnostics",
             "input_stream_diagnostics", "metadata_diagnostic_errors", "error_details", "error",
             "success", "schema_match", "schema_checked", "schema_checks", "observations",
             "observation_error", "output_tables", "execution_log")
    result = {key: deepcopy(observation[key]) for key in order if key in observation}
    if observation.get("schema_checked") is False:
        result.pop("schema_match", None)
        result.pop("schema_checks", None)
    if 'output_tables' in result:
        # Lossless table encoding: field names once, then complete rows in that order.
        result['output_tables'] = {
            name: {**table, 'rows': [[row[field] for field in table['fields']] for row in table['rows']]}
            for name, table in result['output_tables'].items()}
    return result


def input_stream_evidence(workflow, failed_ids, read_fields):
    """Read each real predecessor separately; never synthesize a merged schema."""
    nodes = {node['node_id']: node for node in workflow['node']}
    observations, failures = [], []
    for node_id in nodes:
        if node_id not in failed_ids:
            continue
        predecessors = [edge['source_node_id'] for edge in workflow['edges']
                        if edge['target_node_id'] == node_id]
        streams = []
        for upstream in predecessors:
            source = nodes[upstream]
            try:
                fields = read_fields(source['node_name'])
                streams.append({'node_id': upstream, 'node_name': source['node_name'],
                                'fields': fields, 'provenance': 'platform.inputOutputFields.after'})
            except Exception as error:
                failures.append({'node_id': node_id, 'upstream_node_id': upstream,
                                 'available': False, 'error_type': type(error).__name__,
                                 'message': str(error)})
        row = {'node_id': node_id, 'actual_predecessors': predecessors, 'streams': streams}
        if len(predecessors) == len(streams) == 2:
            left, right = (stream['fields'] for stream in streams)
            # Differences are facts, not a claim that every two-input operator
            # requires equal layouts (a join normally has different columns).
            row['positional_layout_differences'] = [
                {'position': index, 'left': left[index] if index < len(left) else None,
                 'right': right[index] if index < len(right) else None}
                for index in range(max(len(left), len(right)))
                if index >= len(left) or index >= len(right) or left[index] != right[index]]
        observations.append(row)
    return observations, failures


def execution_details(log, workflow):
    names = {node.get('node_name'): node.get('node_id')
             for node in workflow.get('node', []) if isinstance(node, dict)}
    errors, failed = [], []
    lines = str(log).splitlines()
    for index, line in enumerate(lines):
        match = re.search(r' - (.+?)\.\d+ - ERROR:\s*(.*)', line)
        if not match:
            continue
        name, message = match.groups()
        if not message.strip() or re.search(r'\w+(?:Exception|Error):\s*$', message):
            # Hop often writes the exception class and its message separately.
            for following in lines[index+1:index+13]:
                detail = re.search(r' - ' + re.escape(name) + r'\.\d+ - (.*)', following)
                if not detail or not detail.group(1).strip():
                    continue
                text = detail.group(1).strip()
                if text.startswith(('at ', 'Finished ', 'Error initializing transform')):
                    continue
                if text.startswith('ERROR:'):
                    text = text[len('ERROR:'):].strip()
                if text:
                    message = (message + ' ' + text).strip()
                    break
        if message and message not in errors:
            errors.append(message)
        node = {'node_name': name, 'node_id': names.get(name)}
        if name in names and node not in failed:
            failed.append(node)
    # Read root messages from the original log too: Java often puts them after ERROR wrappers.
    for line in lines:
        match = re.search(r' - (.+?)\.\d+ - (.*)', line)
        if not match or match.group(1) not in names:
            if re.search(r'\bERROR\b|Caused by:|\w+Exception:', line) and line not in errors:
                errors.append(line)
            continue
        message = match.group(2).strip()
        if re.search(r'Data too long|Data truncation:|Unknown column|Incorrect .*value|out of range|Parse error near', message):
            if not message.startswith(('at ', 'Caused by:')) and message not in errors:
                errors.append(message)
    # Specific parser/SQL messages precede generic exception and initialization wrappers.
    concrete = [s for s in errors if s and s != 'Unexpected error' and
                not s.startswith(('Error initializing transform', 'Transform ['))]
    useful = next((s for s in concrete if 'Error compiling JSONPath' in s or
                     re.search(r"does not exist|Unknown column|Data too long|Data truncation:|Parse error near|Couldn't find field|must be supplied|Unknown data type|Please specify", s)),
                  concrete[0] if concrete else (errors[0] if errors else None))
    return {'engine_errors': errors, 'error_summary': useful, 'failed_nodes': failed}
