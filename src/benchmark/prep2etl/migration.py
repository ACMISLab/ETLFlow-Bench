"""Adapt the published initial and reference graphs to current operator contracts."""
from copy import deepcopy
from src.agents.base import validate_workflow
from src.agents.common.operators import contracts

READERS = {'tableinput', 'csvinput', 'jsoninput', 'mongodbinput'}
# SelectMetadataChange's constructor uses false for both flags; unset string
# conversion options are serialized as empty native XML values.
META_DEFAULTS = {'date_format_lenient': False, 'lenient_string_to_number': False,
                 **dict.fromkeys(('storage_type', 'conversion_mask', 'date_format_locale',
                    'date_format_timezone', 'decimal_symbol', 'grouping_symbol', 'currency_symbol', 'encoding'), '')}


def migrate(flow):
    result = deepcopy(flow)
    changes = []
    definitions = contracts()
    for node in result['node']:
        op, params = node['operation_id'], node['params']
        for spec in definitions[op]['parameters']:
            key = spec['name']
            if key not in params and key in definitions[op]['required_parameters']:
                value = False if key == 'distribute' and op in READERS else deepcopy(spec['default'])
                params[key] = value
                changes.append({'node_id': node['node_id'], 'path': key, 'action': 'explicit_native_default', 'value': value})
        if op == 'selectvalues':
            for i, field in enumerate(params['fields'].get('meta', [])):
                for key, value in META_DEFAULTS.items():
                    if key not in field:
                        field[key] = value
                        changes.append({'node_id': node['node_id'], 'path': f'fields.meta[{i}].{key}',
                                        'action': 'explicit_conversion_default', 'value': value})
        if op == 'calculator':
            for i, calculation in enumerate(params['calculation']):
                if calculation['calc_type'] == 'A + B':
                    calculation['calc_type'] = 'ADD'
                    changes.append({'node_id': node['node_id'], 'path': f'calculation[{i}].calc_type',
                                    'action': 'native_add_enum', 'before': 'A + B', 'after': 'ADD'})
    # Old implicit fan-in becomes an explicit concatenation with the same edge
    # order. Java multi-input programs are not rewritten mechanically.
    for node in list(result['node']):
        incoming = [e for e in result['edges'] if e['target_node_id'] == node['node_id']]
        if len(incoming) <= 1 or definitions[node['operation_id']]['graph']['input_count'] != 1:
            continue
        if node['operation_id'] == 'userdefinedjavaclass':
            continue
        by_id = {n['node_id']: n for n in result['node']}
        previous = incoming[0]['source_node_id']
        result['edges'] = [e for e in result['edges'] if e not in incoming]
        for i, edge in enumerate(incoming[1:], 1):
            ident = f'sft_append_{node["node_id"]}_{i}'
            if ident in by_id:
                raise ValueError('Migration node ID collision')
            added = {'node_id': ident, 'node_name': ident, 'operation_id': 'append', 'operation_name': 'Append',
                     'params': {'head_name': by_id[previous]['node_name'],
                                'tail_name': by_id[edge['source_node_id']]['node_name'], 'distribute': True}}
            result['node'].append(added)
            by_id[ident] = added
            for suffix, parent in (('head', previous), ('tail', edge['source_node_id'])):
                result['edges'].append({'edge_id': ident+'_'+suffix, 'source_node_id': parent, 'target_node_id': ident})
            previous = ident
        result['edges'].append({'edge_id': previous+'_out', 'source_node_id': previous, 'target_node_id': node['node_id']})
        changes.append({'node_id': node['node_id'], 'action': 'explicit_append', 'old_edges': incoming})
    validate_workflow(result, {})
    return result, changes


