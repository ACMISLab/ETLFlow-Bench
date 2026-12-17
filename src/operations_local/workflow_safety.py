"""Narrow, reviewed native-code signatures; not a general Java sandbox."""
from copy import deepcopy
import re

# Reviewed complete source: only getRow/copyOf/putRow, no external side effects.
# Keep this independent of the generator so generator changes require review.
REGEX_BUFFER_SOURCE = ('public boolean processRow() throws org.apache.hop.core.exception.HopException { '
    'Object[] r=getRow(); if(r==null){setOutputDone();return false;} '
    'putRow(data.outputRowMeta,java.util.Arrays.copyOf(r,data.outputRowMeta.size()+1)); return true; }')


def reviewed_stream_definition(definition, *, allow_field_copy=False):
    """Proof-only copy: replace exact audited row-local adapters with Dummy.

    Never submit this copy. Preserve the original executable and every config
    field locally; unknown code/config fails closed.
    """
    result = deepcopy(definition)
    reviewed = []
    common = {'name', 'type', 'description', 'distribute', 'copies', 'GUI', 'partitioning'}
    expected = {'clear_result_fields': False,
        'definitions': {'definition': [{'class_type': 'TRANSFORM_CLASS',
            'class_name': 'Processor', 'class_source': REGEX_BUFFER_SOURCE}]},
        'info_transforms': {'info_transform': []},
        'target_transforms': {'target_transform': []},
        'usage_parameters': {'usage_parameter': []}, 'fields': {'field': []}}
    for node in result.get('pipeline', {}).get('transform', []):
        if allow_field_copy and node.get('type') == 'SetValueField':
            # The constructor's exact row-local backup restore. This proof
            # changes no executable graph and enables no arbitrary expressions.
            params = {k: v for k, v in node.items() if k not in common}
            fields = params.get('fields', {})
            entries = fields.get('field', []) if isinstance(fields, dict) else []
            if (set(params) != {'fields'} or set(fields) != {'field'}
                    or not isinstance(entries, list) or len(entries) != 1):
                return None, []
            field = entries[0]
            if (not isinstance(field, dict) or set(field) != {'name', 'replaceby'}
                    or not isinstance(field['name'], str) or not field['name']
                    or '${' in field['name']
                    or not isinstance(field['replaceby'], str)
                    or not re.fullmatch(r'__pbf_backup_[0-9a-f]{8}', field['replaceby'])
                    or field['name'] == field['replaceby']):
                return None, []
            reviewed.append(node.get('name'))
            node.pop('fields')
            node['type'] = 'Dummy'
            continue
        if node.get('type') != 'UserDefinedJavaClass':
            continue
        if {k: v for k, v in node.items() if k not in common} != expected:
            return None, []
        reviewed.append(node.get('name'))
        for key in expected:
            node.pop(key)
        node['type'] = 'Dummy'
    return result, reviewed
