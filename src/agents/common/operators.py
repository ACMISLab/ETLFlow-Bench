"""Load ETL operator definitions, build the model catalog and validate workflows."""
from copy import deepcopy
from functools import lru_cache
import json
import math
from pathlib import Path


@lru_cache(maxsize=1)
def contracts():
    values = json.loads(Path(__file__).with_name('operator_contracts.json').read_text(encoding='utf-8'))
    return {value['id']: value for value in values}


def catalog_for_prompt(catalog):
    """Preserve catalog order and omit parameter metadata used only at runtime."""
    definitions = contracts()
    operators = [deepcopy(definitions[item['id']]) for item in catalog if item['id'] in definitions]
    for operator in operators:
        for parameter in operator['parameters']:
            for key in ('default', 'type', 'required'):
                parameter.pop(key, None)
    return operators


class ContractError(ValueError):
    def __init__(self, errors):
        self.errors = errors
        super().__init__('; '.join(f"{e.get('node_id')}.{e['parameter_path']}: {e['message']}" for e in errors))


def _issue(node_id, path, actual, expected, message, stage='parameter_validation'):
    return {'stage':stage, 'node_id':node_id, 'parameter_path':path,
            'actual':deepcopy(actual), 'expected_type':expected, 'message':message}


def _schema_errors(value, schema, node_id, path):
    types = schema.get('type', [])
    types = [types] if isinstance(types, str) else types
    predicates = {'null':lambda v:v is None, 'object':lambda v:isinstance(v, dict),
                  'array':lambda v:isinstance(v, list), 'string':lambda v:isinstance(v, str),
                  'boolean':lambda v:type(v) is bool, 'integer':lambda v:type(v) is int,
                  'number':lambda v:type(v) in (int,float) and math.isfinite(v)}
    expected = ' or '.join(types)
    if types and not any(predicates[t](value) for t in types):
        yield _issue(node_id,path,value,expected,f'must be {expected}')
        return
    if 'enum' in schema and value not in schema['enum']:
        yield _issue(node_id,path,value,{'enum':schema['enum']},'Value is outside the supported enum')
    if isinstance(value,str) and len(value)<schema.get('minLength',0):
        yield _issue(node_id,path,value,f"string length >= {schema['minLength']}",'String is too short')
    if isinstance(value,dict):
        properties=schema.get('properties',{})
        for key in schema.get('required',[]):
            if key not in value:
                yield _issue(node_id,path+'.'+key,{'missing':True},properties[key].get('type'),'Required parameter is missing')
        for key,child in value.items():
            if key in properties:
                yield from _schema_errors(child,properties[key],node_id,path+'.'+key)
            elif schema.get('additionalProperties') is False:
                yield _issue(node_id,path+'.'+key,child,{'allowed_keys':list(properties)},'Unexpected parameter')
    if isinstance(value,list) and 'items' in schema:
        for index,child in enumerate(value):
            yield from _schema_errors(child,schema['items'],node_id,f'{path}[{index}]')


def parameter_errors(operation_id,params,node_id):
    definition=contracts()[operation_id]
    schema={'type':'object','required':definition['required_parameters'],
            'properties':{p['name']:p['schema'] for p in definition['parameters']},'additionalProperties':False}
    errors=list(_schema_errors(params,schema,node_id,'params'))
    if errors:return errors
    if 'unique_normaliser_cells' in definition['validation_rules']:
        seen={}
        for index,field in enumerate(params['fields']['field']):
            cell=(field['value'],field['norm'])
            if cell in seen:
                errors.append(_issue(node_id,f'params.fields.field[{index}]',field,'unique (value,norm)',
                                     f'Duplicate output cell also declared at index {seen[cell]}'))
            else:seen[cell]=index
    return errors


def workflow_contract_errors(flow,catalog=None,*,graph=False):
    if not isinstance(flow,dict) or not isinstance(flow.get('node'),list):
        return [_issue(None,'node',flow,'array of nodes','Workflow must contain a node array')]
    definitions=contracts()
    allowed=set(definitions) if catalog is None else {o['id'] for o in catalog}
    errors=[]
    for index,node in enumerate(flow['node']):
        if not isinstance(node,dict):
            errors.append(_issue(None,f'node[{index}]',node,'object','Node must be an object'))
            continue
        ident=node.get('node_id',f'node[{index}]');params=node.get('params')
        if any(k in node or isinstance(params,dict) and k in params for k in ('source_ref','target_ref')):
            errors.append(_issue(ident,'params',params,'complete native parameters','I/O references are forbidden'))
            continue
        operation=node.get('operation_id')
        if operation not in definitions or operation not in allowed:
            errors.append(_issue(ident,'operation_id',operation,sorted(allowed),'Operator is not in the public operator catalog'))
            continue
        definition=definitions[operation]
        if node.get('operation_name')!=definition['name']:
            errors.append(_issue(ident,'operation_name',node.get('operation_name'),definition['name'],
                                 'operation_id and operation_name identify different component definitions'))
        errors.extend(parameter_errors(operation,params,ident))
        if graph and isinstance(params,dict):
            incoming=[e.get('source_node_id') for e in flow.get('edges',[]) if isinstance(e,dict) and e.get('target_node_id')==ident]
            by_id={n.get('node_id'):n.get('node_name') for n in flow['node'] if isinstance(n,dict)}
            names=[by_id.get(i) for i in incoming];rules=definition['graph']
            if len(incoming)!=rules['input_count']:
                error=_issue(ident,'edges',incoming,{'input_count':rules['input_count']},'Incorrect number of direct predecessors','graph_validation')
                error['actual_predecessors']=names;errors.append(error)
            for key in rules['named_predecessor_parameters']:
                if params.get(key) not in names:
                    error=_issue(ident,'params.'+key,params.get(key),{'direct_predecessor_names':names},
                                 'Named input is not a direct predecessor','graph_validation')
                    error['actual_predecessors']=names;errors.append(error)
            outgoing=[e.get('target_node_id') for e in flow.get('edges',[]) if isinstance(e,dict) and e.get('source_node_id')==ident]
            successors=[by_id.get(i) for i in outgoing]
            for key in rules.get('named_successor_parameters',[]):
                if params.get(key) and params[key] not in successors:
                    errors.append(_issue(ident,'params.'+key,params[key],{'direct_successor_names':successors},
                                         'Named branch is not a direct successor','graph_validation'))
            if operation=='switchcase' and isinstance(params.get('cases'),dict):
                for i,branch in enumerate(params['cases'].get('case',[])):
                    if isinstance(branch,dict) and branch.get('target_transform') not in successors:
                        errors.append(_issue(ident,f'params.cases.case[{i}].target_transform',branch.get('target_transform'),
                            {'direct_successor_names':successors},'Case destination is not a direct successor','graph_validation'))
            if len(outgoing)>rules.get('max_outputs',len(outgoing)):
                errors.append(_issue(ident,'edges',outgoing,{'max_outputs':rules['max_outputs']},
                                     'Too many outgoing branches','graph_validation'))
    return errors
