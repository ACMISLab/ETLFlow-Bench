"""Paper-based Pipeline-Agent: generate, execute and inspect one operator at a time."""

import json
from copy import deepcopy
from src.agents.base import public_task, PLATFORM_CONTRACT, dumps, validate_workflow, initial_workflow, require_outputs, extract_json
from src.agents.common.budget import BudgetExceeded
from src.agents.common.checked_native import CheckedNativeAgent, SEMANTIC_CHECKLIST


PIPELINE_PROMPT = """
You are Pipeline-Agent. Build the pipeline incrementally, one native operator per turn.
Each new operator is executed; use its schema, first five rows and execution errors to
decide the next operator. Maintain the accepted pipeline and use its observed intermediate results.
The platform replays the accumulated graph; it does not cache intermediate tables.
Return exactly one action as JSON:
{"plan":"brief purpose of this step","action":"append","node":{...},"parents":["parent_id"]}
To repair a failed or incorrect existing step use action="replace", its existing node_id,
and the corrected incoming parents. Include all readers and writers as native operators.
Add one operator at a time. Reader nodes use parents=[]; other nodes need upstream parents.
When all target writers exist, return {"plan":"brief completion statement","action":"finish"}.
Do not return a whole new graph. An execution failure leaves the accepted graph unchanged.
CURRENT_WORKFLOW starts empty. Choose and configure each reader yourself. Only
current_workflow lists accepted nodes. If an append fails, fix it with append again.
Use replace only for a node that is actually present in current_workflow.
There are at most ten model calls, including repairs and the separate finish action.
Use the remaining calls to complete the required transformations and target writers,
then finish. Do not spend a call restating an already accepted step.
Catalog shared_parameter entries refer to the complete parameter definition in
OPERATOR_CATALOG.shared_parameters; use it just as an inline parameter template.
The complete current graph is supplied once, in the latest state. Earlier actions,
schemas, sample rows and failures remain in the conversation for reflection.
Before each action, check remaining_model_calls and identify the remaining required
transformations, target writers and finish action in your brief plan. Prefer one native
operator that performs several related field calculations or renames when its catalog
supports them; still emit and execute only ONE operator per turn. Do not substitute a
script for a sequence of available dedicated operators.
Configure target field mapping explicitly. The executor does not insert SelectValues,
drop extra fields, rename fields or quote identifiers for you. Select/rename/convert
when necessary for the requested fields. GroupBy.all_rows=true can retain original
rows with group aggregates; it requires sorted input. MemoryGroupBy has no all_rows
parameter and changes row grain. Choose between these based on the required grain.
When a step fails, inspect the concrete error and available upstream fields before
retrying. Casting dirty text directly to Integer is not cleaning: remove only the
documented formatting with a native text operator before conversion. A target insert
error requires checking upstream names, values, lengths and types; do not repeat the
same writer unchanged. Missing intermediate fields must be generated or referenced by
their actual names. Never infer that a rejected candidate became part of the graph.
"""


class NativePipelineAgent(CheckedNativeAgent):
    name = "pipeline_agent"

    def __init__(self, client, catalog, observe, *, max_steps: int = 96, **kwargs):
        super().__init__(client, catalog, observe, **kwargs)
        self.max_steps = max_steps

    def prompt_catalog(self):
        return factor_catalog(super().prompt_catalog())

    def predict(self, messages):
        return super().predict(latest_graph_messages(messages))

    def finish(self, flow, task, status, **extra):
        return super().finish(flow, task, status,
                              method_version='parrot_sec6_pipeline_engineering_v2', **extra)

    def build_workflow(self, task):
        task = public_task(task)
        self.start()
        flow = initial_workflow(task)
        known_schemas = {}
        messages = [{"role": "system", "content": PLATFORM_CONTRACT + SEMANTIC_CHECKLIST + PIPELINE_PROMPT},
                    {"role": "user", "content": self.context(task, CURRENT_WORKFLOW=flow)}]
        for step in range(1, self.max_steps + 1):
            try:
                raw = self.predict(messages)
            except BudgetExceeded as exc:
                return self.budget_stop(exc, flow, task)
            messages.append({"role": "assistant", "content": raw})
            item = {"step": step, "raw_response": raw}
            try:
                answer = extract_json(raw, allow_fence=True)
                action = answer.get("action")
                item["action"] = answer
                if action == "finish":
                    expanded = validate_workflow(flow, task)
                    require_outputs(expanded, task)
                    self.trace.append(item)
                    return self.finish(flow, task, "completed")
                if action not in {"append", "replace"}:
                    raise ValueError("Use append, replace or finish")
                node, parents = answer["node"], answer["parents"]
                existing_ids = {n["node_id"] for n in flow["node"]}
                is_reader = str(node.get("operation_id", "")).lower() in {"tableinput", "csvinput", "jsoninput", "mongodbinput"}
                if not isinstance(parents, list) or not set(parents) <= existing_ids or (not parents and not is_reader):
                    raise ValueError("Readers may have no parents; other operators need existing upstream node IDs")
                if action == "append" and node["node_id"] in existing_ids:
                    raise ValueError("Node already exists; use replace")
                if action == "replace" and node["node_id"] not in existing_ids:
                    raise ValueError("Cannot replace a missing node")
                candidate = deepcopy(flow)
                candidate["node"] = [n for n in candidate["node"] if n["node_id"] != node["node_id"]] + [node]
                candidate["edges"] = [e for e in candidate["edges"] if e["target_node_id"] != node["node_id"]]
                candidate["edges"] += [{"edge_id": f"step_{step}_{i}", "source_node_id": parent,
                                        "target_node_id": node["node_id"]} for i, parent in enumerate(parents)]
                candidate, expanded = self.prepare_candidate(candidate, task, item)
                field_errors = observed_field_errors(node, parents, known_schemas, task)
                if field_errors:
                    item['observed_field_errors'] = field_errors
                    item['parameter_contract_errors'].extend(field_errors)
                observation = (self.contract_observation(item) or
                               self.observe(expanded, focus_ids=[node["node_id"]], final=False))
                item["observation"] = observation
                if observation.get("success"):
                    flow = candidate
                    update_schemas(known_schemas, flow, node['node_id'], observation)
                feedback = {"observation": concise_observation(observation), "current_workflow": flow}
            except BudgetExceeded as exc:
                self.trace.append(item)
                return self.budget_stop(exc, flow, task)
            except (ValueError, KeyError, TypeError) as exc:
                item["error"] = str(exc)
                feedback = {"error": str(exc), "current_workflow": flow}
            self.trace.append(item)
            feedback['remaining_model_calls'] = self.budget.max_calls - self.budget.calls
            feedback['remaining_token_budget'] = (None if self.budget.max_total_tokens is None else
                                                  self.budget.max_total_tokens - self.budget.input_tokens - self.budget.output_tokens)
            feedback['repair_action'] = ('replace an existing accepted node, or append a corrected '
                                         'version of a rejected/missing node, including readers')
            messages.append({"role": "user", "content": dumps(feedback)})
        return self.finish(flow, task, "step_budget_exhausted")


TEMPLATE_NOTE = (' Configuration template: fill names and task-specific values; '
                 'adjust types and options before use.')


def factor_catalog(catalog):
    """Factor repeated routing documentation; retain every operator and parameter."""
    operators = deepcopy(catalog)
    common = {}
    for operator in operators:
        params = []
        for parameter in operator.get('parameters', []):
            if parameter.get('name') == 'distribute':
                # Only share byte-identical definitions, never merge differing defaults.
                key = next((k for k, v in common.items() if v == parameter), None)
                if key is None:
                    key = 'distribute_' + str(len(common) + 1)
                    common[key] = parameter
                params.append({'shared_parameter': key})
            else:
                description = parameter.get('description', '')
                if description.endswith(TEMPLATE_NOTE):
                    parameter['description'] = description[:-len(TEMPLATE_NOTE)]
                params.append(parameter)
        operator['parameters'] = params
    return {'shared_parameters': common,
            'template_note_for_all_object_array_parameters': TEMPLATE_NOTE.strip(),
            'operators': operators}


def concise_observation(observation):
    """Expose the paper's schema/head(5)/error observation, preserving raw trace elsewhere."""
    result = {k: deepcopy(observation[k]) for k in
              ('success', 'schema_checked', 'schema_match', 'schema_checks',
               'observations', 'error_summary', 'failed_nodes', 'observation_error')
              if k in observation}
    if observation.get('schema_checked') is False:
        result.pop('schema_match', None)
        result.pop('schema_checks', None)
    for item in result.get('observations', []):
        if isinstance(item.get('rows'), list):
            item['rows'] = item['rows'][:5]
    if not observation.get('success') or observation.get('observation_error'):
        if observation.get('error'):
            result['error'] = observation['error']
        if observation.get('engine_errors'):
            result['engine_errors'] = deepcopy(observation['engine_errors'])
    # After a writer executes the runtime returns the actual candidate table. The
    # paper observes samples, not every output row. Never inspect a reference table.
    if observation.get('output_tables'):
        previews = {}
        for ident, table in observation['output_tables'].items():
            if isinstance(table, dict):
                preview = {k: deepcopy(v) for k, v in table.items() if k != 'rows'}
                rows = table.get('rows', [])
                preview.update(row_count=len(rows), rows=deepcopy(rows[:5]))
                previews[ident] = preview
        if previews:
            result['candidate_output_previews'] = previews
    return result


def latest_graph_messages(messages):
    """Keep every action/observation, but serialize the current graph only once."""
    wire = deepcopy(messages)
    graph_messages = []
    for index, message in enumerate(wire):
        if message.get('role') != 'user':
            continue
        try:
            value = json.loads(message['content'])
        except (ValueError, TypeError):
            continue
        if isinstance(value, dict) and any(k in value for k in ('CURRENT_WORKFLOW', 'current_workflow')):
            graph_messages.append((index, value))
    for index, value in graph_messages[:-1]:
        value.pop('CURRENT_WORKFLOW', None)
        value.pop('current_workflow', None)
        wire[index]['content'] = dumps(value)
    return wire


def observed_field_errors(node, parents, known_schemas, task):
    """Check only certain single-input field references against actual observations.

    No schema is inferred for unseen branches, joins or scripts. No field names,
    expressions or graph structure are repaired automatically.
    """
    if len(parents) != 1 or parents[0] not in known_schemas:
        return []
    available = set(known_schemas[parents[0]])
    operation = node.get('operation_id', '').lower()
    params = node.get('params', {})
    required = []
    if operation in {'selectvalues', 'sortrows'}:
        required = [f.get('name') for f in params.get('fields', {}).get('field', [])]
    elif operation in {'groupby', 'memorygroupby'}:
        required = [f.get('name') for f in params.get('group', {}).get('field', [])]
        required += [f.get('subject') for f in params.get('fields', {}).get('field', [])]
    elif operation == 'calculator':
        for calculation in params.get('calculation', []):
            for key in ('field_a', 'field_b', 'field_c'):
                field = calculation.get(key)
                if field and field not in available:
                    required.append(field)
            if calculation.get('field_name'):
                available.add(calculation['field_name'])
    missing = sorted({f for f in required if f and f not in available})
    if not missing:
        return []
    return [f"Fields {missing!r} are absent from observed parent {parents[0]!r}; "
            f"available fields are {sorted(known_schemas[parents[0]])!r}. "
            'The candidate was not accepted. Correct its field references or add the required transformation first.']


def update_schemas(known_schemas, flow, changed_id, observation):
    """Invalidate descendants after replacing a node; trust actual observed fields only."""
    invalid = {changed_id}
    while True:
        expanded = invalid | {e['target_node_id'] for e in flow['edges'] if e['source_node_id'] in invalid}
        if expanded == invalid:
            break
        invalid = expanded
    for node_id in invalid:
        known_schemas.pop(node_id, None)
    for item in observation.get('observations', []):
        schema = item.get('schema')
        if item.get('node_id') and isinstance(schema, list):
            known_schemas[item['node_id']] = [f['name'] if isinstance(f, dict) else f for f in schema]
