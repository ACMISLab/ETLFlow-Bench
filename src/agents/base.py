"""Shared native-platform contract; no private reference data enter agent inputs."""
from __future__ import annotations

from copy import deepcopy
import json
import re
from typing import Any, TypedDict, Protocol, NotRequired
from abc import ABC, abstractmethod

from src.agents.common.budget import TaskBudget, BudgetExceeded, BudgetAccountingError, MAX_MODEL_CALLS, MAX_TOTAL_TOKENS
from src.agents.common.operators import catalog_for_prompt


PLATFORM_CONTRACT = """Build an executable native Apache Hop workflow from TASK and OPERATOR_CATALOG.
TASK supplies source schemas, assigned storage access, independent per-field sample_values,
and target field business requirements. Samples are incomplete and not aligned rows.
Use those requirements for filters, formulas, row grain, nulls, formatting and duplicates;
never invent rules, hard-code output rows, read targets or use private reference answers.
Choose and configure every reader, transformation, writer, SQL, mapping and edge yourself.
The executor only validates/executes and never completes a workflow. The response parser
requires valid JSON and never repairs punctuation, values, nodes or edges.
Workflow shape: {"node":[{"node_id":"id","node_name":"name","operation_id":"catalog_id",
"operation_name":"catalog_name","params":{}}],"edges":[{"edge_id":"id",
"source_node_id":"parent_id","target_node_id":"child_id"}]}.
Use unique IDs/names, an acyclic graph and exactly one connected writer per target.
Parameters must follow catalog schemas and params_example; examples illustrate syntax,
not this task's solution. Use exact native codes and stream types, not SQL type spellings.
Trace fields after selection, renaming, grouping and reshaping. Named input parameters
must match direct predecessor node_name. Follow catalog sorting, branch and routing rules;
source readers copy rows to consumers, other transforms distribute by default unless
params.distribute=false. Use dedicated operators; allow native scripts only for local
logic no dedicated operator can express, explaining each exception briefly in the plan.
Execution/schema success alone is not business correctness. When business review is
required, fix its concrete issues within the same call/version budget. Real output may
be returned; gold and scores never are. Ignore output ordering, preserve duplicate counts.
Feedback output_tables contain complete row arrays in each table's fields order.
Keep plans concise and use only the method's required output format.
"""


def dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), default=str)



def extract_json(text: str, *, allow_fence: bool = False) -> dict:
    """Parse one exact JSON object, optionally enclosed in a single Markdown fence."""
    if not isinstance(text, str) or not text.strip():
        raise ValueError('LLM returned empty text')
    if allow_fence:
        fenced = re.fullmatch(
            r'(?P<fence>(?P<marker>`|~)(?P=marker){2,})(?:[ \t]*json)?[ \t]*\r?\n'
            r'(?P<body>.*?)\r?\n[ \t]*(?P=fence)(?P=marker)*',
            text.strip(), re.IGNORECASE | re.DOTALL,
        )
        if fenced:
            text = fenced['body']

    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError(f'Duplicate JSON key: {key}')
            result[key] = value
        return result

    def constant(value):
        raise ValueError(f'Non-JSON numeric constant: {value}')

    result = json.loads(text, object_pairs_hook=pairs, parse_constant=constant)
    if not isinstance(result, dict):
        raise ValueError('LLM JSON top level must be an object')
    return result


def execution_feedback(observation: dict) -> dict:
    """Return actual errors and observations, ordered for repair readability."""
    from src.agents.common.feedback import ordered_execution_feedback
    return ordered_execution_feedback(observation)


def targets(task: dict) -> list[dict]:
    value = task.get("target_schema", [])
    return value if isinstance(value, list) else [value]


class SourceTable(TypedDict):
    table_id: str
    columns: list[dict]
    access: dict
    table_name: NotRequired[str]
    storage_type: NotRequired[str]
    row_count: NotRequired[int]
    sample_values: dict[str, list[Any]]


class AgentInput(TypedDict):
    source_tables: list[SourceTable]
    target_schema: list[dict]
    business_requirements_mode: NotRequired[bool]


class AgentOutput(TypedDict):
    workflow: dict
    input_tokens: int
    output_tokens: int
    status: str
    trace: list[dict]
    budget: dict


class Agent(Protocol):
    def run(self, task_data: dict[str, Any]) -> dict[str, Any]: ...


def column_samples(rows, columns, limit=5):
    """Independent distinct values per column; no fabricated row relationships."""
    result = {}
    for column in columns:
        name = column['name']
        values = rows.get(name, []) if isinstance(rows, dict) else [row.get(name) for row in rows]
        selected, seen = [], set()
        for value in values:
            key = dumps(value)
            if key not in seen:
                selected.append(deepcopy(value)); seen.add(key)
            if len(selected) >= limit:
                break
        result[name] = selected
    return result


def public_task(task: dict, sample_limit: int = 5) -> AgentInput:
    """One allowlisted model input, shared by every construction method."""
    sources = []
    for source in task['source_tables']:
        item = {key: deepcopy(source[key]) for key in
                ('table_id', 'table_name', 'storage_type', 'columns', 'row_count', 'access') if key in source}
        item['sample_values'] = column_samples(source.get('sample_values', source.get('sample_rows', [])),
                                                source['columns'], sample_limit)
        sources.append(item)
    output = [{key: deepcopy(target[key]) for key in ('table_id', 'table_name', 'columns', 'access')
               if key in target} for target in targets(task)]
    result = {'source_tables': sources, 'target_schema': output}
    if task.get('business_requirements_mode'):
        result['business_requirements_mode'] = True
    return result


def initial_workflow(task: dict) -> dict:
    return {"node": [], "edges": []}


def validate_workflow(flow: dict, task: dict) -> dict:
    """Validate an agent-authored graph; preserve every node, parameter and edge."""
    if not isinstance(flow, dict) or set(flow) != {"node", "edges"} or not isinstance(flow["node"], list) or not isinstance(flow["edges"], list):
        raise ValueError("Workflow must contain exactly node and edges arrays")
    result = deepcopy(flow)
    for index, node in enumerate(result["node"]):
        if not isinstance(node, dict) or set(node) != {"node_id", "node_name", "operation_id", "operation_name", "params"}:
            expected = {"node_id", "node_name", "operation_id", "operation_name", "params"}
            supplied = set(node) if isinstance(node, dict) else set()
            raise ValueError(f"node[{index}] requires exactly node_id, node_name, operation_id, operation_name and params; "
                             f"missing={sorted(expected-supplied)}, unexpected={sorted(supplied-expected)}. I/O references are not workflows")
        if not isinstance(node["params"], dict) or any(k in node["params"] for k in ("source_ref", "target_ref")):
            raise ValueError("Specify native parameters, not source_ref/target_ref")
        for key in ("node_id", "node_name", "operation_id", "operation_name"):
            if not isinstance(node[key], str) or not node[key] or node[key] != node[key].strip():
                raise ValueError("Node identifiers must be nonempty strings without surrounding whitespace")
    for edge in result["edges"]:
        if not isinstance(edge, dict) or set(edge) != {"edge_id", "source_node_id", "target_node_id"}:
            raise ValueError("Edges require edge_id, source_node_id and target_node_id")
        if any(not isinstance(v, str) or not v or v != v.strip() for v in edge.values()):
            raise ValueError("Edge IDs and endpoints must be nonempty strings without surrounding whitespace")
    if len({e['edge_id'] for e in result['edges']}) != len(result['edges']):
        raise ValueError("Edge IDs must be unique")
    ids = [node.get("node_id") for node in result["node"]]
    if any(not node_id for node_id in ids) or len(ids) != len(set(ids)):
        raise ValueError("Every node must have a distinct nonempty node_id")
    names = [node.get("node_name") for node in result["node"]]
    if any(not name for name in names) or len(names) != len(set(names)):
        raise ValueError("Every node must have a distinct nonempty node_name")
    adjacency = {node_id: [] for node_id in ids}
    indegree = dict.fromkeys(ids, 0)
    for edge in result["edges"]:
        source, target = edge.get("source_node_id"), edge.get("target_node_id")
        if source not in indegree or target not in indegree:
            raise ValueError("Edge endpoints must refer to existing node IDs")
        adjacency[source].append(target)
        indegree[target] += 1
    ready = [node_id for node_id, degree in indegree.items() if degree == 0]
    visited = 0
    while ready:
        node_id = ready.pop()
        visited += 1
        for child in adjacency[node_id]:
            indegree[child] -= 1
            if indegree[child] == 0:
                ready.append(child)
    if visited != len(ids):
        raise ValueError("Workflow contains a dependency cycle")
    return result


def require_outputs(flow: dict, task: dict) -> None:
    required = {target["access"]["table"] for target in targets(task)}
    actual = [n.get("params", {}).get("table") for n in flow["node"]
              if n.get("operation_id", "").lower() == "tableoutput"]
    if set(actual) != required or len(actual) != len(required):
        raise ValueError("Add exactly one connected TableOutput for every requested target")
    incoming = {edge["target_node_id"] for edge in flow["edges"]}
    if any(n["node_id"] not in incoming for n in flow["node"]
           if n.get("operation_id", "").lower() == "tableoutput"):
        raise ValueError("Every TableOutput must have an incoming edge")


class BaseAgent(ABC):
    name = "native"

    def __init__(self, client, catalog, observe, *, max_tokens: int | None = None, llm_options: dict | None = None,
                 max_model_calls: int = MAX_MODEL_CALLS, max_total_tokens: int | None = MAX_TOTAL_TOKENS):
        self.client, self.catalog, self.observe = client, catalog, observe
        self.max_tokens = max_tokens
        self.llm_options = llm_options or {"extra_body": {"thinking": {"type": "disabled"}}}
        self.max_model_calls, self.max_total_tokens = max_model_calls, max_total_tokens

    @abstractmethod
    def build_workflow(self, task: AgentInput) -> AgentOutput:
        """Build a complete native workflow without reading benchmark answers."""
        raise NotImplementedError

    def run(self, task: AgentInput) -> AgentOutput:
        return self.build_workflow(public_task(task))

    def start(self) -> None:
        self._event_offset = len(getattr(self.client, "events", []))
        self._input_tokens = self._output_tokens = 0
        self.trace = []
        self.budget = TaskBudget(self.max_model_calls, self.max_total_tokens)

    def predict(self, messages: list[dict]) -> str:
        token_limit = self.max_tokens
        if hasattr(self.client, 'preflight'):
            context_limit = self.client.preflight(messages, self.llm_options)
            if context_limit is not None:
                token_limit = context_limit if token_limit is None else min(token_limit, context_limit)
        output_limit = self.budget.admit(messages, token_limit)
        options = {**self.llm_options, 'max_retries': 1}
        offset = len(getattr(self.client, 'events', []))
        result = self.client.predict(messages, max_tokens=output_limit, **options)
        events = getattr(self.client, 'events', None)
        if events is not None:
            recent = events[offset:]
            if not recent or any(not e.get('usage_available', True) for e in recent):
                raise BudgetAccountingError('Model response did not provide complete token usage')
            used_input = sum(e.get('input_tokens', 0) for e in recent)
            used_output = sum(e.get('output_tokens', 0) for e in recent)
        elif isinstance(result, tuple) and len(result) >= 4:
            used_input, used_output = result[2:4]
        else:
            raise BudgetAccountingError('Model response did not provide token usage')
        self.budget.record(used_input, used_output)
        if isinstance(result, tuple) and len(result) >= 4:
            self._input_tokens += int(result[2] or 0)
            self._output_tokens += int(result[3] or 0)
        return result if isinstance(result, str) else result[0]

    def budget_stop(self, error, flow, task, **extra):
        self.trace.append({'event': 'budget_stop', 'reason': error.reason, **error.details})
        return self.finish(flow, task, 'budget_exhausted', budget_reason=error.reason, **extra)

    def finish(self, flow: dict, task: dict, status: str, **extra) -> dict:
        events = getattr(self.client, "events", None)
        if events is not None:
            new_events = events[self._event_offset:]
            input_tokens = sum(int(e.get("input_tokens", e.get("prompt_tokens", 0)) or 0) for e in new_events)
            output_tokens = sum(int(e.get("output_tokens", e.get("completion_tokens", 0)) or 0) for e in new_events)
        else:
            input_tokens, output_tokens = self._input_tokens, self._output_tokens
        try:
            flow = validate_workflow(flow, task)
        except (ValueError, KeyError, TypeError):
            pass  # Keep the final failed candidate for reproducible failure scoring.
        return {"workflow": flow, "input_tokens": input_tokens, "output_tokens": output_tokens,
                "trace": self.trace, "status": status, 'budget': self.budget.snapshot(), **extra}

    def prompt_catalog(self):
        return catalog_for_prompt(self.catalog)

    def context(self, task: dict, **extra) -> str:
        return dumps({"TASK": public_task(task), "OPERATOR_CATALOG": self.prompt_catalog(), **extra})

    def check_business_output(self, task, observation, item):
        """Optional public-output verification, charged to the same task budget."""
        if not task.get('business_requirements_mode'):
            return True
        if not observation.get('success') or not observation.get('schema_match'):
            return False
        feedback = execution_feedback(observation)
        raw = self.predict([
            {'role':'system','content': 'Check the actual ETL output only against public requirements and observable evidence. '
             'Check record selection, formulas, reporting grain, nulls, formatting and duplicate multiplicity. '
             'Actual table rows are arrays in the supplied fields order; all rows are retained. '
             'Use schema_checks for type compatibility, not the JSON spelling of numeric values. '
             'Ignore row and column order. Source sample_values are independent column samples, not paired rows or complete source data. '
             'They cannot prove source membership, joins, aggregate values, record selection or duplicate multiplicities. '
             'You have no reference answer. Return JSON only: '
             '{"satisfied":null,"issues":[],"unverifiable":["requirement and missing evidence"]}. '
             'Use false only for a demonstrated violation; each issue must identify the public requirement and actual evidence. '
             'Use true only when every requirement is verifiable and satisfied. Otherwise use null and list missing evidence. '
             'Do not invent unspecified rules or infer full-source facts from samples.'},
            {'role':'user','content':dumps({'TASK':public_task(task),'actual_output':{
                'schema_checks': feedback.get('schema_checks', []),
                'output_tables': feedback.get('output_tables', {})}})}])
        item['business_output_review_raw_response'] = raw
        answer = extract_json(raw)
        if ('satisfied' not in answer or answer['satisfied'] not in (True, False, None)
                or (answer['satisfied'] is not None and not isinstance(answer['satisfied'], bool))
                or not isinstance(answer.get('issues'), list)
                or not isinstance(answer.get('unverifiable'), list)
                or any(not isinstance(x, str) or not x.strip()
                       for key in ('issues', 'unverifiable') for x in answer[key])):
            raise ValueError('Output review requires satisfied boolean/null and string arrays issues/unverifiable')
        if ((answer['satisfied'] is False) != bool(answer['issues'])
                or (answer['satisfied'] is None and not answer['unverifiable'])
                or (answer['satisfied'] is True and answer['unverifiable'])):
            raise ValueError('Review verdict contradicts its demonstrated issues or missing evidence')
        item['business_output_review'] = answer
        # Missing evidence is not a defect to repair. Preserve the executable
        # candidate for independent scoring without claiming it is correct.
        return answer['satisfied'] is not False

    def prepare_candidate(self, flow: dict, task: dict, item: dict) -> tuple[dict, dict]:
        candidate = validate_workflow(flow, task)
        return candidate, deepcopy(candidate)

    @staticmethod
    def parse_workflow(raw: str, item: dict | None = None) -> tuple[dict, dict]:
        from src.agents.common.feedback import AgentFormatError, error_feedback
        try:
            answer = extract_json(raw)
        except ValueError as exc:
            detail = error_feedback(exc, raw=raw, stage="response_json")["error_details"]
            raise AgentFormatError(str(exc), detail) from exc
        return answer.get("workflow", answer), answer
