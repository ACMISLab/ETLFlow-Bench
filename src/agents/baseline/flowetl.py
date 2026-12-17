"""Author FlowETL Planner/Validator with documented feedback-contract corrections."""

import logging, json
from typing import Literal
from src.agents.base import PLATFORM_CONTRACT, dumps, validate_workflow, initial_workflow, public_task, require_outputs, extract_json
from src.agents.common.budget import BudgetExceeded
from src.agents.common.checked_native import CheckedNativeAgent


PLANNER_PROMPT = """
You are FlowETL's Planner. Use the supplied source tables and field requirements to create
a native-platform transformation plan satisfying the target schema. If validator feedback
is present, improve the previous plan by fixing every reported critical error. Respect
column dependencies: a field must exist before use and cannot be used after removal.
Return JSON only: {"task_summary":"concise plan","source_schema":{...},
"workflow":{"node":[...],"edges":[...]}}. Include all required readers and writers.
Only source data, target schema and field descriptions are available. Never request or
read target-table rows, reference outputs or gold answers. Target bindings are write-only.
"""

VALIDATOR_PROMPT = """
You are FlowETL's independent Validator. Statically examine the proposed workflow
against the task and operator documentation. Check unique node IDs/names, acyclic
dependencies, exact operator parameter contracts, source/target bindings, referenced
columns, column order and data types. Verify that each field exists before it is used,
that joins refer to the correct input fields, and that required ordering is respected.
Report only critical syntax or logic errors that break correctness. Do not execute the
workflow or request target data. Return JSON only: {"errors":["short critical error",...]}.
An empty errors array means that the plan is syntactically and logically valid.
Every reader and writer must explicitly specify its catalog operator and native parameters.
Check SQL, connection identifiers, field mappings and destinations against public access
metadata. The executor will not supply missing readers, writers or mapping nodes.
Compare type families, not SQL/native spellings: Integer is compatible with BIGINT,
String with TEXT/VARCHAR/CHAR. Trace actual field changes through the graph before
reporting a missing field. Report a concrete failing node and reason, not a speculative
alternative transformation. If no critical error exists, return {"errors":[]} exactly;
never put success messages such as "No critical errors" inside the errors array.
The parameter_contract_errors list comes from the platform's strict parameter checker.
Every listed error must be fixed before execution, even if the intended logic is sound.
For semantic checks, trace field lineage and row cardinality: an append combines rows,
whereas a join combines related records by keys. Do not invent missing filter thresholds
or reject an assumption solely because target values are unavailable.
"""


class _Chain:
    def __init__(self, invoke):
        self.invoke = invoke


class FlowETLAgent(CheckedNativeAgent):
    name = 'flowetl'
    method_version = 'repository_e22711f_native_feedback_corrected'
    upstream_commit = 'e22711f5cd48e59a217199fc3766d6b790095abd'

    def __init__(self, *args, llm_options=None, **kwargs):
        super().__init__(*args, llm_options=llm_options, **kwargs)
        self.llm_options = {
            **self.llm_options,
            'extra_body': {
                **(self.llm_options.get('extra_body') or {}),
                'response_format': {'type': 'json_object'},
            },
        }

    def build_workflow(self, task):
        task = public_task(task)
        self.start()
        flow = initial_workflow(task)
        public = public_task(task)
        samples = [{'table_id': s['table_id'], 'sample_values': s['sample_values']}
                   for s in public['source_tables']]
        state = {'task': public, 'dataset_name': [s['table_id'] for s in task['source_tables']],
                 'abstraction': samples, 'iterations': 1, 'is_valid': False}
        logger = logging.getLogger(__name__)
        try:
            while True:
                item = {'iteration': state['iterations']}
                # Record failures too, including failed or budget-rejected calls.
                self.trace.append(item)
                def generate(payload):
                    raw = self.predict([
                        {'role': 'system', 'content': PLATFORM_CONTRACT + PLANNER_PROMPT},
                        {'role': 'user', 'content': dumps(payload)}])
                    item['planner_response'] = raw
                    candidate, answer = raw, {}
                    item['parameter_contract_errors'] = []
                    try:
                        candidate, answer = self.parse_workflow(raw, item)
                        candidate, expanded = self.prepare_candidate(candidate, task, item)
                        require_outputs(expanded, task)
                    except (ValueError, KeyError, TypeError) as exc:
                        # Preserve invalid responses verbatim. The Planner must repair
                        # them on its next turn, through the existing Validator loop.
                        item['parameter_contract_errors'].append(str(exc))
                    return {'pipeline': candidate,
                            'parameter_contract_errors': item['parameter_contract_errors'],
                            'flowetl_schema': answer.get('flowetl_schema', answer.get('source_schema'))}
                def validate(payload):
                    raw = self.predict([
                        {'role': 'system', 'content': PLATFORM_CONTRACT + VALIDATOR_PROMPT},
                        {'role': 'user', 'content': dumps(payload)}])
                    item['validator_response'] = raw
                    try:
                        answer = extract_json(raw)
                        if not isinstance(answer.get('errors'), list) or any(
                                not isinstance(e, str) or not e.strip() for e in answer['errors']):
                            raise ValueError('Validator must return an errors array of nonempty strings')
                        return answer
                    except (ValueError, AttributeError) as exc:
                        return {'errors': ['Invalid Validator response: ' + str(exc)]}
                state = planner(state, data_engineering_chain=_Chain(generate),
                                flowetl_documentation=self.prompt_catalog(), logger=logger)
                if isinstance(state.get('pipeline'), dict):
                    flow = state['pipeline']
                state = validator(state, plan_validation_chain=_Chain(validate),
                                  flowetl_documentation=self.prompt_catalog(), logger=logger)
                item['controller_state'] = {'iterations': state['iterations'], 'is_valid': state['is_valid'],
                                           'errors': state['errors']}
                if router(state) == 'END':
                    break
            if not state.get('is_valid'):
                return self.finish(flow, task, 'validation_budget_exhausted', method_version=self.method_version)
            observed = self.observe(validate_workflow(flow, task), final=True)
            self.trace.append({'stage': 'execution', 'observation': observed})
            return self.finish(flow, task, 'completed' if observed.get('success') else 'execution_failed',
                               method_version=self.method_version)
        except BudgetExceeded as exc:
            return self.budget_stop(exc, flow, task, method_version=self.method_version)
        except Exception as exc:
            # The upstream controller wraps chain exceptions in Exception. Unwrap
            # budget/infrastructure failures so the runner does not misclassify them.
            cause = exc
            while cause.__context__ is not None:
                cause = cause.__context__
            if isinstance(cause, BudgetExceeded):
                return self.budget_stop(cause, flow, task, method_version=self.method_version)
            if not isinstance(cause, (ValueError, KeyError, TypeError)):
                raise cause
            self.trace.append({'stage': 'method_failure', 'error': str(cause)})
            return self.finish(flow, task, 'planning_failed', method_version=self.method_version)


GraphState = dict
MAX_RETRIES = 3

def planner(state: GraphState, *, data_engineering_chain, flowetl_documentation, logger) -> GraphState:

  logging_prefix = f"Planner [{state['iterations']}]"
  logger.info(f"{logging_prefix} - Entered Planner")
  logger.info(f"{logging_prefix} - Input pipeline : {json.dumps(state.get('pipeline', None), indent=2)}")

  # extract any feedback from the previous validation round
  feedback = state.get("errors", None)
  feedback_text = json.dumps(feedback, ensure_ascii=False, indent=2) if feedback else None

  logger.info(f"{logging_prefix} : feedback - {'No feedback received from Validator' if not feedback else feedback_text}")
  next_state = dict(state)
  iteration = state.get("iterations", -1)

  # compute a plan at the start of the cycle or if there is any previous feedback
  if iteration == 1 or feedback:

    # extract artifacts required by the planning agent
    task = state.get("task", None)
    dataset_name = state.get("dataset_name", None) 
    abstraction = state.get("abstraction", None)

    logger.info(f"{logging_prefix} - Invoking plan generation chain")

    # assemble the prompt and invoke the plan generation chain
    try:
      result = data_engineering_chain.invoke({ 
        "task": task, 
        "documentation" : flowetl_documentation, 
        "dataset_name" : dataset_name, 
        "abstraction" : abstraction, 
        "feedback" : feedback_text,
        "previous_pipeline": state.get('pipeline')
      })
    except Exception as e:
      raise Exception(f"Error occured during data engineering chain invokation: {str(e)}")
      
    logger.info(f"{logging_prefix} - Chain succesfully invoked")

    # extract the pipeline of flowetl functions generated and update the graph state
    new_pipeline = result.get('pipeline', None)
    next_state["pipeline"] = new_pipeline
    next_state["flowetl_schema"] = result.get('flowetl_schema', None)
    next_state['parameter_contract_errors'] = result.get('parameter_contract_errors', [])

    logger.info(f"{logging_prefix} - Output pipeline : {json.dumps(new_pipeline, indent=2)}")

  # if there is no feedback given, the plan is valid
  next_state["is_valid"] = feedback == []

  logger.info(f"{logging_prefix} - Generated plan is { 'valid' if feedback == [] else 'not valid'}")
  logger.info(f"{logging_prefix} - Graph state updated. Exiting Planner.")

  return next_state

def validator(state : GraphState, *, plan_validation_chain, flowetl_documentation, logger) -> GraphState:

  logging_prefix = f"Validator [{state['iterations']}]"
  logger.info(f"{logging_prefix} - Entered Validator")

  # extract required artifacts for validation from previous state
  task = state.get("task", None)
  pipeline = state.get("pipeline", None)
  flowetl_schema = state.get("flowetl_schema", None)

  logger.info(f"{logging_prefix} - Invoking validation chain")

  try:
    # assemble validation prompt and extract any generated feedback
    result = plan_validation_chain.invoke({ 
      "task": task, "flowetl_schema": flowetl_schema, "pipeline": pipeline,
      "documentation": flowetl_documentation,
      "parameter_contract_errors": state.get('parameter_contract_errors', [])
    })
  except Exception as e:
    raise Exception(f"Error occured during within the plan validation chain : {str(e)}")

  logger.info(f"{logging_prefix} - Validation process complete")

  # update the state and return
  next_state = dict(state)
  # Upstream Feedback and Planner use errors, while Validator/router used
  # validation. Use the declared errors contract throughout; never change a plan.
  validation = state.get('parameter_contract_errors', []) + result['errors']
  next_state["errors"] = validation
  next_state['is_valid'] = not validation

  # check if the validator spotted any validation, if none then we exit the graph
  if validation:
    logger.info(f"{logging_prefix} - Validation errors : {json.dumps(validation)}")
    iters = next_state.get("iterations")
    next_state["iterations"] = iters + 1
  else:
    # no validation returned by the validator, therefore the plan must be valid
    logger.info(f"{logging_prefix} - No validation errors encountered, plan is syntactically and logically valid.")
    next_state["is_valid"] = True

  logger.info(f"{logging_prefix} - Graph state updated. Exiting Validator.")
  return next_state

def router(state: GraphState) -> Literal["CONTINUE", "END"]:
  validation = state.get("errors", [])
  iters = state.get("iterations", 0)

  if validation and iters <= MAX_RETRIES:
    # allow 3 iterations before failing the graph 
    return "CONTINUE"
  else:
    # graph run out of iterations to compute a valid plan or the plan is valid
    return "END"
