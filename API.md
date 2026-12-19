# ETLFlowBench execution API v1

Use an HTTPS base URL ending in `/v1`. Local tests can use `http://127.0.0.1:8765/v1`. Send `Authorization: Bearer <API_KEY>` on every request. Never put the key in URLs, model prompts or experiment files. The execution service receives your task ID and workflow, including SQL and operator parameters. Do not include secrets or private connection settings.

## Python client

Copy [platform.example.json](platform.example.json) to `platform.json`, set the service URL and export `ETLFLOWBENCH_API_KEY`. The following example executes a published initial workflow and scores it locally without a model call. Run it from the benchmark root with the bundled task data.

```python
from pathlib import Path
from src.operations_remote import ExecutionRuntime
from src.optimize import bind_workflow, measure
from src.tasks import prepare_task

dataset = "workflow_optimization"
package = Path("data/benchmarks") / dataset / "tasks/task_00221_1"
task, adapted = prepare_task(package)
out = Path("example_results")
runtime = ExecutionRuntime("platform.json", out / "runtime", dataset)
try:
    public = runtime.prepare(adapted)
    workflow = bind_workflow(task["initial_workflow"], task, public)
    print(measure(runtime, workflow, task, package, out))
finally:
    runtime.close()
```

For construction, use `src.tasks.construction_task(package)` and set the dataset to `workflow_construction`. Give the agent the returned public task and `runtime.operators`. Call `runtime.observe(flow, focus_ids=[node_id], exploration=True)` for intermediate feedback or `runtime.observe(flow, final=True)` for the final answer. The final response includes target tables on success. The client checks the execution ID, workflow SHA-256 and engine-only timing scope. Only engine time counts toward speedup. The client records remote observations and the server retains native execution evidence.

## HTTP protocol

Send JSON bodies with `Content-Type: application/json`. The maximum request size is 4 MiB. For session creation and execution submission, supply an `Idempotency-Key` of 1–128 letters, digits, underscores or hyphens. Generate a unique value per logical submission. Reuse it with an identical body for a transport retry during the same session and server process. A changed body with the same key returns HTTP 409.

| Method | Path relative to /v1 | Purpose |
|---|---|---|
| GET | `/operators` | Enabled operator contracts |
| GET | `/usage` | Executions today and daily limit |
| POST | `/sessions` | Prepare one benchmark task |
| GET | `/sessions/{id}` | Poll for the public task and allowed operator IDs |
| POST | `/sessions/{id}/validate` | Check the graph and assigned data access without running it |
| POST | `/sessions/{id}/executions` | Queue a workflow |
| GET | `/executions/{id}` | Poll the execution |
| GET | `/executions/{id}/result` | Fetch a completed observation |
| POST | `/executions/{id}/cancel` | Request cancellation and poll for confirmation |
| DELETE | `/sessions/{id}` | Release the session and invalidate its result URLs |

Create a session with a body such as `{"dataset":"workflow_optimization","task_id":"task_00221_1"}`. The optional `task_sha256` is the SHA-256 of canonical UTF-8 task JSON as computed by `src.tasks.task_digest`. The Python client always supplies it. Poll the returned `session_id` until `status` is `ready` before submitting. Use the bindings in `public_task`. Do not submit local file paths.

Submit `{"workflow":{"node":[],"edges":[]},"final":true,"exploration":false,"focus_ids":null}` with the arrays populated using the public operator contracts. Validation accepts the same workflow envelope. The submission response contains `execution_id`. Poll while the status is `queued`, `running` or `cancelling`. On `completed`, fetch the result and check `success`, `stage`, `schema_match`, `observations`, `duration_seconds` and `output_tables` as applicable. A completed observation can describe an invalid workflow. An engine deadline counts as `execution_timeout` only after a confirmed stop. An HTTP timeout alone cannot establish the engine outcome.

For `cancelled` or `infrastructure_error`, do not treat the result as a model error. Stop submitting if `unresolved` is true. Always close the session after retrieving all results. HTTP 401 indicates an invalid key, 403 a disabled operator, 404 a missing or inaccessible resource, 409 a state or version conflict, 429 a quota or capacity limit, and 503 an unavailable execution environment. The API does not expose raw platform logs.
