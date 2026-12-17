"""Build and execute benchmark-format ETL workflows through HTTP APIs."""

from __future__ import annotations

import copy
import base64
import binascii
import json
import os
import re
import time
import uuid
from contextlib import contextmanager
from collections import defaultdict, deque
from pathlib import Path, PurePosixPath
from typing import Any, Dict, List, Mapping, Optional, Tuple, Union
from urllib.parse import quote, urlsplit

import requests


WorkflowInput = Union[Mapping[str, Any], str, bytes, Path]
_MISSING = object()

_DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/149.0.0.0 Safari/537.36 Edg/149.0.0.0"
)
_DEFAULT_SEC_CH_UA = (
    '"Microsoft Edge";v="149", "Chromium";v="149", "Not)A;Brand";v="24"'
)


class ExecutionDeadlineExceeded(TimeoutError):
    """The workflow was still active at its execution deadline."""


class _UdiApiError(RuntimeError):
    def __init__(
        self, message: str, *, status: Optional[int] = None, payload: Any = None,
        method=None, endpoint=None, workflow_id=None, http_status=None
    ) -> None:
        super().__init__(message)
        self.status = status
        # status is the historical effective code (possibly JSON code=500 on
        # HTTP 200). Preserve compatibility, but expose the transport separately.
        self.http_status = status if http_status is None else http_status
        self.payload = payload
        self.method = method
        self.endpoint = endpoint
        self.workflow_id = workflow_id
        # Fixed diagnostic labels only: nested backend details must not be
        # printed verbatim, but a generic outer message must not hide the cause.
        diagnostic = message + ' ' + json.dumps(payload, ensure_ascii=True, default=str)
        self.error_category = next((label for marker, label in (
            ('Connection refused', 'backend_connection_refused'),
            ('SocketTimeoutException', 'backend_timeout'),
            ('Read timed out', 'backend_timeout'),
            ('ReadTimeout', 'backend_timeout'),
            ('OutOfMemoryError', 'backend_out_of_memory'),
        ) if marker in diagnostic), None)
        from src.operations_local.submission_failure import classify_submission_failure
        submission = classify_submission_failure(message, status=status, method=method,
            endpoint=endpoint, http_status=self.http_status)
        for key, value in submission.items():
            if key != 'error_category' or value is not None:
                setattr(self, key, value)


class _UdiApiClient:
    """Small HTTP client containing only the APIs needed by ``ETLPlatform``."""

    def __init__(self, settings: Mapping[str, Any], session: Any = None) -> None:
        from .isolation import validate_url
        validate_url(settings["base_url"])
        self.settings = dict(settings)
        self._local_target = tuple(self.settings.get(key) for key in ('base_url', 'project', 'environment'))
        self.session = session or requests.Session()
        if isinstance(self.session, requests.Session):
            self.session.trust_env = False

    @property
    def base_url(self) -> str:
        return str(self.settings["base_url"]).rstrip("/")

    @property
    def origin(self) -> str:
        configured = str(self.settings.get("origin") or "").rstrip("/")
        if configured:
            return configured
        parsed = urlsplit(self.base_url)
        return f"{parsed.scheme}://{parsed.netloc}"

    @property
    def referer(self) -> str:
        configured = str(self.settings.get("referer") or "")
        if configured:
            return configured
        project = quote(str(self.settings.get("project") or ""), safe="")
        return f"{self.origin}/workbench?projectName={project}"

    def headers(self) -> Dict[str, str]:
        return {
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "zh-CN",
            "Origin": self.origin,
            "Priority": "u=1, i",
            "Referer": self.referer,
            "Sec-CH-UA": _DEFAULT_SEC_CH_UA,
            "Sec-CH-UA-Mobile": "?0",
            "Sec-CH-UA-Platform": '"Windows"',
            "Sec-Fetch-Dest": "empty",
            "Sec-Fetch-Mode": "cors",
            "Sec-Fetch-Site": "same-origin",
            "User-Agent": _DEFAULT_USER_AGENT,
            "X-Requested-With": "XMLHttpRequest",
            "UDI-token": str(self.settings.get("token") or ""),
            "uniplore-token": str(self.settings.get("uniplore_token") or ""),
            "projectName": quote(str(self.settings.get("project") or ""), safe=""),
            "envName": quote(str(self.settings.get("environment") or ""), safe=""),
        }

    def request(
        self,
        method: str,
        path: str,
        *,
        params: Optional[Mapping[str, Any]] = None,
        data: Optional[Mapping[str, Any]] = None,
        files: Optional[Mapping[str, Any]] = None,
    ) -> Any:
        from .isolation import validate_url
        validate_url(self.base_url)
        if tuple(self.settings.get(key) for key in ('base_url', 'project', 'environment')) != self._local_target:
            raise ValueError('Local platform URL/project/environment cannot change during a client lifetime')
        url = f"{self.base_url}/{path.lstrip('/')}"
        context = {"method": method.upper(), "endpoint": path.split("?")[0],
                   "workflow_id": (data or {}).get("path")}
        headers = self.headers()
        if data is not None and files is None:
            headers["Content-Type"] = (
                "application/x-www-form-urlencoded;charset=UTF-8"
            )
        request_timeout = float(self.settings.get("timeout", 30.0))
        request_deadline = getattr(self, '_request_deadline', None)
        if request_deadline is not None:
            remaining = request_deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(f'API confirmation budget exhausted: {context["endpoint"]}')
            from urllib3.util import Timeout
            request_timeout = Timeout(total=remaining, connect=min(request_timeout, remaining),
                                      read=min(request_timeout, remaining))
        try:
            response = self.session.request(
                method.upper(),
                url,
                params=params,
                data=data,
                **({"files": files} if files is not None else {}),
                headers=headers,
                timeout=request_timeout,
                verify=bool(self.settings.get("verify_ssl", True)),
                allow_redirects=False,
            )
        except requests.RequestException as exc:
            raise _UdiApiError(f"Request failed: {type(exc).__name__}", **context) from None

        # 平台前端的响应拦截器使用此头滚动更新 UDI 会话。
        # 长时间 API 构造同样需要接收它，不能一直携带启动时的旧令牌。
        refreshed_token = getattr(response, "headers", {}).get("response-token")
        if response.ok and isinstance(refreshed_token, str) and refreshed_token:
            self.settings["token"] = refreshed_token

        try:
            payload = response.json()
        except ValueError:
            payload = response.text
        if 300 <= response.status_code < 400:
            raise _UdiApiError("Local API redirects are forbidden", status=response.status_code, **context)
        if not response.ok:
            raise _UdiApiError(
                f"HTTP {response.status_code}: {self._error_message(payload)}",
                status=response.status_code,
                http_status=response.status_code,
                payload=payload,
                **context,
            )
        if isinstance(payload, dict) and payload.get("success") is False:
            status = payload.get("code")
            raise _UdiApiError(
                self._error_message(payload),
                status=int(status) if str(status).isdigit() else None,
                http_status=response.status_code,
                payload=payload,
                **context,
            )
        return payload

    def get(self, path: str, **kwargs: Any) -> Any:
        return self.request("GET", path, **kwargs)

    def post(self, path: str, **kwargs: Any) -> Any:
        return self.request("POST", path, **kwargs)

    def list_components(self) -> Any:
        return self.post("/system/transforms")

    def get_component_default(self, plugin_id: str) -> Any:
        encoded = quote(str(plugin_id), safe="")
        last_error: Optional[_UdiApiError] = None
        for path in (
            f"/system/getPluginDefault/pipeline/{encoded}",
            f"/system/getPluginDefault/transform/{encoded}",
        ):
            try:
                return self.get(path)
            except _UdiApiError as exc:
                last_error = exc
                if exc.status != 404:
                    raise
        if last_error is not None:
            raise last_error
        raise _UdiApiError(f"No default configuration endpoint for {plugin_id}")

    def save_pipeline(self, path: str, graph: Mapping[str, Any]) -> Any:
        return self.post(
            "/pipeline/save",
            data={
                "path": _normalize_pipeline_path(path),
                "json": json.dumps(
                    graph, ensure_ascii=False, separators=(",", ":")
                ),
                "isPublic": "false",
            },
        )

    def open_pipeline(self, path: str) -> Any:
        return self.post(
            "/resourceLibrary/open",
            data={
                "path": _normalize_pipeline_path(path),
                "type": "pipeline",
                "isPublic": "false",
            },
        )

    def list_repository_entries(self, path: str = "/") -> Any:
        return self.post(
            "/fileManage/getFileByPath",
            data={"path": path or "/", "fileTag": 0, "type": "file"},
        )

    def delete_pipeline(self, path: str, *, recycle: bool = True) -> Any:
        return self.post(
            "/resourceLibrary/dropFile",
            data={
                "path": _normalize_pipeline_path(path),
                "type": "pipeline",
                "deleteType": "true" if recycle else "false",
            },
        )

    def run_pipeline(
        self, path: str, execution_configuration: Mapping[str, Any]
    ) -> Any:
        return self.post(
            "/pipeline/run",
            data={
                "path": _normalize_pipeline_path(path),
                "executionConfiguration": json.dumps(
                    execution_configuration,
                    ensure_ascii=False,
                    separators=(",", ":"),
                ),
            },
        )

    def get_execution_log(self, execution_id: str) -> Any:
        return self.post(
            "/task/logDetail", data={"fireId": str(execution_id)}
        )

    def preview_pipeline_node(
        self, path: str, node_name: str, limit: int
    ) -> Any:
        return self.post(
            "/pipeline/preview",
            data={
                "relativePath": _normalize_pipeline_path(path),
                "stepName": node_name,
                "type": "preview",
                "debugConfig": json.dumps({"limit": limit}),
            },
        )

    @staticmethod
    def _error_message(payload: Any) -> str:
        if not isinstance(payload, dict):
            return str(payload) if payload else "UDI API error"
        for key in ("message", "msg", "result", "data"):
            value = payload.get(key)
            if value not in (None, "", [], {}):
                if isinstance(value, (dict, list)):
                    return json.dumps(value, ensure_ascii=False)
                return str(value)
        return "UDI API error"


def _normalize_pipeline_path(path: Any) -> str:
    value = str(path or "").replace("\\", "/").strip()
    if not value:
        raise ValueError("Workflow ID cannot be empty")
    if value.lower().endswith(".hpl"):
        value = value[:-4]
    if not value.startswith("/"):
        value = f"/{value}"
    normalized = str(PurePosixPath(value))
    return "/" if normalized == "." else normalized


def _deep_merge(base: Mapping[str, Any], updates: Mapping[str, Any]) -> Dict[str, Any]:
    result = copy.deepcopy(dict(base))
    for key, value in updates.items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = _deep_merge(result[key], value)
        else:
            result[key] = copy.deepcopy(value)
    return result


def _empty_pipeline_graph(name: str) -> Dict[str, Any]:
    return {
        "pipeline": {
            "fileName": None,
            "notepads": {"notepad": []},
            "attributes": [],
            "info": {
                "pipeline_version": "",
                "pipeline_type": "Normal",
                "capture_transform_performance": False,
                "transform_performance_capturing_delay": "1000",
                "transform_performance_capturing_size_limit": "100",
                "parameters": {"parameter": []},
                "name": name,
                "description": "",
                "extended_description": "",
                "name_sync_with_filename": "Y",
                "created_user": "-",
                "created_date": "",
                "modified_user": "-",
                "modified_date": "",
            },
            "transform": [],
            "transform_error_handling": {"error": []},
            "order": [],
        }
    }


def _flatten_components(categories: List[Any]) -> List[Dict[str, Any]]:
    components: List[Dict[str, Any]] = []
    for category in categories:
        if not isinstance(category, dict):
            continue
        category_name = str(category.get("text") or "")
        for item in category.get("children") or []:
            if not isinstance(item, dict):
                continue
            plugin_id = str(item.get("pluginId") or item.get("id") or "")
            components.append(
                {
                    "id": plugin_id,
                    "catalog_id": str(item.get("id") or ""),
                    "plugin_id": plugin_id,
                    "name": str(item.get("text") or ""),
                    "category": category_name,
                }
            )
    return components


class ETLPlatform:
    """Construct and run ETL workflows by calling UDI Studio HTTP APIs."""

    DEFAULT_CONFIG_FILE = Path(__file__).resolve().parent / "config" / "etl_platform_config.json"
    COMPONENT_DEFINITIONS_FILE = Path(__file__).resolve().parent / "definitions" / "etl_operations.json"
    DEFAULT_EXECUTION_RECORDS_DIR = Path(__file__).resolve().parents[2] / "data/experiments/execution_records"
    DEFAULT_EXECUTION_CONFIGURATION = {
        "runConfiguration": "local",
        "logLevel": "Basic",
        "clearLogBeforeRunning": True,
        "parameters": [],
        "variables": [],
    }

    @staticmethod
    def refresh_uniplore_token(
        config_file: Optional[Union[str, Path]] = None,
        *,
        portal_url: Optional[str] = None,
        timeout: float = 30.0,
        max_attempts: int = 5,
    ) -> str:
        """登录主平台及 UDI 子平台，并更新配置中的 ``uniplore_token``。

        该方法不需要先创建 :class:`ETLPlatform` 实例，因此旧 Token 已过期时
        也可以调用。账号和密码由指定配置文件或环境变量读取。
        """

        try:
            from .refresh_uniplore_token import refresh_uniplore_token
        except ImportError:
            from refresh_uniplore_token import refresh_uniplore_token

        return refresh_uniplore_token(
            config_file=config_file,
            portal_url=portal_url,
            timeout=timeout,
            max_attempts=max_attempts,
        )

    def __init__(
        self,
        *,
        config_file: Optional[Union[str, Path]] = None,
        base_url: Optional[str] = None,
        token: Optional[str] = None,
        project: Optional[str] = None,
        environment: Optional[str] = None,
        timeout: Optional[float] = None,
        verify_ssl: Optional[bool] = None,
        session: Any = None,
        execution_records_dir: Optional[Union[str, Path]] = None,
    ) -> None:
        self.execution_records_dir = Path(execution_records_dir) if execution_records_dir is not None else self.DEFAULT_EXECUTION_RECORDS_DIR
        self.execution_record_context = {}
        configured_path = config_file or os.environ.get("ETL_LOCAL_CONFIG")
        from .isolation import resolve_config
        configured_path = resolve_config(configured_path)
        config = self._load_platform_config(configured_path)
        connection = config.get("connection", {})
        authentication = config.get("authentication", {})
        context = config.get("context", {})

        resolved_base_url = self._first_value(
            base_url,
            os.environ.get("ETL_LOCAL_BASE_URL"),
            connection.get("base_url"),
        )
        resolved_project = self._first_value(
            project,
            os.environ.get("ETL_LOCAL_PROJECT"),
            context.get("project"),
        )
        if not resolved_base_url:
            raise ValueError("Configure connection.base_url before using the API")
        if not resolved_project:
            raise ValueError("Configure context.project before using the API")

        resolved_timeout = self._first_value(
            timeout,
            os.environ.get("ETL_LOCAL_TIMEOUT"),
            connection.get("timeout"),
            30.0,
        )
        resolved_verify_ssl = (
            verify_ssl
            if verify_ssl is not None
            else connection.get("verify_ssl", True)
        )
        if not isinstance(resolved_verify_ssl, bool):
            raise ValueError("connection.verify_ssl must be true or false")

        settings: Dict[str, Any] = {
            "base_url": str(resolved_base_url).rstrip("/"),
            "origin": self._nonempty(connection.get("origin")),
            "referer": self._nonempty(connection.get("referer")),
            "timeout": float(resolved_timeout),
            "verify_ssl": resolved_verify_ssl,
            "project": str(resolved_project),
            "environment": str(
                self._first_value(
                    environment,
                    os.environ.get("ETL_LOCAL_ENVIRONMENT"),
                    context.get("environment"),
                    "",
                )
                or ""
            ),
            "token": str(
                self._first_value(
                    token,
                    os.environ.get("ETL_LOCAL_TOKEN"),
                    authentication.get("token"),
                    "",
                )
                or ""
            ),
            "uniplore_token": str(
                self._first_value(
                    os.environ.get("ETL_LOCAL_UNIPLORE_TOKEN"),
                    authentication.get("uniplore_token"),
                    "",
                )
                or ""
            ),
        }

        from .isolation import bind_record_directory
        self._platform_identity = {"backend": "local", "base_url": settings["base_url"], "project": settings["project"], "environment": settings["environment"]}
        if settings['uniplore_token']:
            raise ValueError('Local API does not accept portal tokens')
        if execution_records_dir is None:
            import hashlib
            namespace = hashlib.sha256(json.dumps(self._platform_identity, sort_keys=True).encode()).hexdigest()[:16]
            self.execution_records_dir = self.DEFAULT_EXECUTION_RECORDS_DIR / namespace
        bind_record_directory(self.execution_records_dir, self._platform_identity)
        self._client = _UdiApiClient(settings, session=session)
        from src.operations_local.platform_auth import PlatformTokenRefresh
        self.token_refresh = PlatformTokenRefresh(self._client, self._client.request,
            config_path=configured_path or self.DEFAULT_CONFIG_FILE,
            interactive=getattr(self, '_interactive_auth', False))
        self.token_refresh.refresh()
        try:
            self._authenticate(authentication, session=session)
        except _UdiApiError as exc:
            if exc.status != 401:
                raise
            self.token_refresh.refresh(force=True)
        self._client.request = self.token_refresh.authenticated_request
        self._settings = self._client.settings
        self._component_definitions = self._load_component_definitions()

        execution_configuration = config.get("execution_configuration")
        if execution_configuration is None:
            execution_configuration = self.DEFAULT_EXECUTION_CONFIGURATION
        if not isinstance(execution_configuration, dict):
            raise ValueError("execution_configuration must be a JSON object")
        self._execution_configuration = copy.deepcopy(execution_configuration)

        execution_monitor = config.get("execution_monitor", {})
        if not isinstance(execution_monitor, dict):
            raise ValueError("execution_monitor must be a JSON object")
        self._poll_interval_seconds = float(
            execution_monitor.get("poll_interval_seconds", 1.0)
        )
        self._execution_timeout_seconds = float(
            execution_monitor.get("timeout_seconds", 120.0)
        )
        if self._poll_interval_seconds <= 0:
            raise ValueError(
                "execution_monitor.poll_interval_seconds must be greater than 0"
            )
        if self._execution_timeout_seconds <= 0:
            raise ValueError(
                "execution_monitor.timeout_seconds must be greater than 0"
            )

    def upload_file(
        self,
        local_file: Union[str, Path],
        platform_dir: str = "/",
        *,
        filename: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Upload a file into the current project's platform file library.

        ``platform_dir`` is relative to the project file root (``/`` means root).
        The returned ``platform_path`` can be passed directly to CSVInput's
        ``filename`` or JsonInput's file selection. Existing files at the same
        destination are overwritten, matching the platform upload API.
        A successful response is required; uncertain writes are not retried.
        """
        if not isinstance(platform_dir, str):
            raise ValueError("platform_dir must be a platform-relative directory")
        if ("\\" in platform_dir or ":" in platform_dir
                or platform_dir.startswith("//")
                or any(ord(c) < 32 for c in platform_dir)
                or any(part in {".", ".."} for part in platform_dir.split("/"))):
            raise ValueError("platform_dir must not contain traversal or a filesystem URL")
        directory = platform_dir.strip("/")
        source = Path(local_file)
        upload_name = source.name if filename is None else filename
        if (not isinstance(upload_name, str) or not upload_name.strip()
                or upload_name in {".", ".."}
                or any(c in upload_name for c in '/\\:')
                or any(ord(c) < 32 for c in upload_name)):
            raise ValueError("filename must be a single nonempty file name")
        # Bytes make an authentication-only retry replay the complete content,
        # instead of reusing a file handle already consumed by the first request.
        content = source.read_bytes()
        if not content:
            raise ValueError("The platform does not accept empty files")
        payload = self._client.post(
            "/fileManage/upload",
            data={"path": directory},
            files={"fileName": (upload_name, content, "application/octet-stream")},
        )
        result = self._response_value(payload)
        try:
            if isinstance(result, str):
                # Spring serializes Result<byte[]> as base64-encoded JSON.
                try:
                    result = json.loads(result)
                except json.JSONDecodeError:
                    result = json.loads(base64.b64decode(result, validate=True).decode("utf-8"))
            elif isinstance(result, (bytes, bytearray)):
                result = json.loads(result.decode("utf-8"))
        except (ValueError, UnicodeError, binascii.Error) as exc:
            raise _UdiApiError("Invalid upload response", method="POST",
                               endpoint="/fileManage/upload") from exc
        if not isinstance(result, dict) or result.get("success") is not True:
            message = result.get("message") if isinstance(result, dict) else None
            raise _UdiApiError(str(message or "Platform did not confirm file upload"),
                               payload=result, method="POST", endpoint="/fileManage/upload")
        if result.get("name") != upload_name:
            raise _UdiApiError("Upload response filename does not match the request",
                               method="POST", endpoint="/fileManage/upload")
        return {
            "platform_path": "/".join(part for part in (directory, upload_name) if part),
            "filename": upload_name,
            "size_bytes": len(content),
        }

    def build_workflow(
        self,
        workflow_json: WorkflowInput,
        workflow_name: Optional[str] = None,
    ) -> str:
        """Validate, replace, and save a named workflow; return its ID.

        When ``workflow_name`` is omitted, a unique name is generated to keep
        the original behaviour.  A supplied value is a resource name rather
        than a repository path, so path separators are rejected.  If that name
        already exists, its old pipeline is deleted before the new graph is
        saved.
        """

        definition = self._load_workflow(workflow_json)
        nodes, edges = self._validate_workflow(definition)
        from src.operations_local.sql_portability import portable_params
        if not getattr(self, 'strict_workflow', False):
            for node in nodes:
                node['params'] = portable_params(node['params'])
        contract_components: Dict[str, Dict[str, Any]] = {}
        for node in nodes:
            contract_component = self._resolve_defined_component(
                self._component_definitions,
                operation_id=str(node["operation_id"]),
                operation_name=str(node["operation_name"]),
            )
            node_id = str(node["node_id"])
            contract_components[node_id] = contract_component
            node["operation_id"] = str(contract_component["id"])
            node["operation_name"] = str(contract_component["name"])
            node["params"] = self._validate_defined_params(
                node["params"],
                contract_component,
                node_name=str(node["node_name"]),
            )
        positions = self._layout(nodes, edges)
        catalog = self._component_catalog()

        resolved_workflow_name = self._resolve_workflow_name(workflow_name)
        workflow_id = _normalize_pipeline_path(resolved_workflow_name)
        graph = _empty_pipeline_graph(resolved_workflow_name)
        graph_nodes = graph["pipeline"]["transform"]
        graph_edges = graph["pipeline"]["order"]
        node_names = {
            str(node["node_id"]): str(node["node_name"]).strip() for node in nodes
        }
        defaults: Dict[str, Dict[str, Any]] = {}

        for node in nodes:
            component = self._resolve_component(catalog, node)
            plugin_id = str(component["plugin_id"])
            if not getattr(self, 'strict_workflow', False) and plugin_id not in defaults:
                defaults[plugin_id] = self._component_default(plugin_id)
            params = copy.deepcopy(node["params"])
            error_target = params.pop("error_target", None)
            if error_target:
                if error_target not in node_names.values():
                    raise ValueError("Validator error_target does not reference a workflow node")
                graph["pipeline"]["transform_error_handling"]["error"].append({
                    "source_transform": node_names[str(node["node_id"])],
                    "target_transform": error_target, "is_enabled": True,
                    "nr_valuename": "etl_error_count", "descriptions_valuename": "etl_error_description",
                    "fields_valuename": "etl_error_fields", "codes_valuename": "etl_error_code",
                    "max_errors": "", "max_pct_errors": "", "min_pct_rows": ""})
            platform_node = copy.deepcopy(params) if getattr(self, 'strict_workflow', False) else _deep_merge(defaults[plugin_id], params)
            if getattr(self, 'strict_workflow', False):
                # Frozen execution-resource envelope, not operator parameters:
                # one copy and no partitioning for every submitted transform.
                platform_node.update(copies='1', partitioning={'method':'none', 'schema_name':None})
            platform_node["name"] = node_names[str(node["node_id"])]
            platform_node["type"] = plugin_id

            self._apply_platform_parameter_rules(
                platform_node,
                component=contract_components[str(node["node_id"])],
                node_id=str(node["node_id"]),
                edges=edges,
                node_names=node_names,
            )

            gui = (
                copy.deepcopy(platform_node.get("GUI"))
                if isinstance(platform_node.get("GUI"), dict)
                else {}
            )
            explicit_gui = (
                params.get("GUI") if isinstance(params.get("GUI"), dict) else {}
            )
            x, y = positions[str(node["node_id"])]
            if "xloc" not in explicit_gui:
                gui["xloc"] = x
            if "yloc" not in explicit_gui:
                gui["yloc"] = y
            platform_node["GUI"] = gui
            graph_nodes.append(platform_node)

        for edge in edges:
            graph_edges.append(
                {
                    "type": "PipelineHop",
                    "from": node_names[str(edge["source_node_id"])],
                    "to": node_names[str(edge["target_node_id"])],
                    "enabled": True,
                }
            )

        if workflow_name is not None:
            self._delete_workflow_if_exists(workflow_id)
        self._client.save_pipeline(workflow_id, graph)
        self._submitted_graph = copy.deepcopy(graph)
        return workflow_id

    def get_workflow(self, workflow_id: str) -> Dict[str, Any]:
        """Return a saved workflow in the benchmark workflow JSON format."""

        resolved_id = self._resolve_workflow_id(workflow_id)
        payload = self._client.open_pipeline(resolved_id)
        graph = self._response_value(payload)
        if isinstance(graph, str):
            try:
                graph = json.loads(graph)
            except json.JSONDecodeError as exc:
                raise ValueError(
                    f"Workflow '{resolved_id}' returned invalid JSON"
                ) from exc
        if not isinstance(graph, dict):
            raise ValueError(
                f"Workflow '{resolved_id}' response must be a JSON object"
            )
        return self._platform_graph_to_workflow(graph, resolved_id)

    def preview_workflow_node(
        self, workflow_id: str, node_name: str, *, limit: int = 100
    ) -> Dict[str, Any]:
        """Preview up to ``limit`` output rows from one saved workflow node.

        The returned ``dataList`` matrix is kept in the platform's original
        column order and representation. In particular, the platform may
        represent SQL NULL as the string ``"<null>"``.
        """

        resolved_id = self._resolve_workflow_id(workflow_id)
        if not isinstance(node_name, str) or not node_name.strip():
            raise ValueError("node_name must be a non-empty string")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ValueError("limit must be a positive integer")

        payload = self._client.preview_pipeline_node(
            resolved_id, node_name.strip(), limit
        )
        result = self._response_value(payload)
        if not isinstance(result, dict):
            raise _UdiApiError("Node preview response must be an object")
        if result.get("status") is False:
            raise _UdiApiError(
                str(result.get("message") or "Node preview failed"),
                payload=payload,
            )

        fields = result.get("fields")
        data_list = result.get("dataList")
        if not isinstance(fields, list) or not all(
            isinstance(field, str) for field in fields
        ):
            raise _UdiApiError("Node preview response has invalid fields")
        if not isinstance(data_list, list) or not all(
            isinstance(row, list) and len(row) == len(fields)
            for row in data_list
        ):
            raise _UdiApiError("Node preview response has invalid dataList")

        visible_data = data_list[:limit]
        return {
            "workflow_id": resolved_id,
            "node_name": node_name.strip(),
            "fields": copy.deepcopy(fields),
            "dataList": copy.deepcopy(visible_data),
            "row_count": len(visible_data),
            "server_row_count": len(data_list),
            "log_channel_id": result.get("logChannelId"),
        }

    def list_workflows(self) -> List[Dict[str, str]]:
        """List every pipeline workflow in the currently configured project."""

        pending = ["/"]
        visited = set()
        seen_workflow_ids = set()
        workflows: List[Dict[str, str]] = []

        while pending:
            current_path = pending.pop(0).replace("\\", "/") or "/"
            if current_path in visited:
                continue
            visited.add(current_path)
            if len(visited) > 1000:
                raise ValueError(
                    "Workflow listing exceeded 1000 repository directories"
                )

            payload = self._client.list_repository_entries(current_path)
            entries = self._response_value(payload)
            if not isinstance(entries, list):
                raise ValueError(
                    f"Repository path '{current_path}' response must be an array"
                )

            for entry in entries:
                if not isinstance(entry, dict):
                    continue
                entry_name = str(
                    entry.get("text") or entry.get("name") or ""
                ).strip()
                entry_path = str(entry.get("path") or "").replace("\\", "/")
                if not entry_path:
                    entry_path = str(
                        PurePosixPath(current_path) / entry_name
                    )
                entry_type = str(entry.get("type") or "").strip().lower()
                is_directory = (
                    entry.get("directory") is True
                    or entry_type == "dir"
                    or (
                        entry.get("leaf") is False
                        and entry.get("file") is not True
                    )
                )
                if is_directory:
                    pending.append(entry_path)
                    continue
                if not entry_path.lower().endswith(".hpl"):
                    continue

                workflow_id = _normalize_pipeline_path(entry_path)
                if workflow_id in seen_workflow_ids:
                    continue
                seen_workflow_ids.add(workflow_id)
                filename = PurePosixPath(entry_path).name
                workflows.append(
                    {
                        "workflow_name": filename[:-4],
                        "workflow_id": workflow_id,
                    }
                )

        return sorted(workflows, key=lambda item: item["workflow_id"])

    def delete_workflow(self, workflow_id: str, *, recycle: bool = True) -> bool:
        """Delete a workflow by ID; return whether it previously existed."""

        return self._delete_workflow_if_exists(
            self._resolve_workflow_id(workflow_id), recycle=recycle
        )

    def workflow_exists(self, workflow_id: str) -> bool:
        """Fresh read of repository presence; says nothing about execution state."""
        ident = self._resolve_workflow_id(workflow_id)
        return any(item["workflow_id"] == ident for item in self.list_workflows())

    def _delete_workflow_if_exists(self, workflow_id: str, *, recycle: bool = True) -> bool:
        existing_ids = {
            item["workflow_id"] for item in self.list_workflows()
        }
        if workflow_id not in existing_ids:
            return False

        if recycle:
            self._client.delete_pipeline(workflow_id)
        else:
            self._client.delete_pipeline(workflow_id, recycle=False)
        remaining_ids = {
            item["workflow_id"] for item in self.list_workflows()
        }
        if workflow_id in remaining_ids:
            raise _UdiApiError(
                f"Workflow '{workflow_id}' still exists after deletion"
            )
        return True

    @staticmethod
    def _resolve_workflow_name(workflow_name: Optional[str]) -> str:
        if workflow_name is None:
            return f"etl-workflow-{uuid.uuid4().hex}"
        if not isinstance(workflow_name, str):
            raise TypeError("workflow_name must be a string")

        resolved = workflow_name.strip()
        if resolved.lower().endswith(".hpl"):
            resolved = resolved[:-4].rstrip()
        if not resolved:
            raise ValueError("workflow_name cannot be empty")
        if "/" in resolved or "\\" in resolved:
            raise ValueError(
                "workflow_name must be a name, not a repository path"
            )
        if resolved in {".", ".."}:
            raise ValueError("workflow_name cannot be '.' or '..'")
        return resolved

    @staticmethod
    def _resolve_workflow_id(workflow_id: str) -> str:
        if not isinstance(workflow_id, str):
            raise TypeError("workflow_id must be a string")
        raw_value = workflow_id.strip().replace("\\", "/")
        if not raw_value:
            raise ValueError("workflow_id cannot be empty")
        if ".." in PurePosixPath(raw_value).parts:
            raise ValueError("workflow_id cannot contain '..'")
        resolved = _normalize_pipeline_path(raw_value)
        if resolved == "/":
            raise ValueError("workflow_id cannot be the repository root")
        return resolved

    @classmethod
    def _resolve_defined_component(
        cls,
        definitions: List[Dict[str, Any]],
        *,
        operation_id: str,
        operation_name: str,
    ) -> Dict[str, Any]:
        normalized_id = cls._normalize_component_key(operation_id)
        normalized_name = cls._normalize_component_key(operation_name)
        id_matches = [
            item
            for item in definitions
            if cls._normalize_component_key(str(item.get("id") or ""))
            == normalized_id
        ]
        name_matches = [
            item
            for item in definitions
            if cls._normalize_component_key(str(item.get("name") or ""))
            == normalized_name
        ]
        if len(id_matches) != 1:
            raise ValueError(
                f"operation_id '{operation_id}' is not uniquely defined in "
                f"{cls.COMPONENT_DEFINITIONS_FILE.name}"
            )
        if len(name_matches) != 1:
            raise ValueError(
                f"operation_name '{operation_name}' is not uniquely defined in "
                f"{cls.COMPONENT_DEFINITIONS_FILE.name}"
            )
        if id_matches[0] is not name_matches[0]:
            raise ValueError(
                f"operation_id '{operation_id}' and operation_name "
                f"'{operation_name}' refer to different component definitions"
            )
        return id_matches[0]

    @classmethod
    def _defined_component_for_platform_type(
        cls,
        definitions: List[Dict[str, Any]],
        platform_type: str,
    ) -> Dict[str, Any]:
        normalized_type = cls._normalize_component_key(platform_type)
        matches = []
        for item in definitions:
            aliases = {
                cls._normalize_component_key(str(item.get("id") or "")),
                cls._normalize_component_key(str(item.get("name") or "")),
            }
            if normalized_type and normalized_type in aliases:
                matches.append(item)
        if len(matches) != 1:
            raise ValueError(
                f"Platform component type '{platform_type}' is not uniquely "
                f"defined in {cls.COMPONENT_DEFINITIONS_FILE.name}"
            )
        return matches[0]

    @classmethod
    def _defined_parameter_template(cls, parameter: Mapping[str, Any]) -> Any:
        if 'schema' in parameter:
            return copy.deepcopy(parameter.get('default'))
        parameter_type = str(parameter.get("type") or "")
        value = copy.deepcopy(parameter.get("default"))
        if parameter_type in {"Object", "Array"} and isinstance(value, str):
            try:
                value = json.loads(value)
            except json.JSONDecodeError as exc:
                raise ValueError(
                    f"Invalid default JSON for parameter '{parameter.get('name')}'"
                ) from exc
        expected_type = {
            "Object": dict,
            "Array": list,
            "String": str,
            "Boolean": bool,
        }.get(parameter_type)
        if expected_type is None:
            raise ValueError(
                f"Unsupported parameter type '{parameter_type}' for "
                f"'{parameter.get('name')}'"
            )
        if not isinstance(value, expected_type):
            raise ValueError(
                f"Default value for parameter '{parameter.get('name')}' must "
                f"match declared type '{parameter_type}'"
            )
        return value

    @classmethod
    def _validate_defined_params(
        cls,
        params: Mapping[str, Any],
        component: Mapping[str, Any],
        *,
        node_name: str,
    ) -> Dict[str, Any]:
        from src.agents.common.operators import contracts, parameter_errors, ContractError
        if component.get("id") in contracts():
            errors = parameter_errors(component["id"], params, node_name)
            if errors:
                raise ContractError(errors)
            return copy.deepcopy(params)
        parameters = component.get("parameters") or []
        expected_names = [str(item["name"]) for item in parameters]
        actual_names = list(params.keys())
        missing = [name for name in expected_names if name not in params]
        unexpected = [name for name in actual_names if name not in expected_names]
        if missing or unexpected:
            details = []
            if missing:
                details.append(f"missing={missing}")
            if unexpected:
                details.append(f"unexpected={unexpected}")
            raise ValueError(
                f"Node '{node_name}' params do not match component "
                f"'{component.get('id')}': {', '.join(details)}"
            )

        normalized: Dict[str, Any] = {}
        for parameter in parameters:
            parameter_name = str(parameter["name"])
            template = cls._defined_parameter_template(parameter)
            normalized[parameter_name] = cls._validate_defined_value(
                params[parameter_name],
                template,
                path=f"{node_name}.params.{parameter_name}",
            )
        return normalized

    @classmethod
    def _validate_defined_value(cls, value: Any, template: Any, *, path: str) -> Any:
        if isinstance(template, dict):
            if not isinstance(value, dict):
                raise ValueError(f"{path} must be an object")
            missing = [key for key in template if key not in value]
            unexpected = [key for key in value if key not in template]
            if missing or unexpected:
                details = []
                if missing:
                    details.append(f"missing={missing}")
                if unexpected:
                    details.append(f"unexpected={unexpected}")
                raise ValueError(f"{path} has invalid structure: {', '.join(details)}")
            return {
                key: cls._validate_defined_value(
                    value[key], child_template, path=f"{path}.{key}"
                )
                for key, child_template in template.items()
            }

        if isinstance(template, list):
            if not isinstance(value, list):
                raise ValueError(f"{path} must be an array")
            if not template:
                return copy.deepcopy(value)
            return [
                cls._validate_defined_value(
                    item, template[0], path=f"{path}[{index}]"
                )
                for index, item in enumerate(value)
            ]

        if template is None:
            try:
                json.dumps(value, ensure_ascii=False)
            except (TypeError, ValueError) as exc:
                raise ValueError(f"{path} must be a JSON value") from exc
            return copy.deepcopy(value)
        if isinstance(template, bool):
            if not isinstance(value, bool):
                raise ValueError(f"{path} must be a boolean")
            return value
        if isinstance(template, str):
            if not isinstance(value, str):
                raise ValueError(f"{path} must be a string")
            return value
        if isinstance(template, int):
            if not isinstance(value, int) or isinstance(value, bool):
                raise ValueError(f"{path} must be an integer")
            return value
        if isinstance(template, float):
            if not isinstance(value, (int, float)) or isinstance(value, bool):
                raise ValueError(f"{path} must be a number")
            return float(value)
        raise ValueError(f"{path} uses an unsupported parameter template")

    @classmethod
    def _project_defined_params(
        cls,
        platform_node: Mapping[str, Any],
        component: Mapping[str, Any],
    ) -> Dict[str, Any]:
        params: Dict[str, Any] = {}
        node_name = str(platform_node.get("name") or "")
        for parameter in component.get("parameters") or []:
            parameter_name = str(parameter["name"])
            template = cls._defined_parameter_template(parameter)
            value = platform_node.get(parameter_name, _MISSING)
            params[parameter_name] = cls._project_defined_value(
                value,
                template,
                path=f"{node_name}.params.{parameter_name}",
            )
        # Default routing stays implicit for old callers; explicit broadcast
        # must survive export/import or a shared branch would lose records.
        if platform_node.get("distribute") in (False, "N", "false"):
            params["distribute"] = False
        if component.get("id") == "selectvalues":
            meta = (platform_node.get("fields") or {}).get("meta")
            if meta:
                params["fields"]["meta"] = cls._project_defined_value(meta, [{
                    "name": "", "rename": "", "type": "", "length": -1, "precision": -1}],
                    path=f"{node_name}.params.fields.meta")
                for original, projected in zip(meta, params["fields"]["meta"]):
                    if original.get("conversion_mask"):
                        for key in ("conversion_mask", "decimal_symbol", "grouping_symbol"):
                            projected[key] = original.get(key, "")
        if component.get("id") in {"jsoninput", "csvinput"}:
            original_fields = (platform_node.get("fields") or {}).get("field", [])
            for index, (original, projected) in enumerate(zip(original_fields, params["fields"]["field"])):
                if "format" in original:
                    mask = original["format"]
                    if mask is not None and not isinstance(mask, str):
                        raise ValueError(f"{node_name}.params.fields.field[{index}].format must be a string or null")
                    projected["format"] = mask
        return params

    @classmethod
    def _project_defined_value(cls, value: Any, template: Any, *, path: str) -> Any:
        if value is _MISSING:
            return copy.deepcopy(template)
        if isinstance(template, dict):
            if not isinstance(value, dict):
                raise ValueError(f"Saved workflow value {path} must be an object")
            return {
                key: cls._project_defined_value(
                    value.get(key, _MISSING),
                    child_template,
                    path=f"{path}.{key}",
                )
                for key, child_template in template.items()
            }
        if isinstance(template, list):
            if not isinstance(value, list):
                raise ValueError(f"Saved workflow value {path} must be an array")
            if not template:
                return copy.deepcopy(value)
            return [
                cls._project_defined_value(
                    item, template[0], path=f"{path}[{index}]"
                )
                for index, item in enumerate(value)
            ]
        if template is None:
            return copy.deepcopy(value)
        if isinstance(template, bool):
            if isinstance(value, bool):
                return value
            if isinstance(value, str):
                normalized = value.strip().lower()
                if normalized in {"true", "1", "yes", "y"}:
                    return True
                if normalized in {"false", "0", "no", "n"}:
                    return False
            return template
        if isinstance(template, str):
            return template if value is None else str(value)
        if isinstance(template, int):
            try:
                return int(value)
            except (TypeError, ValueError):
                return template
        if isinstance(template, float):
            try:
                return float(value)
            except (TypeError, ValueError):
                return template
        raise ValueError(f"Saved workflow value {path} has unsupported structure")

    @staticmethod
    def _apply_platform_parameter_rules(
        platform_node: Dict[str, Any],
        *,
        component: Mapping[str, Any],
        node_id: str,
        edges: List[Dict[str, Any]],
        node_names: Mapping[str, str],
    ) -> None:
        if str(component.get("id")) not in {"filterrows", "filterregexrows", "filternullrows"}:
            return
        targets = [
            node_names[str(edge["target_node_id"])]
            for edge in edges
            if str(edge["source_node_id"]) == node_id
        ]
        if len(targets) > 2:
            raise ValueError("FilterRows supports at most two outgoing edges")
        platform_node["send_true_to"] = targets[0] if targets else None
        platform_node["send_false_to"] = targets[1] if len(targets) > 1 else None

    def _platform_graph_to_workflow(
        self, graph: Mapping[str, Any], workflow_name: str
    ) -> Dict[str, Any]:
        pipeline = graph.get("pipeline")
        if not isinstance(pipeline, dict):
            raise ValueError(
                f"Workflow '{workflow_name}' response has no pipeline object"
            )
        transforms = pipeline.get("transform", [])
        if not isinstance(transforms, list):
            raise ValueError(
                f"Workflow '{workflow_name}' pipeline.transform must be an array"
            )

        nodes: List[Dict[str, Any]] = []
        node_ids_by_name: Dict[str, str] = {}
        platform_nodes_by_name: Dict[str, Dict[str, Any]] = {}
        components_by_name: Dict[str, Dict[str, Any]] = {}
        for index, platform_node in enumerate(transforms, start=1):
            if not isinstance(platform_node, dict):
                raise ValueError(
                    f"Workflow '{workflow_name}' transform at index {index - 1} "
                    "must be an object"
                )
            node_name = str(platform_node.get("name") or "").strip()
            platform_type = str(platform_node.get("type") or "").strip()
            if not node_name or not platform_type:
                raise ValueError(
                    f"Workflow '{workflow_name}' transform at index {index - 1} "
                    "must contain name and type"
                )
            if node_name in node_ids_by_name:
                raise ValueError(
                    f"Workflow '{workflow_name}' contains duplicate transform "
                    f"name '{node_name}'"
                )
            component = self._defined_component_for_platform_type(
                self._component_definitions, platform_type
            )
            node_id = f"node_{index}"
            node_ids_by_name[node_name] = node_id
            platform_nodes_by_name[node_name] = platform_node
            components_by_name[node_name] = component
            nodes.append(
                {
                    "node_id": node_id,
                    "node_name": node_name,
                    "operation_id": str(component["id"]),
                    "operation_name": str(component["name"]),
                    "params": self._project_defined_params(
                        platform_node, component
                    ),
                }
            )

        for error in pipeline.get("transform_error_handling", {}).get("error", []):
            source = error.get("source_transform")
            target = error.get("target_transform")
            if error.get("is_enabled") not in (True, "Y", "true"):
                continue
            for node in nodes:
                if node["node_name"] == source and node["operation_id"] == "validator":
                    node["params"]["error_target"] = target
        orders = pipeline.get("order", [])
        if not isinstance(orders, list):
            raise ValueError(
                f"Workflow '{workflow_name}' pipeline.order must be an array"
            )
        outgoing: Dict[str, List[Tuple[int, str]]] = defaultdict(list)
        for index, hop in enumerate(orders):
            if not isinstance(hop, dict):
                raise ValueError(
                    f"Workflow '{workflow_name}' hop at index {index} must be an object"
                )
            enabled = hop.get("enabled", True)
            if enabled is False or (
                isinstance(enabled, str)
                and enabled.strip().lower() in {"false", "0", "no", "n"}
            ):
                continue
            source_name = str(hop.get("from") or "").strip()
            target_name = str(hop.get("to") or "").strip()
            if source_name not in node_ids_by_name or target_name not in node_ids_by_name:
                raise ValueError(
                    f"Workflow '{workflow_name}' hop '{source_name}' -> "
                    f"'{target_name}' references an unknown transform"
                )
            outgoing[source_name].append((index, target_name))

        ordered_hops: List[Tuple[str, str]] = []
        for node in nodes:
            source_name = str(node["node_name"])
            source_hops = outgoing.get(source_name, [])
            component = components_by_name[source_name]
            if str(component.get("id")) in {"filterrows", "filterregexrows", "filternullrows"}:
                platform_node = platform_nodes_by_name[source_name]
                true_target = str(platform_node.get("send_true_to") or "")
                false_target = str(platform_node.get("send_false_to") or "")

                def branch_rank(item: Tuple[int, str]) -> Tuple[int, int]:
                    original_index, target_name = item
                    if true_target and target_name == true_target:
                        return 0, original_index
                    if false_target and target_name == false_target:
                        return 1, original_index
                    return 2, original_index

                source_hops = sorted(source_hops, key=branch_rank)
            ordered_hops.extend(
                (source_name, target_name) for _, target_name in source_hops
            )

        edges = [
            {
                "edge_id": f"edge_{index}",
                "source_node_id": node_ids_by_name[source_name],
                "target_node_id": node_ids_by_name[target_name],
            }
            for index, (source_name, target_name) in enumerate(
                ordered_hops, start=1
            )
        ]
        workflow = {"node": nodes, "edges": edges}
        self._validate_workflow(workflow)
        return workflow

    def execute_workflow(self, workflow_id: str) -> Dict[str, Any]:
        """Run once; return logs, total seconds and per-node-copy timings."""

        normalized_id = _normalize_pipeline_path(workflow_id)
        if normalized_id == "/":
            raise ValueError("Workflow ID cannot be the repository root")
        execution_started = time.monotonic()
        self._execution_submitting(normalized_id)
        try:
            payload = self._submit_pipeline(normalized_id)
        except Exception as exc:
            # A response without an execution ID must NEVER trigger a run retry.
            try:
                self._execution_submission_failed(normalized_id, exc)
            except Exception as record_error:
                exc.submission_record_error = type(record_error).__name__
            raise
        execution_id = self._extract_execution_id(self._response_value(payload))
        self._execution_submitted(normalized_id, execution_id)
        self._current_execution = (execution_id, normalized_id)
        result = self.wait_for_execution(execution_id, execution_started=execution_started)
        result["workflow_id"] = normalized_id
        self._persist_execution_record(result)
        return result

    def _submit_pipeline(self, workflow_id):
        """Submission hook; default callers keep their existing request budget."""
        return self._client.run_pipeline(workflow_id, self._execution_configuration)

    def get_execution_timing(self, execution_id: str) -> Dict[str, Any]:
        """Query one execution's current timings without running it again.

        Use the ``execution_id`` returned by ``execute_workflow``, NOT the
        workflow ID. Running executions may have incomplete measurements.
        """
        if not isinstance(execution_id, str) or not execution_id.strip():
            raise ValueError("execution_id must be a non-empty string")
        result = self._execution_detail(execution_id.strip())
        self._persist_execution_record(result)
        return {key: copy.deepcopy(result.get(key)) for key in (
            "execution_id", "workflow_id", "finished", "status", "engine",
            "normalized_status", "terminal_confirmed", "execution_observable",
            "status_conflict", "status_reason", "status_source",
            "duration_seconds", "duration_source", "duration_unavailable_reason",
            "step_timings", "step_metrics", "execution_record_file", "execution_record_error",
        )}

    def _execution_workflow(self, execution_id: str) -> Optional[str]:
        current = getattr(self, '_current_execution', None)
        if current and current[0] == execution_id:
            return current[1]
        pending_path = getattr(self, 'pending_execution_path', None)
        if pending_path is not None and pending_path.exists():
            pending = json.loads(pending_path.read_text(encoding='utf-8'))
            if pending.get('execution_id') == execution_id:
                return pending.get('workflow_id')
        return None

    def _execution_history(self, execution_id: str, workflow_id: str):
        """Find the exact run, not the newest run of a same-named workflow."""
        for page in range(1, 11):
            self._before_execution_poll()
            value = self._response_value(self._client.post('/task/listProjectTasks', data={
                'type': 'pipeline', 'name': workflow_id.lstrip('/'),
                'status': '', 'page': page, 'size': 100}))
            if isinstance(value, str):
                value = json.loads(value)
            if not isinstance(value, dict) or not isinstance(value.get('records'), list):
                return None, 'invalid_response'
            for record in value['records']:
                if isinstance(record, dict) and str(record.get('id')) == execution_id:
                    project = getattr(self._client, 'settings', {}).get('project')
                    if project and record.get('project') not in (None, '', project):
                        return None, 'project_mismatch'
                    return record, 'matched'
            if len(value['records']) < 100:
                return None, 'not_found'
        return None, 'page_limit_reached'

    def _resolve_execution_status(self, execution_id, detail, workflow_id=None):
        from src.operations_local.execution_status import classify_execution
        response_id = detail.get('execution_id', detail.get('executionId', detail.get('fireId')))
        if response_id is not None and str(response_id) != execution_id:
            raise _UdiApiError('Execution detail response belongs to another execution')
        result = {**detail, **classify_execution(detail), 'execution_id': execution_id}
        result.setdefault('status_source', 'task/logDetail')
        workflow_id = workflow_id or detail.get('workflow_id') or self._execution_workflow(execution_id)
        if workflow_id:
            result['workflow_id'] = workflow_id
        if not workflow_id or result['terminal_confirmed']:
            return result
        try:
            record, lookup = self._execution_history(execution_id, workflow_id)
            result['history_lookup'] = lookup
        except Exception as exc:
            result['history_lookup'] = 'unavailable'
            result['history_error_type'] = type(exc).__name__
            return result
        if record is None:
            return result
        history_detail = {'status': record.get('status')}
        if 'finished' in record:
            history_detail['finished'] = record['finished']
        history_state = classify_execution(history_detail)
        result['history_evidence'] = {k: record.get(k) for k in (
            'id', 'name', 'project', 'status', 'finished', 'startTime', 'endTime')}
        if history_state['status_conflict']:
            result.update(normalized_status='Unknown', status_conflict=True,
                          status_reason='history_status_finished_conflict')
        if history_state['terminal_confirmed']:
            result['live_status_evidence'] = {k: result.get(k) for k in (
                'status', 'finished', 'normalized_status', 'status_reason')}
            result.update(status=record['status'], finished=True,
                          normalized_status=record['status'], terminal_confirmed=True,
                          execution_observable=True, status_source='task/listProjectTasks',
                          status_reason='exact_history_terminal',
                          status_conflict=result['status_conflict'] or str(detail.get('status') or '').lower() in {
                              'prepare', 'preparing', 'running', 'halting', 'waiting', 'queued'})
            if record.get('execLog'):
                result['log'] = record['execLog']
            from src.operations_local.workflow_timing import normalize_execution
            result = normalize_execution(result)
        return result

    def get_execution_status(self, execution_id: str, workflow_id: Optional[str] = None) -> Dict[str, Any]:
        """Read live state plus exact-ID history; never run, stop or replay.

        Supply workflow_id when resuming a run in a different process. Raw
        status/finished remain available; use terminal_confirmed, not a raw flag.
        """
        if not isinstance(execution_id, str) or not execution_id.strip():
            raise ValueError('execution_id must be a non-empty string')
        execution_id = execution_id.strip()
        if workflow_id is not None:
            workflow_id = _normalize_pipeline_path(workflow_id)
            if workflow_id == '/':
                raise ValueError('Workflow ID cannot be the repository root')
        try:
            detail = self._execution_detail(execution_id)
        except Exception as exc:
            # A broken live endpoint may coexist with an exact historical end.
            result = self._resolve_execution_status(execution_id, {
                'execution_id': execution_id, 'status': 'Unknown',
                'live_query_error_type': type(exc).__name__}, workflow_id)
            if not result['terminal_confirmed']:
                raise
        else:
            result = self._resolve_execution_status(execution_id, detail, workflow_id)
        self._persist_execution_record(result)
        return result

    def get_execution_status_bounded(self, execution_id: str,
                                     workflow_id: Optional[str] = None, *,
                                     seconds: float = 10) -> Dict[str, Any]:
        """Opt-in exact status inspection with one shared transport budget.

        Live/history/fallback retries share this deadline. This does not alter
        default monitoring or authorize stop, submit, deletion or replay. STOP
        takes precedence before and after the read, including a failed read.
        """
        import math
        if (isinstance(seconds, bool) or not isinstance(seconds, (int, float))
                or not math.isfinite(seconds) or seconds <= 0):
            raise ValueError('Status inspection budget must be finite and positive')
        with self.request_budget(seconds):
            self._before_execution_poll()
            try:
                return self.get_execution_status(execution_id, workflow_id)
            finally:
                self._before_execution_poll()

    def _execution_detail(self, execution_id: str) -> Dict[str, Any]:
        """Fetch and normalize one logDetail snapshot for both timing APIs."""
        from src.operations_local.workflow_timing import normalize_execution

        detail = self._response_value(self._client.get_execution_log(execution_id))
        if isinstance(detail, str):
            try:
                detail = json.loads(detail)
            except json.JSONDecodeError:
                detail = {"log": detail}
        if not isinstance(detail, dict):
            raise _UdiApiError("Execution detail response must be an object")
        response_id = detail.get('execution_id', detail.get('executionId', detail.get('fireId')))
        if response_id is not None and str(response_id) != execution_id:
            raise _UdiApiError('Execution detail response belongs to another execution')
        result = copy.deepcopy(detail)
        result['raw_execution_detail'] = copy.deepcopy(detail)
        result["execution_id"] = execution_id
        # logDetail may omit path; do not guess a workflow from its log name.
        result["workflow_id"] = result.get("path") or None
        from src.operations_local.execution_status import classify_execution
        return normalize_execution({**result, **classify_execution(result), 'status_source': 'task/logDetail'})

    def _persist_execution_record(self, execution: Dict[str, Any]) -> None:
        """Persist timing for auxiliary, failed and interrupted runs as well.

        Disk errors must not turn a completed write into a retryable execution
        failure. Surface them explicitly on the result and in the local log.
        """
        directory = getattr(self, 'execution_records_dir', None)
        if directory is None:
            return
        from src.operations_local.execution_records import save_execution_record
        try:
            if hasattr(self, "_platform_identity"):
                from .isolation import bind_record_directory
                bind_record_directory(directory, self._platform_identity)
            path = save_execution_record(directory, execution,
                context=getattr(self, 'execution_record_context', {}))
            if path is not None:
                execution['execution_record_file'] = str(path.resolve())
        except Exception as exc:
            execution['execution_record_error'] = type(exc).__name__
            import logging
            logger = logging.getLogger(__name__)
            logger.error('Execution evidence persistence failed | execution_id={} directory={} error_type={}',
                         execution.get('execution_id'), directory, type(exc).__name__)

    def enrich_execution_timing(self, execution: Mapping[str, Any]) -> Dict[str, Any]:
        """Refresh timing for an exact historical execution; never resubmit it."""
        from src.operations_local.workflow_timing import merge_execution_timing, normalize_execution
        result = normalize_execution(execution)
        try:
            result = merge_execution_timing(result, self._execution_detail(result['execution_id']))
        except Exception as exc:
            result['timing_refresh_error'] = type(exc).__name__
        self._persist_execution_record(result)
        return result

    def _execution_submitting(self, workflow_id: str) -> None:
        """Hook to persist submission intent before any remote write."""

    def _execution_submitted(self, workflow_id: str, execution_id: str) -> None:
        """Hook for clients that persist in-flight executions."""

    def _execution_submission_failed(self, workflow_id: str, error: Exception) -> None:
        """Hook for durable diagnostics; never authorize resubmission here."""

    def wait_for_submission_backoff(self, *, failed_at: float, delay_seconds: float) -> None:
        """Bounded pacing for NEW submissions; never replay or clear pending state.

        Callers must first resolve or durably isolate the old uncertain write.
        Waiting is not proof of backend health.
        """
        from src.operations_local.submission_failure import wait_for_submission_backoff
        wait_for_submission_backoff(self, failed_at=failed_at, delay_seconds=delay_seconds)

    def _before_execution_poll(self) -> None:
        """Hook for cooperative cancellation of local monitoring."""

    def _observe_execution_detail(self, execution_id: str, detail: Mapping[str, Any]) -> None:
        """Hook for persisted, execution-specific health checks without resubmission."""

    def _check_execution_watchdog(self, execution_id, detail):
        """Opt-in bounded no-progress guard, retained across polling retries.

        Specialized clients persist the observation and implement safe isolation.
        This generic layer never stops, deletes, replays or accepts an execution.
        """
        seconds = getattr(self, 'EXECUTION_STALL_SECONDS', None)
        if seconds is None:
            return
        from src.operations_local.execution_watchdog import observe_progress, ExecutionStalledError
        previous = getattr(self, '_watchdog_observation', {})
        detail = {**detail, 'execution_id': execution_id}
        now = time.monotonic()
        observation = observe_progress(previous, detail, now=now)
        self._watchdog_observation = observation
        if observation and now - observation['unchanged_since'] >= seconds:
            raise ExecutionStalledError(execution_id, detail, observation)

    def stop_workflow(self, execution_id: str, workflow_id: Optional[str] = None, *,
                      timeout_seconds: float = 45, poll_interval_seconds: float = 1) -> Dict[str, Any]:
        """Request stop, then confirm termination; return success=False on timeout.

        Input identifies one execution, not a workflow definition. The shared
        timeout includes the stop request, status/history requests and sleeps.
        No workflow deletion, execution replay or automatic stop retry.
        """
        if not isinstance(execution_id, str) or not execution_id.strip():
            raise ValueError('execution_id must be a non-empty string')
        if workflow_id is not None:
            if not isinstance(workflow_id, str) or not workflow_id.strip():
                raise ValueError('workflow_id must be a non-empty string')
            workflow_id = _normalize_pipeline_path(workflow_id)
            if workflow_id == '/':
                raise ValueError('Workflow ID cannot be the repository root')
        from src.operations_local.workflow_stop import stop_workflow
        return stop_workflow(self, execution_id.strip(), workflow_id,
                             timeout_seconds, poll_interval_seconds)

    def confirm_execution_stop(self, execution_id: str, workflow_id: Optional[str] = None, *,
                               timeout_seconds: float = 45, poll_interval_seconds: float = 1) -> Dict[str, Any]:
        """Compatibility name for stop_workflow: NOW SENDS a stop request.

        The old requested_at/initial_detail read-only contract is intentionally
        removed. Recovery code that already sent stop uses the private waiter.
        """
        return self.stop_workflow(execution_id, workflow_id, timeout_seconds=timeout_seconds,
                                  poll_interval_seconds=poll_interval_seconds)

    def _wait_for_execution_termination(self, execution_id, workflow_id, *, requested_at,
                               initial_detail, window_seconds=45):
        """Read-only bounded confirmation; restart never renews the stop budget.

        No POST /run or /stop here. History pagination and transport retries share
        one HTTP budget. Unavailable evidence stays unconfirmed, not successful.
        """
        remaining = max(0, window_seconds - max(0, time.time() - requested_at))
        deadline = time.monotonic() + remaining
        previous = getattr(self._client, '_request_deadline', None)
        self._client._request_deadline = deadline
        detail = initial_detail
        try:
            while not self._execution_finished(detail) and time.monotonic() < deadline:
                self._before_execution_poll()
                try:
                    detail = self.get_execution_status(execution_id, workflow_id)
                except Exception as exc:
                    detail = {**detail, 'confirmation_query_error': {
                        'type': type(exc).__name__, 'endpoint': getattr(exc, 'endpoint', None)}}
                if not self._execution_finished(detail):
                    time.sleep(min(1, max(0, deadline - time.monotonic())))
            return detail
        finally:
            self._client._request_deadline = previous

    @contextmanager
    def request_budget(self, seconds):
        """Opt-in shared transport budget; nested callers cannot extend it.

        This changes no default execution/retry protocol. A lost mutation
        response still requires read-only reconciliation, never a replay.
        """
        previous = getattr(self._client, '_request_deadline', None)
        deadline = time.monotonic() + max(0, seconds)
        if previous is not None:
            deadline = min(deadline, previous)
        self._client._request_deadline = deadline
        try:
            yield deadline
        finally:
            self._client._request_deadline = previous

    def wait_for_execution(self, execution_id: str, *, execution_started=None) -> Dict[str, Any]:
        """Monitor an existing execution without submitting it again."""
        if execution_started is None:
            execution_started = time.monotonic()
        deadline = time.monotonic() + self._execution_timeout_seconds

        from src.operations_local.workflow_timing import merge_execution_timing
        result = {'execution_id': execution_id}
        next_history_check = time.monotonic() + min(5.0, self._execution_timeout_seconds)
        try:
            while True:
                self._before_execution_poll()
                detail = self._execution_detail(execution_id)
                if (not self._execution_finished(detail) and time.monotonic() >= next_history_check):
                    detail = self._resolve_execution_status(execution_id, detail)
                    next_history_check = time.monotonic() + 5.0
                observed = merge_execution_timing(result, detail)
                result = {**detail, **{key: observed.get(key) for key in (
                    'duration_seconds', 'duration_source', 'duration_unavailable_reason',
                    'step_timings', 'step_metrics', 'log', 'measures', 'engine', 'raw_execution_detail')}}
                self._observe_execution_detail(execution_id, detail)
                self._check_execution_watchdog(execution_id, detail)
                if self._execution_finished(detail):
                    # Completion can precede the final log or node metrics flush.
                    # Refresh details only: NEVER resubmit a completed run.
                    for _ in range(3):
                        if (result['duration_seconds'] is not None and result['step_timings']
                                and all(step['duration_seconds'] is not None for step in result['step_timings'])):
                            break
                        time.sleep(min(self._poll_interval_seconds, 0.25))
                        try:
                            result = merge_execution_timing(result, self._execution_detail(execution_id))
                        except Exception:
                            # Timing retrieval must not turn a completed write into
                            # an apparent failure that upstream callers might retry.
                            break
                    result['execution_wall_seconds'] = time.monotonic() - execution_started
                    self._persist_execution_record(result)
                    return result
                if time.monotonic() >= deadline:
                    status = detail.get('status', 'unknown')
                    raise ExecutionDeadlineExceeded(
                        'Workflow execution did not finish within '
                        f'{self._execution_timeout_seconds:g} seconds; '
                        f'execution_id={execution_id}, status={status}')
                time.sleep(min(self._poll_interval_seconds, max(0, deadline - time.monotonic())))
        except BaseException as exc:
            result['execution_wall_seconds'] = time.monotonic() - execution_started
            result['monitoring_error_type'] = type(exc).__name__
            self._persist_execution_record(result)
            raise

    @staticmethod
    def _extract_execution_id(value: Any) -> str:
        if isinstance(value, dict):
            for key in ("executionId", "execution_id", "fireId", "id"):
                candidate = value.get(key)
                if candidate not in (None, ""):
                    return str(candidate)
        elif value not in (None, ""):
            return str(value)
        raise _UdiApiError("Run response did not include an execution ID")

    @staticmethod
    def _execution_finished(detail: Mapping[str, Any]) -> bool:
        from src.operations_local.execution_status import classify_execution
        return classify_execution(detail)['terminal_confirmed']

    @staticmethod
    def _extract_duration_seconds(log: Any) -> Optional[float]:
        """Extract the pipeline duration from execution log text in seconds."""

        if not isinstance(log, str) or not log.strip():
            return None

        label = r"(?:Pipeline\s+duration|执行耗时|执行时间|耗时)"
        candidates: List[Tuple[int, float]] = []

        hms_pattern = re.compile(
            rf"{label}\s*[:：=]\s*"
            r"(?P<hours>\d+):(?P<minutes>[0-5]?\d):"
            r"(?P<seconds>[0-5]?\d(?:\.\d+)?)",
            re.IGNORECASE,
        )
        for match in hms_pattern.finditer(log):
            seconds = (
                float(match.group("hours")) * 3600
                + float(match.group("minutes")) * 60
                + float(match.group("seconds"))
            )
            candidates.append((match.start(), seconds))

        value_pattern = re.compile(
            rf"{label}\s*[:：=]\s*"
            r"(?P<value>\d+(?:\.\d+)?)\s*"
            r"(?P<unit>milliseconds?|msecs?|ms|seconds?|secs?|"
            r"minutes?|mins?|hours?|hrs?|毫秒|秒|分钟|小时)\b",
            re.IGNORECASE,
        )
        for match in value_pattern.finditer(log):
            value = float(match.group("value"))
            unit = match.group("unit").casefold()
            if unit in {
                "millisecond",
                "milliseconds",
                "msec",
                "msecs",
                "ms",
                "毫秒",
            }:
                value /= 1000
            elif unit in {"minute", "minutes", "min", "mins", "分钟"}:
                value *= 60
            elif unit in {"hour", "hours", "hr", "hrs", "小时"}:
                value *= 3600
            candidates.append((match.start(), value))

        if not candidates:
            return None
        return max(candidates, key=lambda item: item[0])[1]

    def _authenticate(self, authentication: Mapping[str, Any], session: Any) -> None:
        if not self._client.settings.get("token"):
            self.token_refresh.refresh(force=True)

    @classmethod
    def _load_platform_config(
        cls, configured_path: Optional[Union[str, Path]]
    ) -> Dict[str, Any]:
        path = Path(configured_path) if configured_path else cls.DEFAULT_CONFIG_FILE
        if not path.is_file():
            raise ValueError(f"Platform configuration file does not exist: {path}")
        try:
            config = json.loads(path.read_text(encoding="utf-8-sig"))
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid platform configuration JSON: {exc}") from exc
        if not isinstance(config, dict):
            raise ValueError("Platform configuration must be a JSON object")
        for section in ("connection", "authentication", "context"):
            if not isinstance(config.get(section, {}), dict):
                raise ValueError(f"'{section}' in platform config must be an object")
        from .isolation import validate_config
        validate_config(config)
        return config

    @classmethod
    def _load_component_definitions(cls) -> List[Dict[str, Any]]:
        path = cls.COMPONENT_DEFINITIONS_FILE
        if not path.is_file():
            raise ValueError(f"Component definitions file does not exist: {path}")
        try:
            definitions = json.loads(path.read_text(encoding="utf-8-sig"))
        except json.JSONDecodeError as exc:
            raise ValueError(f"Invalid component definitions JSON: {exc}") from exc
        if not isinstance(definitions, list) or not definitions:
            raise ValueError("Component definitions must be a non-empty array")
        from src.agents.common.operators import contracts
        definitions = definitions + copy.deepcopy(list(contracts().values()))

        normalized_ids = set()
        normalized_names = set()
        for index, component in enumerate(definitions):
            if not isinstance(component, dict):
                raise ValueError(
                    f"Component definition at index {index} must be an object"
                )
            component_id = str(component.get("id") or "").strip()
            component_name = str(component.get("name") or "").strip()
            parameters = component.get("parameters")
            if not component_id or not component_name:
                raise ValueError(
                    f"Component definition at index {index} requires id and name"
                )
            if not isinstance(parameters, list):
                raise ValueError(
                    f"Component '{component_id}' parameters must be an array"
                )
            normalized_id = cls._normalize_component_key(component_id)
            normalized_name = cls._normalize_component_key(component_name)
            if normalized_id in normalized_ids:
                raise ValueError(f"Duplicate component id: {component_id}")
            if normalized_name in normalized_names:
                raise ValueError(f"Duplicate component name: {component_name}")
            normalized_ids.add(normalized_id)
            normalized_names.add(normalized_name)

            parameter_names = set()
            for parameter in parameters:
                if not isinstance(parameter, dict):
                    raise ValueError(
                        f"Component '{component_id}' parameter must be an object"
                    )
                parameter_name = str(parameter.get("name") or "").strip()
                if not parameter_name:
                    raise ValueError(
                        f"Component '{component_id}' contains an unnamed parameter"
                    )
                if parameter_name in parameter_names:
                    raise ValueError(
                        f"Component '{component_id}' has duplicate parameter "
                        f"'{parameter_name}'"
                    )
                parameter_names.add(parameter_name)
                cls._defined_parameter_template(parameter)
        return copy.deepcopy(definitions)

    @staticmethod
    def _nonempty(value: Any) -> Any:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @classmethod
    def _first_value(cls, *values: Any) -> Any:
        for value in values:
            resolved = cls._nonempty(value)
            if resolved is not None:
                return resolved
        return None

    @staticmethod
    def _response_value(payload: Any) -> Any:
        if not isinstance(payload, dict):
            return payload
        if payload.get("result") is not None:
            return payload["result"]
        if payload.get("data") is not None:
            return payload["data"]
        return payload

    @classmethod
    def _load_workflow(cls, value: WorkflowInput) -> Dict[str, Any]:
        if isinstance(value, Mapping):
            result = copy.deepcopy(dict(value))
        else:
            if isinstance(value, bytes):
                source = value.decode("utf-8-sig")
            elif isinstance(value, Path):
                source = value.read_text(encoding="utf-8-sig")
            elif isinstance(value, str):
                candidate = Path(value)
                try:
                    is_file = candidate.is_file()
                except (OSError, ValueError):
                    is_file = False
                source = (
                    candidate.read_text(encoding="utf-8-sig") if is_file else value
                )
            else:
                raise TypeError(
                    "workflow_json must be a mapping, JSON text, bytes, or JSON path"
                )
            try:
                result = json.loads(source)
            except json.JSONDecodeError as exc:
                raise ValueError(f"Invalid workflow JSON: {exc}") from exc
        if not isinstance(result, dict):
            raise ValueError("Workflow JSON must be an object")
        return result

    @classmethod
    def _validate_workflow(
        cls, definition: Mapping[str, Any]
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        raw_nodes = definition.get("node")
        if raw_nodes is None and "nodes" in definition:
            raw_nodes = definition["nodes"]
        raw_edges = definition.get("edges")
        if not isinstance(raw_nodes, list):
            raise ValueError("Workflow 'node' must be an array")
        if not raw_nodes:
            raise ValueError("Workflow must contain at least one node")
        if not isinstance(raw_edges, list):
            raise ValueError("Workflow 'edges' must be an array")

        nodes: List[Dict[str, Any]] = []
        node_ids = set()
        node_names = set()
        for index, raw_node in enumerate(raw_nodes):
            if not isinstance(raw_node, dict):
                raise ValueError(f"Workflow node at index {index} must be an object")
            node_id = str(raw_node.get("node_id") or "").strip()
            node_name = str(raw_node.get("node_name") or "").strip()
            operation_id = str(raw_node.get("operation_id") or "").strip()
            operation_name = str(raw_node.get("operation_name") or "").strip()
            params = raw_node.get("params")
            if not node_id:
                raise ValueError(f"Workflow node at index {index} has no node_id")
            if not node_name:
                raise ValueError(f"Workflow node '{node_id}' has no node_name")
            if not operation_id:
                raise ValueError(f"Workflow node '{node_id}' has no operation_id")
            if not operation_name:
                raise ValueError(f"Workflow node '{node_id}' has no operation_name")
            if not isinstance(params, dict):
                raise ValueError(f"Workflow node '{node_id}' params must be an object")
            if node_id in node_ids:
                raise ValueError(f"Duplicate workflow node_id: {node_id}")
            if node_name in node_names:
                raise ValueError(f"Duplicate workflow node_name: {node_name}")
            node_ids.add(node_id)
            node_names.add(node_name)
            nodes.append(
                {
                    "node_id": node_id,
                    "node_name": node_name,
                    "operation_id": operation_id,
                    "operation_name": operation_name,
                    "params": copy.deepcopy(params),
                }
            )

        edges: List[Dict[str, Any]] = []
        edge_ids = set()
        for index, raw_edge in enumerate(raw_edges):
            if not isinstance(raw_edge, dict):
                raise ValueError(f"Workflow edge at index {index} must be an object")
            edge_id = str(raw_edge.get("edge_id") or "").strip()
            source = str(raw_edge.get("source_node_id") or "").strip()
            target = str(raw_edge.get("target_node_id") or "").strip()
            if not source or not target:
                raise ValueError(
                    f"Workflow edge at index {index} must have source_node_id "
                    "and target_node_id"
                )
            if source not in node_ids or target not in node_ids:
                raise ValueError(
                    f"Workflow edge '{edge_id or index}' references an unknown node"
                )
            if source == target:
                raise ValueError(
                    f"Workflow edge '{edge_id or index}' cannot connect a node to itself"
                )
            if edge_id:
                if edge_id in edge_ids:
                    raise ValueError(f"Duplicate workflow edge_id: {edge_id}")
                edge_ids.add(edge_id)
            edges.append(
                {
                    "edge_id": edge_id,
                    "source_node_id": source,
                    "target_node_id": target,
                }
            )

        cls._ensure_acyclic(nodes, edges)
        return nodes, edges

    @staticmethod
    def _ensure_acyclic(
        nodes: List[Dict[str, Any]], edges: List[Dict[str, Any]]
    ) -> None:
        indegree = {str(node["node_id"]): 0 for node in nodes}
        outgoing: Dict[str, List[str]] = defaultdict(list)
        for edge in edges:
            source = str(edge["source_node_id"])
            target = str(edge["target_node_id"])
            outgoing[source].append(target)
            indegree[target] += 1

        pending = deque(node_id for node_id in indegree if indegree[node_id] == 0)
        visited = 0
        while pending:
            source = pending.popleft()
            visited += 1
            for target in outgoing[source]:
                indegree[target] -= 1
                if indegree[target] == 0:
                    pending.append(target)
        if visited != len(nodes):
            raise ValueError("Workflow graph must be acyclic")

    @staticmethod
    def _layout(
        nodes: List[Dict[str, Any]], edges: List[Dict[str, Any]]
    ) -> Dict[str, Tuple[int, int]]:
        """Lay out a DAG by longest upstream depth and stable input order."""

        node_order = [str(node["node_id"]) for node in nodes]
        indegree = {node_id: 0 for node_id in node_order}
        outgoing: Dict[str, List[str]] = defaultdict(list)
        level = {node_id: 0 for node_id in node_order}
        for edge in edges:
            source = str(edge["source_node_id"])
            target = str(edge["target_node_id"])
            outgoing[source].append(target)
            indegree[target] += 1
        pending = deque(node_id for node_id in node_order if indegree[node_id] == 0)
        while pending:
            source = pending.popleft()
            for target in outgoing[source]:
                level[target] = max(level[target], level[source] + 1)
                indegree[target] -= 1
                if indegree[target] == 0:
                    pending.append(target)
        rows_by_level: Dict[int, List[str]] = defaultdict(list)
        for node_id in node_order:
            rows_by_level[level[node_id]].append(node_id)
        return {
            node_id: (50 + column * 110, 50 + row * 60)
            for column, level_nodes in rows_by_level.items()
            for row, node_id in enumerate(level_nodes)
        }

    def _component_catalog(self) -> List[Dict[str, Any]]:
        # Catalog lookup is read-only and is performed for every build. A
        # transient gateway error should not invalidate an otherwise sound
        # benchmark candidate; unlike workflow execution, this request can
        # safely be retried without duplicating writes.
        for attempt in range(3):
            try:
                categories = self._response_value(self._client.list_components())
                break
            except _UdiApiError as exc:
                if exc.status not in {502, 503, 504} or attempt == 2:
                    raise
                time.sleep(0.5 * (attempt + 1))
        if not isinstance(categories, list):
            raise ValueError("UDI component catalog response must be an array")
        catalog = _flatten_components(categories)
        if not catalog:
            raise ValueError("UDI component catalog is empty")
        return catalog

    def _component_default(self, plugin_id: str) -> Dict[str, Any]:
        value = self._response_value(self._client.get_component_default(plugin_id))
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except json.JSONDecodeError as exc:
                raise ValueError(
                    f"Default configuration for component '{plugin_id}' is invalid JSON"
                ) from exc
        if not isinstance(value, dict):
            raise ValueError(
                f"Default configuration for component '{plugin_id}' must be an object"
            )
        return copy.deepcopy(value)

    @classmethod
    def _resolve_component(
        cls, catalog: List[Dict[str, Any]], node: Mapping[str, Any]
    ) -> Dict[str, Any]:
        operation_id = str(node["operation_id"])
        operation_name = str(node["operation_name"])

        def matching(query: str) -> List[Dict[str, Any]]:
            normalized_query = cls._normalize_component_key(query)
            matches = []
            for component in catalog:
                aliases = {
                    cls._normalize_component_key(str(component.get(key) or ""))
                    for key in ("id", "catalog_id", "plugin_id", "name")
                }
                if normalized_query and normalized_query in aliases:
                    matches.append(component)
            return matches

        id_matches = matching(operation_id)
        name_matches = matching(operation_name)
        candidates = id_matches or name_matches
        if not candidates:
            raise ValueError(
                f"Unknown UDI component for operation_id '{operation_id}' "
                f"(operation_name '{operation_name}')"
            )
        plugin_ids = {str(item.get("plugin_id") or "") for item in candidates}
        if len(plugin_ids) != 1:
            raise ValueError(
                f"Ambiguous UDI component for operation_id '{operation_id}': "
                f"{sorted(plugin_ids)}"
            )
        selected = candidates[0]
        name_plugin_ids = {
            str(item.get("plugin_id") or "") for item in name_matches
        }
        if (
            name_plugin_ids
            and str(selected.get("plugin_id") or "") not in name_plugin_ids
        ):
            raise ValueError(
                f"operation_id '{operation_id}' and operation_name "
                f"'{operation_name}' resolve to different UDI components"
            )
        return selected

    @staticmethod
    def _normalize_component_key(value: str) -> str:
        return re.sub(r"[^0-9a-z]+", "", value.casefold())


def _require_success(execution: Dict[str, Any], action: str) -> None:
    status = str(execution.get("status") or "").casefold()
    finished = execution.get("finished")
    is_finished = finished is True or (
        isinstance(finished, str) and finished.casefold() == "true"
    )
    log = str(execution.get("log") or "")
    # Hop 完成行中的 E 是 errors + linesRejected，正常去重也会 E>0。
    # 真正错误使用节点 measures[8] 和终态判断，避免把正确去重当成失败。
    log_errors = bool(re.search(r"(?:^|\n).*?\bERROR\b", log))
    measure_errors = False
    has_error_measure = False
    for measure in execution.get("measures") or []:
        if isinstance(measure, (list, tuple)) and len(measure) > 8:
            try:
                measure_errors |= int(str(measure[8]).replace(",", "")) > 0
                has_error_measure = True
            except ValueError:
                pass
    if not has_error_measure:
        log_errors |= any(int(count) > 0 for count in re.findall(r"\bE=(\d+)\b", log))
    if (
        not is_finished
        or status not in {"finished", "completed", "complete", "success", "succeeded"}
        or log_errors
        or measure_errors
    ):
        raise RuntimeError(
            f"{action} failed: status={execution.get('status')}, "
            f"execution_id={execution.get('execution_id')}, log_tail={log[-1000:]}"
        )


