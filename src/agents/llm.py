# -*- coding: utf-8 -*-
import asyncio
import math
import os
import time
from datetime import datetime, timezone
from urllib.parse import urlparse
from urllib.request import getproxies
from openai import OpenAI, DefaultHttpxClient
from copy import deepcopy

LLM_MODEL = os.environ.get("LLM_MODEL", "deepseek-flash")


def ignore_implicit_loopback_proxy(api_base, *, environ=None, platform_name=None,
                                   proxy_discovery=None):
    """Avoid a broken implicit Windows local proxy for the configured DeepSeek API.

    Explicit proxy/CA environment settings and all other API endpoints retain
    their existing SDK routing. This changes neither Windows settings nor the
    provider URL, credentials, model, TLS verification or request retry budget.
    """
    if (platform_name if platform_name is not None else os.name) != 'nt':
        return False
    environment = os.environ if environ is None else environ
    explicit = {'HTTP_PROXY', 'HTTPS_PROXY', 'ALL_PROXY', 'NO_PROXY',
                'SSL_CERT_FILE', 'SSL_CERT_DIR'}
    if any(key.upper() in explicit and value for key, value in environment.items()):
        return False
    try:
        if urlparse(api_base).hostname != 'api.deepseek.com':
            return False
        proxies = (getproxies if proxy_discovery is None else proxy_discovery)()
        proxy = urlparse(proxies.get('https', ''))
        return (proxy.scheme in {'http', 'https'} and
                proxy.hostname in {'localhost', '127.0.0.1', '::1'} and
                proxy.username is None and proxy.password is None)
    except (ValueError, OSError):
        # Discovery failure is not authorization to change an unknown route.
        return False


async def _completion(client_factory, request_params, timeout, endpoint):
    # The async transport can cancel a body read even when keepalive bytes reset
    # the SDK's inactivity timeout. The context closes the socket on cancellation.
    async with client_factory() as client:
        try:
            async with asyncio.timeout(timeout):
                resource = client.responses if endpoint == "responses" else client.chat.completions
                return await resource.create(**request_params)
        except TimeoutError as exc:
            raise TimeoutError(f"LLM total request timed out after {timeout}s; remote response unknown") from exc


def completion_with_deadline(request_params, *, timeout, api_key, base_url,
                             direct=False, client_factory=None, endpoint="chat"):
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError('LLM total request deadline must be finite and positive')
    if client_factory is None:
        from openai import AsyncOpenAI, DefaultAsyncHttpxClient
        def client_factory():
            options = {'http_client': DefaultAsyncHttpxClient(trust_env=False)} if direct else {}
            return AsyncOpenAI(api_key=api_key, base_url=base_url, max_retries=0, **options)
    return asyncio.run(_completion(client_factory, request_params, timeout, endpoint))


def glm_lowest_thinking(model, options):
    return (model.lower() in {'glm-5.3', 'glm-5.3-flash'}
            and options.get('thinking', {}).get('type') == 'enabled'
            and options.get('reasoning_effort') == 'low')


def default_thinking_options(model, extra_body=None):
    """Provider parameters live here; callers never need a provider switch."""
    options = deepcopy(extra_body or {})
    if not glm_lowest_thinking(model, options):
        options.pop('reasoning_effort', None)
    name = model.lower()
    if name.startswith('gpt-'):
        if name.startswith(('gpt-5', 'gpt-6')):
            options.setdefault('reasoning', {'effort': 'none'})
    elif 'qwen' in name:
        template = options.get('chat_template_kwargs', {})
        options['chat_template_kwargs'] = {'enable_thinking': False, 'preserve_thinking': False, **template}
    elif 'deepseek' in name:
        options.setdefault('thinking', {'type': 'disabled'})
    return options


def responses_input(messages):
    """Translate the shared message/tool protocol without changing model text."""
    items = []
    for message in messages:
        if message['role'] == 'tool':
            items.append({'type': 'function_call_output', 'call_id': message['tool_call_id'],
                          'output': message['content']})
        else:
            if message.get('content') is not None:
                items.append({'role': message['role'], 'content': message['content']})
            for call in message.get('tool_calls') or []:
                items.append({'type': 'function_call', 'call_id': call['id'], **call['function']})
    return items


class LLMClient:
    """One SDK and one public interface for Qwen, DeepSeek and GPT."""
    def __init__(self, model, api_base=None, api_key=None, *, before_request=None, request_wall_timeout=None):
        self.model = model
        self.api_base = api_base or os.environ.get('LLM_API_BASE', 'https://api.deepseek.com/v1')
        self.api_key = api_key if api_key is not None else os.environ.get('LLM_API_KEY', '')
        self.endpoint = 'responses' if model.lower().startswith('gpt-') else 'chat'
        self.before_request, self.request_wall_timeout = before_request, request_wall_timeout
        self.usage_events, self.last_response_meta = [], {}
        self.direct = ignore_implicit_loopback_proxy(self.api_base)
        options = {'http_client': DefaultHttpxClient(trust_env=False)} if self.direct else {}
        self.client = OpenAI(api_key=self.api_key, base_url=self.api_base, max_retries=0, **options)

    def predict(self, messages, temperature=0, tools=None, *, timeout=120,
                max_retries=3, max_tokens=None, extra_body=None):
        if timeout <= 0 or max_retries <= 0:
            raise ValueError('timeout and max_retries must be positive')
        body = default_thinking_options(self.model, extra_body)
        params = {'model': self.model, 'timeout': timeout, 'extra_body': body}
        if self.endpoint == 'responses':
            params.update(input=responses_input(messages), store=False)
            if temperature is not None and body.get('reasoning', {}).get('effort', 'none') == 'none':
                params['temperature'] = temperature
            if tools is not None:
                params['tools'] = [{'type': 'function', **t['function']} for t in tools]
            if max_tokens is not None:
                params['max_output_tokens'] = max_tokens
        else:
            params['messages'] = messages
            if temperature is not None:
                params['temperature'] = temperature
            if tools is not None:
                params['tools'] = tools
            if max_tokens is not None:
                params['max_tokens'] = max_tokens
        for attempt in range(max_retries):
            if self.before_request:
                self.before_request()
            try:
                if self.request_wall_timeout is not None:
                    response = completion_with_deadline(params, timeout=min(timeout, self.request_wall_timeout),
                        api_key=self.api_key, base_url=self.api_base, direct=self.direct, endpoint=self.endpoint)
                else:
                    resource = self.client.responses if self.endpoint == 'responses' else self.client.chat.completions
                    response = resource.create(**params)
            except Exception as exc:
                status = getattr(exc, 'status_code', None)
                retryable = status in {408, 429, 500, 502, 503, 504} or isinstance(exc, (TimeoutError, ConnectionError)) or type(exc).__name__ in {'APIConnectionError', 'APITimeoutError'}
                if attempt + 1 < max_retries and retryable:
                    time.sleep(min(2 ** attempt, 8))
                    continue
                message = str(exc).replace(self.api_key, '[REDACTED]') if self.api_key else str(exc)
                raise RuntimeError(f'LLM request failed ({type(exc).__name__}): {message}') from None
            return self._result(response)

    def _result(self, response):
        usage = response.usage
        if self.endpoint == 'responses':
            message = {'role': 'assistant', 'content': response.output_text}
            calls = [{'id': item.call_id, 'type': 'function',
                      'function': {'name': item.name, 'arguments': item.arguments}}
                     for item in response.output if item.type == 'function_call']
            if calls:
                message['tool_calls'] = calls
            input_tokens = getattr(usage, 'input_tokens', 0) or 0
            output_tokens = getattr(usage, 'output_tokens', 0) or 0
            details = getattr(usage, 'input_tokens_details', None)
            cached = getattr(details, 'cached_tokens', None)
            reasoning = getattr(getattr(usage, 'output_tokens_details', None), 'reasoning_tokens', None)
            finish_reason = response.status
            reasoning_chars = 0
        else:
            choice = response.choices[0]
            raw = choice.message.model_dump()
            message = raw if raw.get('tool_calls') else {'role': raw['role'], 'content': raw['content']}
            input_tokens = getattr(usage, 'prompt_tokens', 0) or 0
            output_tokens = getattr(usage, 'completion_tokens', 0) or 0
            cached = getattr(usage, 'prompt_cache_hit_tokens', None)
            if cached is None:
                cached = getattr(getattr(usage, 'prompt_tokens_details', None), 'cached_tokens', None)
            reasoning = getattr(getattr(usage, 'completion_tokens_details', None), 'reasoning_tokens', None)
            finish_reason = choice.finish_reason
            reasoning_chars = len(getattr(choice.message, 'reasoning_content', None) or '')
        event = {'response_at_utc': datetime.now(timezone.utc).isoformat(),
                 'model': response.model or self.model, 'input_tokens': input_tokens,
                 'output_tokens': output_tokens, 'reasoning_tokens': reasoning,
                 'cache_hit_input_tokens': cached,
                 'cache_miss_input_tokens': input_tokens - cached if cached is not None else None,
                 'usage_available': usage is not None}
        self.usage_events.append(event)
        self.last_response_meta = {**event, 'finish_reason': finish_reason,
                                  'content_chars': len(message['content'] or ''),
                                  'reasoning_chars': reasoning_chars, 'completion_tokens': output_tokens}
        return message['content'], message, input_tokens, output_tokens, None

