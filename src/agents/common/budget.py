"""Per-task request admission and usage accounting for text-only baseline calls."""
from __future__ import annotations

import json

MAX_MODEL_CALLS = 10
MAX_TOTAL_TOKENS = None


class BudgetExceeded(Exception):
    def __init__(self, reason, details):
        super().__init__(reason)
        self.reason, self.details = reason, details


class BudgetAccountingError(RuntimeError):
    """Usage is missing or contradicts the admitted request; stop, never retry."""


def input_token_reservation(messages):
    """Conservative byte-BPE reservation, not a prediction of billed tokens.

    Text UTF-8 bytes bound byte-level BPE tokens. Reserve additional chat framing
    (4096 + 64 per message). No images, tools or provider-added retrieval are used.
    Provider usage is authoritative; a violated reservation is an accounting error.
    """
    for message in messages:
        if message.get('role') not in {'system', 'user', 'assistant'} or not isinstance(message.get('content'), str):
            raise BudgetAccountingError('Budget admission supports text-only chat messages')
    payload = json.dumps(messages, ensure_ascii=False, separators=(',', ':'))
    return len(payload.encode('utf-8')) + 4096 + 64 * len(messages)


class TaskBudget:
    def __init__(self, max_calls=MAX_MODEL_CALLS, max_total_tokens=MAX_TOTAL_TOKENS):
        if not 1 <= max_calls <= MAX_MODEL_CALLS:
            raise ValueError('Task model calls must be between 1 and 10')
        if max_total_tokens is not None and (not isinstance(max_total_tokens, int) or max_total_tokens < 1):
            raise ValueError('Token limit must be a positive integer or None')
        self.max_calls, self.max_total_tokens = max_calls, max_total_tokens
        self.calls = self.input_tokens = self.output_tokens = 0
        self.requests = []

    def snapshot(self):
        return {'max_model_calls': self.max_calls, 'max_total_tokens': self.max_total_tokens,
                'model_calls': self.calls, 'input_tokens': self.input_tokens,
                'output_tokens': self.output_tokens,
                'total_tokens': self.input_tokens + self.output_tokens,
                'admission_policy': 'calls_only_tokens_metered' if self.max_total_tokens is None else 'utf8_bytes_plus_chat_reserve', 'requests': self.requests.copy()}

    def admit(self, messages, requested_output):
        if self.calls >= self.max_calls:
            raise BudgetExceeded('model_call_limit', self.snapshot())
        if self.max_total_tokens is None:
            self.calls += 1
            self.requests.append({'call':self.calls, 'input_reservation':None,
                                  'output_limit':requested_output, 'remaining_before':None})
            return requested_output
        remaining = self.max_total_tokens - self.input_tokens - self.output_tokens
        reserved_input = input_token_reservation(messages)
        available = remaining - reserved_input
        output_limit = available if requested_output is None else min(requested_output, available)
        if output_limit < 1:
            raise BudgetExceeded('insufficient_token_reservation',
                                 {**self.snapshot(), 'remaining_tokens': remaining,
                                  'next_input_reservation': reserved_input})
        self.calls += 1  # An attempted API request counts even when transport fails.
        self.requests.append({'call': self.calls, 'input_reservation': reserved_input,
                              'output_limit': output_limit, 'remaining_before': remaining})
        return output_limit

    def record(self, input_tokens, output_tokens):
        if not isinstance(input_tokens, int) or not isinstance(output_tokens, int) or min(input_tokens, output_tokens) < 0:
            raise BudgetAccountingError('Missing or invalid provider token usage')
        self.input_tokens += input_tokens
        self.output_tokens += output_tokens
        request = self.requests[-1]
        request.update(input_tokens=input_tokens, output_tokens=output_tokens)
        if ((request['input_reservation'] is not None and input_tokens > request['input_reservation']) or
                (request['output_limit'] is not None and output_tokens > request['output_limit'])):
            raise BudgetAccountingError('Provider usage exceeded the pre-request reservation')
        if self.max_total_tokens is not None and self.input_tokens + self.output_tokens > self.max_total_tokens:
            raise BudgetAccountingError('Provider usage exceeded the task token limit')
