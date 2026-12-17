"""沿用平台登录接口续期；凭证只写回原配置，不进入构造产物或日志。"""
from __future__ import annotations

import base64
import json
import os
import sys
import getpass
import time
import re
from pathlib import Path

from threading import RLock


def token_expiry(token) -> float | None:
    """仅提取过期时间用于调度，令牌真实性仍由平台验证。"""
    try:
        part = str(token).split(".")[1]
        value = json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))
        return float(value["exp"])
    except (ValueError, KeyError, IndexError, TypeError):
        return None


class PlatformTokenRefresh:
    def __init__(self, client, request, config_path=None, *, interactive=False):
        from .isolation import resolve_config
        self.client = client
        self.request = request
        self.config_path = resolve_config(config_path)
        self.last_check = 0.0
        self.refresh_count = 0
        self.interactive = interactive
        self.manual_login_token = None
        self.lock = RLock()
        self.on_refresh = None

    def _report(self, report):
        if report and self.on_refresh:
            self.on_refresh(report)

    def refresh(self, *, force=False):
        from .refresh_uniplore_token import _local_login
        with self.lock:
            previous = self.client.settings.get('token', '')
            expiry = token_expiry(previous)
            if not force and previous and (expiry is None or expiry > time.time() + 300):
                return None
            try:
                token = _local_login(self.config_path, session=self.client.session,
                                     timeout=float(self.client.settings.get('timeout', 30)),
                                     base_url=self.client.base_url)
            except Exception:
                error = RuntimeError('Platform authentication failed | stage=session_refresh; update credentials or retry')
                error.auth_stage = 'session_refresh'
                raise error from None
            self.client.settings['token'] = token
            self.client.settings['uniplore_token'] = ''
            self.last_check = time.time()
            self.refresh_count += 1
            return {'mode': 'renewed', 'previous_expiry': expiry,
                    'expires_at': token_expiry(token), 'saved_to_original_config': False}

    def authenticated_request(self, method, path, **kwargs):
        with self.lock:
            self._report(self.refresh())
            previous = self.client.settings.get('token')
            try:
                result = self.request(method, path, **kwargs)
            except Exception as exc:
                if str(getattr(exc, 'status', '')) != '401':
                    raise
                self._report(self.refresh(force=True))
                previous = self.client.settings.get('token')
                result = self.request(method, path, **kwargs)
            self._report(self.persist_response_token(previous))
            return result

    def persist_response_token(self, previous):
        current = self.client.settings.get('token')
        if not current or current == previous:
            return None
        self.refresh_count += 1
        return {'mode': 'response_header', 'previous_expiry': token_expiry(previous),
                'expires_at': token_expiry(current), 'saved_to_original_config': False}
