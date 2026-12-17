"""Compatibility login API backed solely by standalone UDI authentication."""
from __future__ import annotations
import argparse
import json
import os
from pathlib import Path
from typing import Any, Callable, Mapping, Optional, Union
import requests
from .isolation import resolve_config, validate_url, validate_config

DEFAULT_CONFIG_PATH = Path(__file__).parent / "config" / "etl_platform_config.json"
DEFAULT_PORTAL_URL = "http://127.0.0.1:3100/api-udi"
DEFAULT_PASSWORD_ENV = "ETL_LOCAL_PASSWORD"
CaptchaSolver = Callable[[bytes], str]

class UniploreLoginError(RuntimeError):
    def __init__(self, message: str, *, stage: str = "unknown"):
        super().__init__(message)
        self.stage = stage


def _local_login(config_file, *, account=None, password=None, session=None, timeout=30.0, base_url=None):
    config_file = resolve_config(config_file)
    config = json.loads(config_file.read_text(encoding='utf-8-sig'))
    validate_config(config)
    url = str(base_url or config['connection']['base_url']).rstrip('/')
    validate_url(url)
    if url != config['connection']['base_url'].rstrip('/'):
        raise ValueError('Local credentials are bound to their configured platform URL')
    auth = config.get('authentication', {})
    account = account or os.environ.get('ETL_LOCAL_ACCOUNT') or auth.get('account')
    password = password or os.environ.get(auth.get('password_env', DEFAULT_PASSWORD_ENV)) or auth.get('password')
    if not password and auth.get('deployment_credentials_file'):
        deployment = json.loads(Path(auth['deployment_credentials_file']).read_text(encoding='utf-8-sig'))
        account = account or deployment.get('adminAccount')
        password = deployment.get('adminPassword')
    if not account or not password:
        raise UniploreLoginError('Configure local account and password', stage='local_credentials')
    client = session or requests.Session()
    if isinstance(client, requests.Session):
        client.trust_env = False
    try:
        response = client.request('POST', url + '/local-login', json={'account': account, 'password': password},
                                  timeout=timeout, verify=config['connection'].get('verify_ssl', True),
                                  allow_redirects=False)
        if not response.ok or 300 <= response.status_code < 400:
            raise UniploreLoginError('Local login rejected', stage='local_login')
        value = response.json()
        token = value.get('result', {}).get('token') if value.get('success') else None
        if not token:
            raise UniploreLoginError('Local login did not return a token', stage='local_login')
        return token
    except (requests.RequestException, ValueError, AttributeError):
        raise UniploreLoginError('Local authentication failed', stage='local_login') from None
    finally:
        if session is None:
            client.close()


def refresh_uniplore_token(
    config_file: Optional[Union[str, Path]] = None,
    *,
    account: Optional[str] = None,
    password: Optional[str] = None,
    portal_url: Optional[str] = None,
    timeout: float = 30.0,
    max_attempts: int = 5,
    captcha_solver: Optional[CaptchaSolver] = None,
    session: Optional[requests.Session] = None,
) -> str:
    """Return a local session token under the historical public function name."""
    if timeout <= 0 or max_attempts <= 0:
        raise ValueError('timeout and max_attempts must be positive')
    path = resolve_config(config_file)
    token = _local_login(path, account=account, password=password, session=session,
                         timeout=timeout, base_url=portal_url)
    config = json.loads(path.read_text(encoding='utf-8-sig'))
    config.setdefault('authentication', {})['token'] = token
    temporary = path.with_suffix(path.suffix + '.refresh.tmp')
    temporary.write_text(json.dumps(config, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    temporary.replace(path)
    return token


def main() -> None:
    parser = argparse.ArgumentParser(description='Refresh local UDI authentication')
    parser.add_argument('--portal-url')
    parser.add_argument('--config', type=Path, default=None)
    parser.add_argument('--timeout', type=float, default=30.0)
    parser.add_argument('--max-attempts', type=int, default=5)
    args = parser.parse_args()
    refresh_uniplore_token(args.config, portal_url=args.portal_url, timeout=args.timeout, max_attempts=args.max_attempts)
    print('Local authentication refreshed.')

if __name__ == '__main__':
    main()
