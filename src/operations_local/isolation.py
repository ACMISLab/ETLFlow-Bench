"""Fail-closed local configuration and persistent resource ownership checks."""
import json
import os
from pathlib import Path
from urllib.parse import urlsplit


def validate_url(value):
    parsed = urlsplit(str(value))
    if (parsed.scheme not in {'http', 'https'}
            or parsed.hostname not in {'127.0.0.1', 'localhost', '::1'}
            or parsed.username or parsed.password or parsed.query or parsed.fragment):
        raise ValueError('Local API requires a loopback URL without credentials, query or fragment')


def validate_config(config):
    if config.get('backend') != 'local':
        raise ValueError('Local API requires a configuration explicitly marked backend=local')
    validate_url(config.get('connection', {}).get('base_url', ''))
    auth = config.get('authentication', {})
    if auth.get('uniplore_token') or auth.get('portal_url'):
        raise ValueError('Cloud portal credentials cannot be used with the local API')


def resolve_config(configured=None):
    path = Path(configured or os.environ['ETL_LOCAL_CONFIG']).resolve()
    validate_config(json.loads(path.read_text(encoding='utf-8-sig')))
    return path


def bind_record_directory(directory, identity):
    directory = Path(directory).resolve()
    cloud = Path(__file__).resolve().parents[2] / 'data/operations'
    if directory == cloud or cloud in directory.parents:
        raise ValueError('Local execution records cannot use the cloud operations directory')
    directory.mkdir(parents=True, exist_ok=True)
    marker = directory / '.platform-identity.json'
    if marker.exists():
        if json.loads(marker.read_text(encoding='utf-8')) != identity:
            raise ValueError('Execution directory belongs to a different platform or project')
        return
    if any(directory.iterdir()):
        raise ValueError('Unidentified execution records cannot be adopted by the local platform')
    try:
        with marker.open('x', encoding='utf-8') as handle:
            json.dump(identity, handle, sort_keys=True)
    except FileExistsError:
        if json.loads(marker.read_text(encoding='utf-8')) != identity:
            raise ValueError('Execution directory belongs to another platform') from None
