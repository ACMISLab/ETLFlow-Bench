"""Use the selected connection's default database without changing SQL literals."""
import re
from copy import deepcopy

_LITERALS = re.compile(r"(?P<identifier>`(?:``|[^`])*`)|'(?:\\.|''|[^'\\])*'|\"(?:\\.|\"\"|[^\"\\])*\"|--[^\n]*|/\*[\s\S]*?\*/|\#[^\n]*")
_ID = r'(?:`(?:``|[^`])+`|[A-Za-z_][A-Za-z_0-9$]*)'
_TABLE = re.compile(r'\b(?:FROM|JOIN|UPDATE|INTO|TABLE(?:\s+IF\s+(?:NOT\s+)?EXISTS)?)\s+'
                    r'(?P<database>' + _ID + r')\s*\.\s*(?P<table>' + _ID + r')', re.I)


def unqualify_sql(sql):
    """Remove database prefixes at table positions, not aliases or cell values."""
    identifiers = []
    def mask(match):
        if match.group('identifier') is not None:
            identifiers.append((match.start(), match.end()))
            return match[0]
        return ' ' * len(match[0])
    masked = _LITERALS.sub(mask, sql)
    spans = []
    for match in _TABLE.finditer(masked):
        if any(start <= match.start() < end for start, end in identifiers):
            continue
        database = match['database'].strip('`').lower()
        if database in {'information_schema', 'performance_schema', 'mysql', 'sys'}:
            continue  # MySQL system catalogs are not application database bindings.
        spans.append((match.start('database'), match.start('table')))
    for start, end in reversed(spans):
        sql = sql[:start] + sql[end:]
    return sql


def portable_params(params):
    """Clear schema fields and normalize SQL, including nested lookup settings."""
    if isinstance(params, list):
        return [portable_params(item) for item in params]
    if not isinstance(params, dict):
        return deepcopy(params)
    return {key: ('' if key in {'schema', 'schemaname'} and isinstance(value, str)
                  else unqualify_sql(value) if key == 'sql' and isinstance(value, str)
                  else portable_params(value)) for key, value in params.items()}


def portable_workflow(workflow):
    result = deepcopy(workflow)
    for node in result.get('node', []):
        node['params'] = portable_params(node.get('params', {}))
    return result
