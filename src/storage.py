"""Read benchmark sources and restore their native storage for evaluation."""
from collections import Counter
from copy import deepcopy
import csv
from decimal import Decimal
import json
from pathlib import Path
import re

from src.results import read_json, save_json as save


def decode_cell(cell, dtype):
    if cell == r'\N':
        return None
    if cell.startswith('\\\\'):
        cell = cell[1:]
    kind = dtype.upper()
    if kind.startswith(('INT', 'BIGINT', 'SMALLINT', 'TINYINT')):
        return int(cell)
    if kind.startswith(('DOUBLE', 'FLOAT', 'REAL', 'DECIMAL', 'NUMERIC')):
        return Decimal(cell)
    if kind.startswith('BOOL'):
        if cell not in {'true', 'false'}:
            raise ValueError('Invalid typed CSV boolean')
        return cell == 'true'
    return cell


def iter_source_rows(path, source, archive):
    """Yield declared logical columns; preserve order, nulls, precision and duplicates."""
    columns = source['columns']
    fields = [c['name'] for c in columns]
    typed = archive['encoding'] == 'typed_csv_v1'
    order = fields if typed else source.get('csv_field_order', fields)
    with Path(path).open(encoding='utf-8-sig', newline='') as handle:
        reader = csv.reader(handle)
        if typed or source.get('csv_header_present', True):
            if next(reader, None) != order:
                raise ValueError('CSV header differs from declared column order')
        for values in reader:
            if len(values) != len(order):
                raise ValueError('CSV row width differs from schema')
            raw = dict(zip(order, values))
            if typed:
                yield {c['name']: decode_cell(raw[c['name']], c['type']) for c in columns}
            else:
                # Native CSV follows the benchmark's original import convention.
                row = {}
                for c in columns:
                    value = raw[c['name']]
                    if value in source.get('csv_null_values', ['', '<null>']):
                        row[c['name']] = None
                    elif c['type'].upper().startswith('BOOL'):
                        v = value.lower()
                        if v not in {'true', 'false', '1', '0', 'y', 'n'}:
                            raise ValueError('Invalid native CSV boolean')
                        row[c['name']] = v in {'true', '1', 'y'}
                    else:
                        row[c['name']] = decode_cell(value, c['type']) if c['type'].upper().startswith(
                            ('INT', 'BIGINT', 'SMALLINT', 'TINYINT', 'DOUBLE', 'FLOAT', 'REAL', 'DECIMAL', 'NUMERIC')) else value
                yield row


def source_archive(task, source):
    archive = source['csv']
    return Path(task['_directory']) / 'source_tables' / archive['file_name'], archive


def read_source(task, source):
    path, archive = source_archive(task, source)
    rows = list(iter_source_rows(path, source, archive))
    if len(rows) != archive.get('row_count', len(rows)):
        raise ValueError(f'Unexpected row count in {path}')
    return rows


def json_literal(value):
    return str(value) if isinstance(value, Decimal) else json.dumps(value, ensure_ascii=False)


def restore_source(csv_path, native_path, source, archive):
    native_path.parent.mkdir(parents=True, exist_ok=True)
    with native_path.open('w', encoding='utf-8', newline='\n') as out:
        out.write('[\n')
        for index, row in enumerate(iter_source_rows(csv_path, source, archive)):
            if index:
                out.write(',\n')
            out.write('{' + ','.join(json.dumps(k, ensure_ascii=False) + ':' + json_literal(v)
                                     for k, v in row.items()) + '}')
        out.write('\n]\n')


def etl_type(sql_type):
    t = sql_type.upper()
    if t.startswith(("INT", "BIGINT", "SMALLINT", "TINYINT")):
        return "Integer"
    if t.startswith(("DOUBLE", "FLOAT", "REAL")):
        return "Number"
    if t.startswith(("DECIMAL", "NUMERIC")):
        return "BigNumber"
    if t.startswith(("BOOL",)):
        return "Boolean"
    return "String"


def quote(name, dialect="mysql"):
    q = "`" if dialect == "mysql" else '"'
    return q + name.replace(q, q + q) + q


def sql_type(value, dialect):
    if dialect == "postgresql":
        return re.sub(r"\bDOUBLE\b", "DOUBLE PRECISION", value, flags=re.I)
    return value


def table_sql(name, schema, *, dialect="mysql"):
    q = lambda v: quote(v, dialect)
    cols = ",\n  ".join(f"{q(c['name'])} {sql_type(c['type'], dialect)} NULL" for c in schema)
    inline_bytes = sum(int(m.group(1)) * 4 + 2 if (m := re.match(r"VARCHAR\((\d+)\)", c["type"], re.I)) else 20 for c in schema)
    # Wide immutable sources may exceed InnoDB's 8 KB inline record limit.
    # MyISAM preserves the declared column types and supports the wider row.
    engine = " ENGINE=MyISAM" if dialect == "mysql" and inline_bytes > 7600 else ""
    suffix = engine + " CHARACTER SET utf8mb4 COLLATE utf8mb4_bin" if dialect == "mysql" else ""
    return f"CREATE TABLE {q(name)} (\n  {cols}\n){suffix};\n"


def mongo_ejson(row, schema, field_mapping=None):
    out = {}
    for col in schema:
        name, value = col["name"], row[col["name"]]
        t = etl_type(col["type"])
        if value is not None and t == "Integer":
            value = {"$numberLong": str(value)}
        elif value is not None and t == "BigNumber":
            value = {"$numberDecimal": str(value)}
        out[(field_mapping or {}).get(name, name)] = value
    return out


class LocalDatabase:
    """Database setup is limited to newly named experiment-owned resources."""
    def __init__(self, directory, config_path):
        import pymysql
        self.directory = Path(directory)
        config_path = Path(config_path)
        self.cfg = read_json(config_path)
        self.database = self.cfg['database']
        if not re.fullmatch(r'[a-z][a-z0-9_]{0,62}', self.database):
            raise ValueError('Invalid native database name')
        if any(self.cfg[k].get('host') not in {'localhost', '127.0.0.1', '::1'}
               for k in ('mysql', 'postgresql', 'mongodb')):
            raise ValueError('Native experiment databases must be local')
        cfg = {k:v for k,v in self.cfg['mysql'].items() if k in ('host','port','user','password')}
        self.mysql = pymysql.connect(**cfg, database=self.database, charset='utf8mb4',
                                     autocommit=True, connect_timeout=15, read_timeout=60, write_timeout=60)
        self.pg = self.mongo_client = self.mongo = None
        self.resources = []

    def postgres(self):
        if self.pg is None:
            import psycopg
            cfg = {k:v for k,v in self.cfg['postgresql'].items() if k in ('host','port','user','password')}
            self.pg = psycopg.connect(**cfg, dbname=self.database, autocommit=True, connect_timeout=15)
            self.pg.execute('SET statement_timeout = 60000')
        return self.pg

    def mongodb(self):
        if self.mongo is None:
            from pymongo import MongoClient
            cfg = {k:v for k,v in self.cfg['mongodb'].items() if k in ('host','port','username','password','authSource')}
            self.mongo_client = MongoClient(**cfg, serverSelectionTimeoutMS=15000, socketTimeoutMS=60000)
            self.mongo = self.mongo_client[self.database]
        return self.mongo

    def claim(self, name, kind):
        if not re.fullmatch(r'bench_[a-f0-9]{12}_[st]\d+', name):
            raise ValueError('Invalid experiment resource name')
        self.resources.append({'name': name, 'kind': kind})
        save(self.directory/'resources.json', self.resources)

    def create(self, name, kind, columns, rows, source=None):
        if kind == 'mysql':
            with self.mysql.cursor() as c:
                c.execute('SELECT 1 FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name=%s', (name,))
                if c.fetchone(): raise ValueError('Experiment resource already exists')
                self.claim(name, kind)
                c.execute(table_sql(name, columns))
                sql = f'INSERT INTO {quote(name)} VALUES (' + ','.join(['%s']*len(columns)) + ')'
                for i in range(0,len(rows),500):
                    c.executemany(sql, [tuple(r[x['name']] for x in columns) for r in rows[i:i+500]])
        elif kind == 'postgresql':
            pg = self.postgres()
            if pg.execute('SELECT to_regclass(%s)', [name]).fetchone()[0]: raise ValueError('Experiment resource already exists')
            self.claim(name, kind)
            pg.execute(table_sql(name, columns, dialect='postgresql'))
            with pg.cursor() as c:
                with c.copy(f'COPY {quote(name,"postgresql")} FROM STDIN') as writer:
                    for row in rows: writer.write_row([row[x['name']] for x in columns])
        elif kind == 'mongodb':
            from bson import json_util
            db = self.mongodb()
            if name in db.list_collection_names(): raise ValueError('Experiment resource already exists')
            self.claim(name, kind)
            db.create_collection(name)
            mapping = (source or {}).get('physical_field_mapping', {})
            for i in range(0,len(rows),500):
                docs = [mongo_ejson(r, columns, mapping) for r in rows[i:i+500]]
                db[name].insert_many(json_util.loads(json.dumps(docs, default=str)))

    def read(self, name, columns, kind='mysql', mapping=None):
        fields = [c['name'] for c in columns]
        if kind == 'mysql':
            with self.mysql.cursor() as c:
                c.execute(f'SELECT * FROM {quote(name)}')
                actual_fields = [x[0] for x in c.description]
                rows = [dict(zip(actual_fields, r)) for r in c.fetchall()]
            return {'fields':actual_fields, 'rows':rows, 'row_count':len(rows)}
        if kind == 'postgresql':
            records = self.postgres().execute(f'SELECT * FROM {quote(name,"postgresql")}').fetchall()
            rows = [dict(zip(fields,r)) for r in records]
        else:
            rows = []
            for d in self.mongodb()[name].find({}, {'_id':0}):
                row = {}
                for f in fields:
                    v = d.get((mapping or {}).get(f,f))
                    row[f] = v.to_decimal() if hasattr(v,'to_decimal') else v
                rows.append(row)
        return {'fields':fields, 'rows':rows, 'row_count':len(rows)}

    def row_count(self, name):
        with self.mysql.cursor() as cursor:
            cursor.execute(f'SELECT COUNT(*) FROM {quote(name)}')
            return cursor.fetchone()[0]

    def reset(self, names):
        owned = {x['name'] for x in self.resources if x['kind']=='mysql'}
        if not set(names) <= owned: raise ValueError('Unowned targets')
        with self.mysql.cursor() as c:
            for n in names: c.execute(f'TRUNCATE TABLE {quote(n)}')

    def close(self):
        self.mysql.close()
        if self.pg: self.pg.close()
        if self.mongo_client: self.mongo_client.close()


def compare_source_roundtrip(expected_fields, expected_rows, actual, columns, *, storage_type="mysql"):
    """Lossless source verification, independent of legacy gold normalization."""
    kinds = dict(columns)
    fields_match = (len(expected_fields) == len(set(expected_fields))
                    and len(actual['fields']) == len(set(actual['fields']))
                    and set(expected_fields) == set(actual['fields']) == set(kinds))
    if not fields_match or actual['row_count'] != len(actual['rows']):
        return {'fields_match': fields_match, 'row_multiset_match': False,
                'expected_rows': len(expected_rows), 'actual_rows': actual['row_count']}

    def cell(value, dtype):
        if value is None:
            return ('null',)
        kind = dtype.upper()
        if kind.startswith(('INT', 'BIGINT', 'SMALLINT', 'TINYINT', 'DECIMAL', 'NUMERIC')):
            return ('numeric', Decimal(str(value)))
        if kind.startswith(('DOUBLE', 'FLOAT', 'REAL')):
            # Conversion to the declared floating representation is explicit;
            # there is no twelve-digit rounding or arbitrary tolerance.
            return ('floating', float(value))
        if kind.startswith('BOOL'):
            if value not in (True, False, 0, 1):
                raise ValueError('Invalid boolean during source roundtrip')
            return ('boolean', bool(value))
        return ('text', str(value))

    def profile(rows):
        if any(set(row) != set(expected_fields) for row in rows):
            raise ValueError('Source row fields differ from declared fields')
        bag = Counter(tuple(cell(row[name], kinds[name]) for name in expected_fields) for row in rows)
        return bag, {'row_count': len(rows), 'duplicate_rows': sum(n-1 for n in bag.values()),
                     'null_counts': {name: sum(row[name] is None for row in rows) for name in expected_fields},
                     'empty_string_counts': {name: sum(row[name] == '' for row in rows) for name in expected_fields}}

    expected, expected_profile = profile(expected_rows)
    observed, observed_profile = profile(actual['rows'])
    return {'fields_match': True, 'row_multiset_match': expected == observed,
            'expected_rows': len(expected_rows), 'actual_rows': len(actual['rows']),
            'missing_rows': sum((expected-observed).values()),
            'unexpected_rows': sum((observed-expected).values()),
            'expected_profile': expected_profile, 'actual_profile': observed_profile}


def bindings(table):
    saved = {b['logical_name']: b for b in table.get('column_binding', [])}
    return [deepcopy(saved[c['name']]) if c['name'] in saved else
            {'logical_name': c['name'], 'physical_name': c['name'], 'stream_name': c['name'],
             'logical_type': c['type'], 'physical_type': c['type']} for c in table['columns']]


def physical_metadata(table):
    result = deepcopy(table)
    bs = bindings(table)
    result['columns'] = [{'name': b['physical_name'], 'type': b['logical_type']} for b in bs]
    result['column_binding'] = [{'logical_name': b['physical_name'], 'physical_name': b['physical_name'],
        'stream_name': b['physical_name'], 'logical_type': b['logical_type'], 'physical_type': b['physical_type']} for b in bs]
    return result
