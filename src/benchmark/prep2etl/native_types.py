"""Native source DDL, SQL literals and MongoDB Extended JSON serialization."""
from decimal import Decimal
import re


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


def literal(value, dialect):
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float, Decimal)):
        return str(value)
    if dialect == "mysql":
        return "CONVERT(0x" + value.encode("utf-8").hex() + " USING utf8mb4)"
    return "'" + value.replace("'", "''") + "'"


def sql_type(value, dialect):
    if dialect == "postgresql":
        return re.sub(r"\bDOUBLE\b", "DOUBLE PRECISION", value, flags=re.I)
    return value


def table_sql(name, schema, rows=None, dialect="mysql"):
    q = lambda v: quote(v, dialect)
    cols = ",\n  ".join(f"{q(c['name'])} {sql_type(c['type'], dialect)} NULL" for c in schema)
    inline_bytes = sum(int(m.group(1)) * 4 + 2 if (m := re.match(r"VARCHAR\((\d+)\)", c["type"], re.I)) else 20 for c in schema)
    # Wide immutable sources may exceed InnoDB's 8 KB inline record limit.
    # MyISAM preserves the declared column types and supports the wider row.
    engine = " ENGINE=MyISAM" if dialect == "mysql" and inline_bytes > 7600 else ""
    suffix = engine + " CHARACTER SET utf8mb4 COLLATE utf8mb4_bin" if dialect == "mysql" else ""
    sql = f"CREATE TABLE {q(name)} (\n  {cols}\n){suffix};\n"
    if rows:
        names = [c["name"] for c in schema]
        values = ",\n".join("(" + ", ".join(literal(r[n], dialect) for n in names) + ")" for r in rows)
        sql += f"INSERT INTO {q(name)} ({', '.join(map(q, names))}) VALUES\n{values};\n"
    return sql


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
