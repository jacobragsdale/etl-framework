"""`CREATE TABLE` statements for a job's tables, and for the ledger, from their rows. A run never creates or alters a
SQL table: these are printed for whoever has the rights to run them. Column names are quoted as the drivers quote them
(`[close]`, `"CLOSE"`), so a name that is a SQL keyword is a column. A string column without a `MaxLength` is
unbounded, and says so in a comment beside it."""

import hashlib
from typing import Literal

from fi_core.data import Column, Row, columns
from fi_core.data.table import quoted

from job_framework.ledger import KEY, LedgerRow
from job_framework.outputs import TABLE_NAME

type Dialect = Literal["mssql", "oracle"]
MSSQL_NVARCHAR_LIMIT = 4000
"""The most characters a SQL Server NVARCHAR(n) holds; above it is NVARCHAR(MAX)."""
ORACLE_VARCHAR_LIMIT = 4000
"""The most characters an Oracle VARCHAR2 holds without extended data types."""
MAX_IDENTIFIER_LENGTH = 128

_FIXED: dict[tuple[str, Dialect], str] = {
    ("int", "mssql"): "BIGINT",
    ("int", "oracle"): "NUMBER(19)",
    ("float", "mssql"): "FLOAT",
    ("float", "oracle"): "BINARY_DOUBLE",
    ("bool", "mssql"): "BIT",
    ("bool", "oracle"): "NUMBER(1)",
    ("date", "mssql"): "DATE",
    ("date", "oracle"): "DATE",
    ("datetime", "mssql"): "DATETIME2(6)",
    ("datetime", "oracle"): "TIMESTAMP(6)",
}


def create_table(table: str, row: type[Row], key: tuple[str, ...], dialect: Dialect) -> str:
    _check_table_name(table)
    declared = columns(row)
    by_name = {column.name: column for column in declared}
    for name in key:
        column = by_name.get(name)
        if column is None:
            msg = f"{table}: key column {name!r} is not a field of {row.__name__}"
            raise ValueError(msg)
        sql_type = _type(column, dialect)
        if sql_type in {"NVARCHAR(MAX)", "CLOB"}:
            msg = f"{table}: primary key column {name!r} would be unbounded ({sql_type}), which {dialect} cannot index: add MaxLength(n) with n <= 4000"
            raise ValueError(msg)
    items = [(f"{quoted(column.name, dialect)} {_type(column, dialect)}{'' if column.nullable else ' NOT NULL'}", _note(column)) for column in declared]
    if key:
        bare = table.rsplit(".", 1)[-1].lower()
        pk_name = _identifier("pk_", bare)
        items.append((f"CONSTRAINT {pk_name} PRIMARY KEY ({', '.join(quoted(name, dialect) for name in key)})", ""))
    lines = [f"    {definition}{',' if index < len(items) - 1 else ''}{note}" for index, (definition, note) in enumerate(items)]
    return f"CREATE TABLE {table} (\n" + "\n".join(lines) + "\n);\n"


def ledger(table: str, dialect: Dialect) -> str:
    """The ledger, one table per destination a job writes, keyed by run and output, and indexed for the rerun guard's
    lookup by job and output."""
    _check_table_name(table)
    bare = table.rsplit(".", 1)[-1].lower()
    ix_name = _identifier("ix_", bare, "_output")
    return create_table(table, LedgerRow, KEY, dialect) + f"CREATE INDEX {ix_name} ON {table} ({quoted('job', dialect)}, {quoted('output', dialect)});\n"


def _check_table_name(table: str) -> None:
    if not TABLE_NAME.match(table):
        msg = f"{table!r}: a table is TABLE or SCHEMA.TABLE, letters, digits, underscores and $, never quoted"
        raise ValueError(msg)


def _identifier(prefix: str, bare: str, suffix: str = "") -> str:
    full = f"{prefix}{bare}{suffix}"
    if len(full) <= MAX_IDENTIFIER_LENGTH:
        return full
    digest = hashlib.sha256(full.encode()).hexdigest()[:8]
    keep = MAX_IDENTIFIER_LENGTH - len(prefix) - len(suffix) - len(digest) - 1
    return f"{prefix}{bare[:keep]}_{digest}{suffix}"


def _effective_max_length(column: Column) -> int | None:
    if column.kind == "literal":
        return max((len(category) for category in column.categories), default=1) or 1
    return column.max_length


def _type(column: Column, dialect: Dialect) -> str:
    match column.kind:
        case "decimal":
            return f"{'DECIMAL' if dialect == 'mssql' else 'NUMBER'}({column.arrow_type.precision},{column.arrow_type.scale})"
        case "str" | "literal" if dialect == "mssql":
            length = _effective_max_length(column)
            return f"NVARCHAR({length})" if length is not None and length <= MSSQL_NVARCHAR_LIMIT else "NVARCHAR(MAX)"
        case "str" | "literal":
            length = _effective_max_length(column)
            return f"VARCHAR2({length} CHAR)" if length is not None and length <= ORACLE_VARCHAR_LIMIT else "CLOB"
        case kind:
            return _FIXED[kind, dialect]


def _note(column: Column) -> str:
    notes: list[str] = []
    if column.kind == "str" and column.max_length is None:
        notes.append("no MaxLength in the row: unbounded")
    elif column.kind == "str" and column.max_length is not None and column.max_length > MSSQL_NVARCHAR_LIMIT:
        notes.append(f"MaxLength({column.max_length}) exceeds {MSSQL_NVARCHAR_LIMIT}: unbounded")
    if column.kind == "datetime":
        notes.append(f"naive, in {column.zone or 'UTC'}")
    return f"  -- {'; '.join(notes)}" if notes else ""
