"""`CREATE TABLE` statements for a job's tables, and for the ledger, from their rows. A run never creates or alters a
SQL table: these are printed for whoever has the rights to run them. Column names are quoted as the drivers quote them
(`[close]`, `"CLOSE"`), so a name that is a SQL keyword is a column. A string column without a `MaxLength` is
unbounded, and says so in a comment beside it."""

from typing import Literal

from fi_core.data import Column, Row, columns
from fi_core.data.table import quoted

from job_framework.ledger import KEY, LedgerRow

type Dialect = Literal["mssql", "oracle"]
ORACLE_VARCHAR_LIMIT = 4000
"""The most characters an Oracle VARCHAR2 holds without extended data types."""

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
    items = [(f"{quoted(column.name, dialect)} {_type(column, dialect)}{'' if column.nullable else ' NOT NULL'}", _note(column)) for column in columns(row)]
    if key:
        bare = table.rsplit(".", 1)[-1].lower()
        items.append((f"CONSTRAINT pk_{bare} PRIMARY KEY ({', '.join(quoted(name, dialect) for name in key)})", ""))
    lines = [f"    {definition}{',' if index < len(items) - 1 else ''}{note}" for index, (definition, note) in enumerate(items)]
    return f"CREATE TABLE {table} (\n" + "\n".join(lines) + "\n);\n"


def ledger(table: str, dialect: Dialect) -> str:
    """The ledger, one table per destination a job writes, keyed by run and output, and indexed for the rerun guard's
    lookup by job and output."""
    bare = table.rsplit(".", 1)[-1].lower()
    return create_table(table, LedgerRow, KEY, dialect) + f"CREATE INDEX ix_{bare}_output ON {table} ({quoted('job', dialect)}, {quoted('output', dialect)});\n"


def _type(column: Column, dialect: Dialect) -> str:
    match column.kind:
        case "decimal":
            return f"{'DECIMAL' if dialect == 'mssql' else 'NUMBER'}({column.arrow_type.precision},{column.arrow_type.scale})"
        case "str" | "literal" if dialect == "mssql":
            return f"NVARCHAR({column.max_length if column.max_length is not None else 'MAX'})"
        case "str" | "literal":
            return f"VARCHAR2({column.max_length} CHAR)" if column.max_length is not None and column.max_length <= ORACLE_VARCHAR_LIMIT else "CLOB"
        case kind:
            return _FIXED[kind, dialect]


def _note(column: Column) -> str:
    notes: list[str] = []
    if column.kind == "str" and column.max_length is None:
        notes.append("no MaxLength in the row: unbounded")
    if column.kind == "datetime":
        notes.append(f"naive, in {column.zone or 'UTC'}")
    return f"  -- {'; '.join(notes)}" if notes else ""
