"""SQL Server through mssql-python, Microsoft's driver, which bundles its ODBC driver. A query binds the interval as
`%(interval_start)s` and `%(interval_end)s`. Reads arrive as Arrow, typed by the driver, and each connection fetches
char data as UTF-8 where that is exact, which the driver's default is not (`fetches_char_as_utf8`).

A read connects with autocommit on, sets its isolation level, and begins its transaction explicitly: with autocommit
off, the driver's implicit transaction would begin at the `SET` itself, under the default level, and SQL Server refuses
to switch a begun transaction to snapshot. Azure Synapse's serverless SQL pool has no transactions to read in, so
`isolation = "none"` sets, begins and rolls back nothing; its dedicated pool has no snapshot isolation, and takes
`read_committed` or `none`. A rollback that fails, as on a connection a timeout killed, is logged, and never hides the
error that ended the block.

A write stages each frame an upsert, an insert of new rows, or a delete by values needs in a `#temp` table, which any
login may create, shaped by `SELECT TOP 0 ... INTO` from the destination itself, so the stage has the destination's
types exactly, and counts the stage with `SELECT COUNT_BIG(*)`. The driver's bulk copy is not used: it opens a
connection of its own, outside the run's transaction. Upserts are an UPDATE then an INSERT of the keys still missing,
never `MERGE`, whose history of defects in SQL Server is long; the INSERT locks the keys it checks, so two writers never
insert one key twice.

Rows are inserted with each column's type given (`_sizes`), since mssql-python types a column by one value of it, its
longest, and binds the whole column as `varchar` when that value is ASCII: the server then converts every value through
the database's code page, and `日本` arrives as `??`, with no error. A string binds as `nvarchar`, sized in UTF-16
units, and a decimal as its text, which the server converts to the column's type, so a decimal of more than 38 digits'
text never fails to bind. Rows go in the frame's order: each run of rows whose strings all bind as `nvarchar(n)` as one
`executemany`, and each row holding a string longer than 4,000 units, which only `nvarchar(max)` binds, as a statement
of its own, since the driver streams such a value, and in a batch then runs each row by itself and counts only the
last."""

import itertools
import locale
import logging
import sys
import time
from collections.abc import Callable, Generator, Iterator, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass
from decimal import Decimal

import mssql_python
import pandas as pd
import pyarrow as pa
from fi_job_contract.connections import describe_mssql_target

from etl_framework.databases.base import LEDGER_COLUMNS, Counts, LedgerEntry, TooManyRowsError, binds_named, check_count, for_writing, ledger_values, naive_in_zone, rows_for_driver, slices
from etl_framework.destination import DestColumn, TableSpec
from etl_framework.errors import Unavailable
from etl_framework.interval import Interval
from etl_framework.logs import ms_since
from etl_framework.outputs import Changes, Delete, Target
from etl_framework.rows import Kind, from_arrow_table
from etl_framework.settings import MssqlSettings

log = logging.getLogger(__name__)
LOGIN_TIMEOUT_S = 30
"""The longest a login waits, however long its statements may take."""
_BIND = r"%\({name}\)s"
_STAGE = "#etl_stage"
_MATCH = "#etl_match"


def connect_to(connection_string: str, timeout_s: int, *, autocommit: bool) -> mssql_python.Connection:
    """A connection with a deadline on its login, and one on every statement, fetching char data as UTF-8 where that
    is exact (`fetches_char_as_utf8`)."""
    try:
        connection = mssql_python.connect(connection_string, timeout=min(LOGIN_TIMEOUT_S, timeout_s), autocommit=autocommit)
    except (mssql_python.Error, TimeoutError, OSError) as error:
        msg = f"could not connect to SQL Server {target_of(connection_string)}: {error}"
        raise Unavailable(msg) from error
    try:
        connection.timeout = timeout_s
        if fetches_char_as_utf8(sys.platform, locale.getencoding()):
            connection.setdecoding(mssql_python.SQL_CHAR, encoding="utf-8", ctype=mssql_python.SQL_CHAR)
    except BaseException:
        connection.close()
        raise
    return connection


def fetches_char_as_utf8(platform: str, encoding: str) -> bool:
    """Whether a connection fetches char data (`char`, `varchar`, `text`, and `json`, which the driver gets as
    `varchar(max)`) as UTF-8. Under the driver's default, UTF-16, mssql-python drops some characters outside Unicode's
    Basic Multilingual Plane, emoji among them, from `varchar(max)` values, with no error.

    Fetched as char, the data comes in the charset of the process's locale, and in UTF-8 for a charset the driver does
    not convert to, as glibc's C and POSIX locales' `ANSI_X3.4-1968`: so on Linux it is exact under a UTF-8 locale and
    under the C locale. Any other charset, and Windows and macOS, where it is unverified, keep the default. It is decided
    as each connection opens, from the locale then."""
    return platform == "linux" and (encoding.replace("-", "").lower() == "utf8" or encoding == "ANSI_X3.4-1968")


def quietly(database: str, what: str, call: Callable[[], object]) -> None:
    """Run `call`, as a rollback in a `finally`, logging its failure rather than raising it, so it never hides the
    error that ended the block; the connection is closed next, which ends its transaction anyway."""
    try:
        call()
    except Exception:  # logged: the block's own error, if any, is the one raised
        log.warning("could not %s; closing its connection", what, extra={"database": database}, exc_info=True)


def target_of(connection_string: str) -> str:
    """The server and database a connection string names, for errors: never its credentials."""
    return describe_mssql_target(connection_string)


@dataclass(frozen=True)
class MssqlDatabase:
    name: str
    settings: MssqlSettings

    @property
    def writable(self) -> bool:
        return self.settings.write is not None

    @contextmanager
    def reading(self) -> Generator[MssqlReader]:
        start = time.perf_counter()
        # With autocommit off, the driver's implicit transaction would begin at the SET itself, under the default
        # level, and SQL Server refuses to switch a begun transaction to snapshot: so autocommit stays on, and the
        # transaction begins explicitly, after the level is set.
        with closing(connect_to(self.settings.connection_string.get_secret_value(), self.settings.timeout_s, autocommit=True)) as connection:
            log.info("connected", extra={"database": self.name, "access": "read", "connect_ms": ms_since(start)})
            if self.settings.isolation == "none":  # Synapse's serverless pool: no transaction to begin or end
                yield MssqlReader(connection, self.settings.max_rows)
                return
            with closing(connection.cursor()) as cursor:
                level = "SNAPSHOT" if self.settings.isolation == "snapshot" else "READ COMMITTED"
                cursor.execute(f"SET TRANSACTION ISOLATION LEVEL {level}")
                cursor.execute("BEGIN TRANSACTION")
            try:
                yield MssqlReader(connection, self.settings.max_rows)
            finally:
                quietly(self.name, "roll back a read-only transaction", lambda: _roll_back(connection))

    @contextmanager
    def writing(self) -> Generator[MssqlWriter]:
        if self.settings.write is None:
            msg = (
                f"database {self.name!r} has no write settings: give it a write block with a ledger"
                f" (ETL_DATABASES__{self.name.upper()}__WRITE__LEDGER, and a login as __WRITE__CONNECTION_STRING or __WRITE__USER and __PASSWORD)"
            )
            raise LookupError(msg)
        start = time.perf_counter()
        with closing(connect_to(self.settings.write.connection_string.get_secret_value(), self.settings.timeout_s, autocommit=False)) as connection:
            log.info("connected", extra={"database": self.name, "access": "write", "connect_ms": ms_since(start)})
            writer = MssqlWriter(connection, self.settings.max_rows, self.settings.write.ledger)
            try:
                yield writer
            finally:
                if not writer.committed:
                    quietly(self.name, "roll back an uncommitted write", connection.rollback)


def _roll_back(connection: mssql_python.Connection) -> None:
    with closing(connection.cursor()) as cursor:
        cursor.execute("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION")


@dataclass
class MssqlReader:
    connection: mssql_python.Connection
    max_rows: int

    def fetch(self, sql: str, interval: Interval | None, *, what: str) -> pd.DataFrame:
        binds = binds_named(sql, _BIND, interval, what=what)
        with closing(self.connection.cursor()) as cursor:
            if binds:
                cursor.execute(sql, binds)
            else:
                cursor.execute(sql)
            reader = cursor.arrow_reader(batch_size=10_000)
            try:
                batches: list[pa.RecordBatch] = []
                rows = 0
                for batch in reader:
                    rows += batch.num_rows
                    if rows > self.max_rows:
                        raise TooManyRowsError(what, self.max_rows)
                    batches.append(batch)
                table = pa.Table.from_batches(batches, schema=reader.schema) if batches else reader.schema.empty_table()
            finally:
                reader.close()
            return from_arrow_table(table)

    def describe(self, table: str) -> TableSpec | None:
        with closing(self.connection.cursor()) as cursor:
            cursor.execute(_DESCRIBE, {"table": table})
            rows = cursor.fetchall()
        if not rows:
            return None
        return TableSpec("mssql", table, {column.name: column for column in (_column(tuple(row)) for row in rows)})


_DESCRIBE = """
SELECT c.name, COALESCE(TYPE_NAME(c.system_type_id), t.name), c.max_length, c.precision, c.scale, c.is_nullable,
    c.is_identity, c.is_computed, c.default_object_id
FROM sys.columns AS c JOIN sys.types AS t ON c.user_type_id = t.user_type_id
WHERE c.object_id = OBJECT_ID(%(table)s)
ORDER BY c.column_id
"""
"""Each column's type is its system type's, so a column of an alias type, as `CREATE TYPE code FROM varchar(50)`, or
`sysname`, is the `varchar` or `nvarchar` it is; a CLR type, as `hierarchyid`, has no system type's name, and keeps
its own."""


def _column(row: Sequence[object]) -> DestColumn:
    name, type_name, max_length, precision, scale, nullable, identity, computed, default = row
    kind = str(type_name).upper()
    length = int(str(max_length))
    chars = None if length == -1 or kind in {"TEXT", "NTEXT"} else length // 2 if kind in {"NCHAR", "NVARCHAR"} else length
    numeric = kind in {"DECIMAL", "NUMERIC"}
    return DestColumn(
        name=str(name).lower(),
        type=kind,
        length=chars if kind in {"CHAR", "VARCHAR", "NCHAR", "NVARCHAR", "TEXT", "NTEXT"} else None,
        precision=int(str(precision)) if numeric else None,
        scale=int(str(scale)) if numeric else None,
        nullable=bool(nullable),
        generated=bool(identity) or bool(computed) or kind in {"TIMESTAMP", "ROWVERSION"},
        defaulted=int(str(default)) != 0,
    )


@dataclass
class MssqlWriter(MssqlReader):
    ledger: str
    committed: bool = False

    def published(self, run_id: str) -> bool:
        with closing(self.connection.cursor()) as cursor:
            cursor.execute(f"SELECT COUNT(*) FROM {self.ledger} WHERE run_id = %(run_id)s", {"run_id": run_id})
            row = cursor.fetchone()
        return row is not None and int(str(row[0])) > 0

    def overlapping(self, job: str, output: str, interval: Interval) -> list[str]:
        binds = {"job": job, "output": output} | interval.binds()
        with closing(self.connection.cursor()) as cursor:
            cursor.execute(
                f"SELECT DISTINCT run_id FROM {self.ledger} WITH (UPDLOCK, HOLDLOCK)"
                " WHERE job = %(job)s AND output = %(output)s AND interval_start < %(interval_end)s AND interval_end > %(interval_start)s",
                binds,
            )
            return sorted(str(row[0]) for row in cursor.fetchall())

    def apply(self, target: Target, changes: Changes, spec: TableSpec) -> Counts:
        del spec  # SQL Server converts a bit, a date and a decimal as bound
        deleted = upserted = inserted_new = inserted = 0
        if changes.delete is not None:
            deleted = self._delete(target, changes.delete)
        if changes.upsert is not None and len(changes.upsert):
            upserted = self._upsert(target, for_writing(target, changes.upsert))
        if changes.insert_new is not None and len(changes.insert_new):
            inserted_new = self._insert_new(target, for_writing(target, changes.insert_new))
        if changes.insert is not None and len(changes.insert):
            inserted = self._insert(target, target.table, for_writing(target, changes.insert))
            check_count(f"the insert into {target.table}", len(changes.insert), inserted)
        return Counts(deleted, upserted, inserted_new, inserted)

    def _execute(self, statement: str, binds: tuple[object, ...] = ()) -> int:
        with closing(self.connection.cursor()) as cursor:
            if binds:
                cursor.execute(statement, binds)
            else:
                cursor.execute(statement)
            return max(cursor.rowcount, 0)

    def _insert(self, target: Target, table: str, frame: pd.DataFrame) -> int:
        """Insert `frame`, whose columns are `target`'s, into `table`, and the rows its statements counted."""
        cols = [str(col) for col in frame.columns]
        kinds = [target.row.column(name).kind for name in cols]
        statement = f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})"
        with closing(self.connection.cursor()) as cursor:
            return sum(send(cursor, kinds, statement, rows_for_driver(part)) for part in slices(frame))

    def _stage(self, name: str, target: Target, frame: pd.DataFrame) -> None:
        """Stage `frame` in the `#temp` table `name`, counted by the server: the stage is this session's alone, so its
        count is exactly the rows staged, as a batch's rowcount, which counts only the last of rows run one by one,
        is not."""
        cols = [str(col) for col in frame.columns]
        self._execute(f"SELECT TOP 0 {', '.join(cols)} INTO {name} FROM {target.table}")
        self._insert(target, name, frame)
        with closing(self.connection.cursor()) as cursor:
            cursor.execute(f"SELECT COUNT_BIG(*) FROM {name}")
            row = cursor.fetchone()
        check_count(f"staging for {target.table}", len(frame), int(str(row[0])) if row is not None else 0)

    def _delete(self, target: Target, delete: Delete) -> int:
        conditions: list[str] = []
        binds: list[object] = []
        if delete.within is not None:
            zone = target.row.column(delete.within.column).zone
            conditions.append(f"t.{delete.within.column} >= ? AND t.{delete.within.column} < ?")
            binds.extend([naive_in_zone(delete.within.start, zone), naive_in_zone(delete.within.end, zone)])
        if delete.matching is not None:
            self._stage(_MATCH, target, for_writing(target, delete.matching))
            matches = " AND ".join(f"t.{name} = m.{name}" for name in delete.matching.columns)
            conditions.append(f"EXISTS (SELECT 1 FROM {_MATCH} AS m WHERE {matches})")
        where = f" WHERE {' AND '.join(conditions)}" if conditions else ""
        deleted = self._execute(f"DELETE t FROM {target.table} AS t{where}", tuple(binds))
        if delete.matching is not None:
            self._execute(f"DROP TABLE {_MATCH}")
        return deleted

    def _upsert(self, target: Target, frame: pd.DataFrame) -> int:
        key = target.key or ()
        cols = [str(col) for col in frame.columns]
        self._stage(_STAGE, target, frame)
        on = " AND ".join(f"t.{name} = s.{name}" for name in key)
        if not (values := [name for name in cols if name not in key]):  # every column is the key: a row the table has is upserted already
            self._insert_missing(target.table, cols, on)
            self._execute(f"DROP TABLE {_STAGE}")
            return len(frame)
        updated = self._execute(f"UPDATE t SET {', '.join(f't.{name} = s.{name}' for name in values)} FROM {target.table} AS t INNER JOIN {_STAGE} AS s ON {on}")
        inserted = self._insert_missing(target.table, cols, on)
        self._execute(f"DROP TABLE {_STAGE}")
        check_count(f"the upsert into {target.table}", len(frame), updated + inserted)
        return updated + inserted

    def _insert_new(self, target: Target, frame: pd.DataFrame) -> int:
        cols = [str(col) for col in frame.columns]
        self._stage(_STAGE, target, frame)
        inserted = self._insert_missing(target.table, cols, " AND ".join(f"t.{name} = s.{name}" for name in target.key or ()))
        self._execute(f"DROP TABLE {_STAGE}")
        return inserted

    def _insert_missing(self, table: str, columns: list[str], on: str) -> int:
        names = ", ".join(columns)
        selected = ", ".join(f"s.{name}" for name in columns)
        return self._execute(f"INSERT INTO {table} ({names}) SELECT {selected} FROM {_STAGE} AS s WHERE NOT EXISTS (SELECT 1 FROM {table} AS t WITH (UPDLOCK, HOLDLOCK) WHERE {on})")

    def record(self, entry: LedgerEntry) -> None:
        values = ledger_values(entry)
        self._execute(f"INSERT INTO {self.ledger} ({', '.join(LEDGER_COLUMNS)}) VALUES ({', '.join('?' * len(values))})", values)

    def commit(self) -> None:
        self.connection.commit()
        self.committed = True


INLINE_UNITS = 4_000
"""The longest string, in UTF-16 units, that binds as `nvarchar(n)`. A longer one binds only as `nvarchar(max)`, whose
value mssql-python streams: an `executemany` holding one runs each row by itself, and counts only the last."""
_TEXT: frozenset[Kind] = frozenset({"str", "decimal"})
"""The kinds a statement binds as text: a string as itself, and a decimal as its digits."""
_NVARCHAR = int(mssql_python.SQL_WVARCHAR)
_BINDS: dict[Kind, tuple[int, int, int]] = {
    "int": (int(mssql_python.SQL_BIGINT), 19, 0),
    "float": (int(mssql_python.SQL_DOUBLE), 15, 0),
    "bool": (int(mssql_python.SQL_BIT), 1, 0),
    "date": (int(mssql_python.SQL_DATE), 10, 0),
    "datetime": (int(mssql_python.SQL_TIMESTAMP), 26, 6),  # naive, to the microsecond, as `for_writing` leaves it
}
"""How a statement binds each kind but a string and a decimal, whose sizes are their own."""


def send(cursor: mssql_python.Cursor, kinds: Sequence[Kind], statement: str, rows: Sequence[tuple[object, ...]]) -> int:
    """Run the `INSERT` `statement` for `rows`, in their order, every column's type given (`_sizes`), and the rows its
    statements counted: each run of rows whose strings all bind as `nvarchar(n)` as one `executemany`, and each row
    holding a string longer than `INLINE_UNITS` as a statement of its own."""
    texts = [index for index, kind in enumerate(kinds) if kind in _TEXT]
    bound = [_as_bound(row, kinds) for row in rows]
    units = [[_utf16_units(row[index]) for index in texts] for row in bound]
    written = 0
    for start, end, alone in _runs([any(found > INLINE_UNITS for found in lengths) for lengths in units]):
        if alone:
            for row, lengths in zip(bound[start:end], units[start:end], strict=True):
                cursor.setinputsizes(_sizes(kinds, texts, lengths))
                cursor.execute(statement, row)
                written += max(cursor.rowcount, 0)
        else:
            longest = [max(column) for column in zip(*units[start:end], strict=True)] if texts else []
            cursor.setinputsizes(_sizes(kinds, texts, longest))
            cursor.executemany(statement, bound[start:end])
            written += max(cursor.rowcount, 0)
    return written


def _as_bound(row: tuple[object, ...], kinds: Sequence[Kind]) -> tuple[object, ...]:
    """A row as it binds: each decimal as its digits, never in exponent notation, which SQL Server cannot convert."""
    return tuple(format(value, "f") if kind == "decimal" and isinstance(value, Decimal) else value for value, kind in zip(row, kinds, strict=True))


def _utf16_units(value: object) -> int:
    """A string's length in UTF-16 units, as `nvarchar` measures it: a character beyond the Basic Multilingual Plane
    takes two. Zero for anything else, a null among them."""
    if not isinstance(value, str):
        return 0
    return len(value) + sum(1 for char in value if ord(char) > 0xFFFF)  # noqa: PLR2004 -- the last character in one unit


def _runs(long: Sequence[bool]) -> Iterator[tuple[int, int, bool]]:
    """Each run of rows alike, long or not, as its first row, the row after its last, and whether its rows are long."""
    edges = [0, *(index for index in range(1, len(long)) if long[index] != long[index - 1]), len(long)]
    for start, end in itertools.pairwise(edges):
        if end > start:
            yield start, end, long[start]


def _sizes(kinds: Sequence[Kind], texts: Sequence[int], longest: Sequence[int]) -> list[int | tuple[int, ...]]:
    """Each column's SQL type, size and decimal digits, as a statement binds them: a string as `nvarchar`, sized to the
    longest of it the statement binds, in UTF-16 units, or `nvarchar(max)` past `INLINE_UNITS`; a decimal as `varchar`,
    sized to its longest text; and every other kind as `_BINDS` says."""
    lengths = dict(zip(texts, longest, strict=True))
    sizes: list[int | tuple[int, ...]] = []
    for index, kind in enumerate(kinds):
        if kind == "str":
            units = lengths[index]
            sizes.append((_NVARCHAR, 0, 0) if units > INLINE_UNITS else (_NVARCHAR, max(units, 1), 0))
        elif kind == "decimal":
            sizes.append((int(mssql_python.SQL_VARCHAR), max(lengths[index], 1), 0))
        else:
            sizes.append(_BINDS[kind])
    return sizes
