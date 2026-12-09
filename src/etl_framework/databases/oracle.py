"""Oracle through python-oracledb. A query binds the interval as `:interval_start` and `:interval_end`. Reads arrive as Arrow, with
`NUMBER(p,s)` as decimals; an unconstrained `NUMBER` arrives as a float, so a row that needs it exact casts it in its
query, as `CAST(x AS NUMBER(18,4))`, and a read of one holding a whole number beyond 2^53, which a float holds only
roughly, fails rather than lose its digits.

A table's `VARCHAR2(n BYTE)` and `CHAR(n BYTE)` columns are measured in the database character set's bytes, and a
value's length is checked in UTF-8's; a `CHAR` column's are measured in characters. A `TIMESTAMP WITH LOCAL TIME
ZONE` is its own type, which no kind of column takes, since its instants follow the session's zone.

A rollback that fails, as on a connection a call timeout killed, is logged, and never hides the error that ended the
block. Oracle Client loads once per process, however many threads connect at once, and a login that answers after
its deadline is closed, not leaked.

Thin mode, the default, needs no client libraries. Thick mode loads Oracle Client libraries, which native network
encryption and older servers need. A write binds whole frames to batched statements, with no staging table: an
upsert and an insert of new rows are a `MERGE` per row, from `dual`, and a delete by values is a `DELETE` per row."""

import logging
import threading
import time
from collections.abc import Callable, Generator, Mapping, Sequence
from concurrent.futures import Future, wait
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from pathlib import Path

import oracledb
import pandas as pd
import pyarrow as pa

from etl_framework.databases.base import LEDGER_COLUMNS, Counts, LedgerEntry, TooManyRowsError, binds_named, check_count, for_writing, ledger_values, naive_in_zone, rows_for_driver, slices
from etl_framework.destination import DestColumn, TableSpec
from etl_framework.errors import InvalidData, Unavailable
from etl_framework.interval import Interval
from etl_framework.logs import ms_since
from etl_framework.outputs import Changes, Delete, Target
from etl_framework.rows import from_arrow_table
from etl_framework.settings import OracleSettings

log = logging.getLogger(__name__)
CONNECT_TIMEOUT_S = 30
"""The longest a login waits, however long its round trips may take."""
_BIND = r"(?<![:\w]):{name}\b"
WHOLE = 2**53
"""The largest whole number a float holds exactly, and every one below it."""
_NO_SCALE = -127
"""The scale the driver describes an unconstrained `NUMBER` with, its precision 0."""
_client = threading.Lock()
_client_ready = False


def _init_client(client_lib_dir: Path | None) -> None:
    """Load Oracle Client once per process, before the first connection, however many threads connect at once."""
    global _client_ready  # noqa: PLW0603 -- the process's one client, which the driver loads once
    with _client:
        if not _client_ready:
            oracledb.init_oracle_client(lib_dir=str(client_lib_dir) if client_lib_dir is not None else None)
            _client_ready = True


def connect(settings: OracleSettings, *, user: str, password: str) -> oracledb.Connection:
    """A connection with a deadline on its login and on every round trip. Thin mode bounds only the TCP connect: a
    database that accepts TCP but never answers the login would hang the run, so the login runs in a thread that the
    run stops waiting for, and that closes the connection if the login answers after all."""
    if settings.mode == "thick":
        _init_client(settings.client_lib_dir)
    login = partial(oracledb.connect, user=user, password=password, dsn=settings.dsn)
    connected: Future[oracledb.Connection] = Future()
    threading.Thread(target=_resolve, args=(connected, login), daemon=True).start()
    if not wait([connected], timeout=(deadline := min(CONNECT_TIMEOUT_S, settings.timeout_s))).done:
        connected.add_done_callback(_close_late)  # a login that answers after all is no one's: close its session
        msg = f"Oracle at {settings.dsn} accepted a connection but did not log in within {deadline}s: the listener or the database is hung"
        raise Unavailable(msg)
    try:
        connection = connected.result()
    except (oracledb.Error, TimeoutError, OSError) as error:
        msg = f"could not connect to Oracle at {settings.dsn}: {error}"
        raise Unavailable(msg) from error
    connection.call_timeout = settings.timeout_s * 1000
    return connection


def _close_late(connected: Future[oracledb.Connection]) -> None:
    """Close a connection whose login finished after its caller stopped waiting, so its session does not stay open."""
    if connected.exception() is not None:
        return
    try:
        connected.result().close()
    except Exception:  # logged: the session ends when the process does
        log.warning("could not close a connection whose login finished after its deadline", exc_info=True)


def quietly(database: str, what: str, call: Callable[[], object]) -> None:
    """Run `call`, as a rollback in a `finally`, logging its failure rather than raising it, so it never hides the
    error that ended the block; the connection is closed next, which ends its transaction anyway."""
    try:
        call()
    except Exception:  # logged: the block's own error, if any, is the one raised
        log.warning("could not %s; closing its connection", what, extra={"database": database}, exc_info=True)


def _resolve[T](future: Future[T], call: Callable[[], T]) -> None:
    try:
        future.set_result(call())
    except Exception as error:  # noqa: BLE001 -- handed to the waiting caller, which raises it
        future.set_exception(error)


@dataclass(frozen=True)
class OracleDatabase:
    name: str
    settings: OracleSettings

    @property
    def writable(self) -> bool:
        return self.settings.write is not None

    @contextmanager
    def reading(self) -> Generator[OracleReader]:
        start = time.perf_counter()
        with closing(connect(self.settings, user=self.settings.user, password=self.settings.password.get_secret_value())) as connection:
            log.info("connected", extra={"database": self.name, "access": "read", "connect_ms": ms_since(start)})
            if self.settings.isolation == "read_only":
                with closing(connection.cursor()) as cursor:
                    cursor.execute("SET TRANSACTION READ ONLY")
            try:
                yield OracleReader(connection, self.settings.max_rows)
            finally:
                quietly(self.name, "roll back a read-only transaction", connection.rollback)

    @contextmanager
    def writing(self) -> Generator[OracleWriter]:
        write = self.settings.write
        if write is None:
            msg = f"database {self.name!r} has no write settings: set ETL_DATABASES__{self.name.upper()}__WRITE__USER, __PASSWORD and __LEDGER"
            raise LookupError(msg)
        start = time.perf_counter()
        with closing(connect(self.settings, user=write.user, password=write.password.get_secret_value())) as connection:
            log.info("connected", extra={"database": self.name, "access": "write", "connect_ms": ms_since(start)})
            writer = OracleWriter(connection, self.settings.max_rows, write.ledger)
            try:
                yield writer
            finally:
                if not writer.committed:
                    quietly(self.name, "roll back an uncommitted write", connection.rollback)


@dataclass
class OracleReader:
    connection: oracledb.Connection
    max_rows: int

    def fetch(self, sql: str, interval: Interval | None, *, what: str) -> pd.DataFrame:
        binds = binds_named(sql, _BIND, interval, what=what)
        tables: list[pa.Table] = []
        rows = 0
        try:
            described = self._described(sql, binds)
            for batch in self.connection.fetch_df_batches(sql, binds or None, size=10_000, fetch_decimals=True):
                table = pa.table(batch)
                rows += table.num_rows
                if rows > self.max_rows:
                    raise TooManyRowsError(what, self.max_rows)
                tables.append(table)
        except oracledb.DatabaseError as error:
            if "ORA-01466" in str(error):
                error.add_note(
                    "a table this query reads changed its definition (a TRUNCATE counts) seconds before the run's read-only transaction began:"
                    " run again, or set the database's ISOLATION=read_committed"
                )
            raise
        if not tables:  # a query that returned no batch at all: its columns, and no rows
            return from_arrow_table(pa.table({str(column.name): pa.array([], type=pa.null()) for column in described}))
        combined = pa.concat_tables(tables) if len(tables) > 1 else tables[0]
        for name in _unconstrained_numbers(described):
            if name in combined.column_names and (beyond := _beyond_whole(combined.column(name))) is not None:
                msg = (
                    f"{what}: column {name.lower()} is a NUMBER with no precision, which the driver reads as a float, and holds {beyond}, beyond 2^53, which a"
                    f" float holds only roughly: select it as text if it names something, as TO_CHAR({name.lower()}), or CAST it AS NUMBER(p,s) for an amount"
                )
                raise InvalidData(msg)
        return from_arrow_table(combined)

    def _described(self, sql: str, binds: Mapping[str, object]) -> list[oracledb.FetchInfo]:
        """The query's columns, as the query wrapped to select no row describes them; none where the wrapper cannot
        describe it, as when two of its columns share a name, which the query itself then reports as it runs."""
        try:
            with closing(self.connection.cursor()) as cursor:
                cursor.execute(f"SELECT * FROM ({sql}) WHERE 1 = 0", dict(binds) or None)
                return list(cursor.description or ())
        except oracledb.DatabaseError:
            log.debug("could not describe a query's columns", exc_info=True)
            return []

    def describe(self, table: str) -> TableSpec | None:
        owner, _, name = table.upper().rpartition(".")
        with closing(self.connection.cursor()) as cursor:
            cursor.execute(_DESCRIBE, {"owner": owner or None, "name": name})
            rows = cursor.fetchall()
        if not rows:
            return None
        return TableSpec("oracle", table, {column.name: column for column in (_column(tuple(row)) for row in rows)})


_DESCRIBE = """
SELECT column_name, data_type, char_length, data_precision, data_scale, nullable, data_default, identity_column, virtual_column,
    data_length, char_used
FROM all_tab_cols
WHERE owner = COALESCE(:owner, SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA')) AND table_name = :name AND hidden_column = 'NO'
ORDER BY column_id
"""


def _column(row: Sequence[object]) -> DestColumn:
    """A column as `all_tab_cols` describes it. A `VARCHAR2` or `CHAR` declared in bytes (`char_used = 'B'`) holds
    `data_length` bytes, however few characters they make; `NCHAR` and `NVARCHAR2` are always in characters."""
    name, data_type, char_length, precision, scale, nullable, default, identity, virtual, data_length, char_used = row
    written = str(data_type).upper()
    zoned = " WITH LOCAL TIME ZONE" if "WITH LOCAL TIME ZONE" in written else " WITH TIME ZONE" if "WITH TIME ZONE" in written else ""
    kind = written.split("(", 1)[0] + zoned  # a local time zone's instants follow the session's zone, so no kind of column takes it
    text = kind in {"CHAR", "NCHAR", "VARCHAR2", "NVARCHAR2"}
    in_bytes = text and kind in {"CHAR", "VARCHAR2"} and char_used == "B"
    return DestColumn(
        name=str(name).lower(),
        type=kind,
        length=int(str(data_length if in_bytes else char_length)) if text else None,
        unit="bytes" if in_bytes else "characters",
        precision=int(str(precision)) if precision is not None else None,
        scale=int(str(scale)) if scale is not None else None,
        nullable=nullable == "Y",
        generated=identity == "YES" or virtual == "YES",
        defaulted=default is not None and bool(str(default).strip()),
    )


@dataclass
class OracleWriter(OracleReader):
    ledger: str
    committed: bool = False

    def published(self, run_id: str) -> bool:
        with closing(self.connection.cursor()) as cursor:
            cursor.execute(f"SELECT COUNT(*) FROM {self.ledger} WHERE run_id = :run_id", {"run_id": run_id})
            row = cursor.fetchone()
        return row is not None and int(str(row[0])) > 0

    def overlapping(self, job: str, output: str, interval: Interval) -> list[str]:
        binds = {"job": job, "output": output} | interval.binds()
        with closing(self.connection.cursor()) as cursor:
            # Oracle has no range locks: a row lock covers only ledger rows that exist, so a second run of the same new
            # interval would pass. Locking the table holds every other append to this database until this one commits.
            cursor.execute(f"LOCK TABLE {self.ledger} IN SHARE ROW EXCLUSIVE MODE")
            cursor.execute(f"SELECT run_id FROM {self.ledger} WHERE job = :job AND output = :output AND interval_start < :interval_end AND interval_end > :interval_start", binds)
            return sorted({str(row[0]) for row in cursor.fetchall()})

    def apply(self, target: Target, changes: Changes, spec: TableSpec) -> Counts:
        deleted = upserted = inserted_new = inserted = 0
        if changes.delete is not None:
            deleted = self._delete(target, changes.delete, spec)
        if changes.upsert is not None and len(changes.upsert):
            merged = self._merge(target, _bound(target, changes.upsert, spec), update=True)
            # every column is the key: a row the table has already matches, and the MERGE counts only the rows it inserts
            upserted = len(changes.upsert) if set(changes.upsert.columns) <= set(target.key or ()) else merged
            check_count(f"the upsert into {target.table}", len(changes.upsert), upserted)
        if changes.insert_new is not None and len(changes.insert_new):
            inserted_new = self._merge(target, _bound(target, changes.insert_new, spec), update=False)
        if changes.insert is not None and len(changes.insert):
            frame = _bound(target, changes.insert, spec)
            cols = [str(col) for col in frame.columns]
            inserted = self._many(f"INSERT INTO {target.table} ({', '.join(cols)}) VALUES ({_positions(len(cols))})", frame)
            check_count(f"the insert into {target.table}", len(changes.insert), inserted)
        return Counts(deleted, upserted, inserted_new, inserted)

    def _many(self, statement: str, frame: pd.DataFrame) -> int:
        written = 0
        with closing(self.connection.cursor()) as cursor:
            for part in slices(frame):
                cursor.executemany(statement, rows_for_driver(part))
                written += cursor.rowcount
        return written

    def _execute(self, statement: str, binds: Sequence[object] = ()) -> int:
        with closing(self.connection.cursor()) as cursor:
            cursor.execute(statement, list(binds))
            return cursor.rowcount

    def _delete(self, target: Target, delete: Delete, spec: TableSpec) -> int:
        conditions: list[str] = []
        within: list[datetime] = []
        position = len(delete.matching.columns) if delete.matching is not None else 0
        if delete.within is not None:
            zone = target.row.column(delete.within.column).zone
            conditions.append(f"{delete.within.column} >= :{position + 1} AND {delete.within.column} < :{position + 2}")
            within = [naive_in_zone(delete.within.start, zone), naive_in_zone(delete.within.end, zone)]
        if delete.matching is None:
            where = f" WHERE {' AND '.join(conditions)}" if conditions else ""
            return self._execute(f"DELETE FROM {target.table}{where}", within)
        matching = _bound(target, delete.matching.drop_duplicates().reset_index(drop=True), spec)
        matches = [f"{name} = :{index}" for index, name in enumerate(matching.columns, 1)]
        if within:
            matching = matching.assign(**{"#start": within[0], "#end": within[1]})
        return self._many(f"DELETE FROM {target.table} WHERE {' AND '.join(matches + conditions)}", matching)

    def _merge(self, target: Target, frame: pd.DataFrame, *, update: bool) -> int:
        key = target.key or ()
        cols = [str(col) for col in frame.columns]
        source = ", ".join(f":{index} AS {name}" for index, name in enumerate(cols, 1))
        on = " AND ".join(f"t.{name} = s.{name}" for name in key)
        statement = f"MERGE INTO {target.table} t USING (SELECT {source} FROM dual) s ON ({on})"
        if update and (values := [name for name in cols if name not in key]):
            statement += f" WHEN MATCHED THEN UPDATE SET {', '.join(f't.{name} = s.{name}' for name in values)}"
        statement += f" WHEN NOT MATCHED THEN INSERT ({', '.join(cols)}) VALUES ({', '.join(f's.{name}' for name in cols)})"
        return self._many(statement, frame)

    def record(self, entry: LedgerEntry) -> None:
        values = ledger_values(entry)
        self._execute(f"INSERT INTO {self.ledger} ({', '.join(LEDGER_COLUMNS)}) VALUES ({_positions(len(values))})", [int(value) if isinstance(value, bool) else value for value in values])

    def commit(self) -> None:
        self.connection.commit()
        self.committed = True


def _bound(target: Target, frame: pd.DataFrame, spec: TableSpec) -> pd.DataFrame:
    """A frame as Oracle binds it: datetimes naive in their zone, and booleans as 0 and 1 where the column is a NUMBER."""
    frame = for_writing(target, frame)
    updates: dict[str, pd.Series] = {}
    for col in frame.columns:
        name = str(col)
        if target.row.column(name).kind == "bool" and (found := spec.columns.get(name)) is not None and found.type == "NUMBER":
            updates[name] = frame[name].astype(pd.ArrowDtype(pa.int8()))
    return frame.assign(**updates) if updates else frame


def _positions(count: int) -> str:
    return ", ".join(f":{index}" for index in range(1, count + 1))


def _beyond_whole(values: pa.ChunkedArray) -> float | None:
    """The first of a float column's values beyond ±2^53, where a double holds whole numbers only roughly; None when
    there is none."""
    for value in values.to_pylist():
        if isinstance(value, float) and abs(value) > WHOLE:
            return value
    return None


def _unconstrained_numbers(described: Sequence[oracledb.FetchInfo]) -> list[str]:
    """The query's columns of Oracle's `NUMBER` with no precision, which the driver's Arrow reads give as doubles,
    whatever digits they hold."""
    return [str(column.name) for column in described if column.type_code is oracledb.DB_TYPE_NUMBER and column.precision == 0 and column.scale == _NO_SCALE]
