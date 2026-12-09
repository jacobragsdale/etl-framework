"""SQL Server, Synapse and Oracle as the dialects read and write them, against fake drivers: Synapse's serverless pool
reads in no transaction, a rollback that fails never hides the error that ended the block, SQL Server binds every
column's type and counts what it stages, a table whose every column is its key upserts, and Oracle reads no rows,
byte-sized strings, local time zones and unconstrained numbers as they are."""

import threading
import time
from collections.abc import Generator, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Annotated, cast

import mssql_python
import oracledb
import pandas as pd
import pyarrow as pa
import pytest
from builders import Price, prices

import etl_framework as etl
from etl_framework.databases import mssql, oracle
from etl_framework.destination import DestColumn, TableSpec, check_values
from etl_framework.errors import InvalidData, Unavailable
from etl_framework.outputs import Changes, Target
from etl_framework.settings import MssqlSettings, OracleSettings


class Pair(etl.Row):
    left: Annotated[str, etl.MaxLength(8)]
    right: Annotated[str, etl.MaxLength(8)]


PAIRS = Target(Pair, "warehouse", "pairs", etl.Upsert(), ("left", "right"))


@dataclass
class Info:
    """A column as python-oracledb describes it."""

    name: str
    type_code: object
    precision: int
    scale: int


@dataclass
class Cursor:
    """A cursor of a fake connection, recording each statement, its binds and its input sizes."""

    connection: Connection
    rowcount: int = 0

    def execute(self, statement: str, binds: object = None) -> None:
        self.connection.log.append(statement)
        self.connection.binds.append(binds)
        if self.connection.dead and "ROLLBACK" in statement:
            msg = "Driver Error: Communication link failure"
            raise mssql_python.OperationalError(msg, "")
        if "ROLLBACK" not in statement and self.connection.fails is not None:
            raise RuntimeError(self.connection.fails)
        self.rowcount = 0 if statement.startswith(("INSERT INTO warehouse", "INSERT INTO pairs")) else 1

    def executemany(self, statement: str, rows: Sequence[object]) -> None:
        self.connection.log.append(statement)
        self.connection.batches.append(list(rows))
        self.rowcount = len(rows) if not statement.startswith("MERGE") else self.connection.merged

    def setinputsizes(self, sizes: list[object]) -> None:
        self.connection.sizes.append(sizes)

    def fetchone(self) -> tuple[object, ...]:
        return (self.connection.staged,)

    def arrow_reader(self, *, batch_size: int) -> Reader:  # noqa: ARG002 -- the driver's signature
        self.connection.reader = Reader(self.connection.rows)
        return self.connection.reader

    @property
    def description(self) -> list[Info]:
        return self.connection.description

    def close(self) -> None:
        pass


@dataclass
class Reader:
    rows: int
    closed: bool = False

    @property
    def schema(self) -> pa.Schema:
        return pa.schema([("n", pa.int64())])

    def __iter__(self) -> Iterator[pa.RecordBatch]:
        for start in range(0, self.rows, 2):
            yield pa.record_batch([pa.array(range(start, min(start + 2, self.rows)))], names=["n"])

    def close(self) -> None:
        self.closed = True


@dataclass
class Connection:
    fails: str | None = None
    dead: bool = False
    rollback_fails: bool = False
    rows: int = 0
    staged: int = 0
    merged: int = 0
    log: list[str] = field(default_factory=list)
    binds: list[object] = field(default_factory=list)
    batches: list[list[object]] = field(default_factory=list)
    sizes: list[list[object]] = field(default_factory=list)
    description: list[Info] = field(default_factory=list)
    reader: Reader | None = None
    rolled_back: bool = False
    closed: bool = False
    batches_of_frames: list[pa.Table] = field(default_factory=list)

    def cursor(self) -> Cursor:
        return Cursor(self)

    def rollback(self) -> None:
        self.rolled_back = True
        if self.rollback_fails:
            msg = "DPY-4011: the database or network closed the connection"
            raise oracledb.InterfaceError(msg)

    def commit(self) -> None:
        pass

    def close(self) -> None:
        self.closed = True

    def fetch_df_batches(self, statement: str, binds: object = None, **_options: object) -> Iterator[pa.Table]:
        self.log.append(statement)
        self.binds.append(binds)
        yield from self.batches_of_frames


def _mssql(connection: Connection, monkeypatch: pytest.MonkeyPatch, **settings: object) -> mssql.MssqlDatabase:
    monkeypatch.setattr(mssql, "connect_to", lambda *_args, **_kwargs: connection)
    values = {"kind": "mssql", "connection_string": "Server=sql.contoso.com;Database=warehouse", "timeout_s": 5, "max_rows": 10}
    return mssql.MssqlDatabase("warehouse", MssqlSettings.model_validate(values | settings))


def test_synapse_serverless_reads_in_no_transaction(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = Connection(rows=3)

    with _mssql(connection, monkeypatch, isolation="none").reading() as reader:
        reader.fetch("SELECT n FROM t", None, what="t")

    assert connection.log == ["SELECT n FROM t"]


@pytest.mark.parametrize(("isolation", "level"), [("snapshot", "SNAPSHOT"), ("read_committed", "READ COMMITTED")])
def test_a_read_sets_its_level_begins_and_rolls_back(monkeypatch: pytest.MonkeyPatch, isolation: str, level: str) -> None:
    connection = Connection(rows=3)

    with _mssql(connection, monkeypatch, isolation=isolation).reading() as reader:
        reader.fetch("SELECT n FROM t", None, what="t")

    assert connection.log == [f"SET TRANSACTION ISOLATION LEVEL {level}", "BEGIN TRANSACTION", "SELECT n FROM t", "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION"]


def test_a_rollback_on_a_dead_sql_server_connection_never_hides_the_querys_error(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = Connection(dead=True)
    database = _mssql(connection, monkeypatch)

    def read() -> None:
        with database.reading():
            connection.fails = "the query's own error"
            msg = "the query's own error"
            raise RuntimeError(msg)

    with pytest.raises(RuntimeError, match="the query's own error"):
        read()
    assert connection.log[-1] == "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION"


def _fail(message: str) -> None:
    raise RuntimeError(message)


@pytest.mark.parametrize("dialect", ["mssql", "oracle"])
def test_a_failed_rollback_of_a_write_never_hides_the_writes_error(monkeypatch: pytest.MonkeyPatch, dialect: str) -> None:
    connection = Connection(rollback_fails=True)
    if dialect == "mssql":
        database: mssql.MssqlDatabase | oracle.OracleDatabase = _mssql(connection, monkeypatch, write={"connection_string": "Server=x;Database=y", "ledger": "etl.publishes"})
    else:
        database = _oracle(connection, monkeypatch, write={"user": "w", "password": "p", "ledger": "etl.publishes"})

    with pytest.raises(RuntimeError, match="the write's own error"), database.writing():
        _fail("the write's own error")

    assert connection.rolled_back


@pytest.mark.parametrize(("rows", "too_many"), [(4, False), (12, True)])
def test_a_querys_arrow_reader_is_closed_however_the_fetch_ends(monkeypatch: pytest.MonkeyPatch, rows: int, too_many: bool) -> None:  # noqa: FBT001 -- a parameter of the case
    connection = Connection(rows=rows)

    with _mssql(connection, monkeypatch).reading() as reader:
        if too_many:
            with pytest.raises(InvalidData, match="more than 10 rows"):
                reader.fetch("SELECT n FROM t", None, what="t")
        else:
            assert len(reader.fetch("SELECT n FROM t", None, what="t")) == rows

    assert connection.reader is not None
    assert connection.reader.closed


@pytest.mark.parametrize(
    ("platform", "encoding", "expected"),
    [("linux", "UTF-8", True), ("linux", "utf8", True), ("linux", "ANSI_X3.4-1968", True), ("linux", "ISO-8859-1", False), ("win32", "UTF-8", False), ("darwin", "UTF-8", False)],
)
def test_char_data_is_fetched_as_utf8_only_where_that_is_exact(platform: str, encoding: str, expected: bool) -> None:  # noqa: FBT001 -- a parameter of the case
    assert mssql.fetches_char_as_utf8(platform, encoding) is expected


def test_a_connection_fetches_char_data_as_utf8_on_linux(monkeypatch: pytest.MonkeyPatch) -> None:
    decoding: list[tuple[object, ...]] = []

    class Raw:
        timeout = 0

        def setdecoding(self, *args: object, **kwargs: object) -> None:
            decoding.append((*args, *kwargs.values()))

    monkeypatch.setattr(mssql_python, "connect", lambda *_args, **_kwargs: Raw())
    monkeypatch.setattr(mssql, "fetches_char_as_utf8", lambda _platform, _encoding: True)

    mssql.connect_to("Server=sql.contoso.com;Database=warehouse", 5, autocommit=True)

    assert decoding == [(mssql_python.SQL_CHAR, "utf-8", mssql_python.SQL_CHAR)]


def test_a_column_of_an_alias_type_is_described_as_its_system_type() -> None:
    assert "COALESCE(TYPE_NAME(c.system_type_id), t.name)" in mssql._DESCRIBE  # noqa: SLF001 -- the statement itself


def test_every_column_binds_its_type_and_a_long_string_binds_alone() -> None:
    connection = Connection()
    kinds: list[etl.rows.Kind] = ["str", "decimal", "int", "float", "bool", "date"]
    long = "x" * 4_001
    rows: list[tuple[object, ...]] = [
        ("日本", Decimal("1E+3"), 1, 1.5, True, date(2026, 11, 5)),
        ("😀", Decimal("12.3400"), 2, 2.5, False, date(2026, 11, 6)),
        (long, Decimal(-1), 3, None, None, None),
        ("ascii", None, None, None, None, None),
    ]

    written = mssql.send(cast("mssql_python.Cursor", Cursor(connection)), kinds, "INSERT INTO t VALUES (?, ?, ?, ?, ?, ?)", rows)

    nvarchar, varchar = int(mssql_python.SQL_WVARCHAR), int(mssql_python.SQL_VARCHAR)
    first, alone, last = connection.sizes
    assert first[:2] == [(nvarchar, 2, 0), (varchar, 7, 0)]  # 😀 is two UTF-16 units; 12.3400 is the longest text
    assert first[2:] == [(int(mssql_python.SQL_BIGINT), 19, 0), (int(mssql_python.SQL_DOUBLE), 15, 0), (int(mssql_python.SQL_BIT), 1, 0), (int(mssql_python.SQL_DATE), 10, 0)]
    assert alone[0] == (nvarchar, 0, 0)  # nvarchar(max)
    assert last[0] == (nvarchar, 5, 0)
    assert connection.batches[0] == [("日本", "1000", 1, 1.5, True, date(2026, 11, 5)), ("😀", "12.3400", 2, 2.5, False, date(2026, 11, 6))]
    assert connection.binds[-1] == (long, "-1", 3, None, None, None)
    assert written == 2 + 1 + 1  # a batch of two, the long row alone, then a batch of one


def _writer(connection: Connection) -> mssql.MssqlWriter:
    return mssql.MssqlWriter(cast("mssql_python.Connection", connection), 1_000, "etl.publishes")


def test_staging_is_counted_by_the_server_not_the_batches_rowcount() -> None:
    connection = Connection(staged=1)

    with pytest.raises(RuntimeError, match=r"staging for pairs wrote 1 rows, and the run computed 2"):
        _writer(connection)._stage("#etl_stage", PAIRS, pd.DataFrame({"left": ["a", "b"], "right": ["c", "d"]}, dtype=pd.ArrowDtype(pa.string())))  # noqa: SLF001

    assert "SELECT COUNT_BIG(*) FROM #etl_stage" in connection.log


def test_an_upsert_into_a_table_whose_every_column_is_its_key_counts_every_row() -> None:
    connection = Connection(staged=2)
    frame = pd.DataFrame({"left": ["a", "b"], "right": ["c", "d"]}, dtype=pd.ArrowDtype(pa.string()))

    assert _writer(connection)._upsert(PAIRS, frame) == 2  # noqa: SLF001 -- both rows there already: the insert of missing keys inserts none

    assert not any(statement.startswith("UPDATE") for statement in connection.log)


def _oracle(connection: Connection, monkeypatch: pytest.MonkeyPatch, **settings: object) -> oracle.OracleDatabase:
    monkeypatch.setattr(oracle, "connect", lambda *_args, **_kwargs: connection)
    values = {"kind": "oracle", "dsn": "db/X", "user": "u", "password": "p", "timeout_s": 5, "max_rows": 10}
    return oracle.OracleDatabase("ledger", OracleSettings.model_validate(values | settings))


def _reader(connection: Connection) -> oracle.OracleReader:
    return oracle.OracleReader(cast("oracledb.Connection", connection), 10)


def test_an_oracle_query_that_returns_no_batch_reads_as_its_columns_and_no_rows() -> None:
    connection = Connection(description=[Info("ITEM_ID", oracledb.DB_TYPE_VARCHAR, 0, 0), Info("QTY", oracledb.DB_TYPE_NUMBER, 10, 0)])

    found = _reader(connection).fetch("SELECT item_id, qty FROM items", None, what="items")

    assert list(found.columns) == ["ITEM_ID", "QTY"]
    assert len(found) == 0


def test_an_unconstrained_number_beyond_2_to_the_53_fails_rather_than_lose_digits() -> None:
    connection = Connection(description=[Info("ID", oracledb.DB_TYPE_NUMBER, 0, -127)], batches_of_frames=[pa.table({"ID": [1.0, 2.0**60]})])

    with pytest.raises(InvalidData, match=r"NUMBER with no precision.*TO_CHAR\(id\)"):
        _reader(connection).fetch("SELECT id FROM items", None, what="items")

    connection.batches_of_frames = [pa.table({"ID": [1.0, 2.0**52]})]
    assert len(_reader(connection).fetch("SELECT id FROM items", None, what="items")) == 2


def test_a_rollback_on_a_dead_oracle_connection_never_hides_the_querys_error(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = Connection(rollback_fails=True)

    with pytest.raises(RuntimeError, match="the query's own error"), _oracle(connection, monkeypatch).reading():
        _fail("the query's own error")

    assert connection.rolled_back


def test_an_oracle_upsert_into_a_table_whose_every_column_is_its_key_counts_every_row() -> None:
    connection = Connection(merged=0)  # both rows there already: the MERGE inserts none and updates nothing
    writer = oracle.OracleWriter(cast("oracledb.Connection", connection), 1_000, "etl.publishes")
    frame = pd.DataFrame({"left": ["a", "b"], "right": ["c", "d"]}, dtype=pd.ArrowDtype(pa.string()))
    spec = TableSpec("oracle", "pairs", {name: DestColumn(name, "VARCHAR2", 8, None, None, nullable=False, generated=False, defaulted=False) for name in ("left", "right")})

    counts = writer.apply(PAIRS, Changes(upsert=frame), spec)

    assert counts.upserted == 2


def _described(data_type: str, *, char_length: int = 0, data_length: int = 0, char_used: str | None = None) -> DestColumn:
    return oracle._column(("C", data_type, char_length, None, None, "Y", None, "NO", "NO", data_length, char_used))  # noqa: SLF001 -- the description itself


def test_a_timestamp_with_local_time_zone_is_its_own_type_which_no_kind_takes() -> None:
    assert _described("TIMESTAMP(6) WITH LOCAL TIME ZONE").type == "TIMESTAMP WITH LOCAL TIME ZONE"
    assert _described("TIMESTAMP(6) WITH TIME ZONE").type == "TIMESTAMP WITH TIME ZONE"
    assert _described("TIMESTAMP(6)").type == "TIMESTAMP"


def test_a_varchar2_declared_in_bytes_is_checked_in_utf8_bytes() -> None:
    in_bytes = _described("VARCHAR2", char_length=8, data_length=8, char_used="B")
    in_chars = _described("VARCHAR2", char_length=8, data_length=32, char_used="C")
    assert (in_bytes.length, in_bytes.unit) == (8, "bytes")
    assert (in_chars.length, in_chars.unit) == (8, "characters")
    assert _described("NVARCHAR2", char_length=8, data_length=16, char_used="C").unit == "characters"

    target = Target(Price, "warehouse", "prices", etl.Append(), ("day", "security_id"))
    changes = Changes(insert=prices({"security_id": "éééé€"}))  # 5 characters, 11 bytes

    def spec(found: DestColumn) -> TableSpec:
        return TableSpec("oracle", "prices", {"security_id": DestColumn("security_id", "VARCHAR2", found.length, None, None, nullable=False, generated=False, defaulted=False, unit=found.unit)})

    assert check_values(target, spec(in_bytes), changes) == ["insert: security_id: values up to 11 bytes, and the column holds 8"]
    assert check_values(target, spec(in_chars), changes) == []


def test_oracles_client_loads_once_however_many_threads_connect_at_once(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    calls: list[str | None] = []

    def init_oracle_client(lib_dir: str | None = None) -> None:
        time.sleep(0.01)
        calls.append(lib_dir)

    monkeypatch.setattr(oracledb, "init_oracle_client", init_oracle_client)
    monkeypatch.setattr(oracle, "_client_ready", False)
    threads = [threading.Thread(target=oracle._init_client, args=(tmp_path,)) for _ in range(8)]  # noqa: SLF001 -- what connect calls first
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert calls == [str(tmp_path)]


@contextmanager
def _late_login(monkeypatch: pytest.MonkeyPatch) -> Generator[threading.Event]:
    answer, closed = threading.Event(), threading.Event()

    class Late:
        def close(self) -> None:
            closed.set()

    def connect(**_login: object) -> Late:
        answer.wait(5)
        return Late()

    monkeypatch.setattr(oracledb, "connect", connect)
    yield answer
    assert closed.wait(5), "the late login's connection was never closed"


def test_a_login_that_answers_after_its_deadline_is_closed_not_leaked(monkeypatch: pytest.MonkeyPatch) -> None:
    settings = OracleSettings.model_validate({"kind": "oracle", "dsn": "db/X", "user": "u", "password": "p", "timeout_s": 1, "max_rows": 10})
    monkeypatch.setattr(oracle, "CONNECT_TIMEOUT_S", 0.1)

    with _late_login(monkeypatch) as answer:
        with pytest.raises(Unavailable, match="did not log in"):
            oracle.connect(settings, user="u", password="p")  # noqa: S106 -- a fake login
        answer.set()


def test_settings_accept_isolation_none_for_mssql_only() -> None:
    assert MssqlSettings.model_validate({"kind": "mssql", "connection_string": "Server=x;Database=y", "timeout_s": 5, "max_rows": 10, "isolation": "none"}).isolation == "none"
    with pytest.raises(ValueError, match="isolation"):
        OracleSettings.model_validate({"kind": "oracle", "dsn": "db/X", "user": "u", "password": "p", "timeout_s": 5, "max_rows": 10, "isolation": "none"})
