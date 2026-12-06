"""What a job writes. Each output is a `Table` on the job's `Outputs`: its row, the database and table it is written
to, its key if it has one, and how it is written, which every table names, since nothing about a table is assumed.

The core writes a table through four operations, applied in one transaction in this order: delete (every row, rows
in a range, or rows matching given values), upsert by key, insert where the key is new, and insert. Each write mode
builds them from the frame the transform returns for the table:

| Mode | Operations |
|---|---|
| `Append()` | insert |
| `Replace()` | delete every row, then insert |
| `ReplaceWhere(interval=..., matching=...)` | delete the rows in the run's interval, or matching the frame's values, then insert |
| `Upsert()` | upsert by key |
| `InsertNew()` | insert the rows whose key is not in the table |
| `Manual()` | whatever `Changes` the transform returns |

A table written with `Manual()` takes `Changes` from the transform, which builds anything else: a history table, a
dedupe against rows already there (the destination read as an input), a watermark."""

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Literal, Self, overload

import pandas as pd

from etl_framework.interval import Interval
from etl_framework.rows import IDENTIFIER, Row
from etl_framework.rows import Column as RowColumn

TABLE_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]{0,127}(\.[A-Za-z_][A-Za-z0-9_$]{0,127})?$")
type FileFormat = Literal["parquet", "csv", "json", "xlsx"]
type FileWrite = Append | Replace
type HttpMethod = Literal["POST", "PUT", "PATCH"]
_FILE_FORMATS: dict[str, FileFormat] = {".parquet": "parquet", ".csv": "csv", ".json": "json", ".jsonl": "json", ".xlsx": "xlsx"}


@dataclass(frozen=True)
class Append:
    pass


@dataclass(frozen=True)
class Replace:
    pass


@dataclass(frozen=True)
class ReplaceWhere:
    """Delete the rows whose `interval` column is in the run's interval, and whose `matching` columns equal the
    values of a row of the frame, then insert the frame. Each row the frame inserts must be one the delete covers, or
    a rerun would insert it twice."""

    interval: str | None = None
    matching: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.interval is None and not self.matching:
            msg = "ReplaceWhere names the rows it replaces: interval=COLUMN, matching=(COLUMN, ...), or both"
            raise ValueError(msg)


@dataclass(frozen=True)
class Upsert:
    pass


@dataclass(frozen=True)
class InsertNew:
    pass


@dataclass(frozen=True)
class Manual:
    pass


type FrameWrite = Append | Replace | ReplaceWhere | Upsert | InsertNew
"""The modes that build changes from a frame."""
type Write = FrameWrite | Manual


@dataclass(frozen=True)
class Range:
    """Rows whose `column` is at or after `start` and before `end`. A date column compares as its midnight UTC."""

    column: str
    start: datetime
    end: datetime

    def __post_init__(self) -> None:
        if self.start.tzinfo is None or self.end.tzinfo is None:
            msg = f"a range's ends are instants: give {self.start} and {self.end} a zone"
            raise ValueError(msg)
        object.__setattr__(self, "start", self.start.astimezone(UTC))
        object.__setattr__(self, "end", self.end.astimezone(UTC))


@dataclass(frozen=True, eq=False)
class Delete:
    """The rows to delete: in `within`, and matching a row of `matching` in each of its columns. Neither deletes every
    row."""

    within: Range | None = None
    matching: pd.DataFrame | None = None


@dataclass(frozen=True, eq=False)
class Changes:
    """What a run does to one table, applied in this order."""

    delete: Delete | None = None
    upsert: pd.DataFrame | None = None
    insert_new: pd.DataFrame | None = None
    insert: pd.DataFrame | None = None

    @property
    def rerun_safe(self) -> bool:
        """Whether applying the same changes twice leaves the table as applying them once: an insert is, only after a
        delete that covers every row it inserts, which the checks require."""
        return self.insert is None or self.delete is not None

    def frames(self) -> dict[str, pd.DataFrame]:
        """Each operation's frame, by operation: what a snapshot stores."""
        found = {"upsert": self.upsert, "insert_new": self.insert_new, "insert": self.insert}
        if self.delete is not None and self.delete.matching is not None:
            found["delete_matching"] = self.delete.matching
        return {name: frame for name, frame in found.items() if frame is not None}


@dataclass(frozen=True)
class Target:
    """Where a table is written, and how."""

    row: type[Row]
    database: str
    table: str
    write: Write
    key: tuple[str, ...] | None = field(default=None)

    @property
    def key_columns(self) -> list[RowColumn]:
        return [self.row.column(name) for name in self.key or ()]


class Table[V: (pd.DataFrame, Changes)]:
    """A declared output, named by its attribute on the job's `Outputs`. On an instance, its value is the frame the
    transform returned, or for `Manual()`, the `Changes`."""

    @overload
    def __init__(self: Table[Changes], row: type[Row], *, database: str, table: str, write: Manual, key: tuple[str, ...] | None = None) -> None: ...
    @overload
    def __init__(self: Table[pd.DataFrame], row: type[Row], *, database: str, table: str, write: FrameWrite, key: tuple[str, ...] | None = None) -> None: ...
    def __init__(self, row: type[Row], *, database: str, table: str, write: Write, key: tuple[str, ...] | None = None) -> None:
        self.target = Target(row, database, table, write, key)
        self._name: str | None = None
        _validate(self.target)

    @property
    def name(self) -> str:
        if self._name is None:
            msg = "an output is named by its attribute on a job's Outputs class; this one is not on one"
            raise TypeError(msg)
        return self._name

    def __set_name__(self, owner: type, name: str) -> None:
        if not IDENTIFIER.match(name):
            msg = f"{owner.__qualname__}.{name}: an output's name is lower-case letters, digits and underscores"
            raise TypeError(msg)
        if self._name not in {None, name}:
            msg = f"{owner.__qualname__}.{name} is already declared as {self._name!r}: declare each output once per name"
            raise TypeError(msg)
        self._name = name

    @overload
    def __get__(self, instance: None, owner: type) -> Self: ...
    @overload
    def __get__(self, instance: Outputs, owner: type) -> V: ...
    def __get__(self, instance: Outputs | None, owner: type) -> Self | V:
        if instance is None:
            return self
        value = instance.values[self.name]  # noqa: PD011 -- Outputs.values is a mapping, not a DataFrame
        expected = Changes if isinstance(self.target.write, Manual) else pd.DataFrame
        if not isinstance(value, expected):
            msg = f"{self.name} holds a {type(value).__name__}, not a {expected.__name__}"
            raise TypeError(msg)
        return value  # ty: ignore[invalid-return-type] -- the isinstance above is V's runtime check; ty cannot relate a constrained TypeVar to a class object


def _validate(target: Target) -> None:
    where = target.table
    if not TABLE_NAME.match(target.table):
        msg = f"{where}: a table is TABLE or SCHEMA.TABLE, letters, digits, underscores and $, never quoted"
        raise ValueError(msg)
    if not IDENTIFIER.match(target.database):
        msg = f"{where}: database {target.database!r} is lower-case letters, digits and underscores, as in ETL_DATABASES__{target.database.upper()}__KIND"
        raise ValueError(msg)
    names = target.row.names()
    if target.key is not None and not target.key:
        msg = f"{where}: a key names at least one column; leave key out for a table without one"
        raise ValueError(msg)
    if target.key is not None and (unknown := [name for name in target.key if name not in names]):
        msg = f"{where}: its key names columns its row does not have: {unknown}"
        raise ValueError(msg)
    if target.key is not None and (nullable := [column.name for column in target.key_columns if column.nullable]):
        msg = f"{where}: its key's columns may not be null, but {nullable} are `| None`"
        raise ValueError(msg)
    match target.write:
        case Upsert() | InsertNew() if target.key is None:
            msg = f"{where}: {type(target.write).__name__}() needs the table's key, as key=('id',)"
            raise ValueError(msg)
        case ReplaceWhere(interval=interval, matching=matching):
            if interval is not None and target.row.column(interval).kind not in {"date", "datetime"}:
                msg = f"{where}: ReplaceWhere(interval={interval!r}) needs a date or datetime column"
                raise ValueError(msg)
            if unknown := [name for name in matching if name not in names]:
                msg = f"{where}: ReplaceWhere(matching=...) names columns its row does not have: {unknown}"
                raise ValueError(msg)
            if nullable := [name for name in matching if target.row.column(name).nullable]:
                msg = f"{where}: ReplaceWhere(matching=...) columns may not be null, since null matches nothing: {nullable}"
                raise ValueError(msg)
        case _:
            pass


@dataclass(frozen=True)
class FileTarget:
    """Where a non-SQL file output is written, and how."""

    row: type[Row]
    path: str
    format: FileFormat
    write: FileWrite
    destination: str | None = None
    key: tuple[str, ...] | None = None

    @property
    def key_columns(self) -> list[RowColumn]:
        return [self.row.column(name) for name in self.key or ()]

    def resolve_path(self, interval: Interval | None) -> str:
        if "{" not in self.path:
            return self.path
        if interval is None:
            msg = f"{self.path} formats the interval, and this run has none: give it one"
            raise ValueError(msg)
        return self.path.format(start=interval.start, end=interval.end)


@dataclass(frozen=True)
class HttpTarget:
    """Where a non-SQL HTTP/REST output is sent, and whether retries are idempotent."""

    row: type[Row]
    destination: str
    path: str
    method: HttpMethod = "POST"
    idempotent: bool = True
    idempotency_header: str = "Idempotency-Key"
    batch_size: int = 1000
    key: tuple[str, ...] | None = None

    @property
    def key_columns(self) -> list[RowColumn]:
        return [self.row.column(name) for name in self.key or ()]

    def resolve_path(self, interval: Interval | None) -> str:
        if "{" not in self.path:
            return self.path
        if interval is None:
            msg = f"{self.path} formats the interval, and this run has none: give it one"
            raise ValueError(msg)
        return self.path.format(start=interval.start, end=interval.end)


type SinkTarget = Target | FileTarget | HttpTarget


class FileSink:
    """A declared non-SQL file output (Parquet, CSV, JSON, or Excel `.xlsx`) with atomic writes and a sidecar ledger."""

    def __init__(  # noqa: PLR0913 -- sink declaration keywords
        self,
        row: type[Row],
        *,
        path: str,
        format: FileFormat | None = None,  # noqa: A002 -- matches the natural sink contract parameter name
        write: FileWrite | None = None,
        destination: str | None = None,
        key: tuple[str, ...] | None = None,
    ) -> None:
        resolved_format = format if format is not None else _infer_file_format(path)
        resolved_write: FileWrite = write if write is not None else Replace()
        self.target = FileTarget(row, path, resolved_format, resolved_write, destination=destination, key=key)
        self._name: str | None = None
        _validate_file_target(self.target)

    @property
    def name(self) -> str:
        if self._name is None:
            msg = "an output is named by its attribute on a job's Outputs class; this one is not on one"
            raise TypeError(msg)
        return self._name

    @property
    def retry_safe(self) -> bool:
        return isinstance(self.target.write, Replace)

    @property
    def strictly_non_idempotent(self) -> bool:
        return False

    def asset_uri(self) -> str:
        """Logical RFC 3986 asset URI with template placeholders removed."""
        label = self._name or _clean_asset_segment(self.target.path)
        dest = self.target.destination or "local"
        return f"fi://file/{dest}/{label}"

    def __set_name__(self, owner: type, name: str) -> None:
        if not IDENTIFIER.match(name):
            msg = f"{owner.__qualname__}.{name}: an output's name is lower-case letters, digits and underscores"
            raise TypeError(msg)
        if self._name not in {None, name}:
            msg = f"{owner.__qualname__}.{name} is already declared as {self._name!r}: declare each output once per name"
            raise TypeError(msg)
        self._name = name

    @overload
    def __get__(self, instance: None, owner: type) -> Self: ...
    @overload
    def __get__(self, instance: Outputs, owner: type) -> pd.DataFrame: ...
    def __get__(self, instance: Outputs | None, owner: type) -> Self | pd.DataFrame:
        if instance is None:
            return self
        value = instance.values[self.name]  # noqa: PD011 -- Outputs.values is a mapping, not a DataFrame
        if not isinstance(value, pd.DataFrame):
            msg = f"{self.name} holds a {type(value).__name__}, not a DataFrame"
            raise TypeError(msg)
        return value


class HttpSink:
    """A declared non-SQL HTTP/REST output sink with optional idempotency key header and ledger guard."""

    def __init__(  # noqa: PLR0913 -- sink declaration keywords
        self,
        row: type[Row],
        *,
        destination: str,
        path: str,
        method: HttpMethod = "POST",
        idempotent: bool = True,
        idempotency_header: str = "Idempotency-Key",
        batch_size: int = 1000,
        key: tuple[str, ...] | None = None,
    ) -> None:
        self.target = HttpTarget(row, destination, path, method=method, idempotent=idempotent, idempotency_header=idempotency_header, batch_size=batch_size, key=key)
        self._name: str | None = None
        _validate_http_target(self.target)

    @property
    def name(self) -> str:
        if self._name is None:
            msg = "an output is named by its attribute on a job's Outputs class; this one is not on one"
            raise TypeError(msg)
        return self._name

    @property
    def retry_safe(self) -> bool:
        return self.target.idempotent

    @property
    def strictly_non_idempotent(self) -> bool:
        return not self.target.idempotent

    def asset_uri(self) -> str:
        """Logical RFC 3986 asset URI with template placeholders removed."""
        label = self._name or _clean_asset_segment(self.target.path)
        return f"fi://http/{self.target.destination}/{label}"

    def __set_name__(self, owner: type, name: str) -> None:
        if not IDENTIFIER.match(name):
            msg = f"{owner.__qualname__}.{name}: an output's name is lower-case letters, digits and underscores"
            raise TypeError(msg)
        if self._name not in {None, name}:
            msg = f"{owner.__qualname__}.{name} is already declared as {self._name!r}: declare each output once per name"
            raise TypeError(msg)
        self._name = name

    @overload
    def __get__(self, instance: None, owner: type) -> Self: ...
    @overload
    def __get__(self, instance: Outputs, owner: type) -> pd.DataFrame: ...
    def __get__(self, instance: Outputs | None, owner: type) -> Self | pd.DataFrame:
        if instance is None:
            return self
        value = instance.values[self.name]  # noqa: PD011 -- Outputs.values is a mapping, not a DataFrame
        if not isinstance(value, pd.DataFrame):
            msg = f"{self.name} holds a {type(value).__name__}, not a DataFrame"
            raise TypeError(msg)
        return value


type OutputSink = Table[pd.DataFrame] | Table[Changes] | FileSink | HttpSink


def _infer_file_format(path: str) -> FileFormat:
    lower = path.lower()
    for suffix, fmt in _FILE_FORMATS.items():
        if lower.endswith(suffix):
            return fmt
    msg = f"{path}: pass format='parquet'|'csv'|'json'|'xlsx' or use one of {sorted(_FILE_FORMATS)}"
    raise ValueError(msg)


def _validate_key(where: str, row: type[Row], key: tuple[str, ...] | None) -> None:
    if key is None:
        return
    names = row.names()
    if not key:
        msg = f"{where}: a key names at least one column; leave key out for an output without one"
        raise ValueError(msg)
    if unknown := [name for name in key if name not in names]:
        msg = f"{where}: its key names columns its row does not have: {unknown}"
        raise ValueError(msg)
    if nullable := [row.column(name).name for name in key if row.column(name).nullable]:
        msg = f"{where}: its key's columns may not be null, but {nullable} are `| None`"
        raise ValueError(msg)


def _clean_asset_segment(path: str) -> str:
    cleaned = re.sub(r"\{[^}]*\}", "", path)
    cleaned = re.sub(r"[^A-Za-z0-9_.-]+", "_", cleaned).strip("_.-").lower()
    return cleaned or "output"


def _validate_file_target(target: FileTarget) -> None:
    if not target.path.strip():
        msg = "FileSink.path must not be empty"
        raise ValueError(msg)
    if target.destination is not None and not IDENTIFIER.match(target.destination):
        msg = f"{target.path}: destination {target.destination!r} is lower-case letters, digits and underscores"
        raise ValueError(msg)
    _validate_key(target.path, target.row, target.key)


def _validate_http_target(target: HttpTarget) -> None:
    if not IDENTIFIER.match(target.destination):
        msg = f"{target.path}: destination {target.destination!r} is lower-case letters, digits and underscores"
        raise ValueError(msg)
    if not target.path.strip():
        msg = "HttpSink.path must not be empty"
        raise ValueError(msg)
    if target.batch_size < 1:
        msg = f"{target.path}: batch_size must be >= 1"
        raise ValueError(msg)
    _validate_key(target.path, target.row, target.key)


class Outputs:
    """Base for a job's `Outputs`. Each class attribute that is a `Table`, `FileSink` or `HttpSink` is one the job
    writes. The transform returns an instance with every output, by name: `Outputs(positions=frame)`."""

    def __init__(self, **values: pd.DataFrame | Changes) -> None:
        declared = self.declared()
        if missing := sorted(set(declared) - set(values)):
            msg = f"{type(self).__qualname__} is missing outputs {missing}: give every output it declares"
            raise TypeError(msg)
        if unknown := sorted(set(values) - set(declared)):
            msg = f"{type(self).__qualname__} declares no outputs named {unknown}; it declares {sorted(declared)}"
            raise TypeError(msg)
        for name, sink in declared.items():
            expected = Changes if isinstance(sink, Table) and isinstance(sink.target.write, Manual) else pd.DataFrame
            if not isinstance(values[name], expected):
                mode = type(sink.target.write).__name__ + "()" if isinstance(sink, Table) else type(sink).__name__
                msg = f"{name} is written with {mode}, so its value is a {expected.__name__}, not a {type(values[name]).__name__}"
                raise TypeError(msg)
        self.values: Mapping[str, pd.DataFrame | Changes] = values

    @classmethod
    def declared(cls) -> dict[str, OutputSink]:
        return {name: value for klass in reversed(cls.__mro__) for name, value in vars(klass).items() if isinstance(value, (Table, FileSink, HttpSink))}

    @classmethod
    def tables(cls) -> dict[str, Table[pd.DataFrame] | Table[Changes]]:
        return {name: value for klass in reversed(cls.__mro__) for name, value in vars(klass).items() if isinstance(value, Table)}
