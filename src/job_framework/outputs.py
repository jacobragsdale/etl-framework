"""What a job writes. Each output is a class attribute of the job's `Outputs`: its row, the destination the
environment names, and how it is written, which every output says, since nothing about a write is assumed.

| Output | Writes | Says |
|---|---|---|
| `Table(row, destination=, table=, write=)` | a SQL table, or a `parquet-table` in dev | its write mode, and `key` where the mode matches on one |
| `FileSink(row, destination=, path=, write=)` | `.parquet`, `.csv`, `.json`, `.jsonl` or `.xlsx` under a file destination | `Replace()` or `Append()` |
| `HttpSink(row, destination=, path=, idempotent=)` | records POSTed to an API | whether a request sent twice applies once |

A table is written through four operations, in one transaction, in this order: delete (every row, rows in a range,
or rows matching values), upsert by key, insert where the key is new, and insert. Each write mode builds them from the
frame the transform returns:

| Mode | Operations |
|---|---|
| `Append()` | insert |
| `Replace()` | delete every row, then insert |
| `ReplaceWhere(date=COLUMN)`, `ReplaceWhere(interval=COLUMN, matching=(...))` | delete the run's interval's rows, or those matching the frame's values, then insert |
| `Upsert()` | upsert by key |
| `InsertNew()` | insert the rows whose key is not in the table |
| `Manual()` | the `Changes` the transform returns |"""

import re
from collections.abc import Callable, Mapping
from dataclasses import InitVar, dataclass
from datetime import UTC, datetime
from typing import Literal, Self, overload, override

import pandas as pd
from fi_core.data import Row, columns
from fi_core.meta import Asset

type OutputKind = Literal["table", "file", "http"]

NAME = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
"""An output's, a destination's or a job's name."""
TABLE_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]{0,127}(\.[A-Za-z_][A-Za-z0-9_$]{0,127})?$")
FILE_SUFFIXES = (".parquet", ".csv", ".json", ".jsonl", ".xlsx")
_WINDOWS_DRIVE = re.compile(r"^[A-Za-z]:")


@dataclass(frozen=True)
class Append:
    pass


@dataclass(frozen=True)
class Replace:
    pass


@dataclass(frozen=True)
class ReplaceWhere:
    """Delete the rows whose `interval` column is in the run's interval (`date=` says the same of a date column), and
    whose `matching` columns equal a row of the frame, then insert the frame. Every row the frame inserts must be one
    the delete covers, or a rerun would insert it twice."""

    interval: str | None = None
    matching: tuple[str, ...] = ()
    date: InitVar[str | None] = None

    def __post_init__(self, date: str | None) -> None:
        if date is not None:
            if self.interval is not None:
                msg = "ReplaceWhere takes date= or interval=, not both: they name the same column"
                raise ValueError(msg)
            object.__setattr__(self, "interval", date)
        if self.interval is None and not self.matching:
            msg = "ReplaceWhere names the rows it replaces: date=COLUMN, interval=COLUMN, matching=(COLUMN, ...), or both"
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
type Write = FrameWrite | Manual
type FileWrite = Append | Replace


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
    """The rows to delete: in `within`, and matching a row of `matching` in each of its columns. Neither: every row."""

    within: Range | None = None
    matching: pd.DataFrame | None = None


@dataclass(frozen=True, eq=False)
class Changes:
    """What a `Manual()` table's transform returns: its operations, applied in this order."""

    delete: Delete | None = None
    upsert: pd.DataFrame | None = None
    insert_new: pd.DataFrame | None = None
    insert: pd.DataFrame | None = None


class Output:
    """A declared output, named by its attribute on the job's `Outputs`."""

    row: type[Row]
    destination: str
    key: tuple[str, ...]
    target: str
    """What it writes in its destination: a table's name, or a path."""
    rerun_safe: bool
    """Whether publishing the same changes twice leaves the destination as publishing them once."""

    def __init__(self, row: type[Row], *, destination: str, target: str, key: tuple[str, ...] | None, rerun_safe: bool) -> None:
        self.row = row
        self.destination = destination
        self.target = target
        self.key = tuple(key or ())
        self.rerun_safe = rerun_safe
        self._name: str | None = None
        columns(row)
        if not NAME.match(destination):
            msg = f"{target}: destination {destination!r} is lower-case letters, digits and underscores, as the environments file names it"
            raise ValueError(msg)
        if key is not None and not key:
            msg = f"{target}: a key names at least one column; leave key out for an output without one"
            raise ValueError(msg)
        _check_columns(row, self.key, what=f"{target}: its key")
        if nullable := [column.name for column in columns(row) if column.name in self.key and column.nullable]:
            msg = f"{target}: its key's columns may not be null, but {nullable} are `| None`"
            raise ValueError(msg)

    @property
    def name(self) -> str:
        if self._name is None:
            msg = "an output is named by its attribute on a job's Outputs class; this one is not on one"
            raise TypeError(msg)
        return self._name

    @property
    def kind(self) -> OutputKind:
        raise NotImplementedError

    @property
    def write_label(self) -> str:
        raise NotImplementedError

    @property
    def publish_key(self) -> str:
        raise NotImplementedError

    @property
    def is_manual(self) -> bool:
        return False

    def asset(self, name: str | None = None) -> Asset:
        raise NotImplementedError

    def __set_name__(self, owner: type, name: str) -> None:
        if not NAME.match(name):
            msg = f"{owner.__qualname__}.{name}: an output's name is lower-case letters, digits and underscores"
            raise TypeError(msg)
        self._name = name

    @overload
    def __get__(self, instance: None, owner: type) -> Self: ...
    @overload
    def __get__(self, instance: Outputs, owner: type) -> pd.DataFrame: ...
    @overload
    def __get__(self, instance: object, owner: type) -> Self: ...
    def __get__(self, instance: object, owner: type) -> Self | pd.DataFrame:
        if not isinstance(instance, Outputs):
            return self
        value = instance.values[self.name]  # noqa: PD011 -- Outputs.values is a mapping
        if not isinstance(value, pd.DataFrame):
            msg = f"{self.name} holds a {type(value).__name__}, not a DataFrame"
            raise TypeError(msg)
        return value


class Table[V: (pd.DataFrame, Changes)]:
    """A table in a SQL destination, or a `parquet-table` in dev. On an `Outputs` instance its value is the frame the
    transform returned, or for `Manual()`, the `Changes`. Not an `Output` subclass only so that its value's type can
    follow its write mode; it carries an `Output` as `output`."""

    @overload
    def __init__(self: Table[Changes], row: type[Row], *, destination: str, table: str, write: Manual, key: tuple[str, ...] | None = None) -> None: ...
    @overload
    def __init__(self: Table[pd.DataFrame], row: type[Row], *, destination: str, table: str, write: FrameWrite, key: tuple[str, ...] | None = None) -> None: ...
    def __init__(self, row: type[Row], *, destination: str, table: str, write: Write, key: tuple[str, ...] | None = None) -> None:
        if not TABLE_NAME.match(table):
            msg = f"{table}: a table is TABLE or SCHEMA.TABLE, letters, digits, underscores and $, never quoted"
            raise ValueError(msg)
        self.output = TableOutput(row, destination=destination, table=table, write=write, key=key)

    def __set_name__(self, owner: type, name: str) -> None:
        self.output.__set_name__(owner, name)

    @overload
    def __get__(self, instance: None, owner: type) -> Self: ...
    @overload
    def __get__(self, instance: Outputs, owner: type) -> V: ...
    @overload
    def __get__(self, instance: object, owner: type) -> Self: ...
    def __get__(self, instance: object, owner: type) -> Self | V:
        if not isinstance(instance, Outputs):
            return self
        return instance.values[self.output.name]  # noqa: PD011 # ty: ignore[invalid-explicit-return] -- Outputs.__init__ checked it is the mode's type


class TableOutput(Output):
    def __init__(self, row: type[Row], *, destination: str, table: str, write: Write, key: tuple[str, ...] | None) -> None:
        super().__init__(row, destination=destination, target=table, key=key, rerun_safe=not isinstance(write, Append | Manual))
        self.table = table
        self.write = write
        match write:
            case Upsert() | InsertNew() if not self.key:
                msg = f"{table}: {type(write).__name__}() matches rows by the table's key: give key=('id', ...)"
                raise ValueError(msg)
            case ReplaceWhere(interval=interval, matching=matching):
                found = {column.name: column for column in columns(row)}
                if interval is not None and (interval not in found or found[interval].kind not in {"date", "datetime"}):
                    msg = f"{table}: ReplaceWhere(date/interval={interval!r}) needs a date or datetime column of {row.__name__}"
                    raise ValueError(msg)
                _check_columns(row, matching, what=f"{table}: ReplaceWhere(matching=...)")
                if nullable := [name for name in matching if found[name].nullable]:
                    msg = f"{table}: ReplaceWhere(matching=...) columns may not be null, since null matches nothing: {nullable}"
                    raise ValueError(msg)
            case _:
                pass

    @property
    @override
    def kind(self) -> OutputKind:
        return "table"

    @property
    @override
    def write_label(self) -> str:
        return type(self.write).__name__

    @property
    @override
    def publish_key(self) -> str:
        return self.destination

    @property
    @override
    def is_manual(self) -> bool:
        return isinstance(self.write, Manual)

    @override
    def asset(self, name: str | None = None) -> Asset:
        del name
        return Asset.table(self.destination, self.table)


class FileSink(Output):
    """A file under a `file` destination's root: `.parquet`, `.csv`, `.json`, `.jsonl` or `.xlsx`, by its suffix,
    written atomically. `path` may format the scope, as `valuations/{as_of_date}.csv`. `Replace()` rewrites the file;
    `Append()` adds the run's rows (not to `.xlsx`), and refuses a second publish of an interval unless `--again`.
    Excel keeps no zone, so a datetime is written as the wall time of its column's `Zone`."""

    def __init__(self, row: type[Row], *, destination: str, path: str, write: FileWrite, key: tuple[str, ...] | None = None) -> None:
        super().__init__(row, destination=destination, target=path, key=key, rerun_safe=isinstance(write, Replace))
        if not isinstance(write, Append | Replace):
            msg = f"{path}: a FileSink is written with Replace() or Append(), not {write!r}"
            raise TypeError(msg)
        suffix = next((suffix for suffix in FILE_SUFFIXES if path.lower().endswith(suffix)), None)
        if suffix is None:
            msg = f"{path}: a FileSink writes {', '.join(FILE_SUFFIXES)}, by the path's suffix"
            raise ValueError(msg)
        if suffix == ".xlsx" and isinstance(write, Append):
            msg = f"{path}: Append() cannot add to a workbook; write .xlsx with Replace(), or append to .csv or .parquet"
            raise ValueError(msg)
        if path.startswith(("/", "\\")) or "://" in path or _WINDOWS_DRIVE.match(path) or ".." in re.split(r"[/\\]", path):
            msg = f"{path}: a FileSink's path is relative to its destination's root"
            raise ValueError(msg)
        self.path = path
        self.write = write

    @property
    @override
    def kind(self) -> OutputKind:
        return "file"

    @property
    @override
    def write_label(self) -> str:
        return type(self.write).__name__

    @property
    @override
    def publish_key(self) -> str:
        return f"file:{self.name}"

    @override
    def asset(self, name: str | None = None) -> Asset:
        return Asset.file(self.destination, self.path, fallback_name=name or self._name)


class HttpSink(Output):
    """Records POSTed to `path` under an `http` destination's base URL, `batch_size` at a time (all at once without
    one), as a JSON list, or as `format_body(records)` returns. `idempotent` says whether the endpoint applies a
    request sent twice once: only then is a failed request retried, or a partial publish resumed without `--force`.
    No request is sent for no rows."""

    def __init__(  # noqa: PLR0913 -- every option is a keyword
        self,
        row: type[Row],
        *,
        destination: str,
        path: str,
        idempotent: bool,
        batch_size: int | None = None,
        format_body: Callable[[list[dict[str, object]]], object] | None = None,
        key: tuple[str, ...] | None = None,
    ) -> None:
        super().__init__(row, destination=destination, target=path, key=key, rerun_safe=idempotent)
        if not isinstance(idempotent, bool):
            msg = f"{path}: idempotent is True or False: say whether the endpoint applies a request sent twice once"
            raise TypeError(msg)
        if batch_size is not None and batch_size < 1:
            msg = f"{path}: batch_size is at least 1"
            raise ValueError(msg)
        self.path = path
        self.idempotent = idempotent
        self.batch_size = batch_size
        self.format_body = format_body

    @property
    @override
    def kind(self) -> OutputKind:
        return "http"

    @property
    @override
    def write_label(self) -> str:
        return "idempotent" if self.idempotent else "not idempotent"

    @property
    @override
    def publish_key(self) -> str:
        return f"http:{self.name}"

    @override
    def asset(self, name: str | None = None) -> Asset:
        return Asset.http(self.destination, self.path, fallback_name=name or self._name)


def _check_columns(row: type[Row], names: tuple[str, ...], *, what: str) -> None:
    declared = [column.name for column in columns(row)]
    if unknown := [name for name in names if name not in declared]:
        msg = f"{what} names columns {row.__name__} does not have: {unknown}"
        raise ValueError(msg)


type Declared = Table[pd.DataFrame] | Table[Changes] | FileSink | HttpSink


def output_of(declared: Declared) -> Output:
    return declared.output if isinstance(declared, Table) else declared


class Outputs:
    """Base for a job's `Outputs`: each class attribute that is a `Table`, `FileSink` or `HttpSink` is one the job
    writes, published in the order declared. The transform returns an instance with every output, by name:
    `Outputs(positions=frame)`."""

    def __init__(self, **values: pd.DataFrame | Changes) -> None:
        declared = self.declared()
        if missing := [name for name in declared if name not in values]:
            msg = f"{type(self).__qualname__} is missing outputs {missing}: give every output it declares"
            raise TypeError(msg)
        if unknown := sorted(set(values) - set(declared)):
            msg = f"{type(self).__qualname__} declares no outputs named {unknown}; it declares {list(declared)}"
            raise TypeError(msg)
        for name, output in declared.items():
            expected = Changes if output.is_manual else pd.DataFrame
            if not isinstance(values[name], expected):
                mode = f"{output.write_label}()" if isinstance(output, TableOutput) else type(output).__name__
                msg = f"{name} is written with {mode}, so its value is a {expected.__name__}, not a {type(values[name]).__name__}"
                raise TypeError(msg)
        self.values: Mapping[str, pd.DataFrame | Changes] = values

    @classmethod
    def declared(cls) -> dict[str, Output]:
        """Every output, in the order declared, which is the order non-table outputs publish in."""
        found: dict[str, Output] = {}
        for klass in reversed(cls.__mro__):
            for value in vars(klass).values():
                if isinstance(value, Table | FileSink | HttpSink):
                    output = output_of(value)
                    found[output.name] = output
        return found
