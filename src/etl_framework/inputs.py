"""What a job reads: `Query`, rows a SQL file selects from a database, and `File`, a Parquet or CSV file. Each is
declared once, as a class attribute of the job's `Inputs`, whose attribute names the dataset: on the class it is the
declaration, and on an instance the frame, so `inputs.trades` is a `DataFrame` that ty checks and editors complete.

A declaration opens nothing, so job code can import it. Paths are relative to the file that declares them. A query
binds only the run's interval, as `interval_start` and `interval_end`, never a param: a replay with other params reads the same
snapshot. Each declares what an empty result means, `empty="fail"` or `empty="allow"`, because an empty feed that has
not landed yet and a day with nothing to report look the same."""

import inspect
from collections.abc import Mapping
from pathlib import Path
from typing import Literal, Self, overload, override

import pandas as pd

from etl_framework.interval import Interval
from etl_framework.rows import IDENTIFIER, Row

type Empty = Literal["fail", "allow"]


class Dataset:
    """A declared input, named by its attribute on the job's `Inputs`."""

    row: type[Row]
    empty: Empty
    base: Path
    """The folder of the file that declares it, which its path is relative to."""

    def __init__(self, row: type[Row], *, empty: Empty, base: Path) -> None:
        self.row = row
        self.empty = empty
        self.base = base
        self._name: str | None = None

    @property
    def name(self) -> str:
        if self._name is None:
            msg = "a dataset is named by its attribute on a job's Inputs class; this one is not on one"
            raise TypeError(msg)
        return self._name

    def __set_name__(self, owner: type, name: str) -> None:
        if not IDENTIFIER.match(name):
            msg = f"{owner.__qualname__}.{name}: a dataset's name is lower-case letters, digits and underscores"
            raise TypeError(msg)
        if self._name not in {None, name}:
            msg = f"{owner.__qualname__}.{name} is already declared as {self._name!r}: declare each dataset once per name"
            raise TypeError(msg)
        self._name = name

    @overload
    def __get__(self, instance: None, owner: type) -> Self: ...
    @overload
    def __get__(self, instance: Inputs, owner: type) -> pd.DataFrame: ...
    def __get__(self, instance: Inputs | None, owner: type) -> Self | pd.DataFrame:
        if instance is None:
            return self
        return instance.frames[self.name]

    def describe(self) -> str:
        raise NotImplementedError


class Query(Dataset):
    """Rows that a SQL file, in the database's own dialect, selects from a named database: `:interval_start` and
    `:interval_end` bind the interval in Oracle, `%(interval_start)s` and `%(interval_end)s` in SQL Server."""

    def __init__(self, row: type[Row], *, database: str, sql: str, empty: Empty) -> None:
        super().__init__(row, empty=empty, base=_caller_folder())
        if not IDENTIFIER.match(database):
            msg = f"database {database!r}: a database's name is lower-case letters, digits and underscores, as in ETL_DATABASES__{database.upper()}__KIND"
            raise ValueError(msg)
        self.database = database
        self.sql = sql

    @property
    def path(self) -> Path:
        return self.base / self.sql

    def text(self) -> str:
        return self.path.read_text(encoding="utf-8")

    @override
    def describe(self) -> str:
        return f"{self.database}: {self.sql}"


class File(Dataset):
    """A Parquet or CSV file, by path or URL. `{start}` and `{end}` in the path format the interval's ends, as
    `rates/{start:%Y-%m-%d}.csv`. A CSV's values are text, which the row converts, so `001234` stays a string where
    the row says so; an empty field is null."""

    def __init__(self, row: type[Row], *, path: str, empty: Empty, source: str | None = None) -> None:
        super().__init__(row, empty=empty, base=_caller_folder())
        if not path.endswith((".csv", ".parquet")):
            msg = f"{path}: a file dataset is .csv or .parquet"
            raise ValueError(msg)
        if source is not None and not IDENTIFIER.match(source):
            msg = f"source {source!r}: a source's name is lower-case letters, digits and underscores"
            raise ValueError(msg)
        self.path = path
        self.source = source

    def location(self, interval: Interval | None, *, root: str | None = None) -> str:
        """The path for a run: absolute, or a URL."""
        path = self.path
        if "{" in path:
            if interval is None:
                msg = f"{path} formats the interval, and this run has none: give it one"
                raise ValueError(msg)
            path = path.format(start=interval.start, end=interval.end)
        if "://" in path:
            return path
        if root is not None:
            return f"{root.rstrip('/')}/{path.lstrip('/')}"
        return str(self.base / path)

    @override
    def describe(self) -> str:
        prefix = f"file:{self.source}" if self.source is not None else "file"
        return f"{prefix}: {self.path}"


class Http(Dataset):
    """Rows fetched from a JSON HTTP/REST endpoint configured as a named source in `environments.toml`. `{start}` and
    `{end}` in `path` format the interval's ends; query `params` may also format `{start}` and `{end}`."""

    def __init__(  # noqa: PLR0913 -- dataset declaration keywords
        self, row: type[Row], *, source: str, path: str, empty: Empty, method: Literal["GET", "POST"] = "GET", params: Mapping[str, str] | None = None, records_path: str | None = None
    ) -> None:
        super().__init__(row, empty=empty, base=_caller_folder())
        if not IDENTIFIER.match(source):
            msg = f"source {source!r}: a source's name is lower-case letters, digits and underscores"
            raise ValueError(msg)
        self.source = source
        self.path = path
        self.method = method
        self.params = dict(params or {})
        self.records_path = records_path

    def resolve_path(self, interval: Interval | None) -> str:
        if "{" not in self.path:
            return self.path
        if interval is None:
            msg = f"{self.path} formats the interval, and this run has none: give it one"
            raise ValueError(msg)
        return self.path.format(start=interval.start, end=interval.end)

    def resolve_params(self, interval: Interval | None) -> dict[str, str]:
        resolved: dict[str, str] = {}
        for key, value in self.params.items():
            if "{" in value:
                if interval is None:
                    msg = f"{self.path} param {key!r} formats the interval, and this run has none: give it one"
                    raise ValueError(msg)
                resolved[key] = value.format(start=interval.start, end=interval.end)
            else:
                resolved[key] = value
        return resolved

    @override
    def describe(self) -> str:
        return f"http:{self.source}: {self.method} {self.path}"


def _caller_folder() -> Path:
    """The folder of the module that declares the dataset, in a class body or at module level: two frames up, past
    `Query.__init__` or `File.__init__`."""
    frame = inspect.currentframe()
    for _ in range(2):
        frame = frame.f_back if frame is not None else None
    file = frame.f_globals.get("__file__") if frame is not None else None
    return Path(file).resolve().parent if isinstance(file, str) else Path.cwd()


class Inputs:
    """Base for a job's `Inputs`. Each class attribute that is a `Query` or a `File` is a dataset the job reads."""

    def __init__(self, frames: Mapping[str, pd.DataFrame], *, interval: Interval | None) -> None:
        self.frames = dict(frames)
        """Each dataset's frame, by its name."""
        self.interval = interval
        """The run's interval, or None for a run without one."""

    @classmethod
    def declared(cls) -> dict[str, Dataset]:
        return {name: value for klass in reversed(cls.__mro__) for name, value in vars(klass).items() if isinstance(value, Dataset)}
