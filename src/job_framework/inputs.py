"""What a job reads. Each input is a `fi_core.data.Dataset`, declared once as a class attribute of the job's `Inputs`,
whose attribute names it: on the class it is the declaration, and on an instance its frame, so `inputs.trades` is a
`DataFrame` that ty checks and editors complete.

`Query`, `File`, `Http` and `Fetch` are thin factories over `Dataset`:

| Factory | Reads |
|---|---|
| `Query(row, source=, sql=)` | a SQL source: `sql` is a `.sql` file beside the job, or inline SQL |
| `File(row, path=)` | `.parquet`, `.csv`, `.json` or `.jsonl`, beside the job or under a file source's root |
| `Http(row, source=, path=)` | a JSON API: params, a POST body, the records' path, pagination |
| `Fetch(row, source=, using=)` | a load-phase function of a `FetchContext`, for an API `Http` cannot describe |

Every input says what no rows means, `empty="not_ready"` (the data has not landed: exit 3), `"error"` (exit 5) or
`"allow"`, since an empty feed and a quiet day look the same. A query binds the run's scope by name (`as_of_date`,
`interval_start`, `interval_end`) and the needs `.given(...)` fills, never a param: a replay with other params reads
the same snapshot. One input can read another's values, as an API called with a table's ids:

    class Inputs(jf.Inputs):
        positions = jf.Query(Position, source="warehouse", sql="sql/positions.sql", empty="not_ready")
        prices = jf.Http(Price, source="pricing_api", path="/v1/prices", needs={"ids": list[str]}, empty="not_ready").given(ids=positions["security_id"])

A declaration opens nothing, so job code can import it."""

import inspect
from collections.abc import Callable, Mapping
from dataclasses import replace
from datetime import date
from pathlib import Path
from typing import Literal, override

import pandas as pd
from fi_core.data import Cursor, Dataset, Empty, FetchFn, NextLink, Provider, Row
from fi_core.data import Http as HttpQuery

from job_framework.interval import Interval

type Extra = Literal["forbid", "ignore"]
type OnInvalid = Literal["fail", "drop"]
type Check = Callable[[pd.DataFrame], None]


def _caller_folder() -> Path:
    """The folder of the module that called the factory that called this: where a job's relative paths start."""
    frame = inspect.currentframe()
    caller = frame.f_back.f_back if frame is not None and frame.f_back is not None else None
    found = caller.f_globals.get("__file__") if caller is not None else None
    return Path(str(found)).resolve().parent if found is not None else Path.cwd()


def _dataset(  # noqa: PLR0913 -- the keywords every factory shares, passed through
    row: type[Row],
    source: str,
    query: str | Path | HttpQuery | FetchFn,
    *,
    empty: Empty,
    rename: Mapping[str, str],
    key: tuple[str, ...],
    needs: Mapping[str, object],
    extra_columns: Extra,
    on_invalid: OnInvalid,
    max_invalid: float,
    check: Check | None,
    batch_size: int | None,
    timeout: float | None,
    max_rows: int | None,
) -> Dataset:
    common = {
        "key": key, "needs": dict(needs), "empty": empty, "extra_columns": extra_columns, "on_invalid": on_invalid, "max_invalid": max_invalid,
        "check": check, "batch_size": batch_size, "timeout": timeout, "max_rows": max_rows,
    }  # fmt: skip
    if rename:
        return Dataset("", row, providers={source: Provider(source, query, rename=dict(rename))}, **common)  # ty: ignore[invalid-argument-type] -- each value has its keyword's type
    return Dataset("", row, source=source, query=query, **common)  # ty: ignore[invalid-argument-type] -- each value has its keyword's type


def Query(  # noqa: N802, PLR0913 -- a factory named as the declaration it makes; every option is a keyword
    row: type[Row],
    *,
    source: str,
    sql: str | Path,
    empty: Empty,
    key: tuple[str, ...] = (),
    needs: Mapping[str, object] | None = None,
    extra_columns: Extra = "forbid",
    on_invalid: OnInvalid = "fail",
    max_invalid: float = 0.01,
    check: Check | None = None,
    batch_size: int | None = None,
    timeout: float | None = None,
    max_rows: int | None = None,
) -> Dataset:
    """Rows a SQL source selects. `sql` ending in `.sql` is a file, relative to the module that declares it; any other
    text is the SQL itself. It binds by name in the database's own style: `%(as_of_date)s` in SQL Server,
    `:as_of_date` in Oracle. A column the row does not declare is refused (`extra_columns="ignore"` for a wide view)."""
    query: str | Path = sql
    if isinstance(sql, Path) or sql.strip().lower().endswith(".sql"):
        path = Path(sql)
        query = path if path.is_absolute() else _caller_folder() / path
    return _dataset(
        row, source, query, empty=empty, rename={}, key=key, needs=needs or {}, extra_columns=extra_columns, on_invalid=on_invalid,
        max_invalid=max_invalid, check=check, batch_size=batch_size, timeout=timeout, max_rows=max_rows,
    )  # fmt: skip


def File(  # noqa: N802, PLR0913 -- a factory named as the declaration it makes; every option is a keyword
    row: type[Row],
    *,
    path: str,
    empty: Empty,
    source: str = "file",
    key: tuple[str, ...] = (),
    rename: Mapping[str, str] | None = None,
    extra_columns: Extra = "ignore",
    on_invalid: OnInvalid = "fail",
    max_invalid: float = 0.01,
    check: Check | None = None,
) -> Dataset:
    """A `.parquet`, `.csv`, `.json` or `.jsonl` file. From the `file` source, a relative path is the declaring
    module's; from a file source the environment defines, its root's. `{as_of_date}` in it is the run's date, and a
    dated file that has not landed is not ready (exit 3)."""
    query = path
    if source == "file" and "://" not in path and not Path(path).is_absolute():
        query = str(_caller_folder() / path)
    return _dataset(
        row, source, query, empty=empty, rename=rename or {}, key=key, needs={}, extra_columns=extra_columns, on_invalid=on_invalid,
        max_invalid=max_invalid, check=check, batch_size=None, timeout=None, max_rows=None,
    )  # fmt: skip


def Http(  # noqa: N802, PLR0913 -- a factory named as the declaration it makes; every option is a keyword
    row: type[Row],
    *,
    source: str,
    path: str,
    empty: Empty,
    method: Literal["GET", "POST"] = "GET",
    params: Mapping[str, str] | None = None,
    body: object | None = None,
    records_path: str | None = None,
    paginate: NextLink | Cursor | None = None,
    max_pages: int = 1000,
    on_404: Literal["error", "not_ready", "empty"] = "error",
    rename: Mapping[str, str] | None = None,
    key: tuple[str, ...] = (),
    needs: Mapping[str, object] | None = None,
    extra_columns: Extra = "ignore",
    on_invalid: OnInvalid = "fail",
    max_invalid: float = 0.01,
    check: Check | None = None,
    batch_size: int | None = None,
    timeout: float | None = None,
    max_rows: int | None = None,
) -> Dataset:
    """Records from a JSON API that an `http` source names. `path`, `params` and `body` may name binds, as
    `{as_of_date}` or a need; `records_path` is the dot-path of the records in each response; `rename` maps a
    response's field, by dot-path, to a column, as `{"quote.close": "price"}`. Numbers with a point read as exact
    decimals; fields the row does not declare are ignored, and an absent nullable field is null."""
    query = HttpQuery(path, method=method, params=dict(params or {}), body=body, records_path=records_path, paginate=paginate, max_pages=max_pages, on_404=on_404)
    return _dataset(
        row, source, query, empty=empty, rename=rename or {}, key=key, needs=needs or {}, extra_columns=extra_columns, on_invalid=on_invalid,
        max_invalid=max_invalid, check=check, batch_size=batch_size, timeout=timeout, max_rows=max_rows,
    )  # fmt: skip


def Fetch(  # noqa: N802, PLR0913 -- a factory named as the declaration it makes; every option is a keyword
    row: type[Row],
    *,
    source: str,
    using: FetchFn,
    empty: Empty,
    rename: Mapping[str, str] | None = None,
    key: tuple[str, ...] = (),
    needs: Mapping[str, object] | None = None,
    extra_columns: Extra = "ignore",
    on_invalid: OnInvalid = "fail",
    max_invalid: float = 0.01,
    check: Check | None = None,
    batch_size: int | None = None,
    timeout: float | None = None,
) -> Dataset:
    """Rows `using(ctx)` returns, for an API `Http` cannot describe: `ctx.http` is the source's client (its base URL,
    sign-in, timeout and retries from the environment) and `ctx.binds` the run's scope and this input's filled needs.
    It runs while loading, never in the transform, and its rows are saved and replayed like any input's."""
    return _dataset(
        row, source, using, empty=empty, rename=rename or {}, key=key, needs=needs or {}, extra_columns=extra_columns, on_invalid=on_invalid,
        max_invalid=max_invalid, check=check, batch_size=batch_size, timeout=timeout, max_rows=None,
    )  # fmt: skip


class _Naming(dict[str, object]):
    """A class body's namespace that names each dataset as it is assigned, so a later line can read its columns, as
    `.given(ids=positions["security_id"])`, before the class exists."""

    @override
    def __setitem__(self, key: str, value: object) -> None:
        if isinstance(value, Dataset):
            if not value.name:
                object.__setattr__(value, "name", key)
            elif value.name != key:
                value = replace(value, name=key)
        super().__setitem__(key, value)


class _InputsType(type):
    @classmethod
    @override
    def __prepare__(cls, name: str, bases: tuple[type, ...], /, **kwds: object) -> dict[str, object]:
        return _Naming()


class Inputs(metaclass=_InputsType):
    """Base for a job's `Inputs`: each class attribute that is a `Dataset` is one the job reads. An instance holds the
    loaded frames, by name, and the run's scope."""

    def __init__(self, frames: Mapping[str, pd.DataFrame], *, interval: Interval | None = None) -> None:
        declared = self.declared()
        if missing := sorted(set(declared) - set(frames)):
            msg = f"{type(self).__qualname__} has no frames for {missing}"
            raise TypeError(msg)
        self.frames: Mapping[str, pd.DataFrame] = {name: frames[name] for name in declared}
        self.interval = interval

    @property
    def as_of_date(self) -> date | None:
        """The run's date, for a one-day run; None for a run over another span, or none."""
        return self.interval.as_of_date if self.interval is not None else None

    @classmethod
    def declared(cls) -> dict[str, Dataset]:
        return {value.name: value for klass in reversed(cls.__mro__) for value in vars(klass).values() if isinstance(value, Dataset)}
