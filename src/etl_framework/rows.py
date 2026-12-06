"""Row schemas and Arrow-backed pandas frames (ADR 0001). A row is a class whose annotations are a table's columns, in
order:

    class Position(etl.Row):
        as_of: date
        account_id: Annotated[str, etl.MaxLength(20)]
        quantity: Annotated[Decimal, etl.Precision(18, 4)]
        updated_at: Annotated[datetime, etl.Zone("UTC")] | None

A column is an `int`, `float`, `Decimal`, `str`, `bool`, `date` or `datetime`, and `| None` when it may be null. A
`Decimal` names its precision and scale, and a `datetime` names the zone its naive values are in, in sources and
destinations alike; in a frame it is always UTC. Nothing is assumed about either.

Frames are `pandas.DataFrame` where float columns are numpy `float64`, every other column is Arrow-backed
(`pd.ArrowDtype`), and no column is `object`. `conform` is the boundary: every frame that enters or leaves a job passes
through it, converting only where nothing is lost and reporting every column it cannot convert."""

import math
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, tzinfo
from decimal import Decimal, InvalidOperation
from types import NoneType, UnionType
from typing import Annotated, ClassVar, Literal, Union, cast, get_args, get_origin, get_type_hints
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import numpy as np
import pandas as pd
import pyarrow as pa

from etl_framework import _arrow
from etl_framework.errors import InvalidData

MAX_PRECISION = 38
"""The most digits a decimal holds in SQL Server and Oracle alike."""
IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]{0,127}$")
"""A column name: lower-case, so it reads the same unquoted in SQL Server and Oracle, and never needs quoting."""

type Kind = Literal["int", "float", "decimal", "str", "bool", "date", "datetime"]
type FrameDtype = pd.ArrowDtype | np.dtype[np.float64]
_KINDS: dict[type, Kind] = {int: "int", float: "float", Decimal: "decimal", str: "str", bool: "bool", date: "date", datetime: "datetime"}
_INT_RE = re.compile(r"^[+-]?\d+$")
_OFFSET_RE = re.compile(r"([+-]\d{2}:?\d{2}|Z)$")


@dataclass(frozen=True)
class MaxLength:
    """The most characters a `str` column holds."""

    chars: int


@dataclass(frozen=True)
class Precision:
    """A `Decimal` column's digits in all, and after the point, as SQL's `DECIMAL(precision, scale)`."""

    precision: int
    scale: int


@dataclass(frozen=True)
class Zone:
    """The IANA time zone a `datetime` column's naive values are in, in its sources and destinations."""

    name: str


@dataclass(frozen=True)
class Column:
    name: str
    kind: Kind
    nullable: bool
    dtype: FrameDtype
    """The column's pandas dtype in a frame: numpy `float64` for floats, `pd.ArrowDtype` for everything else."""
    arrow_type: pa.DataType
    """The column's canonical PyArrow type."""
    max_length: int | None = None
    precision: int | None = None
    scale: int | None = None
    zone: str | None = None


_ARROW_TYPES: dict[Kind, pa.DataType] = {"int": pa.int64(), "float": pa.float64(), "str": pa.string(), "bool": pa.bool_(), "date": pa.date32(), "datetime": pa.timestamp("us", tz="UTC")}


def _frame_dtype(kind: Kind, arrow_type: pa.DataType) -> FrameDtype:
    if kind == "float":
        return np.dtype("float64")
    return pd.ArrowDtype(arrow_type)


class RowError(TypeError):
    """A row class that does not declare its columns as `conform` needs them."""


class Row:
    """Base for a table's columns. Subclass it and annotate one attribute per column; it is never instantiated."""

    columns: ClassVar[tuple[Column, ...]] = ()

    def __init_subclass__(cls) -> None:
        super().__init_subclass__()
        hints = get_type_hints(cls, include_extras=True)
        cls.columns = tuple(_column(cls, name, hint) for name, hint in hints.items() if get_origin(hint) is not ClassVar)
        if not cls.columns:
            msg = f"{cls.__qualname__} declares no columns: annotate one attribute per column"
            raise RowError(msg)

    @classmethod
    def names(cls) -> list[str]:
        return [column.name for column in cls.columns]

    @classmethod
    def column(cls, name: str) -> Column:
        for column in cls.columns:
            if column.name == name:
                return column
        msg = f"{cls.__qualname__} has no column {name!r}; it has {cls.names()}"
        raise KeyError(msg)

    @classmethod
    def schema(cls) -> dict[str, FrameDtype]:
        """Each column's pandas dtype, in column order."""
        return {column.name: column.dtype for column in cls.columns}

    @classmethod
    def arrow_schema(cls) -> pa.Schema:
        """The row's canonical PyArrow schema, preserving precision, scale, UTC timestamps and nullability."""
        return pa.schema([pa.field(column.name, column.arrow_type, nullable=column.nullable) for column in cls.columns])

    @classmethod
    def empty(cls) -> pd.DataFrame:
        return pd.DataFrame({column.name: pd.Series([], dtype=column.dtype, name=column.name) for column in cls.columns})


def _column(row: type, name: str, hint: object) -> Column:
    where = f"{row.__qualname__}.{name}"
    if not IDENTIFIER.match(name):
        msg = f"{where}: a column name is lower-case letters, digits and underscores, starting with a letter or underscore"
        raise RowError(msg)
    nullable = False
    metadata: list[object] = []
    while True:
        if get_origin(hint) is Annotated:
            base, *extra = get_args(hint)
            metadata.extend(extra)
            hint = base
        elif get_origin(hint) in {Union, UnionType}:
            members = [member for member in get_args(hint) if member is not NoneType]
            if len(members) != 1 or len(get_args(hint)) != 2:  # noqa: PLR2004 -- X | None, nothing wider
                msg = f"{where}: a column is one type, or one type `| None`, not {hint}"
                raise RowError(msg)
            nullable, hint = True, members[0]
        else:
            break
    kind = _KINDS.get(hint) if isinstance(hint, type) else None
    if kind is None:
        msg = f"{where}: {hint} is not a column type; use int, float, Decimal, str, bool, date or datetime"
        raise RowError(msg)
    return _with_metadata(where, name, kind, nullable=nullable, metadata=metadata)


def _with_metadata(where: str, name: str, kind: Kind, *, nullable: bool, metadata: list[object]) -> Column:
    max_length = zone = None
    decimal: Precision | None = None
    for item in metadata:
        match item:
            case MaxLength(chars=chars) if kind == "str" and chars >= 1:
                max_length = chars
            case Precision(precision=p, scale=s) if kind == "decimal" and 1 <= p <= MAX_PRECISION and 0 <= s <= p:
                decimal = item
            case Zone(name=zone_name) if kind == "datetime":
                try:
                    ZoneInfo(zone_name)
                except (ZoneInfoNotFoundError, ValueError) as error:
                    msg = f"{where}: {zone_name!r} is not an IANA time zone, such as 'UTC' or 'America/New_York'"
                    raise RowError(msg) from error
                zone = zone_name
            case _:
                msg = f"{where}: {item!r} does not apply to a {kind} column"
                raise RowError(msg)
    if kind == "decimal":
        if decimal is None:
            msg = f"{where}: a Decimal column names its precision and scale, as Annotated[Decimal, etl.Precision(18, 4)]"
            raise RowError(msg)
        arrow_type = pa.decimal128(decimal.precision, decimal.scale)
        return Column(name, kind, nullable, _frame_dtype(kind, arrow_type), arrow_type, precision=decimal.precision, scale=decimal.scale)
    if kind == "datetime" and zone is None:
        msg = f"{where}: a datetime column names the zone its naive values are in, as Annotated[datetime, etl.Zone('UTC')]"
        raise RowError(msg)
    arrow_type = _ARROW_TYPES[kind]
    return Column(name, kind, nullable, _frame_dtype(kind, arrow_type), arrow_type, max_length=max_length, zone=zone)


class SchemaError(InvalidData):
    """A frame that does not match its row: every problem, one per line."""

    def __init__(self, what: str, problems: list[str]) -> None:
        self.problems = problems
        super().__init__(f"{what} does not match its row:\n" + "\n".join(f"  - {problem}" for problem in problems), reasons=tuple(problems))


type Naive = Literal["in_zone", "reject"]
"""What a naive datetime in a frame means: `in_zone`, a value in the column's zone, as a source gives it; `reject`, a
mistake, as in a transform's output, where every datetime is UTC."""


def from_arrow_table(table: pa.Table) -> pd.DataFrame:
    """Convert a PyArrow table to an ADR 0001 pandas DataFrame: numpy `float64` for floats, `pd.ArrowDtype` for every
    other column, and no `object` columns."""
    columns: dict[str, pd.Series] = {}
    for field in table.schema:
        col = table.column(field.name)
        if pa.types.is_floating(field.type):
            arr = _arrow.cast_array(col, pa.float64())
            columns[field.name] = pd.Series(arr.to_numpy(zero_copy_only=False).astype("float64", copy=False), dtype=np.dtype("float64"), name=field.name)
        else:
            columns[field.name] = pd.Series(col, dtype=pd.ArrowDtype(field.type), name=field.name)
    return pd.DataFrame(columns)


def to_arrow_table(frame: pd.DataFrame) -> pa.Table:
    """Convert a conformed pandas DataFrame to a PyArrow table without index columns."""
    return pa.Table.from_pandas(frame, preserve_index=False)


def conform(frame: pd.DataFrame, row: type[Row], *, what: str, naive: Naive) -> pd.DataFrame:
    """`frame` with exactly `row`'s columns, in order and of its types, or `SchemaError` naming every column that is
    missing, extra, not convertible without loss, null where it may not be, or too long. Column names match without
    regard to case, since Oracle reports them in upper case."""
    return conform_columns(frame, row.columns, what=what, naive=naive)


def conform_columns(frame: pd.DataFrame, columns: Sequence[Column], *, what: str, naive: Naive) -> pd.DataFrame:
    """`conform`, for some of a row's columns: those a delete matches on."""
    by_name = {str(name).lower(): name for name in frame.columns}
    names = [column.name for column in columns]
    problems: list[str] = []
    if extra := sorted(set(by_name) - set(names)):
        problems.append(f"columns the row does not declare: {', '.join(extra)}")
    if missing := [name for name in names if name not in by_name]:
        problems.append(f"missing columns: {', '.join(missing)}")
    if problems:
        raise SchemaError(what, problems)
    converted: dict[str, pd.Series] = {}
    for column in columns:
        raw = frame[by_name[column.name]].reset_index(drop=True)
        raw.name = column.name
        series, problem = _convert(raw, column, naive)
        if problem is not None:
            problems.append(f"{column.name}: {problem}")
            continue
        problems.extend(f"{column.name}: {found}" for found in _invalid(series, column))
        converted[column.name] = series
    if problems:
        raise SchemaError(what, problems)
    return pd.DataFrame(converted)


def _series_from_arrow(array: pa.Array | pa.ChunkedArray, column: Column) -> pd.Series:
    if column.kind == "float":
        casted = _arrow.cast_array(array, pa.float64())
        return pd.Series(casted.to_numpy(zero_copy_only=False).astype("float64", copy=False), dtype=np.dtype("float64"), name=column.name)
    return pd.Series(array, dtype=column.dtype, name=column.name)


def _all_null(length: int, column: Column) -> pd.Series:
    if column.kind == "float":
        return pd.Series(np.full(length, np.nan, dtype=np.float64), dtype=np.dtype("float64"), name=column.name)
    return pd.Series(pa.nulls(length, type=column.arrow_type), dtype=column.dtype, name=column.name)


def _convert(series: pd.Series, column: Column, naive: Naive) -> tuple[pd.Series, str | None]:  # noqa: PLR0911 -- one return per source dtype family
    """The series as the column's type, or why it cannot be converted without loss."""
    if series.dtype == column.dtype:
        return series, None
    length = len(series)
    if length == 0:
        return _all_null(0, column), None
    if isinstance(series.dtype, pd.ArrowDtype) and pa.types.is_null(series.dtype.pyarrow_dtype):
        return _all_null(length, column), None
    if series.dtype == object:
        return _convert_object(series, column, naive)
    if _is_string_dtype(series.dtype):
        values = [_normalize_str(item) for item in series.tolist()]
        return _PARSERS[column.kind](values, column)
    try:
        array = _to_arrow_array(series)
    except (pa.ArrowInvalid, pa.ArrowTypeError, TypeError, ValueError) as error:
        return series, _first_line(error)
    if pa.types.is_null(array.type):
        return _all_null(length, column), None
    try:
        return _CONVERTERS[column.kind](array, column, naive)
    except (pa.ArrowInvalid, pa.ArrowTypeError, ValueError) as error:
        return series, _first_line(error)


def _is_string_dtype(dtype: object) -> bool:
    if isinstance(dtype, pd.ArrowDtype):
        return bool(pa.types.is_string(dtype.pyarrow_dtype) or pa.types.is_large_string(dtype.pyarrow_dtype) or pa.types.is_string_view(dtype.pyarrow_dtype))
    return isinstance(dtype, pd.StringDtype)


def _normalize_str(item: object) -> str | None:
    if item is None or item is pd.NA:
        return None
    if isinstance(item, float) and math.isnan(item):
        return None
    text = str(item)
    return None if text == "" else text


def _to_arrow_array(series: pd.Series) -> pa.Array | pa.ChunkedArray:
    if isinstance(series.dtype, pd.ArrowDtype):
        return pa.array(series.array, type=series.dtype.pyarrow_dtype)
    return pa.Array.from_pandas(series)


def _convert_object(series: pd.Series, column: Column, naive: Naive) -> tuple[pd.Series, str | None]:  # noqa: PLR0911 -- handles every Python scalar family without loss
    """Convert an `object` series (such as Python `Decimal`, `date`, `datetime`, or `str` scalars) without loss."""
    raw = series.tolist()
    non_null = [value for value in raw if not _is_missing(value)]
    if not non_null:
        return _all_null(len(raw), column), None
    if all(isinstance(value, str) for value in non_null):
        return _PARSERS[column.kind]([_normalize_str(value) for value in raw], column)
    if column.kind == "decimal":
        return _object_to_decimal(raw, column)
    if column.kind == "int":
        return _object_to_int(raw, column)
    if column.kind == "float":
        return _object_to_float(raw, column)
    if column.kind == "bool":
        return _object_to_bool(raw, column)
    if column.kind == "date":
        return _object_to_date(raw, column)
    if column.kind == "datetime":
        return _object_to_datetime(raw, column, naive)
    kinds = sorted({type(value).__name__ for value in non_null})
    return series, f"object ({', '.join(kinds)}) cannot become {column.dtype}"


def _is_missing(value: object) -> bool:
    if value is None or value is pd.NA or value is pd.NaT:
        return True
    return isinstance(value, float) and math.isnan(value)


def _object_to_decimal(raw: list[object], column: Column) -> tuple[pd.Series, str | None]:
    precision, scale = column.precision, column.scale
    if precision is None or scale is None:  # pragma: no cover -- guaranteed for decimal columns
        msg = f"{column.name} lacks precision or scale"
        raise AssertionError(msg)
    quant = Decimal(10) ** -scale
    limit = Decimal(10) ** (precision - scale)
    out: list[Decimal | None] = []
    lost = 0
    for value in raw:
        if value is None or value is pd.NA:
            out.append(None)
            continue
        if isinstance(value, float):
            if not math.isfinite(value):
                return pd.Series(raw, name=column.name), "NaN or infinite values"
            return pd.Series(raw, name=column.name), f"float is inexact: convert it to {column.dtype} in the transform, rounding as the data needs"
        if isinstance(value, bool) or not isinstance(value, int | Decimal):
            return pd.Series(raw, name=column.name), f"{type(value).__name__} cannot become {column.dtype}"
        dec = Decimal(value) if isinstance(value, int) else value
        if not dec.is_finite():
            return pd.Series(raw, name=column.name), "NaN or infinite values"
        try:
            rounded = dec.quantize(quant)
        except InvalidOperation:
            lost += 1
            out.append(None)
            continue
        if rounded != dec or abs(rounded) >= limit:
            lost += 1
            out.append(None)
        else:
            out.append(rounded)
    if lost:
        return pd.Series(raw, name=column.name), f"{lost} of {len(raw)} values change when stored as {column.arrow_type}"
    return _series_from_arrow(pa.array(out, type=column.arrow_type), column), None


def _object_to_int(raw: list[object], column: Column) -> tuple[pd.Series, str | None]:
    out: list[int | None] = []
    lost = 0
    for value in raw:
        if value is None or value is pd.NA:
            out.append(None)
            continue
        parsed, error = _scalar_to_int(value, column)
        if error is not None:
            return pd.Series(raw, name=column.name), error
        if parsed is None:
            lost += 1
        out.append(parsed)
    if lost:
        return pd.Series(raw, name=column.name), f"{lost} of {len(raw)} values change when stored as {column.arrow_type}"
    return _series_from_arrow(pa.array(out, type=column.arrow_type), column), None


def _scalar_to_int(value: object, column: Column) -> tuple[int | None, str | None]:
    if isinstance(value, float):
        reason = "NaN or infinite values" if not math.isfinite(value) else f"float is inexact: convert it to {column.dtype} in the transform, rounding as the data needs"
        return None, reason
    if isinstance(value, bool):
        return None, f"bool cannot become {column.dtype}"
    if isinstance(value, Decimal):
        if not value.is_finite():
            return None, "NaN or infinite values"
        as_int = int(value)
        return (as_int, None) if Decimal(as_int) == value and -(2**63) <= as_int < 2**63 else (None, None)
    if isinstance(value, int):
        return (value, None) if -(2**63) <= value < 2**63 else (None, None)
    return None, f"{type(value).__name__} cannot become {column.dtype}"


def _object_to_float(raw: list[object], column: Column) -> tuple[pd.Series, str | None]:
    out: list[float] = []
    for value in raw:
        if value is None or value is pd.NA:
            out.append(float("nan"))
            continue
        if isinstance(value, bool) or not isinstance(value, int | float | Decimal):
            return pd.Series(raw, name=column.name), f"{type(value).__name__} cannot become {column.dtype}"
        as_float = float(value)
        if not math.isfinite(as_float):
            return pd.Series(raw, name=column.name), "NaN or infinite values"
        out.append(as_float)
    return pd.Series(np.array(out, dtype=np.float64), dtype=np.dtype("float64"), name=column.name), None


def _object_to_bool(raw: list[object], column: Column) -> tuple[pd.Series, str | None]:
    out: list[bool | None] = []
    for value in raw:
        if value is None or value is pd.NA:
            out.append(None)
        elif isinstance(value, bool):
            out.append(value)
        elif isinstance(value, int) and value in {0, 1}:
            out.append(bool(value))
        else:
            return pd.Series(raw, name=column.name), f"{type(value).__name__} values other than bool, 0 and 1 are not booleans"
    return _series_from_arrow(pa.array(out, type=column.arrow_type), column), None


def _object_to_date(raw: list[object], column: Column) -> tuple[pd.Series, str | None]:
    out: list[date | None] = []
    for value in raw:
        if value is None or value is pd.NA or value is pd.NaT:
            out.append(None)
        elif isinstance(value, datetime):
            if (value.hour, value.minute, value.second, value.microsecond) != (0, 0, 0, 0):
                return pd.Series(raw, name=column.name), "datetimes with a time of day are not dates"
            out.append(value.date())
        elif isinstance(value, date):
            out.append(value)
        else:
            return pd.Series(raw, name=column.name), f"{type(value).__name__} cannot become {column.dtype}"
    return _series_from_arrow(pa.array(out, type=column.arrow_type), column), None


def _object_to_datetime(raw: list[object], column: Column, naive: Naive) -> tuple[pd.Series, str | None]:
    out: list[datetime | None] = []
    zone_info = ZoneInfo(column.zone) if column.zone is not None else UTC
    for value in raw:
        if value is None or value is pd.NA or value is pd.NaT:
            out.append(None)
            continue
        moment = value.to_pydatetime() if isinstance(value, pd.Timestamp) else value
        if not isinstance(moment, datetime):
            return pd.Series(raw, name=column.name), f"{type(moment).__name__} is not a datetime"
        if moment.tzinfo is not None:
            out.append(moment.astimezone(UTC))
        elif naive == "reject":
            return pd.Series(raw, name=column.name), f"naive datetimes: give them a zone, as .dt.tz_localize({column.zone!r}), or convert them to UTC"
        else:
            localized = _localize_pydatetime(moment, zone_info)
            if localized is None:
                return pd.Series(raw, name=column.name), f"ambiguous or nonexistent wall time {moment} in {column.zone}"
            out.append(localized.astimezone(UTC))
    return _series_from_arrow(pa.array(out, type=column.arrow_type), column), None


def _localize_pydatetime(moment: datetime, zone: tzinfo) -> datetime | None:
    """Attach `zone` to a naive datetime, returning None if the wall time is ambiguous or does not exist (DST)."""
    first = moment.replace(tzinfo=zone, fold=0)
    second = moment.replace(tzinfo=zone, fold=1)
    if first.utcoffset() != second.utcoffset():
        return None
    roundtrip = first.astimezone(UTC).astimezone(zone)
    if roundtrip.replace(tzinfo=None) != moment:
        return None
    return first


type _Converter = Callable[[pa.Array | pa.ChunkedArray, Column, Naive], tuple[pd.Series, str | None]]
type _Parser = Callable[[list[str | None], Column], tuple[pd.Series, str | None]]


def _numeric(array: pa.Array | pa.ChunkedArray, column: Column, _naive: Naive) -> tuple[pd.Series, str | None]:
    """A numeric cast that loses nothing: verifies exact round-trip so nothing rounds or truncates silently."""
    src = array.type
    if not (pa.types.is_integer(src) or pa.types.is_floating(src) or pa.types.is_decimal(src)):
        return pd.Series(dtype=object, name=column.name), f"{src} cannot become {column.arrow_type}"
    if pa.types.is_floating(src):
        return _from_floating(array, column)
    if column.kind == "float":
        casted = _arrow.cast_array(array, pa.float64(), safe=False)
        if _arrow.has_non_finite(casted):
            return pd.Series(dtype=object, name=column.name), "NaN or infinite values"
        return _series_from_arrow(casted, column), None
    try:
        converted = _arrow.cast_array(array, column.arrow_type, safe=True)
    except pa.ArrowInvalid:
        lost = _count_lossy_numeric(array, column)
        return pd.Series(dtype=object, name=column.name), f"{lost} of {len(array)} values change when stored as {column.arrow_type}"
    return _series_from_arrow(converted, column), None


def _from_floating(array: pa.Array | pa.ChunkedArray, column: Column) -> tuple[pd.Series, str | None]:
    if _arrow.has_non_finite(array):
        return pd.Series(dtype=object, name=column.name), "NaN or infinite values"
    if column.kind != "float":
        return pd.Series(dtype=object, name=column.name), f"{array.type} is inexact: convert it to {column.arrow_type} in the transform, rounding as the data needs"
    return _series_from_arrow(_arrow.cast_array(array, pa.float64()), column), None


def _count_lossy_numeric(array: pa.Array | pa.ChunkedArray, column: Column) -> int:
    """Count values that cannot fit in `column.arrow_type` without rounding, truncation, or overflow."""
    values = array.to_pylist()
    if column.kind == "decimal" and column.precision is not None and column.scale is not None:
        quant = Decimal(10) ** -column.scale
        limit = Decimal(10) ** (column.precision - column.scale)
        lost = 0
        for value in values:
            if value is None:
                continue
            dec = Decimal(value) if isinstance(value, int) else cast("Decimal", value)
            try:
                rounded = dec.quantize(quant)
            except InvalidOperation:
                lost += 1
                continue
            if rounded != dec or abs(rounded) >= limit:
                lost += 1
        return max(lost, 1)
    lost = 0
    for value in values:
        if value is None:
            continue
        dec = Decimal(value) if isinstance(value, int) else cast("Decimal", value)
        as_int = int(dec)
        if Decimal(as_int) != dec or not (-(2**63) <= as_int < 2**63):
            lost += 1
    return max(lost, 1)


def _boolean(array: pa.Array | pa.ChunkedArray, column: Column, _naive: Naive) -> tuple[pd.Series, str | None]:
    if pa.types.is_boolean(array.type):
        return _series_from_arrow(array, column), None
    if not pa.types.is_integer(array.type):
        return pd.Series(dtype=object, name=column.name), f"{array.type} cannot become {column.arrow_type}"
    valid = _arrow.is_in(array, pa.array([0, 1], type=array.type))
    if not _arrow.all_true(valid):
        return pd.Series(dtype=object, name=column.name), f"{array.type} values other than 0 and 1 are not booleans"
    return _series_from_arrow(_arrow.cast_array(array, pa.bool_()), column), None


def _date(array: pa.Array | pa.ChunkedArray, column: Column, _naive: Naive) -> tuple[pd.Series, str | None]:
    """Oracle's DATE holds a time of day too: a value at midnight is a date, and one with a time is not."""
    if pa.types.is_date(array.type):
        return _series_from_arrow(_arrow.cast_array(array, pa.date32()), column), None
    if not pa.types.is_timestamp(array.type):
        return pd.Series(dtype=object, name=column.name), f"{array.type} cannot become {column.arrow_type}"
    if array.type.tz is not None:
        return pd.Series(dtype=object, name=column.name), f"{array.type} cannot become {column.arrow_type}"
    as_date = _arrow.cast_array(array, pa.date32(), safe=False)
    back = _arrow.cast_array(as_date, array.type)
    if _arrow.any_true(_arrow.not_equal(array, back)):
        return pd.Series(dtype=object, name=column.name), "datetimes with a time of day are not dates"
    return _series_from_arrow(as_date, column), None


def _not_convertible(array: pa.Array | pa.ChunkedArray, column: Column, _naive: Naive) -> tuple[pd.Series, str | None]:
    return pd.Series(dtype=object, name=column.name), f"{array.type} cannot become {column.arrow_type}"


def _parse_text(values: list[str | None], column: Column) -> tuple[pd.Series, str | None]:
    return _series_from_arrow(pa.array(values, type=pa.string()), column), None


def _parse_boolean(values: list[str | None], column: Column) -> tuple[pd.Series, str | None]:
    out: list[bool | None] = []
    for item in values:
        if item is None:
            out.append(None)
        elif (lower := item.lower()) in {"true", "1"}:
            out.append(True)
        elif lower in {"false", "0"}:
            out.append(False)
        else:
            return pd.Series(dtype=object, name=column.name), "text other than true, false, 1 or 0 is not a boolean"
    return _series_from_arrow(pa.array(out, type=pa.bool_()), column), None


def _parse_decimal(values: list[str | None], column: Column) -> tuple[pd.Series, str | None]:
    """Count decimal places before converting so nothing rounds silently."""
    pattern = re.compile(rf"^[+-]?\d+(\.\d{{0,{column.scale}}})?$")
    precision, scale = column.precision, column.scale
    if precision is None or scale is None:  # pragma: no cover -- guaranteed for decimal columns
        msg = f"{column.name} lacks precision or scale"
        raise AssertionError(msg)
    quant = Decimal(10) ** -scale
    limit = Decimal(10) ** (precision - scale)
    out: list[Decimal | None] = []
    for item in values:
        if item is None:
            out.append(None)
            continue
        if not pattern.match(item):
            return pd.Series(dtype=object, name=column.name), f"text that is not a number with at most {scale} decimal places"
        dec = Decimal(item).quantize(quant)
        if abs(dec) >= limit:
            return pd.Series(dtype=object, name=column.name), f"value {item!r} overflows {column.arrow_type}"
        out.append(dec)
    return _series_from_arrow(pa.array(out, type=column.arrow_type), column), None


def _parse_int(values: list[str | None], column: Column) -> tuple[pd.Series, str | None]:
    out: list[int | None] = []
    for item in values:
        if item is None:
            out.append(None)
            continue
        if not _INT_RE.match(item):
            return pd.Series(dtype=object, name=column.name), f"text {item!r} is not an integer"
        parsed = int(item)
        if not (-(2**63) <= parsed < 2**63):
            return pd.Series(dtype=object, name=column.name), f"integer {item!r} overflows int64"
        out.append(parsed)
    return _series_from_arrow(pa.array(out, type=pa.int64()), column), None


def _parse_float(values: list[str | None], column: Column) -> tuple[pd.Series, str | None]:
    out: list[float] = []
    for item in values:
        if item is None:
            out.append(float("nan"))
            continue
        try:
            parsed = float(item)
        except ValueError:
            return pd.Series(dtype=object, name=column.name), f"text {item!r} is not a float"
        if not math.isfinite(parsed):
            return pd.Series(dtype=object, name=column.name), "NaN or infinite values"
        out.append(parsed)
    return pd.Series(np.array(out, dtype=np.float64), dtype=np.dtype("float64"), name=column.name), None


def _parse_date(values: list[str | None], column: Column) -> tuple[pd.Series, str | None]:
    out: list[date | None] = []
    for item in values:
        if item is None:
            out.append(None)
            continue
        if len(item) != len("2026-11-05"):
            return pd.Series(dtype=object, name=column.name), f"text {item!r} is not a YYYY-MM-DD date"
        try:
            out.append(date.fromisoformat(item))
        except ValueError as error:
            return pd.Series(dtype=object, name=column.name), _first_line(error)
    return _series_from_arrow(pa.array(out, type=pa.date32()), column), None


def _parse_datetime(values: list[str | None], column: Column) -> tuple[pd.Series, str | None]:
    """ISO 8601 text: with an offset, an instant; without one, a time in the column's zone."""
    non_null = [item for item in values if item is not None]
    aware = [item for item in non_null if _OFFSET_RE.search(item)]
    if aware and len(aware) != len(non_null):
        return pd.Series(dtype=object, name=column.name), "some values carry an offset and some do not"
    zone_info = ZoneInfo(column.zone) if column.zone is not None else UTC
    out: list[datetime | None] = []
    for item in values:
        if item is None:
            out.append(None)
            continue
        try:
            moment = datetime.fromisoformat(item)
        except ValueError as error:
            return pd.Series(dtype=object, name=column.name), _first_line(error)
        if moment.tzinfo is not None:
            out.append(moment.astimezone(UTC))
        else:
            localized = _localize_pydatetime(moment, zone_info)
            if localized is None:
                return pd.Series(dtype=object, name=column.name), f"ambiguous or nonexistent wall time {item!r} in {column.zone}"
            out.append(localized.astimezone(UTC))
    return _series_from_arrow(pa.array(out, type=column.arrow_type), column), None


def _to_utc(array: pa.Array | pa.ChunkedArray, column: Column, naive: Naive) -> tuple[pd.Series, str | None]:
    if not pa.types.is_timestamp(array.type):
        return pd.Series(dtype=object, name=column.name), f"{array.type} is not a datetime"
    if array.type.tz is not None:
        return _series_from_arrow(_arrow.cast_array(array, pa.timestamp("us", tz="UTC"), safe=True), column), None
    if naive == "reject":
        return pd.Series(dtype=object, name=column.name), f"naive datetimes: give them a zone, as .dt.tz_localize({column.zone!r}), or convert them to UTC"
    in_us = _arrow.cast_array(array, pa.timestamp("us"), safe=True)
    localized = _arrow.assume_timezone(in_us, column.zone or "UTC", ambiguous="raise", nonexistent="raise")
    return _series_from_arrow(_arrow.cast_array(localized, pa.timestamp("us", tz="UTC")), column), None


_CONVERTERS: dict[Kind, _Converter] = {"int": _numeric, "float": _numeric, "decimal": _numeric, "bool": _boolean, "date": _date, "datetime": _to_utc, "str": _not_convertible}
_PARSERS: dict[Kind, _Parser] = {"str": _parse_text, "bool": _parse_boolean, "decimal": _parse_decimal, "int": _parse_int, "float": _parse_float, "date": _parse_date, "datetime": _parse_datetime}


def _invalid(series: pd.Series, column: Column) -> list[str]:
    problems: list[str] = []
    if not column.nullable and (nulls := int(series.isna().sum())):
        problems.append(f"{nulls} nulls in a column that may not be null")
    if column.kind == "float":
        arr = series.to_numpy(dtype=np.float64, copy=False)
        if bool(np.isinf(arr).any()):
            problems.append("NaN or infinite values")
    if column.max_length is not None and len(series):
        lengths = _arrow.utf8_length(pa.array(series.array, type=pa.string()))
        longest = _arrow.max_scalar(lengths)
        if isinstance(longest, int) and longest > column.max_length:
            problems.append(f"values up to {longest} characters, longer than its MaxLength({column.max_length})")
    return problems


def _first_line(error: Exception) -> str:
    return str(error).strip().splitlines()[0]
