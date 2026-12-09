"""Narrow typed wrapper over `pyarrow.compute`'s dynamically registered functions, so `ty` checks every caller
without leaking `Any` or repeating suppressions."""

from datetime import datetime
from typing import cast

import pyarrow as pa
import pyarrow.compute as pc

type ArrayLike = pa.Array | pa.ChunkedArray


def _fn(name: str, *args: object, **kwargs: object) -> object:
    return getattr(pc, name)(*args, **kwargs)


def cast_array(array: ArrayLike, target: pa.DataType, *, safe: bool = True) -> ArrayLike:
    return cast("ArrayLike", pc.cast(array, target, safe=safe))


def assume_timezone(array: ArrayLike, zone: str, *, ambiguous: str = "raise", nonexistent: str = "raise") -> ArrayLike:
    return cast("ArrayLike", _fn("assume_timezone", array, zone, ambiguous=ambiguous, nonexistent=nonexistent))


def local_timestamp(array: ArrayLike) -> ArrayLike:
    return cast("ArrayLike", _fn("local_timestamp", array))


def floor_second(array: ArrayLike) -> ArrayLike:
    return cast("ArrayLike", _fn("floor_temporal", array, unit="second"))


def second(array: ArrayLike) -> ArrayLike:
    return cast("ArrayLike", _fn("second", array))


def utf8_length(array: ArrayLike) -> ArrayLike:
    return cast("ArrayLike", _fn("utf8_length", array))


def byte_length(array: ArrayLike) -> ArrayLike:
    """Each string's length in UTF-8 bytes."""
    return cast("ArrayLike", _fn("binary_length", array))


def abs_array(array: ArrayLike) -> ArrayLike:
    return cast("ArrayLike", _fn("abs", array))


def min_scalar(array: ArrayLike) -> object:
    return cast("pa.Scalar", _fn("min", array)).as_py()


def max_scalar(array: ArrayLike) -> object:
    return cast("pa.Scalar", _fn("max", array)).as_py()


def any_true(array: ArrayLike) -> bool:
    return bool(cast("pa.Scalar", _fn("any", array)).as_py())


def all_true(array: ArrayLike) -> bool:
    return bool(cast("pa.Scalar", _fn("all", array)).as_py())


def has_non_finite(array: ArrayLike) -> bool:
    if len(array) == 0:
        return False
    return any_true(cast("ArrayLike", _fn("invert", _fn("is_finite", array))))


def is_in(array: ArrayLike, values: pa.Array) -> ArrayLike:
    return cast("ArrayLike", _fn("is_in", array, value_set=values))


def not_equal(left: ArrayLike, right: object) -> ArrayLike:
    return cast("ArrayLike", _fn("not_equal", left, right))


def between(array: ArrayLike, start: datetime, end: datetime, arrow_type: pa.DataType) -> ArrayLike:
    ge = _fn("greater_equal", array, pa.scalar(start, type=arrow_type))
    lt = _fn("less", array, pa.scalar(end, type=arrow_type))
    return cast("ArrayLike", _fn("and_", ge, lt))
