"""From a transform's outputs to the changes a run would write, and every reason it may not write them. Pure: it
reads frames and declarations, and nothing else.

Each table's frame becomes `Changes` by its write mode, and each frame in them is conformed to the table's row, so a
naive datetime, a value that would round or a null where the row forbids one stops the run. Then the checks that
hold for every table: a key repeats in nothing the run writes, every row an insert adds is one its delete covers, so
a rerun cannot add it twice, and a delete that matches on values has no nulls, which would match nothing."""

from collections.abc import Mapping
from dataclasses import dataclass

import numpy as np
import pandas as pd
import pyarrow as pa

from etl_framework import _arrow
from etl_framework.interval import Interval
from etl_framework.outputs import Append, Changes, Delete, FileTarget, HttpTarget, InsertNew, Manual, Outputs, Range, Replace, ReplaceWhere, SinkTarget, Upsert
from etl_framework.rows import SchemaError, conform, conform_columns


@dataclass(frozen=True)
class Planned:
    """One output's changes, conformed to its row, and the reasons the run may not write them."""

    name: str
    target: SinkTarget
    changes: Changes | None
    """None when the frame could not become changes at all."""
    reasons: list[str]


def plan(outputs: Outputs, interval: Interval | None) -> dict[str, Planned]:
    """Every declared output's changes, by output name."""
    return {name: _plan(name, sink.target, outputs.values[name], interval) for name, sink in outputs.declared().items()}  # noqa: PD011 -- Outputs.values is a mapping, not a DataFrame


def _plan(name: str, target: SinkTarget, value: pd.DataFrame | Changes, interval: Interval | None) -> Planned:
    try:
        changes = _conformed(name, target, build(target, value, interval))
    except (SchemaError, ValueError) as error:
        return Planned(name, target, None, [f"{name}: {error}"])
    return Planned(name, target, changes, [f"{name}: {reason}" for reason in check(target, changes)])


def build(target: SinkTarget, value: pd.DataFrame | Changes, interval: Interval | None) -> Changes:  # noqa: PLR0911 -- one return per write mode
    """The changes a write mode or non-SQL sink makes of a frame; `Manual()` takes the transform's own."""
    if isinstance(target, (FileTarget, HttpTarget)):
        return _build_non_sql(target, value)
    match target.write, value:
        case Manual(), Changes():
            return value
        case Append(), pd.DataFrame():
            return Changes(insert=value)
        case Replace(), pd.DataFrame():
            return Changes(delete=Delete(), insert=value)
        case ReplaceWhere(interval=column, matching=matching), pd.DataFrame():
            within = None
            if column is not None:
                if interval is None:
                    msg = f"ReplaceWhere(interval={column!r}) replaces the run's interval, and this run has none: give it one"
                    raise ValueError(msg)
                within = Range(column, interval.start, interval.end)
            match_frame = value[list(matching)].drop_duplicates().reset_index(drop=True) if matching else None
            return Changes(delete=Delete(within, match_frame), insert=value)
        case Upsert(), pd.DataFrame():
            return Changes(upsert=value)
        case InsertNew(), pd.DataFrame():
            return Changes(insert_new=value)
        case _:
            msg = f"{type(target.write).__name__}() takes a {'Changes' if isinstance(target.write, Manual) else 'DataFrame'}, not a {type(value).__name__}"
            raise ValueError(msg)


def _build_non_sql(target: FileTarget | HttpTarget, value: pd.DataFrame | Changes) -> Changes:
    if not isinstance(value, pd.DataFrame):
        kind = "FileSink" if isinstance(target, FileTarget) else "HttpSink"
        msg = f"{kind} takes a DataFrame, not a {type(value).__name__}"
        raise TypeError(msg)
    if isinstance(target, FileTarget) and isinstance(target.write, Replace):
        return Changes(delete=Delete(), insert=value)
    return Changes(insert=value)


def _conformed(name: str, target: SinkTarget, changes: Changes) -> Changes:
    """The changes with every frame conformed to the row: `SchemaError` lists every problem in all of them."""
    problems: list[str] = []

    def conformed(frame: pd.DataFrame | None, operation: str) -> pd.DataFrame | None:
        if frame is None:
            return None
        try:
            return conform(frame, target.row, what=f"{name}'s {operation}", naive="reject")
        except SchemaError as error:
            problems.extend(f"{operation}: {problem}" for problem in error.problems)
            return None

    delete = changes.delete
    if delete is not None and delete.matching is not None:
        try:
            columns = [target.row.column(str(column).lower()) for column in delete.matching.columns]
            delete = Delete(delete.within, conform_columns(delete.matching, columns, what=f"{name}'s delete", naive="reject"))
        except (SchemaError, KeyError) as error:
            problems.extend(f"delete: {problem}" for problem in (error.problems if isinstance(error, SchemaError) else [str(error)]))
    result = Changes(delete, conformed(changes.upsert, "upsert"), conformed(changes.insert_new, "insert_new"), conformed(changes.insert, "insert"))
    if problems:
        raise SchemaError(name, problems)
    return result


def check(target: SinkTarget, changes: Changes) -> list[str]:
    """Why the run may not write `changes` to `target`, beyond its row."""
    reasons: list[str] = []
    written = {"upsert": changes.upsert, "insert_new": changes.insert_new, "insert": changes.insert}
    present = {operation: frame for operation, frame in written.items() if frame is not None}
    if (changes.upsert is not None or changes.insert_new is not None) and target.key is None:
        reasons.append("an upsert or an insert of new rows needs the table's key, as key=('id',)")
    if target.key is not None and present:
        keys = pd.concat([frame[list(target.key)] for frame in present.values()], ignore_index=True)
        repeated = keys[keys.duplicated(keep=False)].reset_index(drop=True)
        if len(repeated):
            reasons.append(f"{len(repeated.drop_duplicates())} keys appear more than once in what the run writes, such as {_example(repeated)}")
    if changes.delete is not None:
        reasons.extend(_delete_problems(target, changes.delete))
        if changes.insert is not None and len(uncovered := uncovered_rows(target, changes.insert, changes.delete)):
            reasons.append(f"{len(uncovered)} inserted rows are outside what the delete removes, so a rerun would insert them twice, such as {_example(uncovered)}")
    return reasons


def _delete_problems(target: SinkTarget, delete: Delete) -> list[str]:
    reasons: list[str] = []
    if delete.within is not None:
        if delete.within.column not in target.row.names():
            reasons.append(f"the delete's range is on {delete.within.column!r}, which the row does not have")
        elif target.row.column(delete.within.column).kind not in {"date", "datetime"}:
            reasons.append(f"the delete's range is on {delete.within.column!r}, which is not a date or datetime")
        elif delete.within.start >= delete.within.end:
            reasons.append(f"the delete's range starts at {delete.within.start}, not before its end {delete.within.end}")
    if delete.matching is not None:
        if not len(delete.matching.columns):
            reasons.append("the delete matches on no columns: Delete() with neither within nor matching deletes every row")
        elif nulls := int(delete.matching.isna().sum().sum()):
            reasons.append(f"the delete matches on {nulls} nulls, which match nothing")
    return reasons


def uncovered_rows(target: SinkTarget, insert: pd.DataFrame, delete: Delete) -> pd.DataFrame:
    """The rows of `insert` that `delete` would not remove, were they in the table."""
    if not len(insert):
        return insert
    covered = np.ones(len(insert), dtype=bool)
    if delete.within is not None and delete.within.column in insert.columns:
        covered &= _within_mask(target, insert[delete.within.column], delete.within)
    if delete.matching is not None and len(delete.matching.columns):
        cols = [str(name) for name in delete.matching.columns]
        unique_match = delete.matching[cols].drop_duplicates().assign(**{_MATCHED: True})
        merged = insert[cols].merge(unique_match, on=cols, how="left", validate="many_to_one")
        covered &= merged[_MATCHED].fillna(value=False).to_numpy(dtype=bool)
    return insert.loc[~covered].reset_index(drop=True)


_MATCHED = "#matched"  # never a row's column, whose name is lower-case letters, digits and underscores


def _within_mask(target: SinkTarget, series: pd.Series, within: Range) -> np.ndarray:
    utc_type = pa.timestamp("us", tz="UTC")
    arr = (
        _arrow.assume_timezone(_arrow.cast_array(pa.array(series.array, type=pa.date32()), pa.timestamp("us")), "UTC")
        if target.row.column(within.column).kind == "date"
        else pa.array(series.array, type=utc_type)
    )
    in_range = _arrow.between(arr, within.start, within.end, utc_type)
    return np.asarray(in_range.fill_null(False).to_numpy(zero_copy_only=False), dtype=bool)  # noqa: FBT003 -- pyarrow fill_null takes fill_value positionally


def _example(frame: pd.DataFrame) -> str:
    first = frame.iloc[0]
    return ", ".join(f"{name}={_py_scalar(first[name])!r}" for name in frame.columns)


def _py_scalar(value: object) -> object:
    if value is pd.NA or value is pd.NaT:
        return None
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    return value


def summary(planned: Mapping[str, Planned]) -> dict[str, dict[str, object]]:
    """What each table's changes do, for the run's record and its log."""
    return {name: describe(entry.target, entry.changes) for name, entry in planned.items()}


def describe(target: SinkTarget, changes: Changes | None) -> dict[str, object]:
    found: dict[str, object]
    if isinstance(target, FileTarget):
        found = {"sink": "file", "destination": target.destination or "file", "path": target.path, "format": target.format, "write": type(target.write).__name__}
    elif isinstance(target, HttpTarget):
        found = {"sink": "http", "destination": target.destination, "path": target.path, "method": target.method, "idempotent": target.idempotent}
    else:
        found = {"database": target.database, "table": target.table, "write": type(target.write).__name__}
    if changes is None:
        return found
    if changes.delete is not None:
        found["delete"] = _describe_delete(changes.delete)
    for operation, frame in (("upsert", changes.upsert), ("insert_new", changes.insert_new), ("insert", changes.insert)):
        if frame is not None:
            found[operation] = len(frame)
    return found


def _describe_delete(delete: Delete) -> str:
    parts: list[str] = []
    if delete.within is not None:
        parts.append(f"{delete.within.column} in {Interval(delete.within.start, delete.within.end)}")
    if delete.matching is not None:
        parts.append(f"{len(delete.matching)} values of ({', '.join(str(col) for col in delete.matching.columns)})")
    return " and ".join(parts) if parts else "every row"
