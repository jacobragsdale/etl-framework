"""From a transform's outputs to the writes a run would make, and every reason it may not make them. Pure: it reads
frames and declarations, and nothing else.

Each output's value becomes `Writes` by its write mode, each frame conformed to the output's row as Arrow (a naive
datetime, a value that would round, or a null the row forbids stops the run). Then the checks every table gets: no
key repeats in what the run writes, every row an insert adds is one its delete covers (so a rerun cannot add it twice),
and a delete that matches on values has no nulls, which would match nothing."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta

import pandas as pd
import pyarrow as pa
from fi_core.data import Row, columns, conform, frame
from fi_core.data.row import convert_column
from fi_core.errors import InvalidData

from job_framework.interval import Interval
from job_framework.outputs import Append, Changes, Delete, FileSink, HttpSink, InsertNew, Manual, Output, Outputs, Range, Replace, ReplaceWhere, TableOutput, Upsert

OPERATIONS = ("upsert", "insert_new", "insert")


@dataclass(frozen=True, eq=False)
class Removal:
    """A delete, its matching values conformed: rows in `within`, and equal to a row of `matching`; neither, every row."""

    within: Range | None = None
    matching: pa.Table | None = None


@dataclass(frozen=True, eq=False)
class Writes:
    """One output's changes, every table in its row's Arrow schema, applied in this order."""

    delete: Removal | None = None
    upsert: pa.Table | None = None
    insert_new: pa.Table | None = None
    insert: pa.Table | None = None

    @property
    def rerun_safe(self) -> bool:
        """Whether applying them twice leaves a table as applying them once: an insert is, only after a delete that
        covers every row it inserts, which the checks require."""
        return self.insert is None or self.delete is not None

    def tables(self) -> dict[str, pa.Table]:
        """Each operation's rows, by operation, and the delete's matching values as `delete_matching`."""
        found = {"upsert": self.upsert, "insert_new": self.insert_new, "insert": self.insert}
        if self.delete is not None and self.delete.matching is not None:
            found["delete_matching"] = self.delete.matching
        return {operation: table for operation, table in found.items() if table is not None}

    def main(self) -> pa.Table | None:
        """The rows a frame-mode output was given: what its `check` sees."""
        return self.insert if self.insert is not None else self.upsert if self.upsert is not None else self.insert_new


@dataclass(frozen=True)
class Planned:
    name: str
    output: Output
    writes: Writes | None
    """None when the value could not become writes at all, as a frame that does not conform to its row."""
    reasons: list[str]


def plan(outputs: Outputs, interval: Interval | None) -> dict[str, Planned]:
    """Every declared output's writes, by name, in the order declared."""
    return {name: _plan(name, output, outputs.values[name], interval) for name, output in outputs.declared().items()}  # noqa: PD011 -- Outputs.values is a mapping


def _plan(name: str, output: Output, value: pd.DataFrame | Changes, interval: Interval | None) -> Planned:
    try:
        writes = _conformed(name, output.row, build(output, value, interval))
    except (InvalidData, ValueError, TypeError) as error:
        return Planned(name, output, None, [f"{name}: {error}"])
    return Planned(name, output, writes, [f"{name}: {reason}" for reason in check(output, writes)])


def build(output: Output, value: pd.DataFrame | Changes, interval: Interval | None) -> Changes:  # noqa: PLR0911 -- one return per write mode
    """The changes an output's write mode makes of a frame; `Manual()` takes the transform's own."""
    if isinstance(output, FileSink | HttpSink) and isinstance(value, pd.DataFrame):
        return Changes(delete=Delete(), insert=value) if isinstance(output, FileSink) and isinstance(output.write, Replace) else Changes(insert=value)
    write = output.write if isinstance(output, TableOutput) else None
    match write, value:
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
                    msg = f"ReplaceWhere({column!r}) replaces the run's interval, and this run has none: give it --as-of or --interval"
                    raise ValueError(msg)
                within = Range(column, interval.start, interval.end)
            return Changes(delete=Delete(within, value[list(matching)] if matching else None), insert=value)
        case Upsert(), pd.DataFrame():
            return Changes(upsert=value)
        case InsertNew(), pd.DataFrame():
            return Changes(insert_new=value)
        case _:
            msg = f"{output.target} takes a {'Changes' if isinstance(write, Manual) else 'DataFrame'}, not a {type(value).__name__}"
            raise TypeError(msg)


def _conformed(name: str, row: type[Row], changes: Changes) -> Writes:
    """The changes with every frame conformed to the row, refusing a naive datetime. Each failing frame's problems
    are collected, so one `InvalidData` names them all."""
    problems: list[str] = []
    failures: list[pd.DataFrame] = []

    def conformed(data: pd.DataFrame | None, operation: str) -> pa.Table | None:
        if data is None:
            return None
        try:
            return conform(data, row, name=f"{name}'s {operation}", naive="reject")[0]
        except InvalidData as error:
            problems.append(str(error))
            if error.failures is not None:
                failures.append(error.failures)
            return None

    removal = None
    if (delete := changes.delete) is not None:
        matching = None
        if delete.matching is not None:
            try:
                matching = _distinct(_columns(row, delete.matching, name=f"{name}'s delete"))
            except (InvalidData, KeyError, TypeError, ValueError) as error:
                problems.append(str(error))
        removal = Removal(delete.within, matching)
    writes = Writes(removal, conformed(changes.upsert, "upsert"), conformed(changes.insert_new, "insert_new"), conformed(changes.insert, "insert"))
    if problems:
        raise InvalidData("; ".join(problems), failures=pd.concat(failures, ignore_index=True) if failures else None)
    return writes


def _columns(row: type[Row], data: pd.DataFrame, *, name: str) -> pa.Table:
    """Some of a row's columns, each converted as `conform` converts it."""
    table = pa.Table.from_pandas(data, preserve_index=False)
    return pa.table({str(column): convert_column(row, str(column), table.column(str(column)), name=name) for column in table.column_names})


def _distinct(table: pa.Table) -> pa.Table:
    return table.group_by(table.column_names, use_threads=False).aggregate([]) if table.num_columns else table


def check(output: Output, writes: Writes) -> list[str]:
    """Why the run may not make `writes` to `output`, beyond its row."""
    reasons: list[str] = []
    present = {operation: frame(table) for operation, table in writes.tables().items() if operation in OPERATIONS}
    if output.key and present:
        keys = pd.concat([data[list(output.key)] for data in present.values()], ignore_index=True)
        repeated = keys[keys.duplicated(keep=False)].reset_index(drop=True)
        if len(repeated):
            reasons.append(f"{len(repeated.drop_duplicates())} keys appear more than once in what the run writes, such as {_example(repeated)}")
    if (delete := writes.delete) is not None:
        if delete.within is not None and delete.within.start >= delete.within.end:
            reasons.append(f"the delete's range starts at {delete.within.start}, not before its end {delete.within.end}")
        if delete.matching is not None:
            if not delete.matching.num_columns:
                reasons.append("the delete matches on no columns: Delete() with neither within nor matching deletes every row")
            elif nulls := sum(delete.matching.column(column).null_count for column in delete.matching.column_names):
                reasons.append(f"the delete matches on {nulls} nulls, which match nothing")
        if "insert" in present and len(uncovered := uncovered_rows(output.row, present["insert"], delete)):
            reasons.append(f"{len(uncovered)} inserted rows are outside what the delete removes, so a rerun would insert them twice, such as {_example(uncovered)}")
    return reasons


_MATCHED = "#matched"  # never a row's column, whose names are lower-case letters, digits and underscores


def uncovered_rows(row: type[Row], insert: pd.DataFrame, delete: Removal) -> pd.DataFrame:
    """The rows of `insert` that `delete` would not remove, were they in the table."""
    if not len(insert):
        return insert
    covered = pd.Series(data=True, index=insert.index)
    if (within := delete.within) is not None and within.column in insert.columns:
        kind = next(column.kind for column in columns(row) if column.name == within.column)
        values = insert[within.column]
        if kind == "date":
            covered &= (values >= pd.Timestamp(within.start.replace(tzinfo=None))) & (values < pd.Timestamp(within.end.replace(tzinfo=None)))
        else:
            covered &= (values >= pd.Timestamp(within.start)) & (values < pd.Timestamp(within.end))
    if delete.matching is not None and delete.matching.num_columns:
        names = delete.matching.column_names
        matched = frame(delete.matching).assign(**{_MATCHED: True})
        merged = insert[names].merge(matched, on=names, how="left", validate="many_to_one")
        covered &= merged[_MATCHED].fillna(value=False).astype(bool).to_numpy()
    return pd.DataFrame(insert.loc[~covered.fillna(value=False).astype(bool)]).reset_index(drop=True)


def date_bounds(within: Range) -> tuple[date, date]:
    """A range over a date column as dates: a date is in it when its midnight UTC is, so each end rounds up to a
    whole day."""

    def ceiling(moment: datetime) -> date:
        return moment.date() if moment.time() == time() else moment.date() + timedelta(days=1)

    return ceiling(within.start), ceiling(within.end)


def _example(data: pd.DataFrame) -> str:
    first = data.iloc[0]
    return ", ".join(f"{name}={_plain(first[name])!r}" for name in data.columns)


def _plain(value: object) -> object:
    if value is pd.NA or value is pd.NaT:
        return None
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    return value


def conformed_outputs(outputs: type[Outputs], planned: Mapping[str, Planned]) -> Outputs | None:
    """The outputs as their writes conformed them, for the job's `check`; None when any output failed to conform."""
    values: dict[str, pd.DataFrame | Changes] = {}
    for name, entry in planned.items():
        if entry.writes is None:
            return None
        writes = entry.writes
        if isinstance(entry.output, TableOutput) and isinstance(entry.output.write, Manual):
            delete = None
            if writes.delete is not None:
                delete = Delete(writes.delete.within, frame(writes.delete.matching) if writes.delete.matching is not None else None)
            values[name] = Changes(delete, *(frame(table) if table is not None else None for table in (writes.upsert, writes.insert_new, writes.insert)))
        else:
            main = writes.main()
            values[name] = frame(main) if main is not None else pd.DataFrame()
    return outputs(**values)


def describe(output: Output, writes: Writes | None) -> dict[str, object]:
    """What one output's writes do, for the run's record and its log."""
    found: dict[str, object] = {"kind": _kind(output), "destination": output.destination, "target": output.target}
    if isinstance(output, TableOutput | FileSink):
        found["write"] = type(output.write).__name__
    if writes is None:
        return found
    if writes.delete is not None:
        parts = []
        if writes.delete.within is not None:
            parts.append(f"{writes.delete.within.column} in {Interval(writes.delete.within.start, writes.delete.within.end)}")
        if writes.delete.matching is not None:
            parts.append(f"{writes.delete.matching.num_rows} values of ({', '.join(writes.delete.matching.column_names)})")
        found["delete"] = " and ".join(parts) if parts else "every row"
    for operation, table in writes.tables().items():
        if operation in OPERATIONS:
            found[operation] = table.num_rows
    return found


def _kind(output: Output) -> str:
    return "file" if isinstance(output, FileSink) else "http" if isinstance(output, HttpSink) else "table"
