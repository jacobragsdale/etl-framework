"""How two runs' changes to a table differ, as `etl replay` and `etl regress` report it. With a key, rows are matched
by it, and a matched row that differs in any column counts as changed, by column; without one, rows are compared as
a multiset, so a row repeated once more is one added."""

import math
from collections import Counter
from dataclasses import dataclass, field

import pandas as pd

from etl_framework.outputs import Changes, SinkTarget

_NAN = object()


@dataclass(frozen=True)
class OperationDiff:
    output: str
    operation: str
    added: int
    removed: int
    changed: int
    columns: dict[str, int] = field(default_factory=dict)
    """Changed rows, by the column that changed."""

    @property
    def same(self) -> bool:
        return not (self.added or self.removed or self.changed)


def diff(name: str, target: SinkTarget, before: Changes | None, after: Changes | None) -> list[OperationDiff]:
    """Every operation whose rows differ between two runs' changes to one table, and the delete if it differs."""
    found: list[OperationDiff] = []
    old = before.frames() if before is not None else {}
    new = after.frames() if after is not None else {}
    for operation in sorted(set(old) | set(new)):
        key = target.key if operation != "delete_matching" else None
        result = diff_frames(name, operation, old.get(operation), new.get(operation), key)
        if not result.same:
            found.append(result)
    if _delete_of(before) != _delete_of(after):
        found.append(OperationDiff(name, "delete", added=0, removed=0, changed=1))
    return found


def _delete_of(changes: Changes | None) -> tuple[object, ...] | None:
    if changes is None or changes.delete is None:
        return None
    within = changes.delete.within
    return (within.column, within.start, within.end) if within is not None else (None,)


def diff_frames(output: str, operation: str, before: pd.DataFrame | None, after: pd.DataFrame | None, key: tuple[str, ...] | None) -> OperationDiff:
    if before is None or after is None:
        rows = after if after is not None else before
        count = len(rows) if rows is not None else 0
        return OperationDiff(output, operation, added=count if after is not None else 0, removed=count if before is not None else 0, changed=0)
    if key is None:
        return _multiset(output, operation, before, after)
    on = list(key)
    merged = before.merge(after, on=on, how="outer", suffixes=("", "#after"), indicator=True, validate="one_to_one")
    added = int((merged["_merge"] == "right_only").sum())
    removed = int((merged["_merge"] == "left_only").sum())
    both = merged[merged["_merge"] == "both"]
    values = [str(name) for name in before.columns if str(name) not in key]
    columns: dict[str, int] = {}
    any_diff = pd.Series(data=False, index=both.index, dtype=bool)
    for name in values:
        left = both[name]
        right = both[f"{name}#after"]
        both_na = left.isna() & right.isna()
        same_val = (~left.isna()) & (~right.isna()) & (left == right).fillna(value=False).astype(bool)
        differs = ~(both_na | same_val)
        if count := int(differs.sum()):
            columns[name] = count
            any_diff = any_diff | differs
    return OperationDiff(output, operation, added=added, removed=removed, changed=int(any_diff.sum()), columns=columns)


def _multiset(output: str, operation: str, before: pd.DataFrame, after: pd.DataFrame) -> OperationDiff:
    old = _row_counts(before)
    new = _row_counts(after)
    added = sum(max(new[row] - old[row], 0) for row in new)
    removed = sum(max(old[row] - new[row], 0) for row in old)
    return OperationDiff(output, operation, added=added, removed=removed, changed=0)


def _row_counts(frame: pd.DataFrame) -> Counter[tuple[object, ...]]:
    columns = [[_key_value(value) for value in frame[name].tolist()] for name in frame.columns]
    return Counter(zip(*columns, strict=True)) if columns else Counter()


def _key_value(value: object) -> object:
    if value is None or value is pd.NA or value is pd.NaT:
        return None
    if isinstance(value, float) and math.isnan(value):
        return _NAN
    return value
