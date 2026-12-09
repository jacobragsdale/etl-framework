"""The ledger: what each run published, one row per output, written in the same transaction as the output's rows.
It is one more table, `LedgerRow`'s, written through the same `fi_core.data.table.Writer` as the outputs, so a SQL
Server, an Oracle and a dev `parquet-table` destination keep it alike, with no SQL of its own. Pure: it calls the
`Table` protocol and nothing else.

The ledger says which destinations a run committed to, so `job resume` never writes one twice, and which intervals an
`Append()` output already holds, so a rerun never inserts them twice unless it says `--again`."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Annotated

import pyarrow as pa
from fi_core.data import MaxLength, Row, Table, UtcDatetime, arrow_schema

from job_framework.interval import Interval

LEDGER = "job_publishes"
"""The ledger table's name in a destination whose definition names none (as `write.ledger = "jobs.publishes"`)."""
KEY = ("run_id", "output")


class LedgerRow(Row):
    run_id: Annotated[str, MaxLength(64)]
    job: Annotated[str, MaxLength(200)]
    output: Annotated[str, MaxLength(128)]
    table_name: Annotated[str, MaxLength(261)]
    interval_start: UtcDatetime | None
    interval_end: UtcDatetime | None
    rerun_safe: bool
    deleted: int
    upserted: int
    inserted_new: int
    inserted: int
    published_at: UtcDatetime
    framework_version: Annotated[str, MaxLength(50)]


@dataclass(frozen=True)
class Counts:
    """What a run's writes did to one table, as its destination counted them."""

    deleted: int = 0
    upserted: int = 0
    inserted_new: int = 0
    inserted: int = 0


def published(ledger: Table, run_id: str) -> bool:
    """Whether the ledger holds a publish of this run, held against other writers until the write ends."""
    return bool(ledger.locked(run_id=run_id).num_rows > 0)


def overlapping(ledger: Table, job: str, output: str, interval: Interval | None) -> list[str]:
    """The runs that published `job`'s `output` with writes a rerun would repeat, for an interval that overlaps
    `interval`. A publish without an interval overlaps every other, so an unscoped `Append()` runs once."""
    found: list[str] = []
    for entry in ledger.locked(job=job, output=output).to_pylist():
        if entry["rerun_safe"]:
            continue
        start, end = entry["interval_start"], entry["interval_end"]
        if interval is None or start is None or end is None or (start < interval.end and end > interval.start):
            found.append(str(entry["run_id"]))
    return sorted(set(found))


@dataclass(frozen=True)
class Entry:
    run_id: str
    job: str
    output: str
    table: str
    interval: Interval | None
    rerun_safe: bool
    counts: Counts
    published_at: datetime
    version: str


def record(ledger: Table, entries: Sequence[Entry]) -> None:
    rows = [
        {
            "run_id": entry.run_id,
            "job": entry.job,
            "output": entry.output,
            "table_name": entry.table,
            "interval_start": entry.interval.start if entry.interval is not None else None,
            "interval_end": entry.interval.end if entry.interval is not None else None,
            "rerun_safe": entry.rerun_safe,
            "deleted": entry.counts.deleted,
            "upserted": entry.counts.upserted,
            "inserted_new": entry.counts.inserted_new,
            "inserted": entry.counts.inserted,
            "published_at": entry.published_at,
            "framework_version": entry.version,
        }
        for entry in entries
    ]
    if rows:
        ledger.insert(pa.Table.from_pylist(rows, schema=arrow_schema(LedgerRow)))
