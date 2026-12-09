"""Publishing a `FileSink` and an `HttpSink`, through `fi_core.files` and `fi_core.http`.

A file is written atomically. `Replace()` needs no ledger: rewriting the file is the rerun, and the run's `run.json`
records it. `Append()` keeps its guard out of the drop zone, in `_job_framework/ledger/JOB/OUTPUT.jsonl` under the
destination's root, one line per publish, and refuses an interval it holds unless the run says `again`.

Records are POSTed by `fi_core.http.HttpPoster`, with an `Idempotency-Key` that is the same for the same rows of the
same interval, so an idempotent endpoint applies a rerun once. A failure of an endpoint that is not idempotent leaves
what it applied unknown, so it is recorded as partial, and `job resume` refuses it without `--force`."""

import hashlib
import json
import logging
from collections.abc import Mapping
from datetime import datetime

import httpx
import pyarrow as pa
from fi_core.data import conform
from fi_core.environments import NoopDestination
from fi_core.errors import RunError
from fi_core.files import read_file, write_file
from fi_core.http import HttpPoster
from fi_core.logs import timed
from fi_core.storage import Root

from job_framework.changes import Writes
from job_framework.interval import Interval
from job_framework.outputs import Append, FileSink, HttpSink
from job_framework.params import Model
from job_framework.publish import Opener, Publication, PublishRefusedError, failed
from job_framework.snapshots import PublishRecord

log = logging.getLogger(__name__)
LEDGER_FOLDER = "_job_framework/ledger"


class FileLedgerEntry(Model):
    run_id: str
    path: str
    interval_start: datetime | None = None
    interval_end: datetime | None = None
    rows: int
    published_at: datetime
    framework_version: str


def formatted(path: str, publication: Publication) -> str:
    """`path` with the run's scope filled in, as `valuations/{as_of_date}.csv`."""
    if "{" not in path:
        return path
    scope: dict[str, object] = {"run_id": publication.run_id, "job": publication.job}
    if publication.interval is not None:
        scope |= publication.interval.binds()
    try:
        return path.format(**scope)
    except KeyError as error:
        msg = f"{path} names {error}, which this run's scope does not give: {sorted(scope)}"
        raise RunError(msg) from None


def publish_file(publication: Publication, name: str, sink: FileSink, writes: Writes, open_destination: Opener) -> PublishRecord:
    rows = writes.insert if writes.insert is not None else pa.table({})
    with open_destination(sink.destination) as opened, timed(log, "published file", output=name) as logged:
        if isinstance(opened, NoopDestination):
            return PublishRecord(status="skipped", at=publication.clock())
        if not isinstance(opened, Root):
            msg = f'{name} writes a file, and destination {sink.destination} is a {type(opened).__name__}: give it kind = "file"'
            raise RunError(msg)
        target = opened / formatted(sink.path, publication)
        if isinstance(sink.write, Append):
            book = opened / LEDGER_FOLDER / publication.job / f"{name}.jsonl"
            entries = _entries(book)
            if any(entry.run_id == publication.run_id for entry in entries):
                log.info("already published", extra={"output": name})
                return PublishRecord(status="committed", at=publication.clock(), counts={name: {"inserted": 0}})
            if not publication.again and (runs := _overlapping(entries, publication.interval)):
                msg = f"{name} appends to {target.location}, and runs {', '.join(runs)} already published an overlapping interval: pass --again to append a second time"
                raise PublishRefusedError(msg)
            if target.exists():
                existing, _ = conform(read_file(target), sink.row, name=f"{target.location} as it is", naive="in_zone", extra="ignore")
                rows = pa.concat_tables([existing, rows])
            write_file(target, rows, sink.row)
            entry = FileLedgerEntry(
                run_id=publication.run_id, path=target.location, interval_start=publication.interval.start if publication.interval else None,
                interval_end=publication.interval.end if publication.interval else None, rows=0 if writes.insert is None else writes.insert.num_rows,
                published_at=publication.clock(), framework_version=publication.version,
            )  # fmt: skip
            book.parent.make_dir()
            book.write_bytes(b"".join(f"{item.model_dump_json()}\n".encode() for item in [*entries, entry]))
        else:
            target.parent.make_dir()
            write_file(target, rows, sink.row)
        logged["rows"] = rows.num_rows
    return PublishRecord(status="committed", at=publication.clock(), counts={name: {"inserted": 0 if writes.insert is None else writes.insert.num_rows}})


def _entries(book: Root) -> list[FileLedgerEntry]:
    if not book.exists():
        return []
    return [FileLedgerEntry.model_validate_json(line) for line in book.read_bytes().decode().splitlines() if line.strip()]


def _overlapping(entries: list[FileLedgerEntry], interval: Interval | None) -> list[str]:
    return sorted(
        {
            entry.run_id
            for entry in entries
            if interval is None or entry.interval_start is None or entry.interval_end is None or (entry.interval_start < interval.end and entry.interval_end > interval.start)
        }
    )


def publish_http(publication: Publication, name: str, sink: HttpSink, writes: Writes, open_destination: Opener) -> PublishRecord:
    rows = writes.insert if writes.insert is not None else pa.table({})
    with open_destination(sink.destination) as opened, timed(log, "published http", output=name) as logged:
        if isinstance(opened, NoopDestination):
            return PublishRecord(status="skipped", at=publication.clock())
        if not isinstance(opened, httpx.Client):
            msg = f'{name} posts records, and destination {sink.destination} is a {type(opened).__name__}: give it kind = "http"'
            raise RunError(msg)
        poster = HttpPoster(opened, formatted(sink.path, publication), idempotent=sink.idempotent, batch_size=sink.batch_size, format_body=sink.format_body, clock=publication.clock)
        try:
            requests = poster.send(rows, idempotency_key=idempotency_key(publication, name, rows))
        except Exception as error:
            if sink.idempotent:
                raise
            log.exception("could not publish %s; what the endpoint applied is unknown", name)
            return failed(publication, error, status="partial")
        logged["rows"], logged["requests"] = rows.num_rows, requests
    return PublishRecord(status="committed", at=publication.clock(), counts={name: {"sent": rows.num_rows, "requests": requests}})


def idempotency_key(publication: Publication, name: str, rows: pa.Table) -> str:
    """The same for the same rows of the same job, output and interval: a rerun of a day sends the keys it sent."""
    content = hashlib.sha256(json.dumps(rows.to_pylist(), sort_keys=True, default=str).encode()).hexdigest()
    return hashlib.sha256(f"{publication.job}:{name}:{publication.partition}:{content}".encode()).hexdigest()


def record_counts(records: Mapping[str, PublishRecord]) -> dict[str, dict[str, int]]:
    return {output: counts for record in records.values() for output, counts in record.counts.items()}
