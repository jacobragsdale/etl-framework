"""Publishing a `FileSink` and an `HttpSink`, through `fi_core.files` and `fi_core.http`.

A file is written atomically. `Replace()` needs no ledger: rewriting the file is the rerun, and the run's `run.json`
records it. `Append()` keeps its guard out of the drop zone, in `_job_framework/ledger/JOB/OUTPUT.jsonl` under the
destination's root, one line per publish, and refuses an interval it holds unless the run says `again`. Concurrent
appends to the same target serialize on `_job_framework/locks/<sha256>.lock` via `fi_core.storage.held` (atomic
`O_EXCL` on local/SMB/NFS; check-then-write on ADLS).

Records are POSTed by `fi_core.http.HttpPoster`, with an `Idempotency-Key` that is the same for the same rows of the
same interval, so an idempotent endpoint applies a rerun once. A sink that raised is recorded as partial, since what
it wrote is unknown, and `job resume` refuses one that is not rerun-safe (an endpoint that is not idempotent, or an
`Append()` file) without `--force`."""

import hashlib
import json
import logging
import string
from contextlib import ExitStack
from datetime import date, datetime

import httpx
import pyarrow as pa
from fi_core.data import Row, arrow_schema, columns, conform, empty_table
from fi_core.environments import NoopDestination
from fi_core.errors import RunError
from fi_core.files import read_file, write_file
from fi_core.http import HttpPoster
from fi_core.logs import timed
from fi_core.storage import Root, held
from pydantic import BaseModel, ConfigDict

from job_framework.changes import Writes
from job_framework.interval import Interval
from job_framework.outputs import Append, FileSink, HttpSink
from job_framework.publish import Opener, Publication, PublishRefusedError
from job_framework.snapshots import PublishRecord

log = logging.getLogger(__name__)
LEDGER_FOLDER = "_job_framework/ledger"
LOCKS_FOLDER = "_job_framework/locks"
APPEND_LOCK_WAIT_S = 10.0
_HASH_BATCH_SIZE = 1024


class FileLedgerEntry(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True, validate_default=True, revalidate_instances="always", allow_inf_nan=False)

    run_id: str
    path: str
    interval_start: datetime | None = None
    interval_end: datetime | None = None
    rows: int
    published_at: datetime
    framework_version: str


def formatted(path: str, publication: Publication, *, file_safe: bool = False) -> str:
    """`path` with the run's scope filled in, as `valuations/{as_of_date}.csv`. When `file_safe=True`, bare `datetime`
    placeholders replace `:` with `-` so generated filenames are valid on Windows too."""
    if "{" not in path:
        return path
    scope: dict[str, object] = {"run_id": publication.run_id, "job": publication.job}
    if publication.interval is not None:
        scope |= publication.interval.binds()
    if not file_safe:
        try:
            return path.format(**scope)
        except KeyError as error:
            msg = f"{path} names {error}, which this run's scope does not give: {sorted(scope)}"
            raise RunError(msg) from None
    parts: list[str] = []
    for literal, field_name, format_spec, conversion in string.Formatter().parse(path):
        parts.append(literal)
        if field_name is None:
            continue
        if field_name not in scope:
            msg = f"{path} names {field_name!r}, which this run's scope does not give: {sorted(scope)}"
            raise RunError(msg)
        value = scope[field_name]
        has_spec = format_spec is not None and len(format_spec) > 0
        has_conv = conversion is not None and len(conversion) > 0
        if not has_spec and not has_conv:
            if isinstance(value, datetime):
                parts.append(value.isoformat().replace(":", "-"))
            elif isinstance(value, date):
                parts.append(value.isoformat())
            else:
                parts.append(str(value))
        else:
            spec = f"!{conversion}" if has_conv else ""
            spec += f":{format_spec}" if has_spec else ""
            parts.append(format(value, format_spec or "") if not has_conv else f"{{{spec}}}".format(value))
    return "".join(parts)


def _path_lock(opened: Root, key: str) -> Root:
    normalized = "/".join(part for part in key.replace("\\", "/").split("/") if part and part != ".")
    digest = hashlib.sha256(normalized.encode()).hexdigest()
    return opened / LOCKS_FOLDER / f"{digest}.lock"


def _target_lock(opened: Root, rel_target: str) -> Root:
    return _path_lock(opened, f"target:{rel_target}")


def _ledger_lock(opened: Root, book_rel: str) -> Root:
    return _path_lock(opened, f"ledger:{book_rel}")


def _matches_schema(existing: pa.Table, row: type[Row]) -> bool:
    expected = arrow_schema(row)
    if not existing.schema.equals(expected, check_metadata=False):
        return False
    for column in columns(row):
        if column.kind == "literal":
            expected_dict = pa.array(column.categories, pa.string())
            for chunk in existing.column(column.name).chunks:
                if not isinstance(chunk, pa.DictionaryArray) or not chunk.dictionary.equals(expected_dict):
                    return False
    return True


def publish_file(publication: Publication, name: str, sink: FileSink, writes: Writes, open_destination: Opener) -> PublishRecord:
    rows = writes.insert if writes.insert is not None else empty_table(sink.row)
    inserted_rows = rows.num_rows
    with open_destination(sink.destination) as opened, timed(log, "published file", output=name) as logged:
        if isinstance(opened, NoopDestination):
            return PublishRecord(status="skipped", at=publication.clock())
        if not isinstance(opened, Root):
            msg = f'{name} writes a file, and destination {sink.destination} is a {type(opened).__name__}: give it kind = "file"'
            raise RunError(msg)
        rel_target = formatted(sink.path, publication, file_safe=True)
        target = opened / rel_target
        if isinstance(sink.write, Append):
            book_rel = f"{LEDGER_FOLDER}/{publication.job}/{name}.jsonl"
            book = opened / book_rel
            locks = sorted({lock.path: lock for lock in (_ledger_lock(opened, book_rel), _target_lock(opened, rel_target))}.values(), key=lambda item: item.path)
            with ExitStack() as stack:
                for lock_file in locks:
                    stack.enter_context(held(lock_file, wait_s=APPEND_LOCK_WAIT_S))
                entries = _entries(book)
                if any(entry.run_id == publication.run_id for entry in entries):
                    log.info("already published", extra={"output": name})
                    return PublishRecord(status="committed", at=publication.clock(), counts={name: {"inserted": 0}})
                if not publication.again and (runs := _overlapping(entries, publication.interval)):
                    msg = f"{name} appends to {target.location}, and runs {', '.join(runs)} already published an overlapping interval: pass --again to append a second time"
                    raise PublishRefusedError(msg)
                if target.exists():
                    raw_existing = read_file(target)
                    expected = arrow_schema(sink.row)
                    if target.name.lower().endswith(".parquet") and _matches_schema(raw_existing, sink.row):
                        existing = pa.Table.from_arrays(raw_existing.columns, schema=expected)
                    else:
                        existing, _ = conform(raw_existing, sink.row, name=f"{target.location} as it is", naive="in_zone", extra="ignore")
                    rows = pa.concat_tables([existing, rows.replace_schema_metadata(expected.metadata)])
                write_file(target, rows, sink.row)
                entry = FileLedgerEntry(
                    run_id=publication.run_id,
                    path=target.location,
                    interval_start=publication.interval.start if publication.interval else None,
                    interval_end=publication.interval.end if publication.interval else None,
                    rows=inserted_rows,
                    published_at=publication.clock(),
                    framework_version=publication.version,
                )
                book.write_bytes(b"".join(f"{item.model_dump_json()}\n".encode() for item in [*entries, entry]))
        else:
            write_file(target, rows, sink.row)
        logged["rows"] = rows.num_rows
    return PublishRecord(status="committed", at=publication.clock(), counts={name: {"inserted": inserted_rows}})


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
    rows = writes.insert if writes.insert is not None else empty_table(sink.row)
    with open_destination(sink.destination) as opened, timed(log, "published http", output=name) as logged:
        if isinstance(opened, NoopDestination):
            return PublishRecord(status="skipped", at=publication.clock())
        if not isinstance(opened, httpx.Client):
            msg = f'{name} posts records, and destination {sink.destination} is a {type(opened).__name__}: give it kind = "http"'
            raise RunError(msg)
        poster = HttpPoster(opened, formatted(sink.path, publication), idempotent=sink.idempotent, batch_size=sink.batch_size, format_body=sink.format_body, clock=publication.clock)
        requests = poster.send(rows, idempotency_key=idempotency_key(publication, name, rows))
        logged["rows"], logged["requests"] = rows.num_rows, requests
    return PublishRecord(status="committed", at=publication.clock(), counts={name: {"sent": rows.num_rows, "requests": requests}})


def idempotency_key(publication: Publication, name: str, rows: pa.Table) -> str:
    """The same for the same rows of the same job, output and interval: a rerun of a day sends the keys it sent."""
    hasher = hashlib.sha256()
    if rows.num_rows == 0:
        hasher.update(b"[]")
    else:
        hasher.update(b"[")
        first = True
        for batch in rows.to_batches(max_chunksize=_HASH_BATCH_SIZE):
            for record in batch.to_pylist():
                if not first:
                    hasher.update(b", ")
                first = False
                hasher.update(json.dumps(record, sort_keys=True, default=str).encode())
        hasher.update(b"]")
    content = hasher.hexdigest()
    return hashlib.sha256(f"{publication.job}:{name}:{publication.partition}:{content}".encode()).hexdigest()
