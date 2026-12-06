"""Non-SQL output sink publishers: `FileSink` (Parquet, CSV, JSON, Excel `.xlsx` with atomic writes and sidecar
idempotency ledger) and `HttpSink` (batched HTTP JSON delivery with `Idempotency-Key` header and local ledger guard).

I/O module: job code must never import this module."""

import hashlib
import io
import json
import logging
import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import cast

import httpx
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from openpyxl import Workbook
from pydantic import Field

from etl_framework.errors import InvalidData, Unavailable
from etl_framework.interval import Interval
from etl_framework.logs import timed
from etl_framework.outputs import Append, Changes, FileTarget, HttpTarget
from etl_framework.params import Model
from etl_framework.publish import Publication, PublishRefusedError
from etl_framework.rows import to_arrow_table
from etl_framework.snapshots import PublishRecord
from etl_framework.storage import Root

log = logging.getLogger(__name__)
_TRANSIENT_STATUS = frozenset({429, 502, 503, 504})


class FileLedgerEntry(Model):
    run_id: str
    job: str
    output: str
    path: str
    format: str
    interval_start: datetime | None = None
    interval_end: datetime | None = None
    rerun_safe: bool
    rows: int
    sha256: str
    published_at: datetime
    etl_version: str


class FileLedger(Model):
    entries: list[FileLedgerEntry] = Field(default_factory=list)


@dataclass(frozen=True)
class HttpDestination:
    url: str
    headers: Mapping[str, str]
    timeout_s: float = 30.0
    client: httpx.Client | None = None


def publish_file(publication: Publication, name: str, target: FileTarget, changes: Changes, *, root_for: Callable[[str | None], str | None]) -> PublishRecord:
    """Atomically write a `FileSink` output (Parquet, CSV, JSON, or Excel) and record its sidecar ledger."""
    key = f"file:{target.destination or 'local'}:{name}"
    try:
        with timed(log, "published file", output=name, format=target.format) as fields:
            frame = changes.insert if changes.insert is not None else target.row.empty()
            resolved = _resolve_file_location(target, publication.interval, root_for(target.destination))
            file_root = Root.at(resolved)
            ledger_root = _ledger_root(file_root)
            ledger = _read_ledger(ledger_root)
            if any(entry.run_id == publication.run_id and entry.output == name for entry in ledger.entries):
                log.info("file already published", extra={"output": name, "path": file_root.location})
                return PublishRecord(status="committed", at=publication.clock(), counts={name: {"written": 0}})
            if isinstance(target.write, Append) and publication.interval is not None and not publication.again:
                _refuse_if_overlapping(ledger, publication.job, name, publication.interval, file_root.location)
            payload = _serialize_file(frame, target, existing=file_root if isinstance(target.write, Append) and file_root.exists() else None)
            file_root.write_bytes(payload)
            digest = hashlib.sha256(payload).hexdigest()
            entry = FileLedgerEntry(
                run_id=publication.run_id,
                job=publication.job,
                output=name,
                path=file_root.location,
                format=target.format,
                interval_start=publication.interval.start if publication.interval is not None else None,
                interval_end=publication.interval.end if publication.interval is not None else None,
                rerun_safe=not isinstance(target.write, Append),
                rows=len(frame),
                sha256=digest,
                published_at=publication.clock(),
                etl_version=publication.version,
            )
            updated = FileLedger(entries=[*ledger.entries, entry])
            ledger_root.write_bytes(updated.model_dump_json(indent=2).encode())
            fields["rows"] = len(frame)
            fields["sha256"] = digest[:12]
    except Exception as error:
        log.exception("could not publish file sink %s", key)
        return PublishRecord(status="failed", at=publication.clock(), error=f"{type(error).__name__}: {error}")
    return PublishRecord(status="committed", at=publication.clock(), counts={name: {"written": len(frame)}})


def publish_http(publication: Publication, name: str, target: HttpTarget, changes: Changes, *, destination: HttpDestination) -> PublishRecord:
    """Publish a `HttpSink` output in batches with content-addressed `Idempotency-Key` headers when declared idempotent."""
    sent = 0
    batches_sent = 0
    try:
        with timed(log, "published http", output=name, destination=target.destination) as fields:
            frame = changes.insert if changes.insert is not None else target.row.empty()
            path = target.resolve_path(publication.interval)
            records = _frame_to_json_records(frame)
            batches = [records[idx : idx + target.batch_size] for idx in range(0, len(records), target.batch_size)] or [[]]
            for batch_index, batch in enumerate(batches):
                headers = dict(destination.headers)
                if target.idempotent:
                    scope = str(publication.interval) if publication.interval is not None else publication.run_id
                    content_hash = hashlib.sha256(json.dumps(batch, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()[:16]
                    token = hashlib.sha256(f"{publication.job}:{name}:{scope}:{batch_index}:{content_hash}".encode()).hexdigest()
                    headers[target.idempotency_header] = token
                body = {
                    "job": publication.job,
                    "output": name,
                    "run_id": publication.run_id,
                    "interval": str(publication.interval) if publication.interval is not None else None,
                    "batch": batch_index,
                    "records": batch,
                }
                _send_http_batch(destination, target.method, path, headers=headers, body=body, output=name)
                sent += len(batch)
                batches_sent += 1
            fields["rows"] = sent
            fields["batches"] = len(batches)
    except Exception as error:
        log.exception("could not publish http sink %s", name)
        status = "partial" if batches_sent > 0 else "failed"
        counts = {name: {"sent": sent}} if batches_sent > 0 else {}
        return PublishRecord(status=status, at=publication.clock(), counts=counts, error=f"{type(error).__name__}: {error}")
    return PublishRecord(status="committed", at=publication.clock(), counts={name: {"sent": sent}})


def _send_http_batch(  # noqa: PLR0913 -- HTTP request parts are keyword-only
    destination: HttpDestination, method: str, path: str, *, headers: Mapping[str, str], body: Mapping[str, object], output: str
) -> None:
    def do_request(client: httpx.Client) -> httpx.Response:
        try:
            return client.request(method, path, headers=headers, json=body, timeout=destination.timeout_s)
        except (httpx.TransportError, TimeoutError, OSError) as error:
            msg = f"http sink {output}: transport error calling {path}: {error}"
            raise Unavailable(msg) from error

    if destination.client is not None:
        response = do_request(destination.client)
    else:
        with httpx.Client(base_url=destination.url, timeout=destination.timeout_s) as client:
            response = do_request(client)
    if response.status_code in _TRANSIENT_STATUS:
        msg = f"http sink {output}: {path} replied HTTP {response.status_code}"
        raise Unavailable(msg)
    if response.status_code >= 400:  # noqa: PLR2004 -- HTTP error threshold
        msg = f"http sink {output}: {path} replied HTTP {response.status_code}: {response.text[:500]}"
        raise InvalidData(msg)


def _resolve_file_location(target: FileTarget, interval: Interval | None, base_root: str | None) -> str:
    resolved = target.resolve_path(interval)
    if "://" in resolved:
        return resolved
    if base_root is not None:
        return f"{base_root.rstrip('/')}/{resolved.lstrip('/')}"
    return resolved


def _ledger_root(file_root: Root) -> Root:
    return file_root.parent / f".{file_root.name}.etl-ledger.json"


def _read_ledger(ledger_root: Root) -> FileLedger:
    if not ledger_root.exists():
        return FileLedger()
    return FileLedger.model_validate_json(ledger_root.read_bytes())


def _refuse_if_overlapping(ledger: FileLedger, job: str, output: str, interval: Interval, location: str) -> None:
    if overlapping := _overlapping(ledger, job, output, interval):
        msg = f"{output} appends to {location}, and runs {', '.join(overlapping)} already published an overlapping interval: pass --again to append a second time"
        raise PublishRefusedError(msg)


def _overlapping(ledger: FileLedger, job: str, output: str, interval: Interval) -> list[str]:
    return sorted(
        {
            entry.run_id
            for entry in ledger.entries
            if entry.job == job
            and entry.output == output
            and not entry.rerun_safe
            and entry.interval_start is not None
            and entry.interval_end is not None
            and entry.interval_start < interval.end
            and entry.interval_end > interval.start
        }
    )


def _serialize_file(frame: pd.DataFrame, target: FileTarget, *, existing: Root | None) -> bytes:
    combined = _combine_append(frame, target, existing) if existing is not None else frame
    match target.format:
        case "parquet":
            buf = io.BytesIO()
            pq.write_table(to_arrow_table(combined), buf)
            return buf.getvalue()
        case "csv":
            return _to_csv_bytes(combined)
        case "json":
            records = _frame_to_json_records(combined)
            return (json.dumps(records, indent=2) + "\n").encode("utf-8")
        case "xlsx":
            return _to_xlsx_bytes(combined)


def _combine_append(frame: pd.DataFrame, target: FileTarget, existing: Root) -> pd.DataFrame:
    if target.format == "parquet":
        prior = existing.read_frame()
        return pd.concat([prior, frame], ignore_index=True)
    if target.format == "csv":
        prior = pd.read_csv(io.BytesIO(existing.read_bytes()), dtype=str, keep_default_na=False)
        from etl_framework.rows import conform  # noqa: PLC0415 -- avoid circular import

        return pd.concat([conform(prior, target.row, what=f"existing {existing.location}", naive="in_zone"), frame], ignore_index=True)
    if target.format == "json":
        raw_prior = json.loads(existing.read_bytes().decode("utf-8"))
        if not isinstance(raw_prior, list):
            msg = f"existing JSON file {existing.location} is not a list of records"
            raise InvalidData(msg)
        prior_df = pd.DataFrame(raw_prior)
        from etl_framework.rows import conform  # noqa: PLC0415 -- avoid circular import

        return pd.concat([conform(prior_df, target.row, what=f"existing {existing.location}", naive="in_zone"), frame], ignore_index=True)
    msg = f"Append() is not supported on existing {target.format} file {existing.location}; use Replace()"
    raise PublishRefusedError(msg)


def _to_csv_bytes(frame: pd.DataFrame) -> bytes:
    out = pd.DataFrame({str(col): [_csv_value(val) for val in _column_values(frame[col])] for col in frame.columns})
    return out.to_csv(index=False).encode("utf-8")


def _csv_value(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _to_xlsx_bytes(frame: pd.DataFrame) -> bytes:
    workbook = Workbook()
    sheet = workbook.active
    if sheet is None:  # pragma: no cover -- Workbook always has an active sheet
        msg = "Workbook created without an active sheet"
        raise AssertionError(msg)
    cols = [str(col) for col in frame.columns]
    sheet.append(cols)
    col_lists = [_column_values(frame[col]) for col in frame.columns]
    for row in zip(*col_lists, strict=True):
        sheet.append([_excel_value(val) for val in row])
    buf = io.BytesIO()
    workbook.save(buf)
    return buf.getvalue()


def _excel_value(value: object) -> object:
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value.replace(tzinfo=None)
    return value


def _frame_to_json_records(frame: pd.DataFrame) -> list[dict[str, object]]:
    cols = [str(col) for col in frame.columns]
    col_lists = [_column_values(frame[col]) for col in frame.columns]
    return [{col: _json_value(val) for col, val in zip(cols, row, strict=True)} for row in zip(*col_lists, strict=True)]


def _json_value(value: object) -> object:
    if value is None:
        return None
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return value


def _column_values(series: pd.Series) -> list[object]:
    if isinstance(series.dtype, pd.ArrowDtype):
        return cast("list[object]", pa.array(series.array, type=series.dtype.pyarrow_dtype).to_pylist())
    if isinstance(series.dtype, np.dtype) and np.issubdtype(series.dtype, np.floating):
        return [None if math.isnan(value) else float(value) for value in series.to_numpy(dtype=np.float64)]
    return [None if pd.isna(value) else value for value in series.tolist()]
