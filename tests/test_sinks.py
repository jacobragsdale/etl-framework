import json
import threading
import time
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Literal

import httpx
import pyarrow as pa
import pytest
from builders import CLOCK, DAY, Harness, Price, harness, price_job
from fi_core.files import read_file
from fi_core.storage import Root, held

import job_framework as jf
from job_framework import changes, publish, runs, sinks
from job_framework.contract import Job, JobError


class Report(jf.Outputs):
    report = jf.FileSink(Price, destination="files", path="prices/{as_of_date}.csv", write=jf.Replace())


class Ledger(jf.Outputs):
    history = jf.FileSink(Price, destination="files", path="history.parquet", write=jf.Append())


class Book(jf.Outputs):
    workbook = jf.FileSink(Price, destination="files", path="prices.xlsx", write=jf.Replace())


class Feed(jf.Outputs):
    feed = jf.HttpSink(Price, destination="api", path="/v1/prices", idempotent=False, batch_size=1)


class Skipped(jf.Outputs):
    feed = jf.HttpSink(Price, destination="noop", path="/v1/prices", idempotent=True)


def job_writing(folder: Path, outputs: type[jf.Outputs]) -> Job:
    return price_job(folder, Outputs=outputs, transform=lambda inputs: outputs(**dict.fromkeys(outputs.declared(), inputs.prices)))


def test_a_file_is_written_at_its_formatted_path(tmp_path: Path) -> None:
    result = harness(tmp_path).run(job_writing(tmp_path, Report), publish=True)
    assert result.record.status == "published"
    assert len(read_file(Root.at(tmp_path / "files" / "prices" / "2026-11-05.csv"))) == 2


def test_an_appended_file_keeps_its_guard_out_of_the_drop_zone(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    job = job_writing(tmp_path, Ledger)
    first = rig.run(job, publish=True)
    guard = tmp_path / "files" / "_job_framework" / "ledger" / job.name / "history.jsonl"
    assert json.loads(guard.read_text(encoding="utf-8"))["run_id"] == first.record.run_id
    refused = rig.run(job, publish=True)
    assert refused.exit_code == 5
    assert rig.run(job, publish=True, again=True).record.status == "published"
    assert Root.at(tmp_path / "files" / "history.parquet").read_arrow_table().num_rows == 4


def test_a_workbook_writes_through_fi_core(tmp_path: Path) -> None:
    assert harness(tmp_path).run(job_writing(tmp_path, Book), publish=True).record.status == "published"
    assert (tmp_path / "files" / "prices.xlsx").exists()


def test_records_post_with_a_stable_idempotency_key(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    job = job_writing(tmp_path, Feed)
    rig.run(job, publish=True)
    rig.run(job, publish=True)
    keys = [request.headers["Idempotency-Key"] for request in rig.sent]
    assert len(keys) == 4
    assert keys[:2] == keys[2:]
    assert json.loads(rig.sent[0].content)[0]["security_id"] == "XS1"


def test_a_failed_endpoint_that_is_not_idempotent_resumes_only_with_force(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    rig.api = lambda _request: httpx.Response(503)
    job = job_writing(tmp_path, Feed)
    failed = rig.run(job, publish=True)
    assert (failed.record.status, failed.exit_code) == ("partial", 6)
    assert failed.snapshot is not None
    rig.api = lambda _request: httpx.Response(200)
    with pytest.raises(JobError, match="--force"):
        runs.resume(job, failed.snapshot, rig.runtime())
    assert runs.resume(job, failed.snapshot, rig.runtime(), force=True).status == "published"


def test_a_noop_destination_is_skipped(tmp_path: Path) -> None:
    rig = Harness(tmp_path, harness(tmp_path).sql)
    result = rig.run(job_writing(tmp_path, Skipped), publish=True)
    assert result.record.publishes["http:feed"].status == "skipped"
    assert result.record.status == "published"
    assert DAY.isoformat() in (result.record.interval or "")


def test_append_file_sink_waits_for_target_lock_and_cleans_up(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    job = job_writing(tmp_path, Ledger)
    files_root = Root.at(tmp_path / "files")
    lock_path = sinks._target_lock(files_root, "history.parquet")  # noqa: SLF001 -- verifying the exact target lock path
    acquired = threading.Event()
    released_at: list[float] = []

    def hold_briefly() -> None:
        with held(lock_path):
            acquired.set()
            time.sleep(0.08)
            released_at.append(time.monotonic())

    holder = threading.Thread(target=hold_briefly)
    holder.start()
    assert acquired.wait(timeout=2.0)
    result = rig.run(job, publish=True)
    finished_at = time.monotonic()
    holder.join(timeout=2.0)
    assert result.record.status == "published"
    assert released_at
    assert finished_at >= released_at[0]
    assert not lock_path.exists()


def test_publish_file_writes_schema_typed_empty_file_when_insert_is_none(tmp_path: Path) -> None:
    rig = harness(tmp_path)
    sink = jf.FileSink(Price, destination="files", path="empty.parquet", write=jf.Replace())
    pub = publish.Publication(job="contoso_job", run_id="r1", interval=jf.Interval.day(DAY), again=False, version=jf.VERSION, clock=lambda: CLOCK)
    record = sinks.publish_file(pub, "report", sink, changes.Writes(), rig.destination)
    assert record.status == "committed"
    saved = Root.at(tmp_path / "files" / "empty.parquet").read_arrow_table()
    assert saved.num_rows == 0
    assert saved.column_names == ["security_id", "price_date", "close"]


def test_append_parquet_matches_schema_with_literal_columns_and_streams_idempotency_key(tmp_path: Path) -> None:
    class QuoteRow(jf.Row):
        security_id: Annotated[str, jf.MaxLength(12)]
        price_date: date
        close: Annotated[Decimal, jf.Precision(18, 6)]
        side: Literal["bid", "ask"]

    class QuoteLedger(jf.Outputs):
        quotes = jf.FileSink(QuoteRow, destination="files", path="quotes.parquet", write=jf.Append())

    job = price_job(tmp_path, Outputs=QuoteLedger, transform=lambda i: QuoteLedger(quotes=i.prices.assign(side="bid")))
    rig = harness(tmp_path)
    assert rig.run(job, publish=True).record.status == "published"
    existing = Root.at(tmp_path / "files" / "quotes.parquet").read_arrow_table()
    assert sinks._matches_schema(existing, QuoteRow)  # noqa: SLF001 -- verifying schema-match fast path
    assert rig.run(job, publish=True, again=True).record.status == "published"
    assert Root.at(tmp_path / "files" / "quotes.parquet").read_arrow_table().num_rows == 4

    # Streaming idempotency_key: 0 rows and >1024 rows are deterministic
    pub = publish.Publication(job="contoso_job", run_id="r1", interval=jf.Interval.day(DAY), again=False, version=jf.VERSION, clock=lambda: CLOCK)
    empty_table = pa.table({"security_id": pa.array([], pa.string())})
    assert sinks.idempotency_key(pub, "feed", empty_table) == sinks.idempotency_key(pub, "feed", empty_table)
    big = pa.table({"security_id": [f"XS{i}" for i in range(1500)]})
    k1 = sinks.idempotency_key(pub, "feed", big)
    k2 = sinks.idempotency_key(pub, "feed", big)
    assert k1 == k2
    assert k1 != sinks.idempotency_key(pub, "feed", empty_table)
