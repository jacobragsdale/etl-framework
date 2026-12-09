import json
from pathlib import Path

import httpx
import pytest
from builders import DAY, Harness, Price, harness, price_job
from fi_core.files import read_file
from fi_core.storage import Root

import job_framework as jf
from job_framework import runs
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
