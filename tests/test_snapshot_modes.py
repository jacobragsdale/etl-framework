"""What a snapshot keeps: zstd Parquet that round-trips, no frames for a run not ready, and `Meta.snapshot_mode`."""

from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import httpx
import pandas as pd
import pyarrow.parquet as pq
import pytest
from builders import DAY, Price, data_folder, make_job, params_file, prices
from pandas.testing import assert_frame_equal

import etl_framework as etl
from etl_framework import runs, sinks, snapshots
from etl_framework.errors import EXIT_INVALID_DATA, EXIT_NOT_READY, EXIT_OK, EXIT_PARTIAL_PUBLISH, NotReady
from etl_framework.job import Job
from etl_framework.meta import SnapshotMode
from etl_framework.settings import GivenSettings
from etl_framework.storage import Root

METADATA = ["params.json", "run.json"]
FRAMES = ["inputs/prices.parquet", "outputs/prices/insert.parquet"]


def clock() -> datetime:
    return datetime(2026, 11, 6, 6, 0, tzinfo=UTC)


def with_mode(job: Job, mode: SnapshotMode) -> Job:
    owner = etl.Owner(team="Fixed Income Quant", primary="fi-oncall", slack="#fi-etl")
    return replace(job, meta=etl.Meta(owner=owner, tier="standard", runbook=etl.Runbook(impact="Prices are late."), snapshot_mode=mode))


def files_of(result: runs.Result) -> list[str]:
    assert result.snapshot is not None
    folder = Path(result.snapshot.root.path)
    return sorted(path.relative_to(folder).as_posix() for path in folder.rglob("*") if path.is_file())


def run(tmp_path: Path, job: Job, frame: pd.DataFrame, *, snapshot_mode: SnapshotMode | None = None) -> runs.Result:
    request = runs.Request(params_file(tmp_path), DAY, data_folder(tmp_path, frame), snapshot_mode=snapshot_mode)
    return runs.run(job, GivenSettings(), request, snapshot_root=Root.at(tmp_path / "snapshots"), clock=clock)


def stale(_inputs: object, _outputs: object, _params: object) -> list[str]:
    return ["prices look stale"]


def test_parquet_is_zstd_and_round_trips_decimals_and_zoned_datetimes(tmp_path: Path) -> None:
    frame = prices({"price": Decimal("101.2345"), "booked_at": datetime(2026, 11, 5, 21, 0, tzinfo=UTC), "note": "late"}, {"security_id": "S2"})
    target = Root.at(tmp_path) / "prices.parquet"
    target.write_frame(frame)
    metadata = pq.ParquetFile(tmp_path / "prices.parquet").metadata
    assert {metadata.row_group(0).column(index).compression for index in range(metadata.num_columns)} == {"ZSTD"}
    assert_frame_equal(target.read_frame(), frame)


def test_a_snapshot_of_more_frames_than_writers_saves_and_reads_back_each_one(tmp_path: Path) -> None:
    inputs = {f"prices_{index}": prices({"security_id": f"S{index}"}) for index in range(snapshots.WRITERS * 2 + 1)}
    record = snapshots.RunRecord(run_id="run-1", job="prices", module="tests.prices", version="0", started_at=clock(), params_path="p", params_sha256="x", status="checked")
    changes = {"prices": etl.outputs.Changes(None, None, None, prices({"security_id": "S9"}))}
    saved = snapshots.write(Root.at(tmp_path), record, "{}", inputs, changes)
    read = saved.inputs()
    assert sorted(read) == sorted(inputs)
    for name, frame in inputs.items():
        assert_frame_equal(read[name], frame)
    assert_frame_equal(Root.at(tmp_path / "prices" / "run-1" / "outputs" / "prices" / "insert.parquet").read_frame(), prices({"security_id": "S9"}))


def test_a_run_not_ready_saves_only_its_record_and_params_and_refuses_a_replay(tmp_path: Path) -> None:
    def not_landed(_inputs: object, _outputs: object, _params: object) -> list[str]:
        msg = "the vendor feed has not landed"
        raise NotReady(msg)

    job = make_job(write=etl.Append(), check=not_landed)
    result = run(tmp_path, job, prices({}))
    assert result.exit_code == EXIT_NOT_READY
    assert result.record.frames_saved is False
    assert files_of(result) == METADATA
    assert result.snapshot is not None
    assert result.snapshot.record().frames_saved is False
    with pytest.raises(ValueError, match="saved no Parquet frames"):
        runs.replay(job, result.snapshot)


@pytest.mark.parametrize(
    ("mode", "check", "expected"),
    [
        ("full", None, METADATA + FRAMES),
        ("full", stale, METADATA + FRAMES),
        ("on_failure", None, METADATA),
        ("on_failure", stale, METADATA + FRAMES),
        ("metadata_only", None, METADATA),
        ("metadata_only", stale, METADATA),
    ],
)
def test_the_snapshot_mode_decides_whether_a_run_that_passed_or_failed_its_checks_keeps_its_frames(
    tmp_path: Path, mode: SnapshotMode, check: Callable[..., object] | None, expected: list[str]
) -> None:
    result = run(tmp_path, with_mode(make_job(write=etl.Append(), check=check), mode), prices({}))
    assert result.exit_code == (EXIT_OK if check is None else EXIT_INVALID_DATA)
    assert files_of(result) == sorted(expected)
    assert result.record.frames_saved is (expected != METADATA)


def test_the_request_overrides_the_jobs_snapshot_mode(tmp_path: Path) -> None:
    result = run(tmp_path, with_mode(make_job(write=etl.Append()), "metadata_only"), prices({}), snapshot_mode="full")
    assert files_of(result) == sorted(METADATA + FRAMES)


def test_a_failed_check_in_on_failure_mode_replays_on_what_the_run_read(tmp_path: Path) -> None:
    job = with_mode(make_job(write=etl.Append(), check=stale), "on_failure")
    failed = run(tmp_path, job, prices({"security_id": "S2"}))
    assert failed.snapshot is not None
    replayed, diffs = runs.replay(with_mode(make_job(write=etl.Append()), "on_failure"), failed.snapshot)
    assert replayed.record.status == "checked"
    assert diffs == []
    replayed_changes = replayed.changes("prices")
    assert replayed_changes is not None
    assert replayed_changes.insert is not None
    assert_frame_equal(replayed_changes.insert, prices({"security_id": "S2"}))


def http_job(tmp_path: Path, mode: SnapshotMode) -> Job:
    class Inputs(etl.Inputs):
        prices = etl.File(Price, path="prices.parquet", empty="fail")

    class Outputs(etl.Outputs):
        webhook = etl.HttpSink(Price, destination="downstream", path="/ingest", idempotent=True, batch_size=1)

    return with_mode(Job("webhook", "tests.webhook", etl.Params, Inputs, Outputs, lambda inputs, _params: Outputs(webhook=inputs.prices), None, tmp_path), mode)


def downstream(responses: list[int]) -> tuple[dict[str, sinks.HttpDestination], list[httpx.Request]]:
    """An HTTP destination that answers each request with the next status in `responses`, and what it received."""
    received: list[httpx.Request] = []

    def answer(request: httpx.Request) -> httpx.Response:
        received.append(request)
        return httpx.Response(responses[len(received) - 1])

    client = httpx.Client(transport=httpx.MockTransport(answer), base_url="https://api.contoso.test")
    return {"downstream": sinks.HttpDestination(url="https://api.contoso.test", headers={}, client=client)}, received


def publish(tmp_path: Path, job: Job, destinations: dict[str, sinks.HttpDestination]) -> runs.Result:
    request = runs.Request(params_file(tmp_path), DAY, data_folder(tmp_path, prices({"security_id": "S1"}, {"security_id": "S2"})), publish=True)
    return runs.run(job, GivenSettings(), request, snapshot_root=Root.at(tmp_path / "snapshots"), clock=clock, http_destinations=destinations)


def test_a_published_run_in_on_failure_mode_keeps_no_frames(tmp_path: Path) -> None:
    destinations, _ = downstream([200, 200])
    result = publish(tmp_path, http_job(tmp_path, "on_failure"), destinations)
    assert result.record.status == "published"
    assert files_of(result) == METADATA
    assert result.record.frames_saved is False


def test_a_partial_publish_in_on_failure_mode_saves_its_frames_and_resumes(tmp_path: Path) -> None:
    job = http_job(tmp_path, "on_failure")
    failing, _ = downstream([200, 503])
    partial = publish(tmp_path, job, failing)
    assert partial.exit_code == EXIT_PARTIAL_PUBLISH
    assert files_of(partial) == sorted([*METADATA, "inputs/prices.parquet", "outputs/webhook/insert.parquet"])
    source = snapshots.find(Root.at(tmp_path / "snapshots"), partial.record.run_id, job.name)
    assert source.record().frames_saved is True

    working, received = downstream([200, 200])
    resumed = runs.resume(job, source, GivenSettings(), http_destinations=working, clock=clock)
    assert resumed.status == "published"
    assert len(received) == 2


def test_a_partial_publish_in_metadata_only_mode_refuses_a_resume(tmp_path: Path) -> None:
    job = http_job(tmp_path, "metadata_only")
    failing, _ = downstream([503])
    partial = publish(tmp_path, job, failing)
    assert partial.record.status == "failed"
    assert files_of(partial) == METADATA
    working, received = downstream([200, 200])
    with pytest.raises(ValueError, match="saved no Parquet frames"):
        runs.resume(job, snapshots.find(Root.at(tmp_path / "snapshots"), partial.record.run_id, job.name), GivenSettings(), http_destinations=working)
    assert received == []
