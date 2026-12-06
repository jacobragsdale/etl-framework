from datetime import date
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from builders import DAY, Price, params_file, prices
from fi_job_contract import EXIT_OK, EXIT_PARTIAL_PUBLISH, load_manifest, parse_termination_status
from pydantic import ValidationError

import etl_framework as etl
from etl_framework import cli, manifest, runs, sinks, snapshots
from etl_framework.job import Job
from etl_framework.settings import GivenSettings
from etl_framework.storage import Root


def test_partial_publish_with_transient_http_error_exits_6_and_resumes_cleanly(tmp_path: Path) -> None:
    folder = tmp_path / "data"
    folder.mkdir()
    (Root.at(folder) / "prices.parquet").write_frame(prices({"security_id": "S1"}, {"security_id": "S2"}))
    params = params_file(tmp_path)
    out_dir = tmp_path / "exports"
    status_file = tmp_path / "termination-log"
    snap_root = Root.at(tmp_path / "snapshots")

    class Inputs(etl.Inputs):
        prices = etl.File(Price, path="prices.parquet", empty="fail")

    class Outputs(etl.Outputs):
        export = etl.FileSink(Price, path=str(out_dir / "prices_{start:%Y-%m-%d}.parquet"), write=etl.Replace())
        webhook = etl.HttpSink(Price, destination="downstream", path="/ingest", idempotent=True, batch_size=1)

    job = Job("mixed_publish", "tests.mixed_publish", etl.Params, Inputs, Outputs, lambda i, _p: Outputs(export=i.prices, webhook=i.prices), None, tmp_path)

    # FileSink commits, HttpSink fails on batch 0 with HTTP 503 (Unavailable): must be PARTIAL (6), NOT Unavailable (4).
    failing_client = httpx.Client(transport=httpx.MockTransport(lambda _req: httpx.Response(503, text="busy")), base_url="https://api.contoso.test")
    failing_dest = {"downstream": sinks.HttpDestination(url="https://api.contoso.test", headers={}, client=failing_client)}
    res = runs.run(job, GivenSettings(), runs.Request(params, DAY, folder, publish=True, status_path=status_file), snapshot_root=snap_root, http_destinations=failing_dest)
    assert res.record.status == "partial"
    assert res.exit_code == EXIT_PARTIAL_PUBLISH
    parsed_status = parse_termination_status(status_file.read_text(encoding="utf-8"))
    assert parsed_status is not None
    assert parsed_status.outcome == "partial_publish"
    assert parsed_status.side_effects == "partial"
    assert parsed_status.recover_cmd == f"etl resume mixed_publish {res.record.run_id}"

    # Resume completes the remaining HttpSink without re-failing on FileSink.
    sent_keys: list[str] = []

    def ok_handler(request: httpx.Request) -> httpx.Response:
        sent_keys.append(request.headers["Idempotency-Key"])
        return httpx.Response(200, json={"ok": True})

    ok_client = httpx.Client(transport=httpx.MockTransport(ok_handler), base_url="https://api.contoso.test")
    ok_dest = {"downstream": sinks.HttpDestination(url="https://api.contoso.test", headers={}, client=ok_client)}
    resumed = runs.resume(job, snapshots.find(snap_root, res.record.run_id, job.name), GivenSettings(), http_destinations=ok_dest, status_path=status_file)
    assert resumed.status == "published"
    assert resumed.exit_code == EXIT_OK
    assert len(sent_keys) == 2


def test_half_sent_batched_http_sink_reports_partial_and_exits_6(tmp_path: Path) -> None:
    folder = tmp_path / "data"
    folder.mkdir()
    (Root.at(folder) / "prices.parquet").write_frame(prices({"security_id": "S1"}, {"security_id": "S2"}))
    params = params_file(tmp_path)
    snap_root = Root.at(tmp_path / "snapshots")

    class Inputs(etl.Inputs):
        prices = etl.File(Price, path="prices.parquet", empty="fail")

    class Outputs(etl.Outputs):
        webhook = etl.HttpSink(Price, destination="downstream", path="/ingest", idempotent=True, batch_size=1)

    job = Job("http_only", "tests.http_only", etl.Params, Inputs, Outputs, lambda i, _p: Outputs(webhook=i.prices), None, tmp_path)
    calls = {"n": 0}

    def second_fails(_request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(200) if calls["n"] == 1 else httpx.Response(503)

    client = httpx.Client(transport=httpx.MockTransport(second_fails), base_url="https://api.contoso.test")
    dest = {"downstream": sinks.HttpDestination(url="https://api.contoso.test", headers={}, client=client)}
    res = runs.run(job, GivenSettings(), runs.Request(params, DAY, folder, publish=True), snapshot_root=snap_root, http_destinations=dest)
    assert res.record.publishes["http:webhook"].status == "partial"
    assert res.record.status == "partial"
    assert res.exit_code == EXIT_PARTIAL_PUBLISH


def test_http_idempotency_key_changes_when_payload_changes(tmp_path: Path) -> None:
    keys: list[str] = []

    def capture(request: httpx.Request) -> httpx.Response:
        keys.append(request.headers["Idempotency-Key"])
        return httpx.Response(200)

    client = httpx.Client(transport=httpx.MockTransport(capture), base_url="https://api.contoso.test")
    dest = {"downstream": sinks.HttpDestination(url="https://api.contoso.test", headers={}, client=client)}
    folder = tmp_path / "data"
    folder.mkdir()
    params = params_file(tmp_path)
    snap_root = Root.at(tmp_path / "snapshots")

    class Inputs(etl.Inputs):
        prices = etl.File(Price, path="prices.parquet", empty="fail")

    class Outputs(etl.Outputs):
        webhook = etl.HttpSink(Price, destination="downstream", path="/ingest", idempotent=True)

    job = Job("idemp_http", "tests.idemp_http", etl.Params, Inputs, Outputs, lambda i, _p: Outputs(webhook=i.prices), None, tmp_path)

    (Root.at(folder) / "prices.parquet").write_frame(prices({"security_id": "S1", "price": Decimal("100.00")}))
    runs.run(job, GivenSettings(), runs.Request(params, DAY, folder, publish=True), snapshot_root=snap_root, http_destinations=dest)
    # Same data -> identical key
    runs.run(job, GivenSettings(), runs.Request(params, DAY, folder, publish=True), snapshot_root=snap_root, http_destinations=dest)
    # Corrected data for same interval -> distinct key
    (Root.at(folder) / "prices.parquet").write_frame(prices({"security_id": "S1", "price": Decimal("101.50")}))
    runs.run(job, GivenSettings(), runs.Request(params, DAY, folder, publish=True), snapshot_root=snap_root, http_destinations=dest)

    assert keys[0] == keys[1]
    assert keys[2] != keys[0]


def test_as_of_cli_flag_and_meta_rejects_schedule_plus_consumes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ValidationError, match="both schedule and consumes"):
        etl.Meta(owner=etl.Owner(team="Contoso", primary="alice", slack="#alerts"), tier="standard", runbook=etl.Runbook(impact="Delayed."), schedule="0 6 * * 1-5", consumes=("prices_eod",))

    assert etl.Interval.for_date(date(2026, 11, 5)) == DAY
    assert DAY.as_of_date == date(2026, 11, 5)

    # Verify manifest emitted by etl-framework parses cleanly via fi_job_contract.load_manifest.
    out = tmp_path / "manifest.json"
    monkeypatch.delenv("JOB_STATUS_PATH", raising=False)
    assert cli.main(["manifest", "etl_framework.example.job", "--output", str(out)]) == 0
    loaded = load_manifest(out.read_bytes())
    assert loaded.schema_version == "2"
    assert loaded.jobs[0].args[0] == "run"
    assert loaded.jobs[0].date_arg == "--as-of"
    assert manifest.SCHEMA_VERSION == "2"
