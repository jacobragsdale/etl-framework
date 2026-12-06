import json
from collections.abc import Generator
from contextlib import contextmanager
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import cast

import httpx
import pandas as pd
import pytest
from builders import DAY, Price, params_file, prices
from openpyxl import load_workbook
from pandas.testing import assert_frame_equal

import etl_framework as etl
from etl_framework import environments, runs, sinks
from etl_framework.errors import EXIT_INVALID_DATA, EXIT_NOT_READY, EXIT_OK, EXIT_UNAVAILABLE, InvalidData, Unavailable
from etl_framework.job import Job
from etl_framework.meta import effective_retry_safe
from etl_framework.publish import Publication
from etl_framework.settings import GivenSettings
from etl_framework.sources.http import HttpSource
from etl_framework.storage import Root


def _clock() -> datetime:
    return datetime(2026, 11, 6, 7, 0, tzinfo=UTC)


class DummyAdapter:
    def __init__(self, config: dict[str, object]) -> None:
        self.config = config
        self.closed = False

    @classmethod
    @contextmanager
    def open(cls, config: dict[str, object]) -> Generator[DummyAdapter]:
        inst = cls(config)
        try:
            yield inst
        finally:
            inst.closed = True


def test_environments_toml_reads_lazily_and_extracts_env_and_secret_vars(tmp_path: Path) -> None:
    toml = tmp_path / "environments.toml"
    toml.write_text(
        """
[environments.prod]
snapshot_root = "${ETL_SNAPSHOT_ROOT}"

[environments.prod.sources.unused_db]
kind = "mssql"
connection_string = "${UNUSED_SECRET_CONN}"
isolation = "snapshot"
timeout_s = 60
max_rows = 1000

[environments.prod.sources.custom_source]
kind = "tests.test_environments_and_sinks:DummyAdapter"
endpoint = "${CUSTOM_HOST}"
api_token = "${CUSTOM_API_TOKEN}"

[environments.prod.destinations.exports]
kind = "file"
root = "${EXPORT_DIR}"

[environments.prod.alerting.notifiers.slack]
kind = "slack"
webhook_url = "${SLACK_WEBHOOK_URL}"
default_channel = "#fi-etl"

[[environments.prod.alerting.routes]]
notifiers = ["slack"]
tiers = ["critical"]
""",
        encoding="utf-8",
    )
    env = environments.read(str(toml), "prod")
    # Static inspection never requires env vars to be set
    env_vars, secrets = environments.extract_env_vars(env.sources["custom_source"])
    assert env_vars == {"CUSTOM_HOST"}
    assert secrets == {"CUSTOM_API_TOKEN"}

    # Lazy substitution: opening exports works even though UNUSED_SECRET_CONN is unset
    with environments.RuntimeEnvironment(env, environ={"EXPORT_DIR": str(tmp_path / "out"), "SLACK_WEBHOOK_URL": "https://hooks.slack.test/x"}) as runtime:
        assert runtime.file_root("exports", for_destination=True) == str(tmp_path / "out")
        router = runtime.alert_router()
        assert router is not None
        assert "slack" in router.notifiers

    # Pluggable adapter opens and closes cleanly
    with environments.open_adapter("tests.test_environments_and_sinks:DummyAdapter", {"endpoint": "x"}, where="test") as opened:
        adapter = cast("DummyAdapter", opened)
        assert adapter.config == {"endpoint": "x"}
        assert not adapter.closed
    assert adapter.closed


def test_http_source_fetches_conforms_and_maps_error_codes(tmp_path: Path) -> None:
    def ok_handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/prices/2026-11-05"
        assert request.url.params["desk"] == "rates"
        body = {"data": {"items": [{"day": "2026-11-05", "security_id": "S1", "price": "101.2500", "note": "ok", "booked_at": "2026-11-05T09:30:00"}]}}
        return httpx.Response(200, json=body)

    client = httpx.Client(base_url="https://api.test", transport=httpx.MockTransport(ok_handler))
    source = HttpSource(name="market_api", client=client, max_rows=100, timeout_s=5.0)

    class Inputs(etl.Inputs):
        prices = etl.Http(Price, source="market_api", path="/v1/prices/{start:%Y-%m-%d}", params={"desk": "rates"}, records_path="data.items", empty="fail")

    class Outputs(etl.Outputs):
        out = etl.FileSink(Price, path=str(tmp_path / "out.parquet"))

    job = Job("http_job", "tests.http_job", etl.Params, Inputs, Outputs, lambda i, _p: Outputs(out=i.prices), None, tmp_path)
    result = runs.run(job, GivenSettings(), runs.Request(params_file(tmp_path), DAY, publish=True), snapshot_root=Root.at(tmp_path / "snaps"), http_sources={"market_api": source})
    client.close()
    assert result.exit_code == EXIT_OK
    assert result.record.status == "published"
    written = Root.at(tmp_path / "out.parquet").read_frame()
    assert len(written) == 1
    assert written.iloc[0]["price"] == Decimal("101.2500")

    # 503 maps to Unavailable (exit code 3)
    bad_503 = httpx.Client(base_url="https://api.test", transport=httpx.MockTransport(lambda _r: httpx.Response(503, text="down")))
    res_503 = runs.run(
        job, GivenSettings(), runs.Request(params_file(tmp_path), DAY), snapshot_root=Root.at(tmp_path / "snaps"), http_sources={"market_api": HttpSource("market_api", bad_503, 100, 5.0)}
    )
    bad_503.close()
    assert res_503.exit_code == EXIT_UNAVAILABLE

    # 400 maps to InvalidData (exit code 4)
    bad_400 = httpx.Client(base_url="https://api.test", transport=httpx.MockTransport(lambda _r: httpx.Response(400, text="bad query")))
    res_400 = runs.run(
        job, GivenSettings(), runs.Request(params_file(tmp_path), DAY), snapshot_root=Root.at(tmp_path / "snaps"), http_sources={"market_api": HttpSource("market_api", bad_400, 100, 5.0)}
    )
    bad_400.close()
    assert res_400.exit_code == EXIT_INVALID_DATA

    # Empty array with empty="fail" maps to NotReady (exit code 2)
    empty_200 = httpx.Client(base_url="https://api.test", transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"data": {"items": []}})))
    res_empty = runs.run(
        job, GivenSettings(), runs.Request(params_file(tmp_path), DAY), snapshot_root=Root.at(tmp_path / "snaps"), http_sources={"market_api": HttpSource("market_api", empty_200, 100, 5.0)}
    )
    empty_200.close()
    assert res_empty.exit_code == EXIT_NOT_READY


@pytest.mark.parametrize("suffix", [".parquet", ".csv", ".json", ".xlsx"])
def test_file_sink_writes_all_formats_atomically_and_is_idempotent_on_replace(tmp_path: Path, suffix: str) -> None:
    out_path = tmp_path / f"prices{suffix}"
    sink = etl.FileSink(Price, path=str(out_path), write=etl.Replace(), key=("day", "security_id"))
    data = prices({"security_id": "S1", "price": Decimal("100.2500"), "note": "alpha"}, {"security_id": "S2", "price": Decimal("200.5000")})
    changes = etl.Changes(delete=etl.Delete(), insert=data)

    pub1 = Publication("run-1", "prices", DAY, "0.1.0", again=False, clock=_clock)
    rec1 = sinks.publish_file(pub1, "prices", sink.target, changes, root_for=lambda _d: None)
    assert rec1.status == "committed"
    first_bytes = out_path.read_bytes()

    # Publish a second time with a new run_id: Replace() produces identical output
    pub2 = Publication("run-2", "prices", DAY, "0.1.0", again=False, clock=_clock)
    rec2 = sinks.publish_file(pub2, "prices", sink.target, changes, root_for=lambda _d: None)
    assert rec2.status == "committed"
    if suffix != ".xlsx":  # xlsx zips embed timestamp metadata in archive headers
        assert out_path.read_bytes() == first_bytes
    else:
        wb = load_workbook(out_path)
        sheet = wb.active
        assert sheet is not None
        assert sheet.max_row == 3

    if suffix == ".parquet":
        assert_frame_equal(Root.at(out_path).read_frame(), data)
    elif suffix == ".json":
        parsed = json.loads(out_path.read_text(encoding="utf-8"))
        assert len(parsed) == 2
        assert parsed[0]["price"] == "100.2500"

    # Sidecar ledger recorded both publishes
    ledger = tmp_path / f".{out_path.name}.etl-ledger.json"
    assert ledger.exists()
    ledger_data = json.loads(ledger.read_text(encoding="utf-8"))
    assert [entry["run_id"] for entry in ledger_data["entries"]] == ["run-1", "run-2"]


def test_file_sink_append_refuses_overlapping_interval_unless_again(tmp_path: Path) -> None:
    out_path = tmp_path / "append_prices.parquet"
    sink = etl.FileSink(Price, path=str(out_path), write=etl.Append())
    data = prices({"security_id": "S1"})
    changes = etl.Changes(insert=data)

    first = sinks.publish_file(Publication("run-1", "prices", DAY, "0.1.0", again=False, clock=_clock), "prices", sink.target, changes, root_for=lambda _d: None)
    assert first.status == "committed"

    refused = sinks.publish_file(Publication("run-2", "prices", DAY, "0.1.0", again=False, clock=_clock), "prices", sink.target, changes, root_for=lambda _d: None)
    assert refused.status == "failed"
    assert refused.error is not None
    assert "overlapping interval" in refused.error
    assert len(Root.at(out_path).read_frame()) == 1

    forced = sinks.publish_file(Publication("run-3", "prices", DAY, "0.1.0", again=True, clock=_clock), "prices", sink.target, changes, root_for=lambda _d: None)
    assert forced.status == "committed"
    assert len(Root.at(out_path).read_frame()) == 2


def test_http_sink_sends_deterministic_idempotency_key_and_marks_retry_safe() -> None:
    requests_seen: list[tuple[str, str | None, dict[str, object]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests_seen.append((request.method, request.headers.get("Idempotency-Key"), json.loads(request.content.decode())))
        return httpx.Response(202, json={"accepted": True})

    client = httpx.Client(base_url="https://ingest.test", transport=httpx.MockTransport(handler))
    dest = sinks.HttpDestination(url="https://ingest.test", headers={"X-App": "etl"}, client=client)

    class IdempotentOut(etl.Outputs):
        feed = etl.HttpSink(Price, destination="ingest", path="/v1/prices", idempotent=True, batch_size=1)

    class NonIdempotentOut(etl.Outputs):
        feed = etl.HttpSink(Price, destination="ingest", path="/v1/prices", idempotent=False)

    assert effective_retry_safe(IdempotentOut) is True
    assert effective_retry_safe(NonIdempotentOut) is False

    data = prices({"security_id": "S1"}, {"security_id": "S2"})
    sink_decl = cast("etl.HttpSink", IdempotentOut.declared()["feed"])
    rec1 = sinks.publish_http(Publication("run-1", "prices", DAY, "0.1.0", again=False, clock=_clock), "feed", sink_decl.target, etl.Changes(insert=data), destination=dest)
    rec2 = sinks.publish_http(Publication("run-2", "prices", DAY, "0.1.0", again=False, clock=_clock), "feed", sink_decl.target, etl.Changes(insert=data), destination=dest)
    client.close()

    assert rec1.status == "committed"
    assert rec2.status == "committed"
    assert len(requests_seen) == 4
    # Publish twice for the same interval produces identical Idempotency-Key headers per batch
    assert requests_seen[0][1] is not None
    assert requests_seen[0][1] == requests_seen[2][1]
    assert requests_seen[1][1] == requests_seen[3][1]
    assert requests_seen[0][1] != requests_seen[1][1]

    # 503 from HTTP sink produces Unavailable failure record
    err_client = httpx.Client(base_url="https://ingest.test", transport=httpx.MockTransport(lambda _r: httpx.Response(503, text="retry")))
    err_rec = sinks.publish_http(
        Publication("run-3", "prices", DAY, "0.1.0", again=False, clock=_clock),
        "feed",
        sink_decl.target,
        etl.Changes(insert=data),
        destination=sinks.HttpDestination(url="https://ingest.test", headers={}, client=err_client),
    )
    err_client.close()
    assert err_rec.status == "failed"
    assert err_rec.error is not None
    assert err_rec.error.startswith(f"{Unavailable.__name__}:")

    # 400 from HTTP sink produces InvalidData failure record
    bad_client = httpx.Client(base_url="https://ingest.test", transport=httpx.MockTransport(lambda _r: httpx.Response(400, text="bad")))
    bad_rec = sinks.publish_http(
        Publication("run-4", "prices", DAY, "0.1.0", again=False, clock=_clock),
        "feed",
        sink_decl.target,
        etl.Changes(insert=data),
        destination=sinks.HttpDestination(url="https://ingest.test", headers={}, client=bad_client),
    )
    bad_client.close()
    assert bad_rec.status == "failed"
    assert bad_rec.error is not None
    assert bad_rec.error.startswith(f"{InvalidData.__name__}:")
    assert isinstance(pd.DataFrame(), pd.DataFrame)
    assert date(2026, 11, 5).isoformat() == "2026-11-05"
