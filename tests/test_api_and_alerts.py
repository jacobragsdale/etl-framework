import json
from pathlib import Path

import httpx
import pytest
from builders import harness, price_job

import job_framework as jf
from job_framework.alerts import SlackNotifier, alert
from job_framework.example import job as example


def test_jf_run_runs_a_job_on_its_fixture(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("JOB_FRAMEWORK_SNAPSHOT_ROOT", str(tmp_path))
    monkeypatch.delenv("FI_ENVIRONMENT", raising=False)
    result = jf.run(example, fixture=True, params={"include_closed_accounts": True})
    assert result.ok
    assert result.record.outputs["positions"].rows["insert"] == 4
    with pytest.raises(LookupError, match="no latest run"):
        jf.replay(example)  # a fixture run is a what-if, never latest
    assert jf.replay(example, result.record.run_id).same


def test_a_failed_run_alerts_slack(tmp_path: Path) -> None:
    def broken(inputs: jf.Inputs) -> jf.Outputs:
        raise ValueError(inputs)

    job = price_job(tmp_path, transform=broken)
    record = harness(tmp_path).run(job).record
    payload = alert(job, record)
    assert (payload.event, payload.exit_code, payload.recover_cmd) == ("failure", 1, None)  # a replay recovers nothing
    posted: list[httpx.Request] = []
    client = httpx.Client(transport=httpx.MockTransport(lambda request: posted.append(request) or httpx.Response(200)))
    notifier = SlackNotifier.configured({"slack_webhook_url": "https://hooks.contoso.com/T1"})
    assert notifier is not None
    assert notifier.send(payload, post=client)
    assert "blocks" in json.loads(posted[0].content)


def test_slack_is_opt_in() -> None:
    assert SlackNotifier.configured({}) is None
