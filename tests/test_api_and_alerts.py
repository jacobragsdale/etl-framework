import json
import os
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import cast

import httpx
import pytest
from builders import CLOCK, DAY, META, PriceInputs, PriceOutputs, harness, module, price_job
from pydantic import BaseModel

import job_framework as jf
from job_framework import snapshots
from job_framework.alerts import SLACK_SECTION_LIMIT, SlackNotifier, alert, slack_payload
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


def test_slack_substitutes_env_vars_and_leaves_caller_client_open(tmp_path: Path) -> None:
    job = price_job(tmp_path, check=lambda _i, _o: ["price out of bounds"])
    record = harness(tmp_path).run(job).record
    payload = alert(job, record)
    with pytest.raises(LookupError, match="SLACK_WEBHOOK_URL"):
        SlackNotifier.configured({"slack_webhook_url": "${SLACK_WEBHOOK_URL}"}, environ={})
    notifier = SlackNotifier.configured({"slack_webhook_url": "${SLACK_WEBHOOK_URL}"}, environ={"SLACK_WEBHOOK_URL": "https://hooks.contoso.com/T2"})
    assert notifier is not None
    assert notifier.webhook_url == "https://hooks.contoso.com/T2"
    posted: list[httpx.Request] = []
    with httpx.Client(transport=httpx.MockTransport(lambda request: posted.append(request) or httpx.Response(200))) as client:
        assert notifier.send(payload, post=client)
        assert not client.is_closed
        assert notifier.send(payload, post=client)
        assert not client.is_closed
    assert len(posted) == 2


def test_alert_inferred_exit_code_critical_tier_partition_and_block_truncation(tmp_path: Path) -> None:
    critical_meta = META.model_copy(update={"tier": "critical", "sla": jf.Sla(deadline="08:00"), "runbook": jf.Runbook(impact="X" * 4000, steps=("Inspect upstream vendor feed",))})
    job = price_job(tmp_path, Meta=critical_meta, check=lambda _i, _o: ["Y" * 3500])
    failed_check = harness(tmp_path).run(job).record
    payload = alert(job, failed_check)
    assert (payload.event, payload.severity, payload.partition) == ("check_failed", "critical", "2026-11-05")
    body = slack_payload(payload)
    blocks = cast("list[dict[str, object]]", body["blocks"])
    for block in blocks:
        text = block.get("text")
        if block.get("type") == "section" and isinstance(text, dict):
            assert len(str(cast("dict[str, object]", text)["text"])) <= SLACK_SECTION_LIMIT

    incomplete = snapshots.RunRecord(run_id="r1", job=job.name, module=job.module, version=jf.VERSION, status="failed", started_at=CLOCK, exit_code=None)
    assert (alert(job, incomplete).exit_code, alert(job, incomplete).event) == (1, "failure")
    complete = snapshots.RunRecord(run_id="r2", job=job.name, module=job.module, version=jf.VERSION, status="published", started_at=CLOCK, exit_code=None)
    assert (alert(job, complete).exit_code, alert(job, complete).event) == (0, "success")


class NestedFilter(BaseModel):
    code: str = "00000"
    floor: Decimal = Decimal("0.00")
    effective: date = DAY


class TypedParams(jf.Params):
    nested: NestedFilter = NestedFilter()
    tolerance_shift: Decimal = Decimal("0.0")


def test_api_run_and_replay_env_file_typed_params_as_of_date_and_tolerances(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "contoso-jobs"\n', encoding="utf-8")
    job_dir = tmp_path / "jobs" / "prices"
    fixture_dir = job_dir / "tests" / "fixture"
    fixture_dir.mkdir(parents=True)
    (fixture_dir / "prices.csv").write_text("security_id,price_date,close\nXS1,2026-11-05,100.000000\nXS2,2026-11-05,10.000000\n", encoding="utf-8")
    env_snap = tmp_path / "env-snaps"
    (tmp_path / ".env").write_text(f"JOB_FRAMEWORK_SNAPSHOT_ROOT={env_snap}\nCONTOSO_MARKER=from_dotenv\n", encoding="utf-8")
    monkeypatch.delenv("JOB_FRAMEWORK_SNAPSHOT_ROOT", raising=False)
    monkeypatch.delenv("CONTOSO_MARKER", raising=False)
    monkeypatch.delenv("FI_ENVIRONMENT", raising=False)

    seen_params: list[TypedParams] = []

    def transform(inputs: PriceInputs, params: TypedParams) -> PriceOutputs:
        seen_params.append(params)
        return PriceOutputs(daily_prices=inputs.prices.assign(close=jf.decimal(inputs.prices["close"].astype("float64") + float(params.tolerance_shift), 6)))

    mod = module(job_dir, Meta=META, Params=TypedParams, Inputs=PriceInputs, Outputs=PriceOutputs, transform=transform)
    # Explicit missing env_file fails fast
    with pytest.raises(FileNotFoundError):
        jf.run(mod, fixture=True, env_file="nope.env")

    first = jf.run(mod, fixture=True, as_of=DAY, params={"nested.code": "00123", "nested.floor": Decimal("12.34567890123456789"), "nested.effective": date(2026, 11, 6)})
    assert first.ok
    assert "CONTOSO_MARKER" not in os.environ  # .env did not mutate os.environ
    assert first.snapshot is not None
    assert env_snap in Path(first.snapshot.root.path).parents
    assert seen_params[0].nested.code == "00123"
    assert seen_params[0].nested.floor == Decimal("12.34567890123456789")
    assert seen_params[0].nested.effective == date(2026, 11, 6)

    # Replay with small shift: fails exact, passes rtol=0.02 (10.0 -> 10.1 is 1% <= 2%), fails atol=0.05
    exact = jf.replay(mod, first.record.run_id, params={"tolerance_shift": Decimal("0.1")})
    assert not exact.same
    assert not jf.replay(mod, first.record.run_id, params={"tolerance_shift": Decimal("0.1")}, atol=0.05).same
    assert jf.replay(mod, first.record.run_id, params={"tolerance_shift": Decimal("0.1")}, atol=0.11).same
    assert jf.replay(mod, first.record.run_id, params={"tolerance_shift": Decimal("0.1")}, rtol=0.02).same

    # os.environ wins over .env, and env_file=None ignores .env
    override_snap = tmp_path / "override-snaps"
    monkeypatch.setenv("JOB_FRAMEWORK_SNAPSHOT_ROOT", str(override_snap))
    second = jf.run(mod, fixture=True, as_of=DAY)
    assert second.snapshot is not None
    assert override_snap in Path(second.snapshot.root.path).parents
    monkeypatch.delenv("JOB_FRAMEWORK_SNAPSHOT_ROOT")
    third = jf.run(mod, fixture=True, as_of=DAY, env_file=None)
    assert third.snapshot is not None
    assert (tmp_path / "snapshots") in Path(third.snapshot.root.path).parents
