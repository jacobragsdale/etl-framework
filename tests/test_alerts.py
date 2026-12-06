import json
from dataclasses import dataclass, field
from datetime import UTC, datetime, time
from email.message import Message
from email.mime.multipart import MIMEMultipart
from pathlib import Path
from typing import Self, cast

import httpx
from builders import DAY, Price, make_job, params_file, prices
from fi_job_contract.alerts import format_slack_payload
from pydantic import SecretStr

import etl_framework as etl
from etl_framework import runs
from etl_framework.alerts import Alert, AlertPolicy, AlertRoute, AlertRouter, EmailNotifier, MemoryNotifier, SlackNotifier, build_alert
from etl_framework.errors import EXIT_ERROR, EXIT_INVALID_DATA, EXIT_NOT_READY, EXIT_UNAVAILABLE
from etl_framework.job import Job
from etl_framework.settings import GivenSettings
from etl_framework.snapshots import RunRecord
from etl_framework.storage import Root


def _clock() -> datetime:
    return datetime(2026, 11, 6, 7, 15, tzinfo=UTC)


def _sample_job(*, tier: etl.Tier = "critical", team: str = "Fixed Income Quant", retry_safe: bool | None = None) -> Job:
    base = make_job(write=etl.ReplaceWhere(interval="day"))
    meta = etl.Meta(
        owner=etl.Owner(team=team, primary="fi-oncall", backup="fi-backup", slack="#fi-etl-alerts", email=("fi-quant@example.com",)),
        tier=tier,
        sla=etl.Sla(deadline=time(7, 30), timezone="America/New_York"),
        runbook=etl.Runbook(
            impact="Morning optimizers lack daily prices.", upstream="Control-M pricing extract.", steps=("Check run.json", "Replay locally"), url="https://wiki.example.com/runbooks/prices"
        ),
        blast_radius=("trellis://sma/morning_run",),
        retry_safe=retry_safe,
    )
    return Job(base.name, base.module, base.params, base.inputs, base.outputs, base.transform, base.check, base.directory, meta=meta)


def _record(*, status: str = "failed", exit_code: int = EXIT_INVALID_DATA, reasons: list[str] | None = None, error: str | None = None) -> RunRecord:
    return RunRecord(
        run_id="0193f200-0000-7000-8000-000000000099",
        job="prices",
        module="tests.prices",
        version="0.1.0",
        started_at=_clock(),
        finished_at=_clock(),
        params_path="params.json",
        params_sha256="deadbeef",
        status="partial" if status == "partial" else ("published" if status == "published" else "failed"),
        reasons=reasons or [],
        error=error,
        exit_code=exit_code,
    )


def test_slack_notifier_sends_block_kit_and_cloud_agent_json_metadata() -> None:
    captured: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(json.loads(request.content.decode()))
        return httpx.Response(200, text="ok")

    client = httpx.Client(transport=httpx.MockTransport(handler))
    notifier = SlackNotifier(name="slack", webhook_url=SecretStr("https://hooks.slack.test/services/T/B/X"), client=client)
    alert = build_alert(_sample_job(), _record(status="partial", exit_code=EXIT_ERROR, error="db2 failed", reasons=["check: bad row"]), environment="prod", clock=_clock)
    notifier.send(alert)
    client.close()

    assert len(captured) == 1
    payload = captured[0]
    assert payload["channel"] == "#fi-etl-alerts"
    assert isinstance(payload["blocks"], list)
    metadata = cast("dict[str, object]", payload["metadata"])
    assert metadata["event_type"] == "etl_framework_alert"
    event_payload = cast("dict[str, object]", metadata["event_payload"])
    assert event_payload["job"] == "prices"
    assert event_payload["replay_cmd"] == "etl replay prices 0193f200-0000-7000-8000-000000000099"
    assert event_payload["resume_cmd"] == "etl resume prices 0193f200-0000-7000-8000-000000000099"
    assert event_payload["blast_radius"] == ["trellis://sma/morning_run"]


@dataclass
class _FakeSmtp:
    sent: list[MIMEMultipart] = field(default_factory=list)
    tls_started: bool = False
    logged_in: tuple[str, str] | None = None

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def starttls(self) -> None:
        self.tls_started = True

    def login(self, user: str, password: str) -> None:
        self.logged_in = (user, password)

    def send_message(self, msg: MIMEMultipart) -> None:
        self.sent.append(msg)


def test_email_notifier_sends_plain_text_and_html_to_owner_and_default_recipients() -> None:
    smtp = _FakeSmtp()
    notifier = EmailNotifier(
        name="email",
        host="smtp.example.com",
        port=587,
        sender="etl@example.com",
        recipients=("ops@example.com",),
        username="mailer",
        password=SecretStr("secret"),
        smtp_factory=lambda _h, _p, _t: smtp,
    )
    alert = build_alert(_sample_job(), _record(exit_code=EXIT_INVALID_DATA, reasons=["check: stale price"]), environment="prod", clock=_clock)
    notifier.send(alert)

    assert smtp.tls_started is True
    assert smtp.logged_in == ("mailer", "secret")
    assert len(smtp.sent) == 1
    msg = smtp.sent[0]
    assert msg["To"] == "fi-quant@example.com, ops@example.com"
    assert "prices" in str(msg["Subject"])
    parts = msg.get_payload()
    assert isinstance(parts, list)
    assert len(parts) == 2
    assert isinstance(parts[0], Message)
    assert isinstance(parts[1], Message)
    plain_text = str(parts[0].get_payload(decode=True))
    html_body = str(parts[1].get_payload(decode=True))
    assert "etl replay prices 0193f200-0000-7000-8000-000000000099" in plain_text
    assert "Morning optimizers lack daily prices." in html_body


def test_noise_suppression_for_dry_run_not_ready_and_retriable_unavailable() -> None:
    mem = MemoryNotifier()
    router = AlertRouter(notifiers={"memory": mem}, routes=[AlertRoute(notifiers=("memory",), events=("failure", "check_failed", "not_ready", "sla_warning"))])

    # Dry run is always suppressed by default
    check_alert = build_alert(_sample_job(), _record(exit_code=EXIT_INVALID_DATA, reasons=["bad"]), clock=_clock)
    assert router.dispatch(check_alert, dry_run=True) == []
    assert router.dispatch(check_alert, dry_run=False) == ["memory"]

    # Early NotReady is suppressed, but fires when sla_risk=True
    not_ready = build_alert(_sample_job(), _record(exit_code=EXIT_NOT_READY, error="empty"), clock=_clock)
    assert router.dispatch(not_ready, dry_run=False, attempt=1, max_attempts=5, sla_risk=False) == []
    assert router.dispatch(not_ready, dry_run=False, attempt=1, max_attempts=5, sla_risk=True) == ["memory"]

    # Transient Unavailable on retry_safe job is suppressed until final attempt
    unavail = build_alert(_sample_job(retry_safe=True), _record(exit_code=EXIT_UNAVAILABLE, error="timeout"), clock=_clock)
    assert router.dispatch(unavail, dry_run=False, attempt=1, max_attempts=3) == []
    assert router.dispatch(unavail, dry_run=False, attempt=3, max_attempts=3) == ["memory"]

    # Non-retry_safe job fires immediately on Unavailable
    unavail_unsafe = build_alert(_sample_job(retry_safe=False), _record(exit_code=EXIT_UNAVAILABLE, error="timeout"), clock=_clock)
    assert router.dispatch(unavail_unsafe, dry_run=False, attempt=1, max_attempts=3) == ["memory"]


def test_routing_filters_by_tier_and_owner_and_isolates_notifier_errors() -> None:
    crit = MemoryNotifier(name="pager")
    std = MemoryNotifier(name="slack")

    class BrokenNotifier:
        name = "broken"

        def send(self, alert: Alert) -> None:
            msg = f"webhook down for {alert.job}"
            raise RuntimeError(msg)

    router = AlertRouter(
        notifiers={"pager": crit, "slack": std, "broken": BrokenNotifier()},
        routes=[AlertRoute(notifiers=("broken", "pager"), tiers=("critical",), owners=("Fixed Income Quant",)), AlertRoute(notifiers=("slack",), tiers=("standard",))],
    )
    alert_crit = build_alert(_sample_job(tier="critical"), _record(exit_code=EXIT_ERROR, error="boom"), clock=_clock)
    delivered = router.dispatch(alert_crit, dry_run=False)
    assert delivered == ["pager"]
    assert len(crit.sent) == 1
    assert len(std.sent) == 0

    alert_std = build_alert(_sample_job(tier="standard"), _record(exit_code=EXIT_ERROR, error="boom"), clock=_clock)
    assert router.dispatch(alert_std, dry_run=False) == ["slack"]


def test_runs_dispatch_never_alerts_on_local_fixture_dry_run_unless_opted_in(tmp_path: Path) -> None:
    folder = tmp_path / "data"
    folder.mkdir()
    (Root.at(folder) / "prices.parquet").write_frame(Price.empty())
    params = params_file(tmp_path)
    root = Root.at(tmp_path / "snapshots")

    mem = MemoryNotifier()
    router = AlertRouter(notifiers={"memory": mem})
    runs.run(_sample_job(), GivenSettings(), runs.Request(params, DAY, folder), snapshot_root=root, alert_router=router)
    assert mem.sent == []

    # Opt-in policy fires even on dry run when check fails
    (Root.at(folder) / "prices.parquet").write_frame(prices({}))
    base = _sample_job()
    failing = Job(base.name, base.module, base.params, base.inputs, base.outputs, base.transform, lambda _i, _o, _p: ["bad data"], base.directory, meta=base.meta)
    opt_in = AlertRouter(notifiers={"memory": mem}, policy=AlertPolicy(suppress_dry_run=False))
    runs.run(failing, GivenSettings(), runs.Request(params, DAY, folder), snapshot_root=root, alert_router=opt_in)
    assert len(mem.sent) == 1
    assert mem.sent[0].event == "check_failed"


def test_alert_formats_through_fi_job_contract_with_resume_as_recovery_after_a_partial_publish() -> None:
    partial = build_alert(_sample_job(), _record(status="partial", exit_code=EXIT_ERROR, error="db2 failed"), environment="prod", clock=_clock)
    payload = partial.to_payload()
    assert payload.recover_cmd == "etl resume prices 0193f200-0000-7000-8000-000000000099"
    assert payload.owner is not None
    assert payload.owner.team == "Fixed Income Quant"
    assert payload.sla is not None
    assert payload.sla.deadline == "07:30:00"
    assert payload.runbook is not None
    assert payload.runbook.steps == ("Check run.json", "Replay locally")
    assert payload.blast_radius == ("trellis://sma/morning_run",)

    slack = SlackNotifier(name="slack", webhook_url=SecretStr("https://hooks.slack.test/x")).build_payload(partial)
    assert slack["blocks"] == format_slack_payload(payload)["blocks"]

    failed = build_alert(_sample_job(), _record(exit_code=EXIT_ERROR, error="boom"), clock=_clock)
    assert failed.to_payload().recover_cmd == "etl replay prices 0193f200-0000-7000-8000-000000000099"
