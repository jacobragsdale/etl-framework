"""First-class operational alerting built into core: structured `Alert` payloads, pluggable `Notifier` protocol, built-in
`SlackNotifier` (Block Kit + machine-readable JSON metadata for Cloud Agent triage) and `EmailNotifier` (SMTP
plain-text + HTML), plus tier/owner/event routing and noise suppression. The Slack blocks and the email bodies come
from `fi_job_contract.alerts`, so every orchestrator and framework formats an incident the same way.

I/O module: job code must never import this module."""

import html
import logging
import smtplib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from types import TracebackType
from typing import Literal, Protocol, Self

import httpx
from fi_job_contract.alerts import AlertPayload, AlertSeverity, format_email_html, format_email_text, format_slack_payload
from pydantic import Field, SecretStr

from etl_framework.errors import EXIT_INVALID_DATA, EXIT_NOT_READY, EXIT_OK, EXIT_PARTIAL_PUBLISH, EXIT_UNAVAILABLE
from etl_framework.job import Job
from etl_framework.logs import utc_now
from etl_framework.meta import Owner, Runbook, Sla, Tier, derived_produces, effective_retry_safe
from etl_framework.params import Model
from etl_framework.snapshots import RunRecord

log = logging.getLogger(__name__)

type AlertEvent = Literal["failure", "not_ready", "sla_warning", "check_failed", "recovered", "success"]

DEFAULT_ROUTE_EVENTS: tuple[AlertEvent, ...] = ("failure", "check_failed", "sla_warning", "recovered")


class Alert(Model):
    """Structured operational incident payload sent to Slack, Email, or custom notifiers."""

    job: str
    run_id: str
    owner: Owner | None = None
    tier: Tier | None = None
    sla: Sla | None = None
    severity: AlertSeverity
    exit_code: int
    event: AlertEvent
    summary: str
    retry_safe: bool
    blast_radius: tuple[str, ...] = ()
    runbook: Runbook | None = None
    replay_cmd: str
    resume_cmd: str | None = None
    reasons: tuple[str, ...] = ()
    error: str | None = None
    dropped_rows: dict[str, int] = Field(default_factory=dict)
    labels: dict[str, str] = Field(default_factory=dict)
    environment: str | None = None
    at: datetime
    partition: str | None = None
    """The run's interval, when it had one."""

    @property
    def recover_cmd(self) -> str:
        """The command that recovers the run: `etl resume` after a partial publish, otherwise `etl replay`."""
        return self.resume_cmd if self.resume_cmd is not None else self.replay_cmd

    def to_payload(self) -> AlertPayload:
        """This alert as the shared `fi_job_contract` incident record its formatters take."""
        return AlertPayload(
            job=self.job,
            run_id=self.run_id,
            severity=self.severity,
            event=self.event,
            exit_code=self.exit_code,
            summary=self.summary,
            retry_safe=self.retry_safe,
            at=self.at,
            partition=self.partition,
            owner=self.owner.to_spec() if self.owner is not None else None,
            tier=self.tier,
            sla=self.sla.to_spec() if self.sla is not None else None,
            runbook=self.runbook.to_spec() if self.runbook is not None else None,
            blast_radius=self.blast_radius,
            recover_cmd=self.recover_cmd,
            reasons=self.reasons,
            error=self.error,
            environment=self.environment,
        )


class Notifier(Protocol):
    """Pluggable alert delivery sink."""

    @property
    def name(self) -> str: ...

    def send(self, alert: Alert) -> None: ...


class AlertRoute(Model):
    """Routes matching alerts to named notifiers by tier, owning team, and event type."""

    notifiers: tuple[str, ...]
    tiers: tuple[Tier, ...] = ()
    """Empty matches every tier."""
    owners: tuple[str, ...] = ()
    """Owning team names; empty matches every owner."""
    events: tuple[AlertEvent, ...] = DEFAULT_ROUTE_EVENTS
    """Alert events this route forwards."""

    def matches(self, alert: Alert) -> bool:
        if alert.event not in self.events:
            return False
        if self.tiers and alert.tier not in self.tiers:
            return False
        return not (self.owners and (alert.owner is None or alert.owner.team not in self.owners))


class AlertPolicy(Model):
    """Noise suppression rules: never spam on dry runs, early NotReady deferrals, or transient auto-retries."""

    suppress_dry_run: bool = True
    suppress_retriable_unavailable: bool = True
    notify_not_ready_after_attempt: int | None = None
    notify_on_success: bool = False


class SmtpClient(Protocol):
    def __enter__(self) -> Self: ...
    def __exit__(self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: TracebackType | None, /) -> object: ...
    def starttls(self) -> object: ...
    def login(self, user: str, password: str) -> object: ...
    def send_message(self, msg: MIMEMultipart) -> object: ...


@dataclass
class MemoryNotifier:
    """In-memory notifier for tests and local inspection."""

    name: str = "memory"
    sent: list[Alert] = field(default_factory=list)

    def send(self, alert: Alert) -> None:
        self.sent.append(alert)


@dataclass(frozen=True)
class SlackNotifier:
    """Delivers Block Kit + machine-readable Cloud Agent triage metadata to a Slack Incoming Webhook."""

    name: str
    webhook_url: SecretStr
    default_channel: str | None = None
    timeout_s: float = 10.0
    client: httpx.Client | None = None

    def build_payload(self, alert: Alert) -> dict[str, object]:
        """Slack Block Kit JSON from `fi_job_contract`, with the whole `Alert` as `metadata` for Cloud Agent triage."""
        channel = alert.owner.slack if alert.owner is not None and alert.owner.slack is not None else self.default_channel
        payload = format_slack_payload(alert.to_payload())
        payload["metadata"] = {"event_type": "etl_framework_alert", "event_payload": alert.model_dump(mode="json")}
        if channel is not None:
            payload["channel"] = channel
        return payload

    def send(self, alert: Alert) -> None:
        payload = self.build_payload(alert)
        url = self.webhook_url.get_secret_value()
        if self.client is not None:
            response = self.client.post(url, json=payload, timeout=self.timeout_s)
            response.raise_for_status()
            return
        with httpx.Client(timeout=self.timeout_s) as client:
            response = client.post(url, json=payload)
            response.raise_for_status()


@dataclass(frozen=True)
class EmailNotifier:
    """Delivers plain-text + HTML operational alerts over SMTP."""

    name: str
    host: str
    port: int = 587
    sender: str = "etl-alerts@localhost"
    recipients: tuple[str, ...] = ()
    username: str | None = None
    password: SecretStr | None = None
    use_tls: bool = True
    timeout_s: float = 10.0
    smtp_factory: Callable[[str, int, float], SmtpClient] | None = None

    def target_recipients(self, alert: Alert) -> tuple[str, ...]:
        combined: list[str] = []
        if alert.owner is not None:
            combined.extend(alert.owner.email)
        combined.extend(self.recipients)
        return tuple(dict.fromkeys(addr for addr in combined if addr.strip()))

    def build_message(self, alert: Alert) -> MIMEMultipart:
        to_addrs = self.target_recipients(alert)
        message = MIMEMultipart("alternative")
        message["Subject"] = f"[{alert.severity.upper()}][{alert.tier or 'unset'}] {alert.job}: {alert.event}"
        message["From"] = self.sender
        message["To"] = ", ".join(to_addrs)
        payload = alert.to_payload()
        message.attach(MIMEText(format_email_text(payload), "plain", "utf-8"))
        message.attach(MIMEText(_with_runbook(format_email_html(payload), alert.runbook), "html", "utf-8"))
        return message

    def send(self, alert: Alert) -> None:
        if not self.target_recipients(alert):
            log.info("skipping email alert: no recipients configured", extra={"job": alert.job, "notifier": self.name})
            return
        message = self.build_message(alert)
        factory = self.smtp_factory or _default_smtp
        with factory(self.host, self.port, self.timeout_s) as smtp:
            if self.use_tls:
                smtp.starttls()
            if self.username is not None and self.password is not None:
                smtp.login(self.username, self.password.get_secret_value())
            smtp.send_message(message)


def _default_smtp(host: str, port: int, timeout_s: float) -> SmtpClient:
    return smtplib.SMTP(host=host, port=port, timeout=timeout_s)


def _with_runbook(document: str, runbook: Runbook | None) -> str:
    """The shared HTML summary with the runbook added before `</body>`, so the on-call reader has it in the email."""
    if runbook is None:
        return document
    esc = html.escape
    parts = [f"<h3>Runbook</h3><p><b>Impact:</b> {esc(runbook.impact)}</p>"]
    if runbook.upstream:
        parts.append(f"<p><b>Upstream:</b> {esc(runbook.upstream)}</p>")
    if runbook.steps:
        parts.append("<ol>" + "".join(f"<li>{esc(step)}</li>" for step in runbook.steps) + "</ol>")
    if runbook.url is not None:
        parts.append(f"<p><b>Docs:</b> {esc(runbook.url)}</p>")
    head, body_end, tail = document.rpartition("</body>")
    if not body_end:
        return document + "".join(parts)
    return head + "".join(parts) + body_end + tail


@dataclass(frozen=True)
class AlertRouter:
    """Applies noise-suppression policy and delivers alerts to every matching notifier."""

    notifiers: Mapping[str, Notifier]
    routes: Sequence[AlertRoute] = ()
    policy: AlertPolicy = field(default_factory=AlertPolicy)

    def should_emit(self, alert: Alert, *, dry_run: bool, attempt: int = 1, max_attempts: int = 1, sla_risk: bool = False) -> bool:
        if dry_run and self.policy.suppress_dry_run:
            return False
        if alert.event == "success":
            return self.policy.notify_on_success
        if alert.event == "not_ready":
            if sla_risk:
                return True
            threshold = self.policy.notify_not_ready_after_attempt
            return threshold is not None and attempt >= threshold
        return not (alert.exit_code == EXIT_UNAVAILABLE and alert.retry_safe and self.policy.suppress_retriable_unavailable and attempt < max_attempts)

    def targets(self, alert: Alert) -> list[Notifier]:
        if not self.routes:
            if alert.event not in DEFAULT_ROUTE_EVENTS:
                return []
            return list(self.notifiers.values())
        chosen: list[Notifier] = []
        seen: set[str] = set()
        for route in self.routes:
            if not route.matches(alert):
                continue
            for name in route.notifiers:
                if name in self.notifiers and name not in seen:
                    chosen.append(self.notifiers[name])
                    seen.add(name)
        return chosen

    def dispatch(self, alert: Alert, *, dry_run: bool, attempt: int = 1, max_attempts: int = 1, sla_risk: bool = False) -> list[str]:
        """Deliver `alert` to every matching notifier when not suppressed. Returns the names of notifiers that succeeded."""
        if not self.should_emit(alert, dry_run=dry_run, attempt=attempt, max_attempts=max_attempts, sla_risk=sla_risk):
            log.info("alert suppressed", extra={"job": alert.job, "event": alert.event, "exit_code": alert.exit_code, "dry_run": dry_run, "attempt": attempt})
            return []
        delivered: list[str] = []
        for notifier in self.targets(alert):
            try:
                notifier.send(alert)
                delivered.append(notifier.name)
            except Exception:
                log.exception("alert delivery failed", extra={"job": alert.job, "event": alert.event, "notifier": notifier.name})
        return delivered


def build_alert(  # noqa: PLR0913 -- keyword-only context fields for alert construction
    job: Job, record: RunRecord, *, environment: str | None = None, event: AlertEvent | None = None, clock: Callable[[], datetime] = utc_now, dropped_rows: Mapping[str, int] | None = None
) -> Alert:
    """Build a structured `Alert` from a job's contract and finished `RunRecord`."""
    exit_code = record.exit_code if record.exit_code is not None else (EXIT_OK if record.status in {"checked", "published"} else 1)
    resolved_event = event if event is not None else _event_for(record, exit_code)
    severity = _severity_for(resolved_event, job.meta.tier if job.meta is not None else None)
    blast_radius = job.meta.blast_radius if job.meta is not None and job.meta.blast_radius else derived_produces(job.outputs, job.meta)
    summary_text = _summary_for(record, resolved_event, exit_code)
    return Alert(
        job=job.name,
        run_id=record.run_id,
        owner=job.meta.owner if job.meta is not None else None,
        tier=job.meta.tier if job.meta is not None else None,
        sla=job.meta.sla if job.meta is not None else None,
        severity=severity,
        exit_code=exit_code,
        event=resolved_event,
        summary=summary_text,
        retry_safe=effective_retry_safe(job.outputs, job.meta),
        blast_radius=blast_radius,
        runbook=job.meta.runbook if job.meta is not None else None,
        replay_cmd=f"etl replay {job.name} {record.run_id}",
        resume_cmd=f"etl resume {job.name} {record.run_id}" if record.status == "partial" else None,
        reasons=tuple(record.reasons),
        error=record.error,
        dropped_rows=dict(dropped_rows or {}),
        labels=dict(record.labels),
        environment=environment,
        at=clock(),
        partition=record.interval,
    )


def _event_for(record: RunRecord, exit_code: int) -> AlertEvent:
    if record.status in {"checked", "published"}:
        return "success"
    if exit_code == EXIT_NOT_READY:
        return "not_ready"
    if exit_code == EXIT_INVALID_DATA:
        return "check_failed"
    return "failure"


def _severity_for(event: AlertEvent, tier: Tier | None) -> AlertSeverity:
    if event in {"success", "recovered"}:
        return "info"
    if event in {"not_ready", "sla_warning"}:
        return "warning"
    return "critical" if tier == "critical" else "error"


def _summary_for(record: RunRecord, event: AlertEvent, exit_code: int) -> str:
    if event == "success":
        return f"{record.job} {record.status} (run_id={record.run_id})"
    if event == "not_ready":
        return f"{record.job} deferred: upstream data not ready (exit_code={exit_code})"
    if event == "check_failed":
        return f"{record.job} failed validation/checks with {len(record.reasons)} reason(s); nothing published"
    if record.status == "partial" or exit_code == EXIT_PARTIAL_PUBLISH:
        return f"{record.job} published partially (exit_code={exit_code}); run `etl resume {record.job} {record.run_id}` to finish"
    return f"{record.job} failed (exit_code={exit_code}): {record.error or '; '.join(record.reasons[:2]) or 'see run.json'}"
