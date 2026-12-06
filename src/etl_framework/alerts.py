"""First-class operational alerting built into core: structured `Alert` payloads, pluggable `Notifier` protocol, built-in
`SlackNotifier` (Block Kit + machine-readable JSON metadata for Cloud Agent triage) and `EmailNotifier` (SMTP
plain-text + HTML), plus tier/owner/event routing and noise suppression.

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
from pydantic import Field, SecretStr

from etl_framework.errors import EXIT_INVALID_DATA, EXIT_NOT_READY, EXIT_OK, EXIT_UNAVAILABLE
from etl_framework.job import Job
from etl_framework.logs import utc_now
from etl_framework.meta import Owner, Runbook, Sla, Tier, derived_produces, effective_retry_safe
from etl_framework.params import Model
from etl_framework.snapshots import RunRecord

log = logging.getLogger(__name__)

type AlertSeverity = Literal["critical", "error", "warning", "info"]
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
        """Build Slack Block Kit JSON plus structured `metadata` for automated Cloud Agent triage."""
        channel = alert.owner.slack if alert.owner is not None and alert.owner.slack is not None else self.default_channel
        header = f"[{alert.severity.upper()}] {alert.job}: {alert.event.replace('_', ' ')}"
        owner_text = alert.owner.label() if alert.owner is not None else "unassigned"
        fields: list[dict[str, str]] = [
            {"type": "mrkdwn", "text": f"*Job:*\n`{alert.job}`"},
            {"type": "mrkdwn", "text": f"*Run ID:*\n`{alert.run_id}`"},
            {"type": "mrkdwn", "text": f"*Owner:*\n{owner_text}"},
            {"type": "mrkdwn", "text": f"*Tier:*\n`{alert.tier or 'unset'}`"},
            {"type": "mrkdwn", "text": f"*Exit Code:*\n`{alert.exit_code}`"},
            {"type": "mrkdwn", "text": f"*Retry Safe:*\n`{alert.retry_safe}`"},
        ]
        if alert.sla is not None:
            fields.append({"type": "mrkdwn", "text": f"*SLA:*\n`{alert.sla.deadline.strftime('%H:%M')} {alert.sla.timezone}`"})
        if alert.environment is not None:
            fields.append({"type": "mrkdwn", "text": f"*Environment:*\n`{alert.environment}`"})

        blocks: list[dict[str, object]] = [
            {"type": "header", "text": {"type": "plain_text", "text": header[:150]}},
            {"type": "section", "text": {"type": "mrkdwn", "text": alert.summary}},
            {"type": "section", "fields": fields},
        ]
        if alert.blast_radius:
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "*Blast radius:*\n" + "\n".join(f"• `{item}`" for item in alert.blast_radius)}})
        if alert.error is not None:
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": f"*Error:*\n```{alert.error[:1500]}```"}})
        if alert.reasons:
            shown = "\n".join(f"• {reason}" for reason in alert.reasons[:10])
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": f"*Check / Validation Reasons ({len(alert.reasons)}):*\n{shown}"}})
        if alert.runbook is not None:
            runbook_lines = [f"*Business impact:* {alert.runbook.impact}"]
            if alert.runbook.upstream:
                runbook_lines.append(f"*Upstream:* {alert.runbook.upstream}")
            if alert.runbook.steps:
                runbook_lines.append("*Steps:*\n" + "\n".join(f"{idx}. {step}" for idx, step in enumerate(alert.runbook.steps, 1)))
            if alert.runbook.url is not None:
                runbook_lines.append(f"*Runbook:* {alert.runbook.url}")
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(runbook_lines)}})
        cmds = [f"`{alert.replay_cmd}`"]
        if alert.resume_cmd is not None:
            cmds.append(f"`{alert.resume_cmd}`")
        blocks.append({"type": "context", "elements": [{"type": "mrkdwn", "text": "Recovery: " + "  |  ".join(cmds)}]})

        payload: dict[str, object] = {"text": f"{header} — {alert.summary}", "blocks": blocks, "metadata": {"event_type": "etl_framework_alert", "event_payload": dict(alert.model_dump(mode="json"))}}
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
        message.attach(MIMEText(_render_text(alert), "plain", "utf-8"))
        message.attach(MIMEText(_render_html(alert), "html", "utf-8"))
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


def _render_text(alert: Alert) -> str:
    lines = [
        f"Job: {alert.job}",
        f"Run ID: {alert.run_id}",
        f"Event: {alert.event} (severity={alert.severity}, exit_code={alert.exit_code}, retry_safe={alert.retry_safe})",
        f"Owner: {alert.owner.label() if alert.owner is not None else 'unassigned'}",
        f"Tier: {alert.tier or 'unset'}",
        f"Summary: {alert.summary}",
    ]
    if alert.sla is not None:
        lines.append(f"SLA: {alert.sla.deadline.strftime('%H:%M')} {alert.sla.timezone}")
    if alert.environment is not None:
        lines.append(f"Environment: {alert.environment}")
    if alert.blast_radius:
        lines.append("Blast radius: " + ", ".join(alert.blast_radius))
    if alert.error is not None:
        lines.append(f"Error: {alert.error}")
    if alert.reasons:
        lines.append("Reasons:")
        lines.extend(f"  - {reason}" for reason in alert.reasons)
    if alert.runbook is not None:
        lines.append(f"Impact: {alert.runbook.impact}")
        if alert.runbook.upstream:
            lines.append(f"Upstream: {alert.runbook.upstream}")
        if alert.runbook.steps:
            lines.append("Steps:")
            lines.extend(f"  {idx}. {step}" for idx, step in enumerate(alert.runbook.steps, 1))
    lines.append(f"Replay: {alert.replay_cmd}")
    if alert.resume_cmd is not None:
        lines.append(f"Resume: {alert.resume_cmd}")
    return "\n".join(lines) + "\n"


def _render_html(alert: Alert) -> str:
    esc = html.escape
    parts = [
        "<html><body style='font-family:sans-serif;line-height:1.5'>",
        f"<h2>[{esc(alert.severity.upper())}] {esc(alert.job)} — {esc(alert.event)}</h2>",
        f"<p>{esc(alert.summary)}</p>",
        "<table>",
        f"<tr><td><b>Run ID</b></td><td><code>{esc(alert.run_id)}</code></td></tr>",
        f"<tr><td><b>Owner</b></td><td>{esc(alert.owner.label() if alert.owner is not None else 'unassigned')}</td></tr>",
        f"<tr><td><b>Tier</b></td><td><code>{esc(alert.tier or 'unset')}</code></td></tr>",
        f"<tr><td><b>Exit Code</b></td><td><code>{alert.exit_code}</code> (retry_safe={alert.retry_safe})</td></tr>",
        "</table>",
    ]
    if alert.blast_radius:
        items = "".join(f"<li><code>{esc(item)}</code></li>" for item in alert.blast_radius)
        parts.append(f"<h3>Blast Radius</h3><ul>{items}</ul>")
    if alert.error is not None:
        parts.append(f"<h3>Error</h3><pre>{esc(alert.error)}</pre>")
    if alert.reasons:
        items = "".join(f"<li>{esc(reason)}</li>" for reason in alert.reasons)
        parts.append(f"<h3>Reasons</h3><ul>{items}</ul>")
    if alert.runbook is not None:
        parts.append(f"<h3>Runbook</h3><p><b>Impact:</b> {esc(alert.runbook.impact)}</p>")
        if alert.runbook.upstream:
            parts.append(f"<p><b>Upstream:</b> {esc(alert.runbook.upstream)}</p>")
        if alert.runbook.steps:
            items = "".join(f"<li>{esc(step)}</li>" for step in alert.runbook.steps)
            parts.append(f"<ol>{items}</ol>")
    parts.append(f"<p><b>Replay:</b> <code>{esc(alert.replay_cmd)}</code></p>")
    if alert.resume_cmd is not None:
        parts.append(f"<p><b>Resume:</b> <code>{esc(alert.resume_cmd)}</code></p>")
    parts.append("</body></html>")
    return "".join(parts)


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
    if record.status == "partial":
        return f"{record.job} published partially; run `etl resume {record.job} {record.run_id}` to finish"
    return f"{record.job} failed (exit_code={exit_code}): {record.error or '; '.join(record.reasons[:2]) or 'see run.json'}"
