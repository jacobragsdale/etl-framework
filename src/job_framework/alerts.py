"""Alerts: one `Alert` per finished run, built from its record and its job's `Meta`, and an opt-in `SlackNotifier`
that posts it where the environment's `alerting` section says. A run with no `alerting.slack_webhook_url` sends
nothing, and a failure to send is logged, never raised: an alert must not fail the run it reports."""

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

import httpx
from fi_core.errors import ExitCode
from fi_core.logs import utc_now
from fi_core.meta import Meta
from pydantic import BaseModel, ConfigDict

from job_framework.contract import Job
from job_framework.manifest import produced, retry_safe
from job_framework.runs import resumable
from job_framework.snapshots import RunRecord

log = logging.getLogger(__name__)

type Severity = Literal["critical", "error", "warning", "info"]
type Event = Literal["failure", "not_ready", "check_failed", "success"]


class Alert(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    job: str
    run_id: str
    severity: Severity
    event: Event
    exit_code: int
    summary: str
    retry_safe: bool
    at: datetime
    meta: Meta
    blast_radius: tuple[str, ...]
    """What breaks: as `Meta` says, else the assets the job produces."""
    partition: str | None = None
    recover_cmd: str | None = None
    reasons: tuple[str, ...] = ()
    error: str | None = None
    environment: str | None = None
    category: str | None = None


def alert(job: Job, record: RunRecord) -> Alert:
    code = ExitCode(record.exit_code) if record.exit_code is not None else ExitCode.OK
    event: Event
    severity: Severity
    match code:
        case ExitCode.OK:
            event, severity = "success", "info"
        case ExitCode.NOT_READY:
            event, severity = "not_ready", "warning"
        case ExitCode.INVALID_DATA if record.reasons:
            event, severity = "check_failed", "error"
        case _:
            event, severity = "failure", "critical" if job.meta.tier == "critical" else "error"
    recover = f"job resume {record.run_id}" if resumable(record) else None  # as the termination status says
    summary = record.error or ("; ".join(record.reasons[:3]) if record.reasons else f"{job.name} {record.status}")
    return Alert(
        job=job.name, run_id=record.run_id, severity=severity, event=event, exit_code=code, summary=summary, retry_safe=retry_safe(job),
        at=record.finished_at or utc_now(), meta=job.meta, blast_radius=job.meta.blast_radius or tuple(asset.name for asset in produced(job)),
        partition=record.interval, recover_cmd=recover, reasons=tuple(record.reasons), error=record.error, environment=record.environment, category=record.failure_kind,
    )  # fmt: skip


def slack_payload(alert: Alert) -> dict[str, object]:
    """Slack Block Kit for `alert`, with the alert itself as the message's metadata."""
    meta = alert.meta
    header = f"[{alert.severity.upper()}] {alert.job}{f' [{alert.environment}]' if alert.environment is not None else ''} — {alert.event}"
    fields = [
        f"*Run ID:*\n`{alert.run_id}`",
        f"*Partition:*\n`{alert.partition or 'unscoped'}`",
        f"*Tier:*\n`{meta.tier}`",
        f"*Exit / Category:*\n`{alert.exit_code}` (`{alert.category or alert.event}`)",
        f"*Retry Safe:*\n`{alert.retry_safe}`",
        f"*Owner:*\n{meta.owner.team} (`{meta.owner.primary}`)",
    ]
    if meta.sla is not None:
        fields.append(f"*SLA:*\n`{meta.sla.deadline} {meta.sla.timezone}`")
    sections: list[str] = []
    if alert.blast_radius:
        sections.append("*Blast Radius:* " + ", ".join(f"`{item}`" for item in alert.blast_radius))
    if alert.reasons:
        sections.append("*Reasons:*\n" + "\n".join(f"- {reason}" for reason in alert.reasons[:8]))
    elif alert.error is not None:
        sections.append(f"*Error:*\n```{alert.error[:1500]}```")
    runbook = [f"*Impact:* {meta.runbook.impact}"]
    if meta.runbook.steps:
        runbook.append("*Runbook:*\n" + "\n".join(f"{index}. {step}" for index, step in enumerate(meta.runbook.steps, start=1)))
    if meta.runbook.url is not None:
        runbook.append(f"*Docs:* {meta.runbook.url}")
    sections.append("\n".join(runbook))
    if alert.recover_cmd is not None:
        sections.append(f"*Recovery:*\n`{alert.recover_cmd}`")
    blocks = [
        {"type": "header", "text": {"type": "plain_text", "text": header[:150]}},
        {"type": "section", "text": {"type": "mrkdwn", "text": alert.summary}},
        {"type": "section", "fields": [{"type": "mrkdwn", "text": field} for field in fields]},
        *({"type": "section", "text": {"type": "mrkdwn", "text": text}} for text in sections),
    ]
    return {"text": f"{header}: {alert.summary}", "blocks": blocks, "metadata": {"event_type": "fi_job_alert", "event_payload": alert.model_dump(mode="json")}}


@dataclass(frozen=True)
class SlackNotifier:
    webhook_url: str
    events: frozenset[str] = frozenset({"failure", "check_failed", "not_ready"})
    timeout_s: float = 10.0

    @classmethod
    def configured(cls, alerting: Mapping[str, object]) -> SlackNotifier | None:
        """From the environment's `alerting` section: `slack_webhook_url`, and optionally `events`."""
        url = alerting.get("slack_webhook_url")
        if not isinstance(url, str) or not url.strip():
            return None
        events = alerting.get("events")
        chosen = frozenset(str(event) for event in events) if isinstance(events, list) else cls.events
        return cls(url, chosen)

    def send(self, payload: Alert, *, post: httpx.Client | None = None) -> bool:
        if payload.event not in self.events:
            return False
        try:
            client = post or httpx.Client(timeout=self.timeout_s)
            with client:
                client.post(self.webhook_url, json=slack_payload(payload)).raise_for_status()
        except httpx.HTTPError:
            log.exception("could not send the alert to Slack")
            return False
        return True
