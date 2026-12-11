"""Alerts: one `Alert` per finished run, built from its record and its job's `Meta`, and an opt-in `SlackNotifier`
that posts it where the environment's `alerting` section says. A run with no `alerting.slack_webhook_url` sends
nothing, and a failure to send is logged, never raised: an alert must not fail the run it reports."""

import logging
from collections.abc import Mapping
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import datetime
from typing import Literal, cast

import httpx
from fi_core.environments import substitute
from fi_core.errors import ExitCode
from fi_core.http import open_client
from fi_core.logs import utc_now
from fi_core.meta import Meta
from pydantic import BaseModel, ConfigDict

from job_framework.contract import Job
from job_framework.manifest import produced, retry_safe
from job_framework.runs import record_summary, recover_cmd
from job_framework.snapshots import RunRecord

log = logging.getLogger(__name__)

SLACK_HEADER_LIMIT = 150
SLACK_SECTION_LIMIT = 3000
"""Slack Block Kit rejects section text longer than 3,000 characters."""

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
    code = ExitCode(record.exit_code) if record.exit_code is not None else ExitCode.OK if record.status in {"checked", "published"} else ExitCode.ERROR
    event: Event
    severity: Severity
    match code:
        case ExitCode.OK:
            event, severity = "success", "info"
        case ExitCode.NOT_READY:
            event, severity = "not_ready", "warning"
        case ExitCode.INVALID_DATA if record.reasons:
            event, severity = "check_failed", "critical" if job.meta.tier == "critical" else "error"
        case _:
            event, severity = "failure", "critical" if job.meta.tier == "critical" else "error"
    parsed = record.parsed_interval()
    partition = parsed.partition if parsed is not None else None
    return Alert(
        job=job.name,
        run_id=record.run_id,
        severity=severity,
        event=event,
        exit_code=code,
        summary=record_summary(record),
        retry_safe=retry_safe(job),
        at=record.finished_at or utc_now(),
        meta=job.meta,
        blast_radius=job.meta.blast_radius or tuple(asset.name for asset in produced(job)),
        partition=partition,
        recover_cmd=recover_cmd(record),
        reasons=tuple(record.reasons),
        error=record.error,
        environment=record.environment,
        category=record.failure_kind,
    )


def _truncate(text: str, limit: int = SLACK_SECTION_LIMIT) -> str:
    return text if len(text) <= limit else f"{text[: limit - 3]}..."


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
        {"type": "header", "text": {"type": "plain_text", "text": header[:SLACK_HEADER_LIMIT]}},
        {"type": "section", "text": {"type": "mrkdwn", "text": _truncate(alert.summary)}},
        {"type": "section", "fields": [{"type": "mrkdwn", "text": field} for field in fields]},
        *({"type": "section", "text": {"type": "mrkdwn", "text": _truncate(text)}} for text in sections),
    ]
    return {"text": f"{header}: {alert.summary}", "blocks": blocks, "metadata": {"event_type": "fi_job_alert", "event_payload": alert.model_dump(mode="json")}}


@dataclass(frozen=True)
class SlackNotifier:
    webhook_url: str
    events: frozenset[str] = frozenset({"failure", "check_failed", "not_ready"})
    timeout_s: float = 10.0

    @classmethod
    def configured(cls, alerting: Mapping[str, object], *, where: str = "alerting", environ: Mapping[str, str] | None = None) -> SlackNotifier | None:
        """From the environment's `alerting` section: `slack_webhook_url` (with `${VAR}` substituted), and optionally `events`."""
        raw_url = alerting.get("slack_webhook_url")
        if not isinstance(raw_url, str) or not raw_url.strip():
            return None
        resolved = cast("dict[str, object]", substitute(dict(alerting), where=where, environ=environ))
        url = resolved.get("slack_webhook_url")
        if not isinstance(url, str) or not url.strip():
            return None
        events = resolved.get("events")
        chosen = frozenset(str(event) for event in events) if isinstance(events, list) else cls.events
        return cls(url, chosen)

    def send(self, payload: Alert, *, post: httpx.Client | None = None) -> bool:
        if payload.event not in self.events:
            return False
        try:
            with nullcontext(post) if post is not None else open_client("", timeout_s=self.timeout_s, redact_url_path=True) as client:
                client.post(self.webhook_url, json=slack_payload(payload)).raise_for_status()
        except httpx.HTTPStatusError as error:
            log.warning("could not send the alert to Slack (HTTP %s)", error.response.status_code)
            return False
        except httpx.HTTPError as error:
            log.warning("could not send the alert to Slack (%s)", type(error).__name__)
            return False
        return True
