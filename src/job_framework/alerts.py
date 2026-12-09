"""Alerts: one `Alert` per finished run, built from its record and its job's `Meta`, and an opt-in `SlackNotifier`
that posts it where the environment's `alerting` section says. Formatting is `fi_job_contract.alerts`', so every
framework's incidents read alike. A run with no `alerting.slack_webhook_url` sends nothing, and a failure to send is
logged, never raised: an alert must not fail the run it reports."""

import logging
from collections.abc import Mapping
from dataclasses import dataclass

import httpx
from fi_core.logs import utc_now
from fi_core.meta import to_meta_spec
from fi_job_contract.alerts import AlertEvent, AlertPayload, AlertSeverity, format_slack_payload
from fi_job_contract.exit_codes import EXIT_INVALID_DATA, EXIT_OK, EXIT_PARTIAL_PUBLISH

from job_framework.contract import Job
from job_framework.manifest import produced, retry_safe
from job_framework.snapshots import RunRecord

log = logging.getLogger(__name__)
type Alert = AlertPayload


def alert(job: Job, record: RunRecord) -> Alert:
    code = record.exit_code if record.exit_code is not None else EXIT_OK
    event: AlertEvent
    severity: AlertSeverity
    match code:
        case 0:
            event, severity = "success", "info"
        case 3:
            event, severity = "not_ready", "warning"
        case 5 if record.reasons:
            event, severity = "check_failed", "error"
        case _:
            event, severity = "failure", "critical" if job.meta.tier == "critical" else "error"
    recover = f"job resume {record.run_id}" if code == EXIT_PARTIAL_PUBLISH else f"job replay {record.run_id}" if record.frames_saved and code in {EXIT_INVALID_DATA, 1} else None
    summary = record.error or ("; ".join(record.reasons[:3]) if record.reasons else f"{job.name} {record.status}")
    return AlertPayload.from_meta(
        job=job.name, run_id=record.run_id, severity=severity, event=event, exit_code=code, summary=summary, retry_safe=retry_safe(job),
        at=record.finished_at or utc_now(), meta=to_meta_spec(job.meta, produced(job)), partition=record.interval, recover_cmd=recover,
        reasons=tuple(record.reasons), error=record.error, environment=record.environment, category=record.failure_kind,
    )  # fmt: skip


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
                client.post(self.webhook_url, json=format_slack_payload(payload)).raise_for_status()
        except httpx.HTTPError:
            log.exception("could not send the alert to Slack")
            return False
        return True
