"""Operational contract (`Meta`) and runbook-as-code for every job. Pure: no I/O.

A job exports `Meta = etl.Meta(...)` alongside `Params`, `Inputs`, `Outputs` and `transform`. The framework validates
its completeness in Architecture tests, records its owner and tier in every snapshot's `run.json`, includes its runbook
in Slack and Email alerts, and exports its Airflow 3 Asset URIs, fallback schedule and retry safety in `etl manifest`."""

from datetime import time
from typing import Annotated, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import Field, field_validator, model_validator

from etl_framework.outputs import Append, InsertNew, Manual, Outputs, Replace, ReplaceWhere, Table, Upsert
from etl_framework.params import Model

type Tier = Literal["critical", "standard", "best_effort"]


class Owner(Model):
    """Who owns the job and where operational alerts go."""

    team: str
    """Owning team name, e.g. 'Fixed Income Quant'."""
    primary: str
    """Primary on-call owner (handle, name, or email)."""
    backup: str | None = None
    """Backup owner when primary is unavailable."""
    slack: str | None = None
    """Slack channel or handle for operational alerts, e.g. '#fi-etl-alerts'."""
    email: tuple[str, ...] = ()
    """Email addresses or distribution lists for operational alerts."""

    @model_validator(mode="after")
    def _complete(self) -> Owner:
        if not self.team.strip():
            msg = "Owner.team must not be empty"
            raise ValueError(msg)
        if not self.primary.strip():
            msg = "Owner.primary must not be empty"
            raise ValueError(msg)
        has_slack = self.slack is not None and bool(self.slack.strip())
        if not has_slack and not self.email:
            msg = "Owner must declare at least one alert target: slack, email, or both"
            raise ValueError(msg)
        return self

    def label(self) -> str:
        return f"{self.team} ({self.primary})"


class Sla(Model):
    """Expected completion deadline, used by Airflow 3 SLA callbacks and alerting."""

    deadline: time
    """Wall-clock deadline in `timezone`, e.g. `time(7, 30)` or `'07:30'`."""
    timezone: str = "America/New_York"
    """IANA time zone for `deadline`."""
    warn_before_minutes: Annotated[int, Field(ge=0)] = 15
    """Minutes before `deadline` to emit an `sla_warning` alert if the job has not succeeded."""

    @field_validator("timezone")
    @classmethod
    def _valid_zone(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except (ZoneInfoNotFoundError, ValueError) as error:
            msg = f"Sla.timezone {value!r} is not an IANA time zone, such as 'America/New_York' or 'UTC'"
            raise ValueError(msg) from error
        return value


class Runbook(Model):
    """Structured runbook-as-code embedded in every alert and manifest."""

    impact: str
    """Business impact if the job is late or fails."""
    upstream: str = ""
    """Notes on upstream feeds, Control-M dependencies, or vendor timings."""
    steps: tuple[str, ...] = ()
    """Ordered troubleshooting and recovery steps."""
    url: str | None = None
    """Optional link to an extended runbook page."""

    @field_validator("impact")
    @classmethod
    def _non_empty_impact(cls, value: str) -> str:
        if not value.strip():
            msg = "Runbook.impact must describe the business impact if the job is late or fails"
            raise ValueError(msg)
        return value


class Meta(Model):
    """Operational metadata exported on `job.py` as `Meta = etl.Meta(...)`."""

    owner: Owner
    tier: Tier
    runbook: Runbook
    sla: Sla | None = None
    consumes: tuple[str, ...] = ()
    """Airflow 3 Asset URIs this job waits on before running."""
    produces: tuple[str, ...] = ()
    """Additional Airflow 3 Asset URIs beyond those auto-derived from `Outputs` sinks."""
    schedule: str | None = None
    """Optional cron expression (fallback for `AssetOrTimeSchedule`, or standalone time schedule)."""
    retry_safe: bool | None = None
    """None derives safety from declared `Outputs`; set `False` to prevent blind Airflow auto-retries."""
    blast_radius: tuple[str, ...] = ()
    """Known downstream consumers or Asset URIs affected when this job fails or misses SLA."""


JobMeta = Meta


def derived_produces(outputs_cls: type[Outputs], meta: Meta | None = None) -> tuple[str, ...]:
    """Deterministic Airflow 3 Asset URIs produced by a job: auto-derived from `Outputs` plus any explicit `meta.produces`."""
    uris: list[str] = []
    for sink in outputs_cls.declared().values():
        uri = sink_asset_uri(sink)
        if uri not in uris:
            uris.append(uri)
    if meta is not None:
        for uri in meta.produces:
            if uri not in uris:
                uris.append(uri)
    return tuple(uris)


def sink_asset_uri(sink: object) -> str:
    """Default Airflow 3 Asset URI for a declared output sink."""
    if isinstance(sink, Table):
        return f"etl://{sink.target.database}/{sink.target.table}"
    uri_fn = getattr(sink, "asset_uri", None)
    if callable(uri_fn):
        return str(uri_fn())
    msg = f"cannot derive Asset URI for output sink {type(sink).__name__}"
    raise TypeError(msg)


def sink_retry_safe(sink: object) -> bool:
    """Whether retrying a failed publish to `sink` is inherently idempotent."""
    if isinstance(sink, Table):
        match sink.target.write:
            case Replace() | ReplaceWhere() | Upsert() | InsertNew():
                return True
            case Append() | Manual():
                return False
    retry_attr = getattr(sink, "retry_safe", None)
    if isinstance(retry_attr, bool):
        return retry_attr
    return False


def effective_retry_safe(outputs_cls: type[Outputs], meta: Meta | None = None) -> bool:
    """Effective Airflow auto-retry safety: explicit `False` always wins; otherwise derived from all declared outputs."""
    if meta is not None and meta.retry_safe is False:
        return False
    sinks = list(outputs_cls.declared().values())
    if any(getattr(sink, "strictly_non_idempotent", False) for sink in sinks):
        return False
    if meta is not None and meta.retry_safe is True:
        return True
    return all(sink_retry_safe(sink) for sink in sinks)


def summary(meta: Meta | None) -> dict[str, object] | None:
    """JSON-serializable summary of `Meta` for `run.json`."""
    if meta is None:
        return None
    dumped: dict[str, object] = dict(meta.model_dump(mode="json"))
    return dumped
