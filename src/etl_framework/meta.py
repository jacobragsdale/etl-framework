"""Operational contract (`Meta`) and runbook-as-code for every job. Pure: no I/O.

A job exports `Meta = etl.Meta(...)` alongside `Params`, `Inputs`, `Outputs` and `transform`. The framework validates
its completeness in Architecture tests, records its owner and tier in every snapshot's `run.json`, includes its runbook
in alerts, and exports its flat orchestrator-agnostic manifest in `etl manifest`."""

from datetime import time
from typing import Annotated, Literal

from fi_job_contract.assets import AssetRef, normalize_asset_name, parse_declared_asset, table_asset_uri, validate_asset_uri
from fi_job_contract.manifest import ComputeProfile, Partitioning
from fi_job_contract.meta import MetaSpec, OwnerSpec, RunbookSpec, SlaSpec, Tier
from pydantic import Field, model_validator

from etl_framework.outputs import Append, InsertNew, Manual, Outputs, Replace, ReplaceWhere, Table, Upsert
from etl_framework.params import Model

type SnapshotMode = Literal["full", "on_failure", "metadata_only"]
"""What a run's snapshot keeps besides `run.json` and `params.json`: `full`, the Parquet inputs and outputs of every run
that loaded them; `on_failure`, only those of a run that failed, its checks or its publish; `metadata_only`, none. A run
that is not ready keeps none in every mode."""


class Owner(Model):
    """Who owns the job and where operational alerts go."""

    team: str
    """Owning team name, e.g. 'Contoso Quant'."""
    primary: str
    """Primary on-call owner (handle, name, or email)."""
    backup: str | None = None
    """Backup owner when primary is unavailable."""
    slack: str | None = None
    """Slack channel or handle for operational alerts, e.g. '#contoso-etl-alerts'."""
    email: tuple[str, ...] = ()
    """Email addresses or distribution lists for operational alerts."""

    @model_validator(mode="after")
    def _complete(self) -> Owner:
        self.to_spec()  # `OwnerSpec` holds the rules: a team, a primary and at least one alert target
        return self

    def label(self) -> str:
        return self.to_spec().label()

    def to_spec(self) -> OwnerSpec:
        return OwnerSpec(team=self.team, primary=self.primary, backup=self.backup, slack=self.slack, email=self.email)


class Sla(Model):
    """Expected completion deadline, used by freshness watchdogs and alerting."""

    deadline: time
    """Wall-clock deadline in `timezone`, e.g. `time(7, 30)` or `'07:30'`."""
    timezone: str = "America/New_York"
    """IANA time zone for `deadline`."""
    warn_before_minutes: int = 15
    """Minutes before `deadline` to emit an `sla_warning` alert if the job has not succeeded."""

    @model_validator(mode="after")
    def _complete(self) -> Sla:
        self.to_spec()  # `SlaSpec` holds the rules: an IANA time zone and a warning that is not negative
        return self

    def to_spec(self) -> SlaSpec:
        return SlaSpec(deadline=self.deadline.isoformat(), timezone=self.timezone, warn_before_minutes=self.warn_before_minutes)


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

    @model_validator(mode="after")
    def _complete(self) -> Runbook:
        self.to_spec()  # `RunbookSpec` holds the rule: an impact that is not empty
        return self

    def to_spec(self) -> RunbookSpec:
        return RunbookSpec(impact=self.impact, upstream=self.upstream, steps=self.steps, url=self.url)


class Meta(Model):
    """Operational metadata exported on `job.py` as `Meta = etl.Meta(...)`."""

    owner: Owner
    tier: Tier
    runbook: Runbook
    sla: Sla | None = None
    consumes: tuple[str, ...] = ()
    """Logical asset names or RFC 3986 URIs this job waits on before running."""
    produces: tuple[str, ...] = ()
    """Additional logical asset names or RFC 3986 URIs beyond those auto-derived from `Outputs` sinks."""
    schedule: str | None = None
    """Optional 5-field cron expression (mutually exclusive with `consumes` in v1; put deadlines in `sla`)."""
    retry_safe: bool | None = None
    """None derives safety from declared `Outputs`; set `False` to prevent automatic retries."""
    compute_profile: ComputeProfile = "small"
    """Logical compute size mapped by the infrastructure repo's pod template."""
    timeout_minutes: Annotated[int, Field(gt=0)] | None = None
    """Per-run execution timeout in minutes; None uses the profile default."""
    partitioning: Partitioning | None = None
    """Explicit `'daily'` or `'none'`; None infers from whether the job uses an interval or date scope."""
    blast_radius: tuple[str, ...] = ()
    """Known downstream consumers or logical assets affected when this job fails or misses SLA."""
    snapshot_mode: SnapshotMode = "full"
    """`full` keeps every run's Parquet frames; `on_failure` keeps them only for a failed run, so a run that passed cannot
    be replayed; `metadata_only` keeps none, so no run can be replayed or resumed."""

    @model_validator(mode="after")
    def _validate_orchestration(self) -> Meta:
        if self.schedule is not None and self.consumes:
            msg = "Meta cannot set both schedule and consumes; use schedule (cron) OR consumes (assets), and put deadlines in Meta.sla"
            raise ValueError(msg)
        for item in (*self.consumes, *self.produces):
            parse_declared_asset(item)
        return self


JobMeta = Meta


def derived_asset_refs(outputs_cls: type[Outputs], meta: Meta | None = None) -> tuple[AssetRef, ...]:
    """Deterministic logical `AssetRef(name, uri)` list produced by a job."""
    refs: list[AssetRef] = []
    seen_names: set[str] = set()
    for attr_name, sink in outputs_cls.declared().items():
        ref = sink_asset_ref(attr_name, sink)
        if ref.name not in seen_names:
            refs.append(ref)
            seen_names.add(ref.name)
    if meta is not None:
        for item in meta.produces:
            ref = parse_declared_asset(item)
            if ref.name not in seen_names:
                refs.append(ref)
                seen_names.add(ref.name)
    return tuple(refs)


def derived_produces(outputs_cls: type[Outputs], meta: Meta | None = None) -> tuple[str, ...]:
    """Deterministic RFC 3986 Asset URIs produced by a job: auto-derived from `Outputs` plus `meta.produces`."""
    return tuple(ref.uri for ref in derived_asset_refs(outputs_cls, meta))


def sink_asset_ref(attr_name: str, sink: object) -> AssetRef:
    uri = sink_asset_uri(sink)
    raw = f"{sink.target.database}_{sink.target.table}".lower() if isinstance(sink, Table) else attr_name.lower()
    return AssetRef(name=normalize_asset_name(raw), uri=uri)


def sink_asset_uri(sink: object) -> str:
    """Default neutral RFC 3986 Asset URI for a declared output sink."""
    if isinstance(sink, Table):
        return table_asset_uri(sink.target.database, sink.target.table)
    uri_fn = getattr(sink, "asset_uri", None)
    if callable(uri_fn):
        return validate_asset_uri(str(uri_fn()))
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
    """Effective auto-retry safety: explicit `False` always wins; otherwise derived from all declared outputs."""
    if meta is not None and meta.retry_safe is False:
        return False
    sinks = list(outputs_cls.declared().values())
    if any(getattr(sink, "strictly_non_idempotent", False) for sink in sinks):
        return False
    if meta is not None and meta.retry_safe is True:
        return True
    return all(sink_retry_safe(sink) for sink in sinks)


def to_meta_spec(meta: Meta, outputs_cls: type[Outputs]) -> MetaSpec:
    blast = meta.blast_radius or tuple(ref.name for ref in derived_asset_refs(outputs_cls, meta))
    return MetaSpec(owner=meta.owner.to_spec(), tier=meta.tier, sla=meta.sla.to_spec() if meta.sla is not None else None, runbook=meta.runbook.to_spec(), blast_radius=blast)


def summary(meta: Meta | None) -> dict[str, object] | None:
    """JSON-serializable summary of `Meta` for `run.json`."""
    if meta is None:
        return None
    dumped: dict[str, object] = dict(meta.model_dump(mode="json"))
    return dumped


__all__ = [
    "AssetRef",
    "ComputeProfile",
    "JobMeta",
    "Literal",
    "Meta",
    "Owner",
    "Partitioning",
    "Runbook",
    "Sla",
    "SnapshotMode",
    "Tier",
    "derived_asset_refs",
    "derived_produces",
    "effective_retry_safe",
    "sink_asset_ref",
    "sink_asset_uri",
    "sink_retry_safe",
    "summary",
    "to_meta_spec",
]
