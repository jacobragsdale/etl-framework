"""A run, and what is done with one afterwards: `run`, `replay`, `resume` and `regress`, which the command line and
`etl_framework.api` share. Every run takes the same steps:

1. Read the params, strictly, and give the run its id.
2. Describe each destination table and check it against its row, where its database is configured: a table that has
   drifted fails the run before anything loads.
3. Load the inputs, each database in one transaction that only reads.
4. Run the transform, then build each table's changes, conform them, and check them: the core's checks, the values
   against each destination, and the job's own `check`.
5. Write the snapshot.
6. Publish, if asked and nothing gave a reason not to: each database in one transaction, with its ledger rows.

A run that fails at any step records why in its `run.json`, and a run that loaded its inputs keeps them in its
snapshot, so it can be replayed on a laptop with the code of the day: unless it was not ready, or its snapshot mode
keeps frames only on failure or never (`Meta.snapshot_mode`)."""

import logging
import time
import traceback
from collections.abc import Callable, Mapping
from contextlib import nullcontext
from dataclasses import dataclass, field, replace
from datetime import datetime
from functools import cache
from pathlib import Path

import pandas as pd
from fi_job_contract.exit_codes import EXIT_CODE_TO_OUTCOME, Outcome, Phase, SideEffects
from fi_job_contract.status import TerminationStatus, write_status
from pydantic import ValidationError

from etl_framework import alerts, environments, logs, publish, sinks, snapshots
from etl_framework import meta as meta_mod
from etl_framework.changes import Planned, plan
from etl_framework.databases import Database, open_database
from etl_framework.destination import TableSpec, check_table, check_values
from etl_framework.diff import OperationDiff, diff
from etl_framework.errors import EXIT_ERROR, EXIT_INVALID_DATA, EXIT_NOT_READY, EXIT_OK, EXIT_PARTIAL_PUBLISH, EXIT_UNAVAILABLE, EtlError, InvalidData, NotReady, Unavailable
from etl_framework.interval import Interval
from etl_framework.job import Job, repo_root
from etl_framework.loader import load
from etl_framework.logs import utc_now
from etl_framework.outputs import Changes, FileTarget, HttpTarget, SinkTarget, Table, Target
from etl_framework.params import Params
from etl_framework.settings import Settings
from etl_framework.snapshots import InputRecord, PublishRecord, RunRecord, Snapshot, Status
from etl_framework.sources.http import HttpSourceProtocol
from etl_framework.storage import Root
from etl_framework.version import VERSION

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Request:
    params: Path
    interval: Interval | None = None
    data: Path | None = None
    """A folder of files that replace the datasets they name, as a fixture does."""
    labels: dict[str, str] = field(default_factory=dict)
    publish: bool = False
    again: bool = False
    """Publish a plain insert for an interval the ledger says is already published."""
    git_sha: str | None = None
    attempt: int = 1
    """Scheduler attempt number (1-based), used by alert noise suppression."""
    max_attempts: int = 1
    """Total scheduler attempts before failing permanently."""
    sla_risk: bool = False
    """True when the scheduler indicates this run is at risk of missing its SLA."""
    status_path: Path | None = None
    """Optional override for the phase-written termination status file (defaults to JOB_STATUS_PATH / /dev/termination-log)."""
    snapshot_mode: meta_mod.SnapshotMode | None = None
    """What the snapshot keeps, instead of the job's `Meta.snapshot_mode`."""


@dataclass(frozen=True)
class Result:
    record: RunRecord
    snapshot: Snapshot | None
    inputs: dict[str, pd.DataFrame]
    planned: dict[str, Planned]

    @property
    def ok(self) -> bool:
        return self.record.status in {"checked", "published"}

    @property
    def exit_code(self) -> int:
        if self.record.exit_code is not None:
            return self.record.exit_code
        return EXIT_OK if self.ok else EXIT_ERROR

    def changes(self, output: str) -> Changes | None:
        return self.planned[output].changes if output in self.planned else None


def read_params(job: Job, path: Path) -> tuple[Params, str]:
    """The params a file holds, validated strictly, and its text, which the snapshot keeps."""
    text = path.read_text(encoding="utf-8")
    try:
        return job.params.model_validate_json(text), text
    except ValidationError as error:
        error.add_note(f"while reading {job.name}'s params from {path}")
        raise


def targets_of(job: Job) -> dict[str, Target]:
    return {name: sink.target for name, sink in job.outputs.declared().items() if isinstance(sink, Table)}


def all_targets_of(job: Job) -> dict[str, SinkTarget]:
    return {name: sink.target for name, sink in job.outputs.declared().items()}


def run(  # noqa: PLR0913 -- optional runtime collaborators are keyword-only
    job: Job,
    settings: Settings,
    request: Request,
    *,
    snapshot_root: Root,
    clock: Callable[[], datetime] = utc_now,
    alert_router: alerts.AlertRouter | None = None,
    environment: str | None = None,
    runtime_env: environments.RuntimeEnvironment | None = None,
    http_destinations: Mapping[str, sinks.HttpDestination] | None = None,
    http_sources: Mapping[str, HttpSourceProtocol] | None = None,
) -> Result:
    cm = _open_runtime_env(settings, job) if runtime_env is None else nullcontext(runtime_env)
    with cm as active_env:
        env_name = environment or (active_env.env.name if active_env is not None else settings.environment)
        result = _run_core(job, settings, request, snapshot_root=snapshot_root, clock=clock, runtime_env=active_env, http_destinations=http_destinations, http_sources=http_sources)
        router = alert_router if alert_router is not None else (active_env.alert_router() if active_env is not None else None)
        if router is not None:
            dry_run = not request.publish or request.data is not None
            alert = alerts.build_alert(job, result.record, environment=env_name, clock=clock)
            router.dispatch(alert, dry_run=dry_run, attempt=request.attempt, max_attempts=request.max_attempts, sla_risk=request.sla_risk)
        return result


def _open_runtime_env(settings: Settings, job: Job) -> environments.RuntimeEnvironment | nullcontext[None]:
    if settings.environments is None or settings.environment is None:
        return nullcontext(None)
    env = environments.read(settings.environments, settings.environment, relative_to=repo_root(job.directory))
    return environments.RuntimeEnvironment(env)


def _run_core(  # noqa: PLR0913, PLR0915 -- orchestrates the six-step run loop cleanly
    job: Job,
    settings: Settings,
    request: Request,
    *,
    snapshot_root: Root,
    clock: Callable[[], datetime],
    runtime_env: environments.RuntimeEnvironment | None = None,
    http_destinations: Mapping[str, sinks.HttpDestination] | None = None,
    http_sources: Mapping[str, HttpSourceProtocol] | None = None,
) -> Result:
    params, params_text = read_params(job, request.params)
    mode = snapshot_mode_of(job, request)
    run_id = snapshots.new_run_id()
    logs.bind(run_id=run_id, job=job.name)
    started = clock()
    partition = _partition_of(request.interval)
    _emit_phase(job.name, run_id=run_id, partition=partition, phase="started", side_effects="none", path=request.status_path)
    log.info("started", extra={"interval": str(request.interval) if request.interval else None, "params": str(request.params), "labels": request.labels, "version": VERSION})
    databases = _databases(settings, runtime_env)
    open_http = _http_opener(runtime_env, http_sources)
    file_root = (lambda name: runtime_env.file_root(name, for_destination=False)) if runtime_env is not None else None
    record = _Record(
        run_id=run_id, job=job.name, module=job.module, version=VERSION, git_sha=request.git_sha, started_at=started,
        interval=str(request.interval) if request.interval is not None else None, params_path=str(request.params),
        params_sha256=snapshots.params_digest(params_text), labels=dict(request.labels), data=str(request.data) if request.data is not None else None,
        owner=job.meta.owner.label() if job.meta is not None else None,
        tier=job.meta.tier if job.meta is not None else None,
        meta=meta_mod.summary(job.meta),
    )  # fmt: skip
    all_targets = all_targets_of(job)
    sql_targets = targets_of(job)
    try:
        specs, reasons, config_error = _check_destinations(sql_targets, settings, databases, publishing=request.publish, runtime_env=runtime_env)
        sink_reasons = _check_non_sql_destinations(all_targets, publishing=request.publish, runtime_env=runtime_env, http_destinations=http_destinations)
        if sink_reasons:
            reasons.extend(sink_reasons)
            config_error = True
    except EtlError as error:
        log.exception("could not check the destinations")
        done = _summarized(
            _finish(record.done("failed", error=_headline(error), finished_at=clock(), exit_code=error.exit_code, failure_kind=error.failure_kind), snapshot_root, params_text, {}, {}, mode=mode)
        )
        _emit_done(done.record, partition=partition, path=request.status_path)
        return done
    if reasons:
        code = EXIT_ERROR if config_error else EXIT_INVALID_DATA
        kind = "error" if config_error else "check_failed"
        done = _summarized(_finish(record.done("failed", reasons=reasons, finished_at=clock(), exit_code=code, failure_kind=kind), snapshot_root, params_text, {}, {}, mode=mode))
        _emit_done(done.record, partition=partition, path=request.status_path)
        return done
    try:
        frames, inputs = load(job.inputs.declared(), request.interval, open_database=databases, data=request.data, open_http=open_http, file_root=file_root)
    except EtlError as error:
        log.exception("could not load the inputs")
        done = _summarized(
            _finish(record.done("failed", error=_headline(error), finished_at=clock(), exit_code=error.exit_code, failure_kind=error.failure_kind), snapshot_root, params_text, {}, {}, mode=mode)
        )
        _emit_done(done.record, partition=partition, path=request.status_path)
        return done
    except Exception as error:
        log.exception("could not load the inputs")
        done = _summarized(_finish(record.done("failed", error=_headline(error), finished_at=clock(), exit_code=EXIT_ERROR, failure_kind="error"), snapshot_root, params_text, {}, {}, mode=mode))
        _emit_done(done.record, partition=partition, path=request.status_path)
        return done
    _emit_phase(job.name, run_id=run_id, partition=partition, phase="loaded", side_effects="none", path=request.status_path)
    planned, reasons, transform_exit, transform_kind = _transform(job, params, frames, request.interval)
    for name, entry in planned.items():
        if isinstance(entry.target, Target) and (spec := specs.get(name)) is not None and entry.changes is not None:
            reasons.extend(f"{name}: {reason}" for reason in check_values(entry.target, spec, entry.changes))
    status: Status = "failed" if reasons else "checked"
    exit_code = EXIT_OK if not reasons else (transform_exit if transform_exit is not None else EXIT_INVALID_DATA)
    failure_kind = None if not reasons else (transform_kind if transform_kind is not None else "check_failed")
    record = record.with_outputs(planned, inputs)
    result = _finish(record.done(status, reasons=reasons, finished_at=clock(), exit_code=exit_code, failure_kind=failure_kind), snapshot_root, params_text, frames, planned, mode=mode)
    if reasons or not request.publish or result.snapshot is None:
        _summary(result.record)
        _emit_done(result.record, partition=partition, path=request.status_path)
        return result
    snapshot = result.snapshot
    saved = result.record.frames_saved
    publishing_record = record.done("publishing", reasons=[], finished_at=clock(), exit_code=EXIT_PARTIAL_PUBLISH, failure_kind="publishing").model_copy(update={"frames_saved": saved})
    snapshot.save_record(publishing_record)
    _emit_phase(job.name, run_id=run_id, partition=partition, phase="publishing", side_effects="unknown", path=request.status_path)
    changes = {name: entry.changes for name, entry in planned.items() if entry.changes is not None}
    publication = publish.Publication(run_id, job.name, request.interval, VERSION, request.again, clock)
    try:
        publishes = _publish_all(publication, all_targets, changes, databases, runtime_env=runtime_env, http_destinations=http_destinations)
    except Exception:
        _save_frames_late(snapshot, publishing_record, mode, frames, changes)
        raise
    expected_targets = _expected_publish_count(all_targets)
    pub_status = _published(publishes, expected_targets)
    pub_exit, pub_kind = _publish_outcome(pub_status, publishes)
    final = record.done(pub_status, reasons=[], finished_at=clock(), publishes=publishes, exit_code=pub_exit, failure_kind=pub_kind).model_copy(update={"frames_saved": saved})
    final = _save_frames_late(snapshot, final, mode, frames, changes)
    _summary(final)
    _emit_done(final, partition=partition, path=request.status_path)
    return Result(final, result.snapshot, frames, planned)


def _databases(settings: Settings, runtime_env: environments.RuntimeEnvironment | None = None) -> Callable[[str], Database]:
    @cache
    def opened(name: str) -> Database:
        if name in settings.databases:
            return open_database(settings, name)
        if runtime_env is not None and (runtime_env.has_source(name) or runtime_env.has_destination(name)):
            return runtime_env.database(name)
        return open_database(settings, name)

    return opened


def _http_opener(runtime_env: environments.RuntimeEnvironment | None, override: Mapping[str, HttpSourceProtocol] | None) -> Callable[[str], HttpSourceProtocol] | None:
    if override is None and runtime_env is None:
        return None

    def open_http(name: str) -> HttpSourceProtocol:
        if override is not None and name in override:
            return override[name]
        if runtime_env is not None:
            return runtime_env.http_source(name)
        msg = f"HTTP source {name!r} is not configured"
        raise LookupError(msg)

    return open_http


def _check_destinations(
    targets: Mapping[str, Target], settings: Settings, databases: Callable[[str], Database], *, publishing: bool, runtime_env: environments.RuntimeEnvironment | None = None
) -> tuple[dict[str, TableSpec], list[str], bool]:
    """Each destination table as its database describes it, where the settings configure the database, and every
    reason the run cannot write it. A run that does not publish may leave a database unconfigured, as on files."""
    specs: dict[str, TableSpec] = {}
    reasons: list[str] = []
    config_error = False
    by_database: dict[str, dict[str, Target]] = {}
    for name, target in targets.items():
        by_database.setdefault(target.database, {})[name] = target
    for database, tables in sorted(by_database.items()):
        configured = database in settings.databases or (runtime_env is not None and (runtime_env.has_source(database) or runtime_env.has_destination(database)))
        if not configured:
            if publishing:
                config_error = True
                reasons.append(f"database {database!r} is not configured, and the run publishes to it: set ETL_DATABASES__{database.upper()}__*")
            else:
                log.info("not checking the destination: its database is not configured", extra={"database": database, "outputs": sorted(tables)})
            continue
        opened = databases(database)
        if publishing and not opened.writable:
            config_error = True
            reasons.append(f"database {database!r} has no write settings, and the run publishes to it: set ETL_DATABASES__{database.upper()}__WRITE__*")
        with opened.reading() as reader:
            for name, target in tables.items():
                spec = reader.describe(target.table)
                if spec is None:
                    reasons.append(f"{name}: {target.table} does not exist in {database}: `etl ddl` prints a CREATE TABLE for it")
                    continue
                specs[name] = spec
                reasons.extend(f"{name}: {reason}" for reason in check_table(target, spec))
    return specs, reasons, config_error


def _check_non_sql_destinations(
    targets: Mapping[str, SinkTarget], *, publishing: bool, runtime_env: environments.RuntimeEnvironment | None, http_destinations: Mapping[str, sinks.HttpDestination] | None
) -> list[str]:
    if not publishing:
        return []
    reasons: list[str] = []
    for name, target in sorted(targets.items()):
        if isinstance(target, FileTarget) and target.destination is not None and (runtime_env is None or target.destination not in runtime_env.env.destinations):
            reasons.append(f"{name}: file destination {target.destination!r} is not configured in environments.toml")
        if isinstance(target, HttpTarget):
            has_override = http_destinations is not None and target.destination in http_destinations
            has_env = runtime_env is not None and target.destination in runtime_env.env.destinations
            if not has_override and not has_env:
                reasons.append(f"{name}: HTTP destination {target.destination!r} is not configured in environments.toml")
    return reasons


def _publish_all(  # noqa: PLR0913 -- coordinates SQL, file, and HTTP sink publishers
    publication: publish.Publication,
    targets: Mapping[str, SinkTarget],
    changes: Mapping[str, Changes],
    databases: Callable[[str], Database],
    *,
    runtime_env: environments.RuntimeEnvironment | None,
    http_destinations: Mapping[str, sinks.HttpDestination] | None,
    existing: Mapping[str, PublishRecord] = {},
) -> dict[str, PublishRecord]:
    committed_keys = {key for key, rec in existing.items() if rec.status == "committed"}
    sql_targets = {name: target for name, target in targets.items() if isinstance(target, Target) and target.database not in committed_keys}
    records: dict[str, PublishRecord] = dict(existing)
    if sql_targets:
        records.update(publish.publish(publication, sql_targets, changes, databases))
    if any(rec.status != "committed" for rec in records.values() if rec.status in {"failed", "partial"} and rec not in existing.values()):
        return records
    for name, target in sorted(targets.items()):
        if name not in changes or isinstance(target, Target):
            continue
        if isinstance(target, FileTarget):
            sink_key = f"file:{name}"
            if sink_key in committed_keys:
                continue
            root_for = lambda dest: runtime_env.file_root(dest, for_destination=True) if dest is not None and runtime_env is not None else None  # noqa: E731
            records[sink_key] = sinks.publish_file(publication, name, target, changes[name], root_for=root_for)
        else:
            sink_key = f"http:{name}"
            if sink_key in committed_keys:
                continue
            dest = _resolve_http_destination(target.destination, runtime_env=runtime_env, override=http_destinations)
            records[sink_key] = sinks.publish_http(publication, name, target, changes[name], destination=dest)
        if records[sink_key].status != "committed":
            break
    return records


def _resolve_http_destination(name: str, *, runtime_env: environments.RuntimeEnvironment | None, override: Mapping[str, sinks.HttpDestination] | None) -> sinks.HttpDestination:
    if override is not None and name in override:
        return override[name]
    if runtime_env is None:
        msg = f"HTTP destination {name!r} is not configured"
        raise LookupError(msg)
    raw = runtime_env.http_destination(name)
    raw_headers = raw.get("headers", {})
    headers = {str(k): str(v) for k, v in raw_headers.items()} if isinstance(raw_headers, Mapping) else {}
    return sinks.HttpDestination(url=str(raw["url"]), headers=headers, timeout_s=float(str(raw.get("timeout_s", 30.0))))


def _transform(job: Job, params: Params, frames: Mapping[str, pd.DataFrame], interval: Interval | None) -> tuple[dict[str, Planned], list[str], int | None, str | None]:
    """Each table's changes, and every reason not to write them. A transform or check that raises is a reason that
    names the line of job code that raised; the log holds its traceback."""
    inputs = job.inputs(frames, interval=interval)
    try:
        with logs.timed(log, "transformed"):
            outputs = job.run_transform(inputs, params)
    except NotReady as error:
        log.warning("the transform reported not ready: %s", error)
        return {}, [f"not ready: {error}"], EXIT_NOT_READY, "not_ready"
    except InvalidData as error:
        log.warning("the transform reported invalid data: %s", error)
        return {}, [f"invalid data: {error}"], EXIT_INVALID_DATA, error.failure_kind
    except Exception as error:
        log.exception("the transform raised")
        return {}, [f"the transform raised {_headline(error)}{_at(error, job.directory)}"], EXIT_ERROR, "error"
    planned = plan(outputs, interval)
    reasons = [reason for entry in planned.values() for reason in entry.reasons]
    exit_code: int | None = EXIT_INVALID_DATA if reasons else None
    failure_kind: str | None = "check_failed" if reasons else None
    try:
        check_reasons = job.run_check(inputs, outputs, params)
        reasons.extend(f"check: {reason}" for reason in check_reasons)
        if check_reasons and exit_code is None:
            exit_code, failure_kind = EXIT_INVALID_DATA, "check_failed"
    except NotReady as error:
        log.warning("the job's check reported not ready: %s", error)
        reasons.append(f"check: not ready: {error}")
        exit_code, failure_kind = EXIT_NOT_READY, "not_ready"
    except InvalidData as error:
        log.warning("the job's check reported invalid data: %s", error)
        reasons.append(f"check: {error}")
        exit_code, failure_kind = EXIT_INVALID_DATA, error.failure_kind
    except Exception as error:
        log.exception("the job's check raised")
        reasons.append(f"the job's check raised {_headline(error)}{_at(error, job.directory)}")
        exit_code, failure_kind = EXIT_ERROR, "error"
    for reason in reasons:
        log.warning("not writing: %s", reason)
    return planned, reasons, exit_code, failure_kind


def _publish_outcome(status: Status, publishes: Mapping[str, PublishRecord]) -> tuple[int, str | None]:
    if status == "published":
        return EXIT_OK, None
    if status == "partial":
        return EXIT_PARTIAL_PUBLISH, "partial_publish"
    failed = [rec for rec in publishes.values() if rec.status == "failed"]
    if failed and all(rec.error is not None and rec.error.startswith(f"{Unavailable.__name__}:") for rec in failed):
        return EXIT_UNAVAILABLE, "unavailable"
    return EXIT_ERROR, "error"


def _expected_publish_count(all_targets: Mapping[str, SinkTarget]) -> int:
    sql_dbs = {target.database for target in all_targets.values() if isinstance(target, Target)}
    non_sql = sum(1 for target in all_targets.values() if isinstance(target, (FileTarget, HttpTarget)))
    return len(sql_dbs) + non_sql


def _partition_of(interval: Interval | None) -> str | None:
    if interval is None:
        return None
    day = interval.as_of_date
    return day.isoformat() if day is not None else str(interval)


def _emit_phase(job: str, *, run_id: str, partition: str | None, phase: Phase, side_effects: SideEffects, path: Path | None) -> None:  # noqa: PLR0913 -- explicit phase fields
    write_status(TerminationStatus(framework="etl-framework", job=job, run_id=run_id, partition=partition, phase=phase, side_effects=side_effects), path=path)


def _emit_done(record: RunRecord, *, partition: str | None, path: Path | None) -> None:
    code = record.exit_code if record.exit_code is not None else (EXIT_OK if record.status in {"checked", "published"} else EXIT_ERROR)
    outcome: Outcome = EXIT_CODE_TO_OUTCOME.get(code, "error")
    side_effects: SideEffects
    if record.status == "published":
        side_effects = "committed"
    elif record.status == "partial":
        side_effects = "partial"
    elif record.status == "publishing":
        side_effects = "unknown"
    else:
        side_effects = "none"
    recover_cmd: str | None = None
    if record.status == "partial":
        recover_cmd = f"etl resume {record.job} {record.run_id}"
    elif code in {EXIT_INVALID_DATA, EXIT_ERROR}:
        recover_cmd = f"etl replay {record.job} {record.run_id}"
    summary = record.error or ("; ".join(record.reasons[:3]) if record.reasons else f"{record.job} {record.status}")
    write_status(
        TerminationStatus(
            framework="etl-framework",
            job=record.job,
            run_id=record.run_id,
            partition=partition,
            phase="done",
            outcome=outcome,
            exit_code=code,
            side_effects=side_effects,
            summary=summary,
            recover_cmd=recover_cmd,
        ),
        path=path,
    )


def _headline(error: BaseException) -> str:
    return f"{type(error).__name__}: {error}"


def _at(error: BaseException, directory: Path) -> str:
    """Where in the job's code an error surfaced, as `, at jobs/positions/job.py:14 in transform`."""
    ours = [frame for frame in traceback.extract_tb(error.__traceback__) if Path(frame.filename).resolve().is_relative_to(directory)]
    if not ours:
        return ""
    frame = ours[-1]
    return f", at {Path(frame.filename).resolve().relative_to(repo_root(directory))}:{frame.lineno} in {frame.name}"


@dataclass(frozen=True)
class _Record:
    """A run's record as it is built, step by step."""

    run_id: str
    job: str
    module: str
    version: str
    git_sha: str | None
    started_at: datetime
    interval: str | None
    params_path: str
    params_sha256: str
    labels: dict[str, str]
    data: str | None
    replay_of: str | None = None
    owner: str | None = None
    tier: meta_mod.Tier | None = None
    meta: dict[str, object] | None = None
    inputs: dict[str, InputRecord] = field(default_factory=dict)
    outputs: dict[str, snapshots.OutputRecord] = field(default_factory=dict)

    def with_outputs(self, planned: Mapping[str, Planned], inputs: Mapping[str, InputRecord]) -> _Record:
        outputs: dict[str, snapshots.OutputRecord] = {}
        for name, entry in planned.items():
            if isinstance(entry.target, FileTarget):
                outputs[name] = snapshots.output_record(
                    entry.target.destination or "file", entry.target.path, f"{entry.target.format}:{type(entry.target.write).__name__}", entry.changes, sink_kind="file"
                )
            elif isinstance(entry.target, HttpTarget):
                outputs[name] = snapshots.output_record(entry.target.destination, entry.target.path, entry.target.method, entry.changes, sink_kind="http")
            else:
                outputs[name] = snapshots.output_record(entry.target.database, entry.target.table, type(entry.target.write).__name__, entry.changes, sink_kind="table")
        return replace(self, inputs=dict(inputs), outputs=outputs)

    def done(  # noqa: PLR0913 -- RunRecord's terminal fields, all keyword-only
        self,
        status: Status,
        *,
        finished_at: datetime,
        reasons: list[str] | None = None,
        error: str | None = None,
        publishes: dict[str, PublishRecord] | None = None,
        exit_code: int | None = None,
        failure_kind: str | None = None,
    ) -> RunRecord:
        return RunRecord(
            run_id=self.run_id, job=self.job, module=self.module, version=self.version, git_sha=self.git_sha, started_at=self.started_at,
            finished_at=finished_at, interval=self.interval, params_path=self.params_path, params_sha256=self.params_sha256, labels=self.labels,
            data=self.data, replay_of=self.replay_of, status=status, inputs=self.inputs, outputs=self.outputs, reasons=reasons or [], error=error,
            publishes=publishes or {}, owner=self.owner, tier=self.tier, meta=self.meta, exit_code=exit_code, failure_kind=failure_kind,
        )  # fmt: skip


def _published(publishes: Mapping[str, PublishRecord], expected: int) -> Status:
    committed = sum(record.status == "committed" for record in publishes.values())
    if committed == expected:
        return "published"
    if committed > 0 or any(record.status == "partial" for record in publishes.values()):
        return "partial"
    return "failed"


def snapshot_mode_of(job: Job, request: Request) -> meta_mod.SnapshotMode:
    """The request's snapshot mode, else the job's `Meta.snapshot_mode`, else `full`."""
    if request.snapshot_mode is not None:
        return request.snapshot_mode
    return job.meta.snapshot_mode if job.meta is not None else "full"


def keeps_frames(mode: meta_mod.SnapshotMode, record: RunRecord) -> bool:
    """Whether a run's snapshot keeps its Parquet frames: never for a run not ready, which a scheduler polls, and
    otherwise as its mode says, `on_failure` keeping them for any run that has not succeeded."""
    if record.exit_code == EXIT_NOT_READY:
        return False
    match mode:
        case "full":
            return True
        case "on_failure":
            return record.status not in {"checked", "published"}
        case "metadata_only":
            return False


def _finish(record: RunRecord, root: Root | None, params_text: str, frames: Mapping[str, pd.DataFrame], planned: Mapping[str, Planned], *, mode: meta_mod.SnapshotMode) -> Result:  # noqa: PLR0913 -- the record, where it goes, and what it keeps
    changes = {name: entry.changes for name, entry in planned.items() if entry.changes is not None}
    keep = keeps_frames(mode, record)
    record = record.model_copy(update={"frames_saved": keep})
    snapshot = snapshots.write(root, record, params_text, frames if keep else {}, changes if keep else {}) if root is not None else None
    if snapshot is not None:
        log.info("saved the snapshot", extra={"snapshot": snapshot.root.location, "frames_saved": keep})
    return Result(record, snapshot, dict(frames), dict(planned))


def _save_frames_late(snapshot: Snapshot, record: RunRecord, mode: meta_mod.SnapshotMode, frames: Mapping[str, pd.DataFrame], changes: Mapping[str, Changes]) -> RunRecord:
    """Save `record`, first adding the frames a snapshot left out when the publish's outcome makes its mode keep them,
    so `etl resume` can finish an `on_failure` run. The frames are written before the record that says they are."""
    if not record.frames_saved and keeps_frames(mode, record):
        snapshot.save_frames(frames, changes)
        record = record.model_copy(update={"frames_saved": True})
        log.info("saved the frames of a failed publish", extra={"snapshot": snapshot.root.location})
    snapshot.save_record(record)
    return record


def _summarized(result: Result) -> Result:
    _summary(result.record)
    return result


def _summary(record: RunRecord) -> None:
    """The run's one summary record: what a dashboard or a monitor reads."""
    duration = (record.finished_at - record.started_at).total_seconds() * 1000 if record.finished_at is not None else None
    log.info(
        "run summary",
        extra={
            "status": record.status,
            "interval": record.interval,
            "labels": record.labels,
            "inputs": {name: entry.rows for name, entry in record.inputs.items()},
            "outputs": {name: entry.rows for name, entry in record.outputs.items()},
            "reasons": len(record.reasons),
            "error": record.error,
            "exit_code": record.exit_code,
            "failure_kind": record.failure_kind,
            "owner": record.owner,
            "tier": record.tier,
            "publishes": {name: entry.status for name, entry in record.publishes.items()},
            "run_ms": round(duration, 1) if duration is not None else None,
        },
    )


def replay(job: Job, source: Snapshot, *, params: Path | None = None, snapshot_root: Root | None = None, clock: Callable[[], datetime] = utc_now) -> tuple[Result, list[OperationDiff]]:
    """Run a saved run's transform again on its inputs, with the code of the day and, if given, other params, and how
    its changes differ from the run's. Reads no database and writes none."""
    original = source.record()
    if original.job not in {job.name, job.module}:
        msg = f"run {original.run_id} is a run of {original.job}, not {job.name}"
        raise ValueError(msg)
    if not original.frames_saved:
        msg = f"run {original.run_id} saved no Parquet frames, being not ready or kept light by its snapshot mode: a replay needs them; run it again instead"
        raise ValueError(msg)
    params_text = params.read_text(encoding="utf-8") if params is not None else source.params_json()
    parsed = job.params.model_validate_json(params_text)
    run_id = snapshots.new_run_id()
    logs.bind(run_id=run_id, job=job.name, replay_of=original.run_id)
    saved = source.inputs()
    if missing := sorted(set(job.inputs.declared()) - set(saved)):
        msg = f"run {original.run_id} did not read {missing}, which the job reads now: a replay runs on what the run read"
        raise ValueError(msg)
    interval = original.parsed_interval()
    record = _Record(
        run_id=run_id, job=job.name, module=job.module, version=VERSION, git_sha=None, started_at=clock(), interval=original.interval,
        params_path=str(params) if params is not None else f"{original.run_id}/params.json", params_sha256=snapshots.params_digest(params_text),
        labels={"replay_of": original.run_id}, data=None, replay_of=original.run_id,
        owner=job.meta.owner.label() if job.meta is not None else None,
        tier=job.meta.tier if job.meta is not None else None,
        meta=meta_mod.summary(job.meta),
        inputs={name: InputRecord(source=f"snapshot: {original.run_id}", rows=len(frame), read_ms=0.0) for name, frame in saved.items()},
    )  # fmt: skip
    frames = {name: saved[name] for name in job.inputs.declared()}
    planned, reasons, exit_code, failure_kind = _transform(job, parsed, frames, interval)
    record = record.with_outputs(planned, record.inputs)
    result = _finish(
        record.done("failed" if reasons else "checked", reasons=reasons, finished_at=clock(), exit_code=EXIT_OK if not reasons else (exit_code or EXIT_INVALID_DATA), failure_kind=failure_kind),
        snapshot_root,
        params_text,
        frames,
        planned,
        mode="full",
    )
    before = source.changes()
    targets = all_targets_of(job)
    diffs = [found for name in sorted(set(before) | set(planned)) if name in targets for found in diff(name, targets[name], before.get(name), result.changes(name))]
    return result, diffs


def resume(  # noqa: PLR0913 -- optional runtime collaborators are keyword-only
    job: Job,
    source: Snapshot,
    settings: Settings,
    *,
    clock: Callable[[], datetime] = utc_now,
    runtime_env: environments.RuntimeEnvironment | None = None,
    http_destinations: Mapping[str, sinks.HttpDestination] | None = None,
    status_path: Path | None = None,
) -> RunRecord:
    """Finish publishing a run that failed partway across SQL, FileSink, or HttpSink outputs, from its snapshot."""
    record = source.record()
    logs.bind(run_id=record.run_id, job=job.name)
    partition = _partition_of(record.parsed_interval())
    if record.status == "published":
        log.info("already published")
        _emit_done(record, partition=partition, path=status_path)
        return record
    if record.reasons or (not record.publishes and record.status != "publishing"):
        msg = f"run {record.run_id} is {record.status} and never published: only a run that failed while publishing resumes; run it again instead"
        raise ValueError(msg)
    if not record.frames_saved:
        msg = f"run {record.run_id} saved no Parquet frames, as its snapshot mode keeps none: a resume needs its changes; run it again instead"
        raise ValueError(msg)
    all_targets = all_targets_of(job)
    for name, output in record.outputs.items():
        now = _output_identity(all_targets.get(name))
        if now != (output.sink_kind, output.database, output.table):
            msg = f"{name} is written to {now} now, and the run wrote {(output.sink_kind, output.database, output.table)}: resume with the code the run ran"
            raise ValueError(msg)
    cm = _open_runtime_env(settings, job) if runtime_env is None else nullcontext(runtime_env)
    with cm as active_env:
        _emit_phase(job.name, run_id=record.run_id, partition=partition, phase="publishing", side_effects="unknown", path=status_path)
        publication = publish.Publication(record.run_id, job.name, record.parsed_interval(), VERSION, False, clock)  # noqa: FBT003 -- a dataclass field, by position
        publishes = _publish_all(publication, all_targets, source.changes(), _databases(settings, active_env), runtime_env=active_env, http_destinations=http_destinations, existing=record.publishes)
        pub_status = _published(publishes, _expected_publish_count(all_targets))
        pub_exit, pub_kind = _publish_outcome(pub_status, publishes)
        final = RunRecord.model_validate(record.model_dump() | {"publishes": publishes, "status": pub_status, "exit_code": pub_exit, "failure_kind": pub_kind, "finished_at": clock()})
        source.save_record(final)
        _summary(final)
        _emit_done(final, partition=partition, path=status_path)
        return final


def _output_identity(target: SinkTarget | None) -> tuple[str, str, str] | None:
    if isinstance(target, Target):
        return ("table", target.database, target.table)
    if isinstance(target, FileTarget):
        return ("file", target.destination or "file", target.path)
    if isinstance(target, HttpTarget):
        return ("http", target.destination, target.path)
    return None


@dataclass(frozen=True)
class Regression:
    run_id: str
    diffs: list[OperationDiff]
    reasons: list[str]


def regress(job: Job, root: Root, *, last: int, labels: Mapping[str, str]) -> list[Regression]:
    """Replay a job's last `last` published runs whose labels include `labels`, with the code of the day, and how each
    one's changes differ. Writes nothing."""
    chosen = [snapshot for snapshot in snapshots.runs_of(root, job.name) if (found := snapshot.record()).status == "published" and labels.items() <= found.labels.items()][:last]
    start = time.perf_counter()
    found: list[Regression] = []
    for snapshot in chosen:
        result, diffs = replay(job, snapshot)
        found.append(Regression(snapshot.root.name, diffs, result.record.reasons))
    log.info("regressed", extra={"runs": len(found), "changed": sum(bool(entry.diffs or entry.reasons) for entry in found), "ms": logs.ms_since(start)})
    return found
