"""A run, and what is done with one afterwards: `run`, `replay`, `resume`, `regress` and `compare`, which the command
line and `job_framework.api` share. Every run takes the same steps, each of which can stop it with its exit code:

1. Read the params, strictly, and check the scope every query and path names (exit 1).
2. Describe each destination table and check it against its row: a table that drifted fails the run before anything
   loads (exit 5; exit 1 for a destination the environment does not define).
3. Load the inputs: each SQL source in one read-only transaction, so every query of it sees one moment; a fixture,
   data folder or saved run answers what it holds first (exit 3 not ready, 4 unavailable, 5 invalid).
4. Run the transform, conform each output to its row, check the writes, and run the job's `check` on the conformed
   outputs (exit 5; exit 1 for a transform that raised).
5. Save the snapshot.
6. Publish, if asked and nothing gave a reason not to (exit 6 when some destinations committed and one failed).

`fi_job_contract.TerminationTracker` writes the run's phase as it goes, `started`, `loaded`, `publishing`, `done`,
whatever ends it; once publishing has begun it never reports that nothing was written. Its `recover_cmd` is set while
`job resume` can finish the run's publish, and only then.

One process publishes a run at a time: `job run --publish` and `job resume` hold `publish.lock` in the run's folder.
A process that dies without unwinding (SIGKILL, out of memory) leaves it, for a person to delete once that process is
gone and the destinations are checked."""

import json
import logging
import os
import traceback
from collections.abc import Callable, Generator, Mapping, Sequence
from contextlib import AbstractContextManager, ExitStack, contextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path

import pandas as pd
import pyarrow as pa
from fi_core import environments
from fi_core.data import Dataset, Http, conform, frame
from fi_core.data.layers import FolderLayer, Layer, Patches, SnapshotLayer, answering
from fi_core.data.loader import Loader, load_all
from fi_core.data.shadow import ShadowReport
from fi_core.diff import FrameDiff, diff_frames
from fi_core.environments import FILE
from fi_core.errors import InvalidData, NotReady, RunError
from fi_core.files import FileSource
from fi_core.logs import bind, failure, timed, utc_now
from fi_core.storage import Root, held
from fi_job_contract.exit_codes import EXIT_CODE_TO_OUTCOME, EXIT_ERROR, EXIT_INVALID_DATA, EXIT_NOT_READY, EXIT_OK, EXIT_PARTIAL_PUBLISH
from fi_job_contract.status import TerminationTracker
from pydantic import ValidationError

from job_framework import changes, publish, snapshots
from job_framework.changes import Planned, Writes
from job_framework.contract import Job, JobError, repo_root
from job_framework.inputs import Inputs
from job_framework.interval import AS_OF_DATE, Interval
from job_framework.outputs import FileSink, HttpSink, Output, TableOutput
from job_framework.params import Params
from job_framework.runtime import ledger_name
from job_framework.snapshots import PublishRecord, RunRecord, Snapshot, SnapshotMode, Status
from job_framework.version import FRAMEWORK, VERSION

log = logging.getLogger(__name__)
PUBLISH_LOCK = "publish.lock"
"""In a run's folder while a process publishes it."""


@dataclass(frozen=True)
class Request:
    interval: Interval | None = None
    params: str | None = None
    """The params as JSON text; None: the job's defaults."""
    params_source: str | None = None
    overrides: Mapping[str, str] = field(default_factory=dict)
    """`--param key=value`, each value read as JSON where it parses, else as text."""
    layers: tuple[Path, ...] = ()
    """Folders that answer the datasets they hold, as a fixture: the first that holds one wins."""
    patches: tuple[Path, ...] = ()
    from_run: Snapshot | None = None
    """A saved run whose inputs answer every dataset it read."""
    replay_of: str | None = None
    labels: Mapping[str, str] = field(default_factory=dict)
    publish: bool = False
    again: bool = False
    snapshot_mode: SnapshotMode = "full"
    git_sha: str | None = None
    status_path: Path | None = None


@dataclass(frozen=True)
class Runtime:
    """What a run opens, and where it saves: by default the environment's sources and destinations."""

    environment: environments.Environment | None
    snapshot_root: Root | None
    environ: Mapping[str, str] | None = None
    clock: Callable[[], datetime] = utc_now
    open_loader: Callable[[], AbstractContextManager[Loader]] | None = None
    """For a test: the loader to load through, instead of the environment's sources."""
    open_destination: publish.Opener | None = None
    """For a test: the destinations to publish to, instead of the environment's."""

    def loader(self) -> AbstractContextManager[Loader]:
        if self.open_loader is not None:
            return self.open_loader()
        return environments.open_loader(self.environment, environ=self.environ)

    def destination(self, name: str) -> AbstractContextManager[object]:
        if self.open_destination is not None:
            return self.open_destination(name)
        if self.environment is None:
            msg = f"destination {name!r} needs an environment: set FI_ENVIRONMENT, and define it in the environments file"
            raise RunError(msg)
        return environments.open_destination(self.environment, name, environ=self.environ)

    def unopenable(self, destination: str) -> list[str]:
        """Every reason `destination` cannot open here, found without opening it."""
        if self.open_destination is not None:
            return []
        if self.environment is None:
            return [f"destination {destination!r} needs an environment: set FI_ENVIRONMENT, and define it in the environments file"]
        return environments.preflight(self.environment, destinations=[destination], environ=self.environ)


@dataclass(frozen=True)
class Result:
    record: RunRecord
    snapshot: Snapshot | None
    inputs: dict[str, pd.DataFrame] = field(default_factory=dict)
    planned: dict[str, Planned] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return self.record.status in {"checked", "published"}

    @property
    def exit_code(self) -> int:
        return self.record.exit_code if self.record.exit_code is not None else EXIT_OK if self.ok else EXIT_ERROR

    def writes(self, output: str) -> Writes | None:
        return self.planned[output].writes if output in self.planned else None


class _Stop(Exception):  # noqa: N818 -- not an error: a step that ends the run with its record
    def __init__(self, record: RunRecord) -> None:
        super().__init__(record.status)
        self.record = record


def read_params(job: Job, text: str | None, overrides: Mapping[str, str]) -> tuple[Params | None, str | None]:
    """The params, validated strictly, and their JSON, which the snapshot keeps; None for a job without params."""
    if job.params is None:
        if overrides or text is not None:
            msg = f"{job.name} declares no Params, so it takes no --params or --param"
            raise JobError(msg)
        return None, None
    base: dict[str, object] = {}
    if text is not None:
        base = dict(json.loads(job.params.model_validate_json(text).model_dump_json()))
    elif (default := job.default_params()) is not None:
        base = dict(json.loads(default.model_dump_json()))
    for key, value in overrides.items():
        try:
            base[key] = json.loads(value)
        except json.JSONDecodeError:
            base[key] = value
    params = job.params.model_validate_json(json.dumps(base))
    return params, params.model_dump_json(indent=2)


def run(job: Job, request: Request, runtime: Runtime) -> Result:
    """Run `job` once, as `request` says. Never raises for what a run can fail at: the record says, with its exit
    code; the termination status says too, whatever ends it."""
    run_id = snapshots.new_run_id()
    bind(run_id=run_id, job=job.name)
    tracker = TerminationTracker(FRAMEWORK, job.name, partition=request.interval.partition if request.interval else None, run_id=run_id, path=request.status_path)
    tracker.start()
    base = RunRecord(
        run_id=run_id, job=job.name, module=job.module, version=VERSION, git_sha=request.git_sha, started_at=runtime.clock(),
        environment=runtime.environment.name if runtime.environment is not None else None, interval=str(request.interval) if request.interval else None,
        params_source=request.params_source, labels=dict(request.labels), layers=[*map(str, request.layers), *([f"run:{request.from_run.run_id}"] if request.from_run else [])],
        patches=[str(path) for path in request.patches], replay_of=request.replay_of, from_run=request.from_run.run_id if request.from_run else None,
        status="failed", owner=job.meta.owner.team, tier=job.meta.tier,
    )  # fmt: skip
    log.info("started", extra={"interval": base.interval, "environment": base.environment, "version": VERSION, "publish": request.publish})
    try:
        result = _run(job, request, runtime, base, tracker)
    except _Stop as stop:
        result = _finish(stop.record, runtime, None, {}, {}, request.snapshot_mode)
    except Exception as error:  # noqa: BLE001 -- failure() logs it, with its traceback where it is a bug
        failure(log, "the run failed", error)
        record = base.model_copy(update={"error": _headline(error), "exit_code": _code(error), "failure_kind": _kind(_code(error)), "finished_at": runtime.clock()})
        try:
            result = _finish(record, runtime, None, {}, {}, request.snapshot_mode)
        except Exception:
            log.exception("could not save the failed run's record")
            result = Result(record, None)
    except BaseException as error:
        tracker.fail(EXIT_ERROR, summary=f"stopped: {_headline(error)}")
        raise
    _summary(result.record)
    _done(tracker, result.record)
    return result


def _run(job: Job, request: Request, runtime: Runtime, base: RunRecord, tracker: TerminationTracker) -> Result:
    def stop(code: int, *, reasons: Sequence[str] = (), error: str | None = None) -> _Stop:
        return _Stop(base.model_copy(update={"reasons": list(reasons), "error": error, "exit_code": code, "failure_kind": _kind(code), "finished_at": runtime.clock()}))

    try:
        params, params_text = read_params(job, request.params, request.overrides)
    except (ValidationError, ValueError, JobError) as error:
        raise stop(EXIT_ERROR, error=f"params: {error}") from error
    base = base.model_copy(update={"params_sha256": snapshots.params_digest(params_text) if params_text is not None else None})
    datasets = job.inputs.declared()
    if problems := scope_problems(job, request.interval):
        raise stop(EXIT_ERROR, reasons=problems)
    outputs = job.outputs.declared()
    specs = check_destinations(outputs, runtime, publishing=request.publish)
    if specs:
        raise stop(EXIT_INVALID_DATA if not any(reason.startswith("config: ") for reason in specs) else EXIT_ERROR, reasons=specs)
    layers: list[Layer] = [FolderLayer(Root.at(folder)) for folder in request.layers]
    if request.from_run is not None:
        layers.append(SnapshotLayer(request.from_run.root))
    patches = Patches([Root.at(folder) for folder in request.patches]) if request.patches else None
    scope = request.interval.binds() if request.interval is not None else {}
    try:
        with runtime.loader() as loader, _one_moment(loader, datasets, layers) as scoped, timed(log, "loaded inputs"):
            loaded = load_all(scoped, datasets, scope, layers=layers, patches=patches)
    except Exception as error:
        failure(log, "could not load the inputs", error)
        raise stop(_code(error), error=_headline(error)) from error
    tracker.mark_loaded()
    base = base.model_copy(update={"inputs": dict(loaded.reads)})
    inputs = job.inputs(loaded.frames, interval=request.interval)
    planned, reasons, code = _transform(job, inputs, params, request.interval)
    record = base.model_copy(update={"outputs": {name: _output_record(entry) for name, entry in planned.items()}})
    arrow_inputs = _arrow_inputs(datasets, loaded.frames)
    if reasons or not request.publish:
        done = record.model_copy(update={"status": "failed" if reasons else "checked", "reasons": reasons, "exit_code": code, "failure_kind": _kind(code), "finished_at": runtime.clock()})
        return _finish(done, runtime, params_text, arrow_inputs, planned, request.snapshot_mode, frames=loaded.frames, shadow=loaded.shadow)
    publishing = record.model_copy(update={"status": "publishing", "exit_code": EXIT_PARTIAL_PUBLISH, "failure_kind": "publishing"})
    saved = _finish(publishing, runtime, params_text, arrow_inputs, planned, "full", frames=loaded.frames, shadow=loaded.shadow)
    snapshot = saved.snapshot
    if snapshot is None:
        raise stop(EXIT_ERROR, error="a run that publishes saves its snapshot first: set JOB_FRAMEWORK_SNAPSHOT_ROOT, or snapshot_root in the environment")
    tracker.recover_cmd = f"job resume {record.run_id}"  # from here a process that dies leaves a publish to finish
    tracker.mark_publishing()
    try:
        with held(snapshot.root / PUBLISH_LOCK):
            final = _publish(job, saved.record, snapshot, runtime, again=request.again, existing={})
        if not keeps_frames(request.snapshot_mode, final):
            snapshot.drop_frames()  # kept while publishing, which a resume needs; published, the mode applies
            final = final.model_copy(update={"frames_saved": False})
            snapshot.save_record(final)
    except Exception as error:  # noqa: BLE001 -- the snapshot exists: only its record changes, and it stays a publish to resume
        failure(log, "could not finish publishing", error)
        final = snapshot.record().model_copy(update={"error": _headline(error), "finished_at": runtime.clock()})
        snapshot.save_record(final)
    return replace(saved, record=final)


def _publish(job: Job, record: RunRecord, snapshot: Snapshot, runtime: Runtime, *, again: bool, existing: Mapping[str, PublishRecord]) -> RunRecord:  # noqa: PLR0913 -- the run, and where it left off
    """Publish a run's writes from its snapshot, from where `existing` left off, saving its record before and after
    each publish, and return its final record. The caller holds the run's `publish.lock`."""
    outputs = job.outputs.declared()

    def save(publishes: Mapping[str, PublishRecord]) -> None:
        snapshot.save_record(record.model_copy(update={"publishes": dict(publishes)}))

    publishes = publish.publish(_publication(job, record, runtime, again=again), outputs, snapshot.writes(), runtime.destination, save=save, existing=existing)
    final = _published(record, publishes, outputs, runtime.clock())
    snapshot.save_record(final)
    return final


def _publication(job: Job, record: RunRecord, runtime: Runtime, *, again: bool) -> publish.Publication:
    environment = runtime.environment
    naming = (lambda name: ledger_name(environment, name, publish.ledger.LEDGER)) if environment is not None else (lambda _name: publish.ledger.LEDGER)
    return publish.Publication(record.run_id, job.name, record.parsed_interval(), VERSION, runtime.clock, again=again, ledger_name=naming)


def _published(record: RunRecord, publishes: Mapping[str, PublishRecord], outputs: Mapping[str, Output], at: datetime) -> RunRecord:
    expected = publish.keys(outputs)
    done = [key for key in expected if key in publishes and publishes[key].status in {"committed", "skipped"}]
    wrote = any(entry.status in {"committed", "partial"} for entry in publishes.values())
    status: Status
    if len(done) == len(expected):
        status, code = "published", EXIT_OK
    elif wrote:
        status, code = "partial", EXIT_PARTIAL_PUBLISH
    else:
        failed = next((entry for entry in publishes.values() if entry.status == "failed"), None)
        status, code = "failed", failed.exit_code if failed is not None and failed.exit_code is not None else EXIT_ERROR
    error = next((f"{key}: {entry.error}" for key, entry in publishes.items() if entry.error is not None), None)
    return record.model_copy(update={"status": status, "publishes": dict(publishes), "exit_code": code, "failure_kind": _kind(code), "error": error, "finished_at": at})


@contextmanager
def _one_moment(loader: Loader, datasets: Mapping[str, Dataset], layers: Sequence[Layer]) -> Generator[Loader]:
    """A loader whose every source the run reads is in one read-only transaction, so each database's queries see one
    moment (a file or HTTP source's transaction is no transaction). Sources only a layer answers are not opened."""
    answered = answering([*layers, *loader.layers], datasets)
    sources = dict.fromkeys(loader.resolve(dataset)[1].source for name, dataset in datasets.items() if name not in answered)
    with ExitStack() as stack:
        for source in sources:
            if source != environments.FILE:
                loader = stack.enter_context(loader.read_only(source))
        yield loader


def scope_problems(job: Job, interval: Interval | None) -> list[str]:
    """Each query, path and URL that names `as_of_date` when the run has no single day to give it."""
    if interval is not None and interval.as_of_date is not None:
        return []
    texts: list[tuple[str, str]] = []
    for name, dataset in job.inputs.declared().items():
        for provider in dataset.all_providers().values():
            query = provider.query
            if isinstance(query, Path) and query.exists():
                texts.append((name, query.read_text(encoding="utf-8")))
            elif isinstance(query, str):
                texts.append((name, query))
            elif isinstance(query, Http):
                texts.append((name, " ".join([query.path, *map(str, query.params.values()), str(query.body)])))
    texts += [(name, output.target) for name, output in job.outputs.declared().items() if isinstance(output, FileSink | HttpSink)]
    marks = (f":{AS_OF_DATE}", f"%({AS_OF_DATE})s", f"{{{AS_OF_DATE}")
    span = f"the interval {interval}" if interval is not None else "no interval"
    return [f"{name} names {AS_OF_DATE}, and this run has {span}: run it for one day, with --as-of DATE" for name, text in texts if any(mark in text for mark in marks)]


def check_destinations(outputs: Mapping[str, Output], runtime: Runtime, *, publishing: bool) -> list[str]:
    """Every reason the destinations cannot take their rows, before anything loads: first every reason one cannot open
    here, found without opening any (`config:` reasons), then each table against its row. A run that does not publish
    checks the tables it can open and skips the rest."""
    destinations = list(dict.fromkeys(output.destination for output in outputs.values()))
    unopenable = {destination: runtime.unopenable(destination) for destination in destinations}
    if publishing and (found := [f"config: {reason}" for reasons in unopenable.values() for reason in reasons]):
        return found
    reasons: list[str] = []
    tables = {name: output for name, output in outputs.items() if isinstance(output, TableOutput)}
    for destination in destinations:
        if unopenable[destination]:
            log.info("not checking destination %s: %s", destination, "; ".join(unopenable[destination]))
            continue
        chosen = {name: output for name, output in tables.items() if output.destination == destination}
        if not chosen:
            continue
        try:
            reasons += _check_tables(runtime, destination, chosen)
        except Exception:
            if publishing:
                raise
            log.warning("could not check destination %s; this run does not publish, so it goes on", destination, exc_info=True)
    return reasons


def _check_tables(runtime: Runtime, destination: str, tables: Mapping[str, TableOutput]) -> list[str]:
    reasons: list[str] = []
    with runtime.destination(destination) as opened:
        if isinstance(opened, environments.NoopDestination) or not hasattr(opened, "writing"):
            return []
        with opened.writing() as writer:  # ty: ignore[not-callable] -- it has `writing`, so it is a Destination
            for name, output in tables.items():
                try:
                    publish.check_destination(output, writer.table(output.table, output.row, output.key), None, missing_ok=_is_parquet(opened))
                except publish.PublishRefusedError as error:
                    reasons.append(f"{name}: {error}")
    return reasons


def _is_parquet(opened: object) -> bool:
    from fi_core.files import ParquetDestination  # noqa: PLC0415 -- one destination kind among several

    return isinstance(opened, ParquetDestination)


def _transform(job: Job, inputs: Inputs, params: Params | None, interval: Interval | None) -> tuple[dict[str, Planned], list[str], int]:
    """Each output's writes, every reason not to make them, and the exit code those reasons mean."""
    try:
        with timed(log, "transformed"):
            outputs = job.run_transform(inputs, params)
    except NotReady as error:
        return {}, [f"not ready: {error}"], EXIT_NOT_READY
    except InvalidData as error:
        return {}, [f"invalid data: {error}"], EXIT_INVALID_DATA
    except Exception as error:
        log.exception("the transform raised")
        return {}, [f"the transform raised {_headline(error)}{_at(error, job.directory)}"], EXIT_ERROR
    planned = changes.plan(outputs, interval)
    reasons = [reason for entry in planned.values() for reason in entry.reasons]
    code = EXIT_INVALID_DATA if reasons else EXIT_OK
    conformed = changes.conformed_outputs(job.outputs, planned)
    if conformed is None:
        log.warning("not running the job's check: an output does not conform to its row")
    else:
        try:
            found = job.run_check(inputs, conformed, params)
            reasons += [f"check: {reason}" for reason in found]
            code = EXIT_INVALID_DATA if reasons else code
        except NotReady as error:
            reasons.append(f"check: not ready: {error}")
            code = EXIT_NOT_READY
        except InvalidData as error:
            reasons.append(f"check: {error}")
            code = EXIT_INVALID_DATA
        except Exception as error:
            log.exception("the job's check raised")
            reasons.append(f"the job's check raised {_headline(error)}{_at(error, job.directory)}")
            code = EXIT_ERROR
    for reason in reasons:
        log.warning("not writing: %s", reason)
    return planned, reasons, code


def _arrow_inputs(datasets: Mapping[str, Dataset], frames: Mapping[str, pd.DataFrame]) -> dict[str, pa.Table]:
    return {name: conform(frames[name], datasets[name].row, name=name, naive="reject")[0] for name in datasets if name in frames}


def _output_record(entry: Planned) -> snapshots.OutputRecord:
    output = entry.output
    kind: snapshots.Kind = "file" if isinstance(output, FileSink) else "http" if isinstance(output, HttpSink) else "table"
    write = type(output.write).__name__ if isinstance(output, TableOutput | FileSink) else ("idempotent" if isinstance(output, HttpSink) and output.idempotent else "not idempotent")
    rerun_safe = entry.writes.rerun_safe if entry.writes is not None and not isinstance(output, HttpSink) else output.rerun_safe
    return snapshots.output_record(kind, output.destination, output.target, write, entry.writes, rerun_safe=rerun_safe)


def keeps_frames(mode: SnapshotMode, record: RunRecord) -> bool:
    """Whether a snapshot keeps its Parquet frames: never for a run not ready, which a scheduler polls; otherwise as
    its mode says, `on_failure` keeping them for a run that did not succeed."""
    if record.exit_code == EXIT_NOT_READY:
        return False
    match mode:
        case "full":
            return True
        case "on_failure":
            return record.status not in {"checked", "published"}
        case "metadata_only":
            return False


def _finish(  # noqa: PLR0913, PLR0917 -- the record, and what its snapshot keeps
    record: RunRecord,
    runtime: Runtime,
    params_text: str | None,
    inputs: Mapping[str, pa.Table],
    planned: Mapping[str, Planned],
    mode: SnapshotMode,
    *,
    frames: Mapping[str, pd.DataFrame] | None = None,
    shadow: Mapping[str, ShadowReport] | None = None,
) -> Result:
    keep = keeps_frames(mode, record)
    record = record.model_copy(update={"frames_saved": keep and bool(inputs or planned)})
    writes = {name: entry.writes for name, entry in planned.items() if entry.writes is not None}
    snapshot = None
    if runtime.snapshot_root is not None:
        snapshot = snapshots.write(runtime.snapshot_root, record, params_text, inputs if keep else {}, writes if keep else {}, shadow=shadow)
        log.info("saved the snapshot", extra={"snapshot": snapshot.root.location, "frames_saved": record.frames_saved})
    return Result(record, snapshot, dict(frames or {}), dict(planned))


def _done(tracker: TerminationTracker, record: RunRecord) -> None:
    code = record.exit_code if record.exit_code is not None else EXIT_ERROR
    summary = record.error or ("; ".join(record.reasons[:3]) if record.reasons else f"{record.job} {record.status}")
    tracker.recover_cmd = f"job resume {record.run_id}" if resumable(record) else None  # set here: `fail` cannot clear it
    if record.status == "published":
        tracker.finish("ok", side_effects="committed", summary=summary)
    elif code == EXIT_OK:
        tracker.finish("ok", summary=summary)
    else:
        tracker.fail(code, side_effects="partial" if record.status == "partial" else None, summary=summary)


def _summary(record: RunRecord) -> None:
    """The run's one summary record: what a dashboard or a monitor reads."""
    seconds = (record.finished_at - record.started_at).total_seconds() if record.finished_at is not None else None
    log.info(
        "run summary",
        extra={
            "status": record.status, "exit_code": record.exit_code, "failure_kind": record.failure_kind, "interval": record.interval,
            "environment": record.environment, "inputs": {name: entry.rows for name, entry in record.inputs.items()},
            "outputs": {name: entry.rows for name, entry in record.outputs.items()}, "reasons": len(record.reasons), "error": record.error,
            "publishes": {name: entry.status for name, entry in record.publishes.items()}, "seconds": round(seconds, 3) if seconds is not None else None,
        },
    )  # fmt: skip


def _code(error: BaseException) -> int:
    return error.exit_code if isinstance(error, RunError) else EXIT_INVALID_DATA if isinstance(error, InvalidData) else EXIT_ERROR


def _kind(code: int | None) -> str | None:
    if code is None or code == EXIT_OK:
        return None
    return EXIT_CODE_TO_OUTCOME.get(code, "error")


def _headline(error: BaseException) -> str:
    return f"{type(error).__name__}: {error}"


def _at(error: BaseException, directory: Path) -> str:
    """Where in the job's code an error surfaced, as `, at jobs/positions/job.py:14 in transform`."""
    ours = [entry for entry in traceback.extract_tb(error.__traceback__) if Path(entry.filename).resolve().is_relative_to(directory)]
    if not ours:
        return ""
    last = ours[-1]
    return f", at {Path(last.filename).resolve().relative_to(repo_root(directory))}:{last.lineno} in {last.name}"


@dataclass(frozen=True)
class Replayed:
    result: Result
    original: RunRecord
    diffs: dict[str, dict[str, FrameDiff]]
    """By output and operation, where the replay's rows differ from the run's."""

    @property
    def same(self) -> bool:
        return not self.diffs and self.result.ok


def replay(  # noqa: PLR0913 -- the run, the request, and where and how to compare
    job: Job, source: Snapshot, request: Request, *, snapshot_root: Root | None, atol: float = 0.0, clock: Callable[[], datetime] = utc_now
) -> Replayed:
    """Run a saved run's transform again on its inputs, with the code of the day, and how its writes differ from the
    run's. `request` may change the params and lay data folders and patches over the saved inputs. Reads no source
    and writes to no destination."""
    original = source.record()
    if original.job not in {job.name, job.module}:
        msg = f"run {original.run_id} is a run of {original.job}, not {job.name}"
        raise JobError(msg)
    if not original.frames_saved:
        msg = f"run {original.run_id} saved no Parquet frames (not ready, or kept light by its snapshot mode): run it again instead"
        raise JobError(msg)
    params = request.params if request.params is not None else source.params_json()
    replaying = replace(
        request, interval=original.parsed_interval(), params=params, params_source=request.params_source or f"run:{original.run_id}",
        from_run=source, replay_of=original.run_id, publish=False, labels={**request.labels, "replay_of": original.run_id},
        status_path=Path(os.devnull),  # a replay is not a run of the job, so it leaves the job's termination status alone
    )  # fmt: skip
    result = run(job, replaying, Runtime(None, snapshot_root, clock=clock, open_loader=layers_only))
    return Replayed(result, original, compare_writes(job, source.writes(), {name: entry.writes for name, entry in result.planned.items() if entry.writes is not None}, atol=atol))


@contextmanager
def layers_only() -> Generator[Loader]:
    """A loader that reads files and nothing else: what a replay and a fixture run load through, so a dataset no
    layer answers fails rather than reaching a database."""
    yield Loader({FILE: FileSource()}, missing=lambda name, reader: f"{reader} reads from {name}, and this run reads only files: give its folder a file for it")


def compare_writes(job: Job | None, before: Mapping[str, Writes], after: Mapping[str, Writes], *, atol: float = 0.0) -> dict[str, dict[str, FrameDiff]]:
    """How two runs' writes differ, by output and operation, matched by each output's key."""
    outputs = job.outputs.declared() if job is not None else {}
    found: dict[str, dict[str, FrameDiff]] = {}
    for name in dict.fromkeys([*before, *after]):
        key = outputs[name].key if name in outputs else ()
        old = before[name].tables() if name in before else {}
        new = after[name].tables() if name in after else {}
        for operation in dict.fromkeys([*old, *new]):
            left = frame(old[operation]) if operation in old else _empty_like(new[operation])
            right = frame(new[operation]) if operation in new else _empty_like(old[operation])
            usable = tuple(column for column in key if column in left.columns and column in right.columns)
            difference = diff_frames(left, right, key=usable if len(usable) == len(key) else (), tolerance=atol)
            if not difference.same:
                found.setdefault(name, {})[operation] = difference
    return found


def _empty_like(table: pa.Table) -> pd.DataFrame:
    return frame(table.schema.empty_table())


def resume(job: Job, source: Snapshot, runtime: Runtime, *, force: bool = False, status_path: Path | None = None) -> RunRecord:
    """Finish publishing a run that failed partway, from its snapshot: the destinations that committed are not written
    again. A sink that began and did not finish, and is not safe to send again, is refused unless `force`."""
    record = source.record()
    bind(run_id=record.run_id, job=job.name)
    interval = record.parsed_interval()
    tracker = TerminationTracker(FRAMEWORK, job.name, partition=interval.partition if interval else None, run_id=record.run_id, path=status_path)
    tracker.start()
    try:
        with held(source.root / PUBLISH_LOCK):
            final = _resume(job, source, runtime, force=force, tracker=tracker)
    except BaseException as error:  # a stopped resume is recorded too, and its lock released
        tracker.fail(_code(error), summary=_headline(error))
        raise
    _summary(final)
    _done(tracker, final)
    return final


def resumable(record: RunRecord) -> bool:
    """Whether `job resume` can finish this run's publish: every check passed, publishing began and did not finish,
    and the snapshot kept the writes. A publish that failed on invalid data, as a refused `Append()`, fails the same
    way again, so a run that ends there does not resume."""
    began = record.status in {"partial", "publishing"} or (record.status == "failed" and bool(record.publishes) and record.exit_code != EXIT_INVALID_DATA)
    return began and not record.reasons and record.frames_saved


def _resume(job: Job, source: Snapshot, runtime: Runtime, *, force: bool, tracker: TerminationTracker) -> RunRecord:
    record = source.record()  # read under the lock: another process may have published since
    if record.status == "published":
        log.info("already published")
        return record
    if not resumable(record):
        kept = "" if record.frames_saved else ", and saved no Parquet frames"
        msg = f"run {record.run_id} is {record.status}{kept}: only a run that passed its checks, began publishing and kept its frames resumes; run it again instead"
        raise JobError(msg)
    outputs = job.outputs.declared()
    for name, output in record.outputs.items():
        now = outputs.get(name)
        if now is None or (now.destination, now.target) != (output.destination, output.target):
            msg = f"{name} is written to {(now.destination, now.target) if now else 'nothing'} now, and the run wrote {(output.destination, output.target)}: resume with the code the run ran"
            raise JobError(msg)
    unsafe = [key for key, entry in record.publishes.items() if entry.status == "partial" and ":" in key and not record.outputs[key.partition(":")[2]].rerun_safe]
    if unsafe and not force:
        msg = f"{', '.join(unsafe)} began and did not finish, and sending it again is not safe: what it wrote is unknown. Check it, then resume with --force to send every record again"
        raise JobError(msg)
    tracker.mark_publishing()
    existing = {key: entry for key, entry in record.publishes.items() if entry.status in {"committed", "skipped"}}
    return _publish(job, record, source, runtime, again=False, existing=existing)


@dataclass(frozen=True)
class Regression:
    run_id: str
    diffs: dict[str, dict[str, FrameDiff]]
    reasons: list[str]
    error: str | None = None


def regress(job: Job, root: Root, *, last: int, atol: float = 0.0, scratch: Root | None = None) -> tuple[list[Regression], int]:
    """Replay a job's last `last` original published runs that saved their frames, with the code of the day, and how
    each one's writes differ; and how many published runs newer than the oldest replayed were skipped for having no
    frames. Writes nothing but the replays' snapshots in `scratch`."""
    usable: list[Snapshot] = []
    skipped = 0
    for snapshot in snapshots.runs_of(root, job.name):
        if len(usable) == last:
            break
        record = snapshot.record()
        if record.status != "published" or not record.original:
            continue
        if record.frames_saved:
            usable.append(snapshot)
        else:
            skipped += 1
    found: list[Regression] = []
    for snapshot in usable:
        try:
            replayed = replay(job, snapshot, Request(), snapshot_root=scratch, atol=atol)
        except Exception as error:  # noqa: BLE001 -- one run's failure is reported, and the rest still replay
            found.append(Regression(snapshot.run_id, {}, [], _headline(error)))
            continue
        found.append(Regression(snapshot.run_id, replayed.diffs, replayed.result.record.reasons, replayed.result.record.error))
    return found, skipped
