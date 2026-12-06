"""The `etl` command line: one handler per command, each reading its arguments as a frozen dataclass. `etl run` is the
only thing that writes to a database, and only with `--publish`. Unified exit codes (shared with `trellis` via
`fi-job-contract`): 0 ok, 1 unexpected/config error, 2 CLI usage error, 3 NotReady, 4 Unavailable, 5 InvalidData /
CheckFailed, 6 PartialPublish. Logs are JSON lines on stderr; results a caller reads, such as `describe` and
`regress`, are JSON on stdout."""

import argparse
import json
import logging
import os
import signal
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Literal

from etl_framework import ddl, docs, environments, logs, manifest, new, runs, snapshots, sync
from etl_framework import job as jobs
from etl_framework import meta as meta_mod
from etl_framework.destination import Dialect
from etl_framework.errors import EXIT_ERROR, EXIT_OK, EtlError
from etl_framework.interval import Interval
from etl_framework.outputs import FileSink, OutputSink, Table
from etl_framework.rows import Column
from etl_framework.settings import Settings
from etl_framework.version import VERSION

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class RunArgs:
    job: str
    params: Path
    interval: Interval | None
    data: Path | None
    labels: dict[str, str]
    publish: bool
    again: bool
    snapshot_mode: meta_mod.SnapshotMode | None = None


@dataclass(frozen=True)
class ReplayArgs:
    job: str
    run_id: str
    params: Path | None


@dataclass(frozen=True)
class ResumeArgs:
    job: str
    run_id: str


@dataclass(frozen=True)
class RegressArgs:
    job: str
    last: int
    labels: dict[str, str]
    snapshots: str | None


@dataclass(frozen=True)
class DescribeArgs:
    job: str


@dataclass(frozen=True)
class DdlArgs:
    job: str | None
    ledger: str | None
    dialect: Dialect


@dataclass(frozen=True)
class NewArgs:
    what: Literal["repo", "job"]
    name: str
    job: str | None
    directory: Path
    index: str | None
    framework_path: Path | None


@dataclass(frozen=True)
class DocsArgs:
    page: str | None


@dataclass(frozen=True)
class ManifestArgs:
    jobs: tuple[str, ...]
    environments: str | None
    environment: str | None
    image: str | None
    repo: str | None
    output: Path | None


def _labels(values: Sequence[str]) -> dict[str, str]:
    labels: dict[str, str] = {}
    for value in values:
        key, separator, text = value.partition("=")
        if not separator or not key:
            msg = f"a label is KEY=VALUE, not {value!r}"
            raise argparse.ArgumentTypeError(msg)
        labels[key] = text
    return labels


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="etl", description="Run, replay and publish ETL jobs.")
    parser.add_argument("--version", action="version", version=f"etl-framework {VERSION}")
    commands = parser.add_subparsers(dest="command", required=True)

    run = commands.add_parser("run", help="run a job, and publish it with --publish")
    run.add_argument("job", help="the job's entry point name, or its module path")
    run.add_argument("--params", type=Path, required=True, help="the params JSON file")
    scope = run.add_mutually_exclusive_group()
    scope.add_argument("--interval", type=Interval.parse, help="START..END, dates or ISO datetimes with an offset")
    scope.add_argument("--as-of", type=date.fromisoformat, help="YYYY-MM-DD business date (builds a 1-day UTC Interval)")
    run.add_argument("--data", type=Path, help="a folder of files that replace the datasets they name")
    run.add_argument("--label", action="append", default=[], help="KEY=VALUE, recorded in run.json; repeatable")
    run.add_argument("--publish", action="store_true", help="write the changes to their databases, if every check passes")
    run.add_argument("--again", action="store_true", help="publish a plain insert for an interval the ledger has already")
    run.add_argument("--snapshot-mode", choices=["full", "on_failure", "metadata_only"], help="what the snapshot keeps, instead of the job's Meta.snapshot_mode")

    replay = commands.add_parser("replay", help="run a saved run's transform again, with the code of the day")
    replay.add_argument("job")
    replay.add_argument("run_id")
    replay.add_argument("--params", type=Path, help="other params to replay with")

    resume = commands.add_parser("resume", help="finish publishing a run that failed partway")
    resume.add_argument("job")
    resume.add_argument("run_id")

    regress = commands.add_parser("regress", help="replay recent published runs and list what changed")
    regress.add_argument("job")
    regress.add_argument("--last", type=int, default=10, help="how many published runs, newest first")
    regress.add_argument("--label", action="append", default=[], help="KEY=VALUE a run's labels must include; repeatable")
    regress.add_argument("--snapshots", help="the snapshot root to read, instead of ETL_SNAPSHOT_ROOT")

    describe = commands.add_parser("describe", help="print a job's params, inputs and outputs as JSON")
    describe.add_argument("job")

    commands.add_parser("list", help="list the jobs the installed packages list")

    create = commands.add_parser("ddl", help="print CREATE TABLE statements for a job's tables, or for the ledger")
    create.add_argument("job", nargs="?")
    create.add_argument("--ledger", metavar="TABLE", help="print the ledger's CREATE TABLE instead, for TABLE")
    create.add_argument("--dialect", choices=["mssql", "oracle"], required=True)

    make = commands.add_parser("new", help="make a job repo, or a job in this one")
    make.add_argument("what", choices=["repo", "job"])
    make.add_argument("name", help="the repo's folder, or the job's name")
    make.add_argument("job", nargs="?", help="for a repo: its first job's name")
    make.add_argument("--dir", type=Path, default=Path(), help="where to make the repo")
    make.add_argument("--index", help="the package index etl-framework is published to, written into the repo (default: $ETL_PACKAGE_INDEX)")
    make.add_argument("--framework-path", type=Path, help="a checkout of etl-framework, which the repo installs editable")

    commands.add_parser("sync", help="rewrite this repo's agent files from the installed etl-framework")

    read = commands.add_parser("docs", help="list the docs, or print one")
    read.add_argument("page", nargs="?")

    export = commands.add_parser("manifest", help="emit flat orchestrator-agnostic manifest.json (schema v2)")
    export.add_argument("jobs", nargs="*", help="jobs to include (entry point names or module paths); omit for all listed jobs")
    export.add_argument("--environments", help="environments.toml path or package:file.toml for static ${VAR} extraction")
    export.add_argument("--environment", help="environment section in environments.toml, such as prod")
    export.add_argument("--image", help="container image digest to record in each job entry")
    export.add_argument("--repo", help="repository name to record at the top level (defaults to the repo folder name)")
    export.add_argument("--output", type=Path, help="write manifest.json atomically to this path instead of stdout")
    return parser


def _stopped(signum: int, _frame: object) -> None:
    """Log scheduler/container SIGTERM, then re-raise with default disposition so exit code is 143."""
    log.error("stopped by %s before finishing", signal.Signals(signum).name)
    signal.signal(signum, signal.SIG_DFL)
    os.kill(os.getpid(), signum)


def main(argv: Sequence[str] | None = None) -> int:
    namespace = _parser().parse_args(argv)
    command = str(namespace.command)
    signal.signal(signal.SIGTERM, _stopped)
    logs.setup()
    handlers: dict[str, Callable[[argparse.Namespace], int]] = {
        "run": lambda n: _run(RunArgs(n.job, n.params, _resolve_interval(n.interval, n.as_of), n.data, _labels(n.label), publish=n.publish, again=n.again, snapshot_mode=n.snapshot_mode)),
        "replay": lambda n: _replay(ReplayArgs(n.job, n.run_id, n.params)),
        "resume": lambda n: _resume(ResumeArgs(n.job, n.run_id)),
        "regress": lambda n: _regress(RegressArgs(n.job, n.last, _labels(n.label), n.snapshots)),
        "describe": lambda n: _describe(DescribeArgs(n.job)),
        "list": lambda _: _list(),
        "ddl": lambda n: _ddl(DdlArgs(n.job, n.ledger, n.dialect)),
        "new": lambda n: _new(NewArgs(n.what, n.name, n.job, n.dir, n.index, n.framework_path)),
        "sync": lambda _: _sync(),
        "docs": lambda n: _docs(DocsArgs(n.page)),
        "manifest": lambda n: _manifest(ManifestArgs(tuple(n.jobs), n.environments, n.environment, n.image, n.repo, n.output)),
    }
    try:
        return handlers[command](namespace)
    except EtlError as error:
        log.exception("etl %s failed", command, extra={"exit_code": error.exit_code, "failure_kind": error.failure_kind})
        return error.exit_code
    except Exception:
        log.exception("etl %s failed", command, extra={"exit_code": EXIT_ERROR, "failure_kind": "error"})
        return EXIT_ERROR


def _resolve_interval(interval: Interval | None, as_of: date | None) -> Interval | None:
    if interval is not None:
        return interval
    if as_of is not None:
        return Interval.for_date(as_of)
    return None


def _run(args: RunArgs) -> int:
    job = jobs.load(args.job)
    logs.include(job.module.partition(".")[0])
    settings = Settings()
    attempt = _int_env("JOB_ATTEMPT", default=1)
    max_attempts = _int_env("JOB_MAX_ATTEMPTS", default=1)
    sla_risk = args.labels.get("sla_risk", "").lower() in {"1", "true", "yes"}
    request = runs.Request(
        args.params, args.interval, args.data, args.labels, publish=args.publish, again=args.again, git_sha=os.environ.get("ETL_GIT_SHA"),
        attempt=attempt, max_attempts=max_attempts, sla_risk=sla_risk, snapshot_mode=args.snapshot_mode,
    )  # fmt: skip
    snapshot_root = _snapshot_root(settings, job)
    result = runs.run(job, settings, request, snapshot_root=snapshot_root)
    if result.ok and (result.record.status == "published" or not args.publish):
        return EXIT_OK
    return result.exit_code if result.exit_code != EXIT_OK else EXIT_ERROR


def _snapshot_root(settings: Settings, job: jobs.Job) -> snapshots.Root:
    if settings.snapshot_root is not None:
        return settings.snapshots()
    if settings.environments is not None and settings.environment is not None:
        env = environments.read(settings.environments, settings.environment, relative_to=jobs.repo_root(job.directory))
        if (resolved := env.resolved_snapshot_root()) is not None:
            return snapshots.Root.at(resolved)
    return settings.snapshots()


def _int_env(name: str, *, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.isdigit():
        return default
    return max(int(raw), 1)


def _replay(args: ReplayArgs) -> int:
    job = jobs.load(args.job)
    root = _snapshot_root(Settings(), job)
    result, diffs = runs.replay(job, snapshots.find(root, args.run_id, job.name), params=args.params, snapshot_root=root)
    _print({"run_id": result.record.run_id, "replay_of": args.run_id, "status": result.record.status, "reasons": result.record.reasons, "differences": [vars(entry) for entry in diffs]})
    return EXIT_OK if result.ok else result.exit_code


def _resume(args: ResumeArgs) -> int:
    job = jobs.load(args.job)
    settings = Settings()
    root = _snapshot_root(settings, job)
    record = runs.resume(job, snapshots.find(root, args.run_id, job.name), settings)
    return EXIT_OK if record.status == "published" else (record.exit_code or EXIT_ERROR)


def _regress(args: RegressArgs) -> int:
    job = jobs.load(args.job)
    root = snapshots.Root.at(args.snapshots) if args.snapshots is not None else Settings().snapshots()
    found = runs.regress(job, root, last=args.last, labels=args.labels)
    _print([{"run_id": entry.run_id, "reasons": entry.reasons, "differences": [vars(diff) for diff in entry.diffs]} for entry in found])
    return 1 if any(entry.diffs or entry.reasons for entry in found) else 0


def _describe(args: DescribeArgs) -> int:
    job = jobs.load(args.job)
    _print(describe(job))
    return 0


def describe(job: jobs.Job) -> dict[str, object]:
    """A job's contract as data: what an agent needs to drive it without reading its code."""
    return {
        "job": job.name,
        "module": job.module,
        "meta": meta_mod.summary(job.meta),
        "produces": list(meta_mod.derived_produces(job.outputs, job.meta)),
        "retry_safe": meta_mod.effective_retry_safe(job.outputs, job.meta),
        "params": job.params.model_json_schema(),
        "inputs": {name: {"source": dataset.describe(), "empty": dataset.empty, "columns": _columns(dataset.row.columns)} for name, dataset in job.inputs.declared().items()},
        "outputs": {name: _describe_output(sink) for name, sink in job.outputs.declared().items()},
        "check": job.check is not None,
    }


def _describe_output(sink: OutputSink) -> dict[str, object]:
    if isinstance(sink, Table):
        return {
            "kind": "table",
            "database": sink.target.database,
            "table": sink.target.table,
            "write": type(sink.target.write).__name__,
            "key": list(sink.target.key) if sink.target.key is not None else None,
            "columns": _columns(sink.target.row.columns),
        }
    if isinstance(sink, FileSink):
        return {
            "kind": "file",
            "destination": sink.target.destination,
            "path": sink.target.path,
            "format": sink.target.format,
            "write": type(sink.target.write).__name__,
            "key": list(sink.target.key) if sink.target.key is not None else None,
            "columns": _columns(sink.target.row.columns),
        }
    return {
        "kind": "http",
        "destination": sink.target.destination,
        "path": sink.target.path,
        "method": sink.target.method,
        "idempotent": sink.target.idempotent,
        "key": list(sink.target.key) if sink.target.key is not None else None,
        "columns": _columns(sink.target.row.columns),
    }


def _columns(columns: Sequence[Column]) -> list[dict[str, object]]:
    return [{key: value for key, value in vars(column).items() if key != "dtype" and value is not None} for column in columns]


def _list() -> int:
    _print(jobs.listed())
    return 0


def _ddl(args: DdlArgs) -> int:
    if args.ledger is not None:
        sys.stdout.write(ddl.ledger(args.ledger, args.dialect))
        return 0
    if args.job is None:
        msg = "give a job, or --ledger TABLE"
        raise ValueError(msg)
    job = jobs.load(args.job)
    sys.stdout.write("\n".join(ddl.create_table(table.target, args.dialect) for table in job.outputs.tables().values()))
    return 0


def _new(args: NewArgs) -> int:
    if args.what == "repo":
        if args.job is None:
            msg = "etl new repo REPO JOB: name the repo's first job"
            raise ValueError(msg)
        path = new.repo(args.directory / args.name, args.job, index=args.index, framework_path=args.framework_path)
    else:
        path = new.job(Path.cwd(), args.name)
    log.info("made %s", path)
    return 0


def _sync() -> int:
    for path in sync.write(Path.cwd()):
        log.info("wrote %s", path)
    return 0


def _docs(args: DocsArgs) -> int:
    sys.stdout.write(docs.read(args.page) if args.page is not None else "\n".join(docs.pages()) + "\n")
    return 0


def _manifest(args: ManifestArgs) -> int:
    data = manifest.export_manifest(args.jobs or None, environments_path=args.environments, environment=args.environment, image=args.image, repo=args.repo, output=args.output)
    if args.output is not None:
        log.info("wrote manifest", extra={"output": str(args.output), "jobs": len(data["jobs"]) if isinstance(data["jobs"], list) else 0})
    else:
        _print(data)
    return 0


def _print(value: object) -> None:
    sys.stdout.write(json.dumps(value, indent=2, default=str) + "\n")
