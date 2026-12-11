"""The `job` command line. `job run --publish` and `job resume` are the only commands that write to a destination.
Exit codes are `fi_core.errors.ExitCode`'s: 0 ok, 1 error, 2 usage, 3 not ready, 4 unavailable, 5 invalid data,
6 partial publish. Logs go to stderr; what a caller reads (`runs --json`, `show --json`, `manifest`, `describe`, `docs`)
goes to stdout alone."""

import argparse
import json
import logging
import signal
import sys
import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Literal, cast

from fi_core import environments, logs
from fi_core.data import describe as describe_dataset
from fi_core.data.layers import FolderLayer, first_date
from fi_core.diff import FrameDiff
from fi_core.errors import ExitCode, RunError
from fi_core.manifest import repo_root
from fi_core.meta import Asset
from fi_core.status import STATUS_PATH_ENV
from fi_core.storage import Root
from pydantic import ValidationError

from job_framework import contract, ddl, docs, doctor, manifest, new, runs, runtime, snapshots
from job_framework.alerts import SlackNotifier, alert
from job_framework.contract import Job, JobError
from job_framework.interval import Interval
from job_framework.ledger import LEDGER
from job_framework.outputs import TableOutput
from job_framework.snapshots import SnapshotMode
from job_framework.version import FRAMEWORK, VERSION

log = logging.getLogger(__name__)
PROD = "prod"


@dataclass(frozen=True)
class RunArgs:
    command: Literal["run"]
    env_file: Path | None
    job: str
    fixture: bool
    as_of: date | None
    interval: Interval | None
    params: Path | None
    param: tuple[str, ...]
    data: tuple[Path, ...]
    patches: tuple[Path, ...]
    from_run: str | None
    label: tuple[str, ...]
    publish: bool
    again: bool
    snapshot_mode: SnapshotMode
    snapshot_root: str | None


@dataclass(frozen=True)
class ReplayArgs:
    command: Literal["replay"]
    env_file: Path | None
    run: str
    job: str | None
    params: Path | None
    param: tuple[str, ...]
    data: tuple[Path, ...]
    patches: tuple[Path, ...]
    samples: int
    atol: float
    rtol: float
    snapshot_root: str | None


@dataclass(frozen=True)
class ResumeArgs:
    command: Literal["resume"]
    env_file: Path | None
    run: str
    job: str | None
    force: bool
    again: bool
    snapshot_root: str | None


@dataclass(frozen=True)
class RunsArgs:
    command: Literal["runs"]
    env_file: Path | None
    job: str | None
    last: int
    status: str | None
    env: str | None
    as_json: bool
    snapshot_root: str | None


@dataclass(frozen=True)
class ShowArgs:
    command: Literal["show"]
    env_file: Path | None
    run: str
    job: str | None
    as_json: bool
    snapshot_root: str | None


@dataclass(frozen=True)
class DiffArgs:
    command: Literal["diff"]
    env_file: Path | None
    a: str
    b: str
    job: str | None
    samples: int
    atol: float
    rtol: float
    snapshot_root: str | None


@dataclass(frozen=True)
class RegressArgs:
    command: Literal["regress"]
    env_file: Path | None
    job: str
    last: int
    samples: int
    atol: float
    rtol: float
    snapshot_root: str | None


@dataclass(frozen=True)
class DoctorArgs:
    command: Literal["doctor"]
    env_file: Path | None
    job: str
    snapshot_root: str | None


@dataclass(frozen=True)
class ListArgs:
    command: Literal["list"]
    env_file: Path | None


@dataclass(frozen=True)
class DescribeArgs:
    command: Literal["describe"]
    env_file: Path | None
    job: str


@dataclass(frozen=True)
class ManifestArgs:
    command: Literal["manifest"]
    env_file: Path | None
    jobs: tuple[str, ...]
    environments: str | None
    environment: str | None
    image: str | None
    repo: str | None
    output: Path | None


@dataclass(frozen=True)
class DdlArgs:
    command: Literal["ddl"]
    env_file: Path | None
    job: str | None
    ledger: str | None
    dialect: ddl.Dialect


@dataclass(frozen=True)
class NewRepoArgs:
    command: Literal["new"]
    what: Literal["repo"]
    env_file: Path | None
    name: str
    job: str
    directory: Path
    template: str
    index: str | None
    framework_path: Path | None
    no_install: bool


@dataclass(frozen=True)
class NewJobArgs:
    command: Literal["new"]
    what: Literal["job"]
    env_file: Path | None
    name: str
    template: str
    no_install: bool


@dataclass(frozen=True)
class DocsArgs:
    command: Literal["docs"]
    env_file: Path | None
    page: str | None


type CommandArgs = (
    RunArgs | ReplayArgs | ResumeArgs | RunsArgs | ShowArgs | DiffArgs | RegressArgs | DoctorArgs | ListArgs | DescribeArgs | ManifestArgs | DdlArgs | NewRepoArgs | NewJobArgs | DocsArgs
)


@dataclass(frozen=True)
class Here:
    """Where a command runs: the repo, its environment, merged environ, settings and snapshot root."""

    repo: Path
    environment: environments.Environment | None
    environ: Mapping[str, str]
    settings: runtime.Settings
    snapshot_root: Root | None

    def root(self) -> Root:
        if self.snapshot_root is None:
            msg = "no snapshot root: set JOB_FRAMEWORK_SNAPSHOT_ROOT, or snapshot_root in the environment"
            raise LookupError(msg)
        return self.snapshot_root

    def status_path(self) -> Path | None:
        raw = self.environ.get(STATUS_PATH_ENV)
        if raw is None:
            return None
        return Path(raw.strip()) if raw.strip() else None


def _load_environ(repo: Path, env_file: Path | None) -> dict[str, str]:
    if env_file is not None:
        return runtime.load_env(Path.cwd(), env_file=env_file, required=True)
    return runtime.load_env(repo, env_file=None, required=False)


def _here(  # noqa: PLR0913 -- explicit environment selectors and snapshot options
    env_file: Path | None, *, snapshot_root: str | None = None, location: str | None = None, environment_name: str | None = None, default: str | None = None, local_fallback: bool = True
) -> Here:
    repo = repo_root(Path.cwd())
    environ = _load_environ(repo, env_file)
    if location is not None and environment_name is None and not environ.get(environments.FI_ENVIRONMENT_ENV, "").strip():
        msg = "--environments requires --environment (or FI_ENVIRONMENT)"
        raise ValueError(msg)
    environment = runtime.read_environment(repo, location=location, environment=environment_name, default=default, environ=environ)
    effective = runtime.resolve_environ(environment, environ) or environ
    settings = runtime.read_settings(effective)
    root = runtime.snapshot_root(repo, environment, explicit=snapshot_root, local_fallback=local_fallback, environ=effective)
    return Here(repo, environment, effective, settings, root)


def _pairs(values: Sequence[str], what: str) -> dict[str, str]:
    found: dict[str, str] = {}
    for value in values:
        key, sep, rest = value.partition("=")
        if not sep or not key.strip():
            msg = f"{what} {value!r} is KEY=VALUE"
            raise argparse.ArgumentTypeError(msg)
        found[key.strip()] = rest
    return found


def _parser() -> argparse.ArgumentParser:  # noqa: PLR0915 -- one block per command
    shared = argparse.ArgumentParser(add_help=False)
    shared.add_argument("--env-file", type=Path, default=argparse.SUPPRESS, help="a .env file to load instead of the repo's .env (fails if missing)")

    parser = argparse.ArgumentParser(prog="job", description="Run, check, replay and publish batch jobs.")
    parser.add_argument("--version", action="version", version=f"job-framework {VERSION}")
    parser.add_argument("--env-file", type=Path, default=None, help="a .env file to load instead of the repo's .env (fails if missing)")
    commands = parser.add_subparsers(dest="command", required=True)

    run = commands.add_parser("run", parents=[shared], help="run a job, and publish it with --publish")
    run.add_argument("job", help="the job's entry point name, or its module path")
    run.add_argument("--fixture", action="store_true", help="answer the inputs from the job's tests/fixture, in the dev environment")
    scope = run.add_mutually_exclusive_group()
    scope.add_argument("--as-of", type=date.fromisoformat, help="one UTC business day, YYYY-MM-DD")
    scope.add_argument("--interval", type=Interval.parse, help="START..END: dates, or ISO datetimes with an offset")
    run.add_argument("--params", type=Path, help="a params JSON file (default: the job's params/default.json, or its defaults)")
    run.add_argument("--param", action="append", default=[], metavar="KEY=VALUE", help="override one param; repeatable")
    run.add_argument("--data", action="append", type=Path, default=[], help="a folder whose files answer the datasets they name; repeatable")
    run.add_argument("--patches", action="append", type=Path, default=[], help="a folder of patches to apply to the inputs; repeatable")
    run.add_argument("--from-run", metavar="RUN", help="answer every input from a saved run (never in prod)")
    run.add_argument("--label", action="append", default=[], metavar="KEY=VALUE", help="recorded in run.json; repeatable")
    run.add_argument("--publish", action="store_true", help="write the outputs, if every check passes")
    run.add_argument("--again", action="store_true", help="append an interval the ledger says is published already")
    run.add_argument("--snapshot-mode", choices=["full", "on_failure", "metadata_only"], default="full")
    run.add_argument("--snapshot-root", help="where to save the snapshot")

    replay = commands.add_parser("replay", parents=[shared], help="run a saved run's transform again with the code of the day, and diff its writes")
    replay.add_argument("run", help="a run id, latest or prev")
    replay.add_argument("--job", help="the job, where the run id is not enough (latest, prev)")
    replay.add_argument("--params", type=Path, help="other params to replay with")
    replay.add_argument("--param", action="append", default=[], metavar="KEY=VALUE")
    replay.add_argument("--data", action="append", type=Path, default=[])
    replay.add_argument("--patches", action="append", type=Path, default=[])
    replay.add_argument("--samples", type=int, default=5, help="differences to print for each output")
    replay.add_argument("--atol", type=float, default=0.0, help="the absolute tolerance for numbers")
    replay.add_argument("--rtol", type=float, default=0.0, help="the relative tolerance for numbers")
    replay.add_argument("--snapshot-root")

    resume = commands.add_parser("resume", parents=[shared], help="finish publishing a run that failed partway")
    resume.add_argument("run", help="a run id, or latest")
    resume.add_argument("--job")
    resume.add_argument("--force", action="store_true", help="resend to an endpoint that is not idempotent")
    resume.add_argument("--again", action="store_true", help="append an interval the ledger says is published already")
    resume.add_argument("--snapshot-root")

    listing = commands.add_parser("runs", parents=[shared], help="list recent runs")
    listing.add_argument("job", nargs="?")
    listing.add_argument("--last", type=int, default=20)
    listing.add_argument("--status")
    listing.add_argument("--env")
    listing.add_argument("--json", action="store_true", dest="as_json")
    listing.add_argument("--snapshot-root")

    show = commands.add_parser("show", parents=[shared], help="print a run's record")
    show.add_argument("run", help="a run id, latest or prev")
    show.add_argument("--job")
    show.add_argument("--json", action="store_true", dest="as_json")
    show.add_argument("--snapshot-root")

    compare = commands.add_parser("diff", parents=[shared], help="how two runs' writes differ")
    compare.add_argument("a")
    compare.add_argument("b")
    compare.add_argument("--job", help="the job, where a run id is not enough (latest, prev)")
    compare.add_argument("--samples", type=int, default=5)
    compare.add_argument("--atol", type=float, default=0.0)
    compare.add_argument("--rtol", type=float, default=0.0)
    compare.add_argument("--snapshot-root")

    regress = commands.add_parser("regress", parents=[shared], help="replay a job's recent published runs and list what changed")
    regress.add_argument("job")
    regress.add_argument("--last", type=int, default=10)
    regress.add_argument("--samples", type=int, default=5)
    regress.add_argument("--atol", type=float, default=0.0)
    regress.add_argument("--rtol", type=float, default=0.0)
    regress.add_argument("--snapshot-root")

    check = commands.add_parser("doctor", parents=[shared], help="check that a job can run here, without loading a row")
    check.add_argument("job")
    check.add_argument("--snapshot-root")

    commands.add_parser("list", parents=[shared], help="list the jobs the installed packages list")

    desc = commands.add_parser("describe", parents=[shared], help="print a job's contract, inputs, outputs and meta as JSON")
    desc.add_argument("job", help="the job's entry point name, or its module path")

    export = commands.add_parser("manifest", parents=[shared], help="print the repo's manifest.json")
    export.add_argument("jobs", nargs="*", help="the jobs to include; none: every listed job")
    export.add_argument("--environments", help="environments file (path or package:file.toml)")
    export.add_argument("--environment", help="environment section name, e.g. prod")
    export.add_argument("--image")
    export.add_argument("--repo")
    export.add_argument("--output", type=Path)

    create = commands.add_parser("ddl", parents=[shared], help="print CREATE TABLE statements for a job's tables, or for the ledger")
    create.add_argument("job", nargs="?")
    create.add_argument("--ledger", metavar="TABLE", nargs="?", const=LEDGER)
    create.add_argument("--dialect", choices=["mssql", "oracle"], required=True)

    make = commands.add_parser("new", parents=[shared], help="make a job repo, or a job in this one")
    kinds = make.add_subparsers(dest="what", required=True)
    repo = kinds.add_parser("repo", parents=[shared], help="a new repo with one job")
    repo.add_argument("name", help="the repo's folder")
    repo.add_argument("job", help="its first job's name")
    repo.add_argument("--dir", type=Path, default=Path.cwd(), dest="directory", help="parent directory to create the repo in")
    repo.add_argument("--template", choices=new.TEMPLATES, default="lean")
    repo.add_argument("--index", help="the package index job-framework is installed from (default: $JOB_FRAMEWORK_PACKAGE_INDEX)")
    repo.add_argument("--framework-path", type=Path, help="a job-framework checkout, installed editable")
    repo.add_argument("--no-install", "--no-sync", dest="no_install", action="store_true", help="leave out git init and uv sync")
    job = kinds.add_parser("job", parents=[shared], help="a new job in this repo")
    job.add_argument("name")
    job.add_argument("--template", choices=new.TEMPLATES, default="lean")
    job.add_argument("--no-install", "--no-sync", dest="no_install", action="store_true")

    read = commands.add_parser("docs", parents=[shared], help="list the docs, or print one")
    read.add_argument("page", nargs="?")
    return parser


def _parse_command(ns: argparse.Namespace) -> CommandArgs:  # noqa: C901, PLR0911, PLR0912 -- one frozen dataclass per subcommand
    raw = vars(ns)
    env_file = cast("Path | None", raw.get("env_file"))
    command = str(raw["command"])
    match command:
        case "run":
            return RunArgs(
                command="run",
                env_file=env_file,
                job=str(raw["job"]),
                fixture=bool(raw["fixture"]),
                as_of=cast("date | None", raw["as_of"]),
                interval=cast("Interval | None", raw["interval"]),
                params=cast("Path | None", raw["params"]),
                param=tuple(cast("list[str]", raw["param"])),
                data=tuple(cast("list[Path]", raw["data"])),
                patches=tuple(cast("list[Path]", raw["patches"])),
                from_run=cast("str | None", raw["from_run"]),
                label=tuple(cast("list[str]", raw["label"])),
                publish=bool(raw["publish"]),
                again=bool(raw["again"]),
                snapshot_mode=cast("SnapshotMode", raw["snapshot_mode"]),
                snapshot_root=cast("str | None", raw["snapshot_root"]),
            )
        case "replay":
            return ReplayArgs(
                command="replay",
                env_file=env_file,
                run=str(raw["run"]),
                job=cast("str | None", raw["job"]),
                params=cast("Path | None", raw["params"]),
                param=tuple(cast("list[str]", raw["param"])),
                data=tuple(cast("list[Path]", raw["data"])),
                patches=tuple(cast("list[Path]", raw["patches"])),
                samples=int(raw["samples"]),
                atol=float(raw["atol"]),
                rtol=float(raw["rtol"]),
                snapshot_root=cast("str | None", raw["snapshot_root"]),
            )
        case "resume":
            return ResumeArgs(
                command="resume",
                env_file=env_file,
                run=str(raw["run"]),
                job=cast("str | None", raw["job"]),
                force=bool(raw["force"]),
                again=bool(raw["again"]),
                snapshot_root=cast("str | None", raw["snapshot_root"]),
            )
        case "runs":
            return RunsArgs(
                command="runs",
                env_file=env_file,
                job=cast("str | None", raw["job"]),
                last=int(raw["last"]),
                status=cast("str | None", raw["status"]),
                env=cast("str | None", raw["env"]),
                as_json=bool(raw["as_json"]),
                snapshot_root=cast("str | None", raw["snapshot_root"]),
            )
        case "show":
            return ShowArgs(
                command="show", env_file=env_file, run=str(raw["run"]), job=cast("str | None", raw["job"]), as_json=bool(raw["as_json"]), snapshot_root=cast("str | None", raw["snapshot_root"])
            )
        case "diff":
            return DiffArgs(
                command="diff",
                env_file=env_file,
                a=str(raw["a"]),
                b=str(raw["b"]),
                job=cast("str | None", raw["job"]),
                samples=int(raw["samples"]),
                atol=float(raw["atol"]),
                rtol=float(raw["rtol"]),
                snapshot_root=cast("str | None", raw["snapshot_root"]),
            )
        case "regress":
            return RegressArgs(
                command="regress",
                env_file=env_file,
                job=str(raw["job"]),
                last=int(raw["last"]),
                samples=int(raw["samples"]),
                atol=float(raw["atol"]),
                rtol=float(raw["rtol"]),
                snapshot_root=cast("str | None", raw["snapshot_root"]),
            )
        case "doctor":
            return DoctorArgs(command="doctor", env_file=env_file, job=str(raw["job"]), snapshot_root=cast("str | None", raw["snapshot_root"]))
        case "list":
            return ListArgs(command="list", env_file=env_file)
        case "describe":
            return DescribeArgs(command="describe", env_file=env_file, job=str(raw["job"]))
        case "manifest":
            return ManifestArgs(
                command="manifest",
                env_file=env_file,
                jobs=tuple(cast("list[str]", raw["jobs"])),
                environments=cast("str | None", raw["environments"]),
                environment=cast("str | None", raw["environment"]),
                image=cast("str | None", raw["image"]),
                repo=cast("str | None", raw["repo"]),
                output=cast("Path | None", raw["output"]),
            )
        case "ddl":
            return DdlArgs(command="ddl", env_file=env_file, job=cast("str | None", raw["job"]), ledger=cast("str | None", raw["ledger"]), dialect=cast("ddl.Dialect", raw["dialect"]))
        case "new":
            if raw["what"] == "repo":
                return NewRepoArgs(
                    command="new",
                    what="repo",
                    env_file=env_file,
                    name=str(raw["name"]),
                    job=str(raw["job"]),
                    directory=cast("Path", raw["directory"]),
                    template=str(raw["template"]),
                    index=cast("str | None", raw["index"]),
                    framework_path=cast("Path | None", raw["framework_path"]),
                    no_install=bool(raw["no_install"]),
                )
            return NewJobArgs(command="new", what="job", env_file=env_file, name=str(raw["name"]), template=str(raw["template"]), no_install=bool(raw["no_install"]))
        case "docs":
            return DocsArgs(command="docs", env_file=env_file, page=cast("str | None", raw["page"]))
        case _:
            msg = f"unknown command {command!r}"
            raise ValueError(msg)


def _setup_logs(args: CommandArgs) -> None:
    """Configure logging, reading `.env` / `--env-file` log vars without mutating `os.environ`."""
    env_map: Mapping[str, str] | None = None
    if args.command not in {"docs", "new"}:
        try:
            env_map = _load_environ(repo_root(Path.cwd()), args.env_file)
        except Exception:
            logs.setup(env_prefix="JOB_FRAMEWORK_LOG_", packages=["job_framework", "jobs"])
            raise
    logs.setup(env_prefix="JOB_FRAMEWORK_LOG_", packages=["job_framework", "jobs"], environ=env_map)


def _stopped(signum: int, _frame: object) -> None:
    raise KeyboardInterrupt(signal.Signals(signum).name)


def main(argv: Sequence[str] | None = None) -> int:
    parsed = _parse_command(_parser().parse_args(argv))
    is_main = threading.current_thread() is threading.main_thread()
    previous_sigterm = signal.signal(signal.SIGTERM, _stopped) if is_main else None
    try:
        _setup_logs(parsed)
        handler = HANDLERS[parsed.command]
        return handler(parsed)
    except argparse.ArgumentTypeError as error:
        sys.stderr.write(f"job: {error}\n")
        return ExitCode.USAGE
    except (JobError, LookupError, FileExistsError, FileNotFoundError, ValidationError, ValueError) as error:
        log.error("%s", error)  # noqa: TRY400 -- a mistake to correct, not a crash to debug
        return ExitCode.ERROR
    except RunError as error:
        logs.failure(log, "failed", error)
        return error.exit_code
    except KeyboardInterrupt:  # SIGTERM too: the termination status already says exit 1
        log.warning("stopped")
        return ExitCode.ERROR
    finally:
        if is_main and previous_sigterm is not None:
            signal.signal(signal.SIGTERM, previous_sigterm)


def _include_job_logger(job: Job) -> None:
    if top := job.module.partition(".")[0]:
        logs.include(top)


def _check_folders(folders: Sequence[Path], label: str) -> None:
    for folder in folders:
        if not folder.is_dir():
            msg = f"{label} folder does not exist: {folder}"
            raise FileNotFoundError(msg)


def _params_source(job: Job, params_file: Path | None, overrides: Mapping[str, str], *, default_label: str | None = None) -> str | None:
    if job.params is None:
        return None
    if params_file is not None:
        base = str(params_file)
    elif default_label is not None:
        base = default_label
    elif (default_file := job.directory / "params" / "default.json").exists():
        base = str(default_file)
    else:
        base = "defaults"
    if overrides:
        return f"{base} + --param {', '.join(sorted(overrides))}"
    return base


def _run(args: RunArgs) -> int:
    job = contract.load(args.job)
    _include_job_logger(job)
    here = _here(args.env_file, snapshot_root=args.snapshot_root, default=runtime.DEV if args.fixture else None, local_fallback=not args.publish)
    if here.environment is not None and here.environment.name == PROD:
        forbidden = [flag for flag, used in (("--fixture", args.fixture), ("--data", bool(args.data)), ("--patches", bool(args.patches)), ("--from-run", args.from_run is not None)) if used]
        if forbidden:
            msg = f"{', '.join(forbidden)} overrides inputs, which a prod run never does"
            raise ValueError(msg)
    folders = ([job.directory / "tests" / "fixture"] if args.fixture else []) + list(args.data)
    _check_folders(folders, "data")
    _check_folders(args.patches, "patches")
    from_run = snapshots.find(here.root(), args.from_run, job.name) if args.from_run is not None else None
    interval = Interval.day(args.as_of) if args.as_of is not None else args.interval
    if interval is None and from_run is not None:
        interval = from_run.record().parsed_interval()  # the saved run's, as a replay's
    if interval is None and (found := first_date([FolderLayer(Root.at(folder)) for folder in folders])) is not None:
        interval = Interval.day(found)
    overrides = _pairs(args.param, "--param")
    request = runs.Request(
        interval=interval,
        params=args.params.read_text(encoding="utf-8") if args.params is not None else None,
        params_source=_params_source(job, args.params, overrides),
        overrides=overrides,
        layers=tuple(folders),
        patches=args.patches,
        from_run=from_run,
        labels=_pairs(args.label, "--label"),
        publish=args.publish,
        again=args.again,
        snapshot_mode=args.snapshot_mode,
        git_sha=here.settings.git_sha,
        image=here.settings.image,
        status_path=here.status_path(),
    )
    rt = runs.Runtime(here.environment, here.snapshot_root, environ=here.environ, load_deadline_s=here.settings.load_deadline_s)
    result = runs.run(job, request, rt)
    _notify(job, result.record, here.environment, environ=here.environ)
    _print_record(result.record)
    return result.exit_code


def _notify(job: Job, record: snapshots.RunRecord, environment: environments.Environment | None, *, environ: Mapping[str, str] | None = None) -> None:
    if environment is None or environment.alerting is None:
        return
    try:
        notifier = SlackNotifier.configured(environment.alerting, where=environment.where("alerting"), environ=runtime.resolve_environ(environment, environ))
    except LookupError:
        log.exception("alerting is configured, but its environment variables are not set")
        return
    if notifier is not None:
        notifier.send(alert(job, record))


def _load_for(record: snapshots.RunRecord, given: str | None) -> Job:
    job = contract.load(given or record.job)
    _include_job_logger(job)
    return job


def _replay(args: ReplayArgs) -> int:
    here = _here(args.env_file, snapshot_root=args.snapshot_root)
    _check_folders(args.data, "data")
    _check_folders(args.patches, "patches")
    source = snapshots.find(here.root(), args.run, args.job)
    original = source.record()
    job = _load_for(original, args.job)
    overrides = _pairs(args.param, "--param")
    request = runs.Request(
        params=args.params.read_text(encoding="utf-8") if args.params is not None else None,
        params_source=_params_source(job, args.params, overrides, default_label=f"run:{original.run_id}"),
        overrides=overrides,
        layers=args.data,
        patches=args.patches,
        git_sha=here.settings.git_sha,
        image=here.settings.image,
    )
    replayed = runs.replay(job, source, request, snapshot_root=here.snapshot_root, atol=args.atol, rtol=args.rtol)
    _say(f"replayed {source.run_id} as {replayed.result.record.run_id}: {replayed.result.record.status}")
    for reason in replayed.result.record.reasons:
        _say(f"  reason: {reason}")
    if replayed.result.record.error is not None:
        _say(f"  error: {replayed.result.record.error}")
    _print_diffs(replayed.diffs, args.samples)
    if not replayed.result.ok:
        return replayed.result.exit_code
    return ExitCode.OK if replayed.same else ExitCode.INVALID_DATA


def _resume(args: ResumeArgs) -> int:
    here = _here(args.env_file, snapshot_root=args.snapshot_root, local_fallback=False)
    source = snapshots.find(here.root(), args.run, args.job)
    job = _load_for(source.record(), args.job)
    rt = runs.Runtime(here.environment, here.snapshot_root, environ=here.environ, load_deadline_s=here.settings.load_deadline_s)
    record = runs.resume(job, source, rt, force=args.force, again=args.again, status_path=here.status_path())
    _notify(job, record, here.environment, environ=here.environ)
    _print_record(record)
    return record.exit_code if record.exit_code is not None else ExitCode.ERROR


def _runs(args: RunsArgs) -> int:
    if args.last < 0:
        msg = "--last must be >= 0"
        raise argparse.ArgumentTypeError(msg)
    here = _here(args.env_file, snapshot_root=args.snapshot_root)
    found: list[snapshots.RunRecord] = []
    if args.last > 0:
        for _, record in snapshots.iter_runs(here.root(), args.job):
            if (args.status is None or record.status == args.status) and (args.env is None or record.environment == args.env):
                found.append(record)
                if len(found) >= args.last:
                    break
    if args.as_json:
        _say(json.dumps([json.loads(record.model_dump_json()) for record in found], indent=2))
        return ExitCode.OK
    for record in found:
        _say(f"{record.run_id}  {record.job:<24} {record.kind:<8} {record.status:<10} exit {record.exit_code}  {record.interval or '-':<24} {record.environment or '-'}")
    return ExitCode.OK


def _show(args: ShowArgs) -> int:
    here = _here(args.env_file, snapshot_root=args.snapshot_root)
    record = snapshots.find(here.root(), args.run, args.job).record()
    if args.as_json:
        _say(record.model_dump_json(indent=2))
    else:
        _print_record(record)
    return ExitCode.OK


def _diff(args: DiffArgs) -> int:
    root = _here(args.env_file, snapshot_root=args.snapshot_root).root()
    a, b = snapshots.find(root, args.a, args.job), snapshots.find(root, args.b, args.job)
    rec_a, rec_b = a.record(), b.record()
    for record in (rec_a, rec_b):
        if not record.frames_saved:
            msg = f"run {record.run_id} saved no Parquet frames (not ready, or kept light by its snapshot mode), so it cannot be diffed"
            raise JobError(msg)
    try:
        job: Job | None = contract.load(args.job or rec_a.job)
    except JobError:
        job = None
    diffs = runs.compare_writes(job, a.writes(), b.writes(), atol=args.atol, rtol=args.rtol)
    _print_diffs(diffs, args.samples)
    return ExitCode.OK if not diffs else ExitCode.INVALID_DATA


def _regress(args: RegressArgs) -> int:
    job = contract.load(args.job)
    _include_job_logger(job)
    here = _here(args.env_file, snapshot_root=args.snapshot_root)
    found, skipped = runs.regress(job, here.root(), last=args.last, atol=args.atol, rtol=args.rtol)
    errors = [entry for entry in found if entry.error is not None]
    changed = [entry for entry in found if entry.error is None and (entry.diffs or entry.reasons)]
    for entry in found:
        state = f"error: {entry.error}" if entry.error is not None else "changed" if entry.diffs or entry.reasons else "same"
        _say(f"{entry.run_id}  {state}")
        for reason in entry.reasons:
            _say(f"  reason: {reason}")
        _print_diffs(entry.diffs, args.samples, indent="  ")
    _say(f"{len(found)} replayed, {len(changed)} changed, {len(errors)} errors, {skipped} skipped for saving no frames")
    if errors:
        return ExitCode.ERROR
    return ExitCode.INVALID_DATA if changed else ExitCode.OK


def _doctor(args: DoctorArgs) -> int:
    here = _here(args.env_file, snapshot_root=args.snapshot_root, default=runtime.DEV, local_fallback=False)
    rt = runs.Runtime(here.environment, here.snapshot_root, environ=here.environ, load_deadline_s=here.settings.load_deadline_s)
    checks = doctor.doctor(args.job, rt)
    for check in checks:
        _say(f"{'ok  ' if check.ok else 'FAIL'}  {check.name}: {check.detail}")
    return ExitCode.OK if all(check.ok for check in checks) else ExitCode.ERROR


def _list(_args: ListArgs) -> int:
    for name, module in sorted(contract.listed().items()):
        _say(f"{name}  {module}")
    return ExitCode.OK


def describe_job(job: Job) -> dict[str, object]:
    """Structured JSON description of `job`'s contract, inputs, outputs and meta (matching `trellis describe`)."""
    outputs_desc: dict[str, object] = {
        name: {
            "kind": output.kind,
            "destination": output.destination,
            "target": output.target,
            "write": output.write_label,
            "key": list(output.key),
            "rerun_safe": output.rerun_safe,
            "asset": output.asset(name).model_dump(mode="json"),
            "row": output.row.__name__,
            "columns": output.row.model_json_schema()["properties"],
        }
        for name, output in job.outputs.declared().items()
    }
    produced = manifest.produced(job)
    meta_desc: dict[str, object] = {
        "owner": job.meta.owner.model_dump(mode="json"),
        "tier": job.meta.tier,
        "runbook": job.meta.runbook.model_dump(mode="json"),
        "sla": job.meta.sla.model_dump(mode="json") if job.meta.sla is not None else None,
        "retry_safe": manifest.retry_safe(job),
        "compute_profile": job.meta.compute_profile or "small",
        "timeout_minutes": job.meta.timeout_minutes,
        "partitioning": job.meta.partitioning or manifest.partitioning(job),
        "produces": [asset.model_dump(mode="json") for asset in produced],
        "consumes": [Asset.declared(item).model_dump(mode="json") for item in job.meta.consumes],
        "schedule": job.meta.schedule,
        "schedule_timezone": job.meta.schedule_timezone if job.meta.schedule is not None else None,
        "schedules": [schedule.model_dump(mode="json") for schedule in job.meta.schedules],
        "blast_radius": list(job.meta.blast_radius or tuple(asset.name for asset in produced)),
    }
    return {
        "job": job.name,
        "module": job.module,
        "framework": FRAMEWORK,
        "framework_version": VERSION,
        "has_check": job.check is not None,
        "params": job.params.model_json_schema() if job.params is not None else None,
        "inputs": {name: describe_dataset(dataset) for name, dataset in job.inputs.declared().items()},
        "outputs": outputs_desc,
        "meta": meta_desc,
    }


def _describe(args: DescribeArgs) -> int:
    job = contract.load(args.job)
    _say(json.dumps(describe_job(job), indent=2))
    return ExitCode.OK


def _manifest(args: ManifestArgs) -> int:
    references = list(args.jobs) or sorted(contract.listed())
    repo = repo_root(Path.cwd())
    environ = _load_environ(repo, args.env_file)
    if args.environments is not None and args.environment is None and not environ.get(environments.FI_ENVIRONMENT_ENV, "").strip():
        msg = "--environments requires --environment (or FI_ENVIRONMENT)"
        raise ValueError(msg)
    environment = runtime.read_environment(repo, location=args.environments, environment=args.environment, environ=environ)
    found = manifest.export([contract.load(reference) for reference in references], args.output, environment=environment, image=args.image, repo=args.repo)
    if args.output is None:
        _say(found.model_dump_json(indent=2))
    return ExitCode.OK


def _ddl(args: DdlArgs) -> int:
    if args.ledger is not None:
        _say(ddl.ledger(args.ledger, args.dialect), end="")
        return ExitCode.OK
    if args.job is None:
        msg = "give a job, or --ledger"
        raise argparse.ArgumentTypeError(msg)
    job = contract.load(args.job)
    for output in job.outputs.declared().values():
        if isinstance(output, TableOutput):
            _say(ddl.create_table(output.table, output.row, output.key, args.dialect))
    return ExitCode.OK


def _new(args: NewRepoArgs | NewJobArgs) -> int:
    if isinstance(args, NewRepoArgs):
        path = new.repo(Path(args.name), args.job, directory=args.directory, template=args.template, index=args.index, framework_path=args.framework_path, install=not args.no_install)
        _say(f"made {path}: cd {args.name} && uv run job run {args.job} --fixture")
    else:
        path = new.job(repo_root(Path.cwd()), args.name, template=args.template, install=not args.no_install)
        _say(f"made {path}: uv run job run {args.name} --fixture")
    return ExitCode.OK


def _docs(args: DocsArgs) -> int:
    if args.page is None:
        _say("\n".join(docs.pages()))
    else:
        _say(docs.read(args.page), end="")
    return ExitCode.OK


def _print_record(record: snapshots.RunRecord) -> None:
    _say(f"{record.job} {record.run_id}: {record.status} (exit {record.exit_code}){f', {record.interval}' if record.interval is not None else ''}")
    meta_pairs = (("env", record.environment), ("params", record.params_source), ("git_sha", record.git_sha), ("image", record.image))
    details = [f"{label}={value}" for label, value in meta_pairs if value is not None]
    if not record.frames_saved:
        details.append("frames_saved=false")
    if details:
        _say("  meta: " + ", ".join(details))
    if record.labels:
        _say("  labels: " + ", ".join(f"{key}={value}" for key, value in sorted(record.labels.items())))
    for name, entry in record.inputs.items():
        shadow = f", shadow failed: {entry.shadow_error}" if entry.shadow_error is not None else f", {entry.shadow_diffs} shadow differences" if entry.shadow_diffs is not None else ""
        _say(f"  input  {name}: {entry.rows} rows from {entry.source or entry.layer}{f' ({entry.provider})' if entry.provider not in {None, entry.source} else ''}{shadow}")
    for name, entry in record.outputs.items():
        rows = ", ".join(f"{operation} {count}" for operation, count in entry.rows.items()) or "no rows"
        _say(f"  output {name}: {rows} -> {entry.destination}/{entry.target}")
    for name, entry in record.publishes.items():
        _say(f"  publish {name}: {entry.status}{f' ({entry.error})' if entry.error is not None else ''}")
    for reason in record.reasons:
        _say(f"  reason: {reason}")
    if record.error is not None:
        _say(f"  error: {record.error}")
    if (cmd := runs.recover_cmd(record)) is not None:
        _say(f"  recover: {cmd}")


def _print_diffs(diffs: dict[str, dict[str, FrameDiff]], samples: int, *, indent: str = "") -> None:
    if not diffs:
        _say(f"{indent}no differences")
    for name, operations in diffs.items():
        for operation, difference in operations.items():
            _say(f"{indent}{name} {operation}: " + difference.summary(sample=samples).replace("\n", f"\n{indent}"))


def _say(text: str, *, end: str = "\n") -> None:
    """What a caller reads: stdout, apart from the logs on stderr."""
    sys.stdout.write(text + end)


def _typed[T: CommandArgs](kind: type[T], fn: Callable[[T], int]) -> Callable[[CommandArgs], int]:
    def call(args: CommandArgs) -> int:
        if not isinstance(args, kind):
            msg = f"expected {kind.__name__}, got {type(args).__name__}"
            raise TypeError(msg)
        return fn(args)

    return call


def _dispatch_new(args: CommandArgs) -> int:
    if not isinstance(args, NewRepoArgs | NewJobArgs):
        msg = f"expected NewRepoArgs or NewJobArgs, got {type(args).__name__}"
        raise TypeError(msg)
    return _new(args)


HANDLERS: dict[str, Callable[[CommandArgs], int]] = {
    "run": _typed(RunArgs, _run),
    "replay": _typed(ReplayArgs, _replay),
    "resume": _typed(ResumeArgs, _resume),
    "runs": _typed(RunsArgs, _runs),
    "show": _typed(ShowArgs, _show),
    "diff": _typed(DiffArgs, _diff),
    "regress": _typed(RegressArgs, _regress),
    "doctor": _typed(DoctorArgs, _doctor),
    "list": _typed(ListArgs, _list),
    "describe": _typed(DescribeArgs, _describe),
    "manifest": _typed(ManifestArgs, _manifest),
    "ddl": _typed(DdlArgs, _ddl),
    "new": _dispatch_new,
    "docs": _typed(DocsArgs, _docs),
}


if __name__ == "__main__":
    sys.exit(main())
