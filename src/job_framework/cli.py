"""The `job` command line. `job run --publish` and `job resume` are the only commands that write to a destination.
Exit codes are `fi_job_contract.exit_codes`': 0 ok, 1 error, 2 usage, 3 not ready, 4 unavailable, 5 invalid data,
6 partial publish. Logs go to stderr; what a caller reads (`runs --json`, `show --json`, `manifest`, `docs`) goes to
stdout alone."""

import argparse
import json
import logging
import signal
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path

from fi_core import environments, logs
from fi_core.data.layers import FolderLayer, first_date
from fi_core.diff import FrameDiff
from fi_core.errors import RunError
from fi_core.storage import Root
from fi_job_contract.exit_codes import EXIT_ERROR, EXIT_INVALID_DATA, EXIT_OK, EXIT_USAGE

from job_framework import contract, ddl, docs, doctor, manifest, new, runs, runtime, snapshots
from job_framework.alerts import SlackNotifier, alert
from job_framework.contract import Job, JobError
from job_framework.interval import Interval
from job_framework.ledger import LEDGER
from job_framework.outputs import TableOutput
from job_framework.version import VERSION

log = logging.getLogger(__name__)
PROD = "prod"


@dataclass(frozen=True)
class Here:
    """Where a command runs: the repo, its environment and its snapshot root."""

    repo: Path
    environment: environments.Environment | None
    snapshot_root: Root | None

    def root(self) -> Root:
        if self.snapshot_root is None:
            msg = "no snapshot root: set JOB_FRAMEWORK_SNAPSHOT_ROOT, or snapshot_root in the environment"
            raise LookupError(msg)
        return self.snapshot_root


def _here(args: argparse.Namespace, *, default: str | None = None, local_fallback: bool = True) -> Here:
    repo = contract.repo_root(Path.cwd())
    environment = runtime.read_environment(repo, default=default)
    explicit = _text(args, "snapshot_root")
    return Here(repo, environment, runtime.snapshot_root(repo, environment, explicit=explicit, local_fallback=local_fallback))


def _text(args: argparse.Namespace, name: str) -> str | None:
    value: object = getattr(args, name, None)
    return value if isinstance(value, str) else None


def _path(args: argparse.Namespace, name: str) -> Path | None:
    value: object = getattr(args, name, None)
    return value if isinstance(value, Path) else None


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
    parser = argparse.ArgumentParser(prog="job", description="Run, check, replay and publish batch jobs.")
    parser.add_argument("--version", action="version", version=f"job-framework {VERSION}")
    commands = parser.add_subparsers(dest="command", required=True)

    run = commands.add_parser("run", help="run a job, and publish it with --publish")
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

    replay = commands.add_parser("replay", help="run a saved run's transform again with the code of the day, and diff its writes")
    replay.add_argument("run", help="a run id, latest or prev")
    replay.add_argument("--job", help="the job, where the run id is not enough (latest, prev)")
    replay.add_argument("--params", type=Path, help="other params to replay with")
    replay.add_argument("--param", action="append", default=[], metavar="KEY=VALUE")
    replay.add_argument("--data", action="append", type=Path, default=[])
    replay.add_argument("--patches", action="append", type=Path, default=[])
    replay.add_argument("--samples", type=int, default=5, help="differences to print for each output")
    replay.add_argument("--atol", type=float, default=0.0, help="the absolute tolerance for numbers")
    replay.add_argument("--snapshot-root")

    resume = commands.add_parser("resume", help="finish publishing a run that failed partway")
    resume.add_argument("run", help="a run id, or latest")
    resume.add_argument("--job")
    resume.add_argument("--force", action="store_true", help="resend to an endpoint that is not idempotent")
    resume.add_argument("--snapshot-root")

    listing = commands.add_parser("runs", help="list recent runs")
    listing.add_argument("job", nargs="?")
    listing.add_argument("--last", type=int, default=20)
    listing.add_argument("--status")
    listing.add_argument("--env")
    listing.add_argument("--json", action="store_true")
    listing.add_argument("--snapshot-root")

    show = commands.add_parser("show", help="print a run's record")
    show.add_argument("run", help="a run id, latest or prev")
    show.add_argument("--job")
    show.add_argument("--json", action="store_true")
    show.add_argument("--snapshot-root")

    compare = commands.add_parser("diff", help="how two runs' writes differ")
    compare.add_argument("a")
    compare.add_argument("b")
    compare.add_argument("--samples", type=int, default=5)
    compare.add_argument("--atol", type=float, default=0.0)
    compare.add_argument("--snapshot-root")

    regress = commands.add_parser("regress", help="replay a job's recent published runs and list what changed")
    regress.add_argument("job")
    regress.add_argument("--last", type=int, default=10)
    regress.add_argument("--samples", type=int, default=5)
    regress.add_argument("--atol", type=float, default=0.0)
    regress.add_argument("--snapshot-root")

    check = commands.add_parser("doctor", help="check that a job can run here, without loading a row")
    check.add_argument("job")
    check.add_argument("--snapshot-root")

    commands.add_parser("list", help="list the jobs the installed packages list")

    export = commands.add_parser("manifest", help="print the repo's manifest.json")
    export.add_argument("jobs", nargs="*", help="the jobs to include; none: every listed job")
    export.add_argument("--image")
    export.add_argument("--repo")
    export.add_argument("--output", type=Path)

    create = commands.add_parser("ddl", help="print CREATE TABLE statements for a job's tables, or for the ledger")
    create.add_argument("job", nargs="?")
    create.add_argument("--ledger", metavar="TABLE", nargs="?", const=LEDGER)
    create.add_argument("--dialect", choices=["mssql", "oracle"], required=True)

    make = commands.add_parser("new", help="make a job repo, or a job in this one")
    kinds = make.add_subparsers(dest="what", required=True)
    repo = kinds.add_parser("repo", help="a new repo with one job")
    repo.add_argument("name", help="the repo's folder")
    repo.add_argument("job", help="its first job's name")
    repo.add_argument("--template", choices=new.TEMPLATES, default="lean")
    repo.add_argument("--index", help="the package index job-framework is installed from (default: $JOB_FRAMEWORK_PACKAGE_INDEX)")
    repo.add_argument("--framework-path", type=Path, help="a job-framework checkout, installed editable")
    repo.add_argument("--no-install", action="store_true", help="leave out git init and uv sync")
    job = kinds.add_parser("job", help="a new job in this repo")
    job.add_argument("name")
    job.add_argument("--template", choices=new.TEMPLATES, default="lean")
    job.add_argument("--no-install", action="store_true")

    read = commands.add_parser("docs", help="list the docs, or print one")
    read.add_argument("page", nargs="?")
    return parser


def _stopped(signum: int, _frame: object) -> None:
    raise KeyboardInterrupt(signal.Signals(signum).name)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    if args.command not in {"docs", "new"}:
        runtime.load_dotenv(contract.repo_root(Path.cwd()))
    logs.setup(env_prefix="JOB_FRAMEWORK_LOG_", packages=["job_framework", "jobs"])
    signal.signal(signal.SIGTERM, _stopped)
    handler: Callable[[argparse.Namespace], int] = HANDLERS[args.command]
    try:
        return handler(args)
    except argparse.ArgumentTypeError as error:
        sys.stderr.write(f"job: {error}\n")
        return EXIT_USAGE
    except (JobError, LookupError, FileExistsError, FileNotFoundError, ValueError) as error:
        log.error("%s", error)  # noqa: TRY400 -- a mistake to correct, not a crash to debug
        return EXIT_ERROR
    except RunError as error:
        logs.failure(log, "failed", error)
        return error.exit_code
    except KeyboardInterrupt:  # SIGTERM too: the termination status already says exit 1
        log.warning("stopped")
        return EXIT_ERROR


def _run(args: argparse.Namespace) -> int:
    job = contract.load(args.job)
    here = _here(args, default=runtime.DEV if args.fixture else None, local_fallback=not args.publish)
    folders = ([job.directory / "tests" / "fixture"] if args.fixture else []) + list(args.data)
    from_run = None
    if args.from_run is not None:
        if here.environment is not None and here.environment.name == PROD:
            msg = "--from-run answers inputs from a saved run, which a prod run never does"
            raise ValueError(msg)
        from_run = snapshots.find(here.root(), args.from_run, job.name)
    interval = Interval.day(args.as_of) if isinstance(args.as_of, date) else args.interval if isinstance(args.interval, Interval) else None
    if interval is None and from_run is not None:
        interval = from_run.record().parsed_interval()  # the saved run's, as a replay's
    if interval is None and (found := first_date([FolderLayer(Root.at(folder)) for folder in folders if folder.exists()])) is not None:
        interval = Interval.day(found)
    params_file = _path(args, "params")
    request = runs.Request(
        interval=interval,
        params=params_file.read_text(encoding="utf-8") if params_file is not None else None,
        params_source=str(params_file) if params_file is not None else "defaults",
        overrides=_pairs(args.param, "--param"),
        layers=tuple(folders),
        patches=tuple(args.patches),
        from_run=from_run,
        labels=_pairs(args.label, "--label"),
        publish=args.publish,
        again=args.again,
        snapshot_mode=args.snapshot_mode,
        git_sha=runtime.Settings().git_sha,
    )
    result = runs.run(job, request, runs.Runtime(here.environment, here.snapshot_root))
    _notify(job, result.record, here.environment)
    _print_record(result.record)
    return result.exit_code


def _notify(job: Job, record: snapshots.RunRecord, environment: environments.Environment | None) -> None:
    if environment is None or environment.alerting is None:
        return
    notifier = SlackNotifier.configured(environment.alerting)
    if notifier is not None:
        notifier.send(alert(job, record))


def _load_for(record: snapshots.RunRecord, given: str | None) -> Job:
    return contract.load(given or record.job)


def _replay(args: argparse.Namespace) -> int:
    here = _here(args)
    source = snapshots.find(here.root(), args.run, args.job)
    job = _load_for(source.record(), args.job)
    params_file = _path(args, "params")
    request = runs.Request(
        params=params_file.read_text(encoding="utf-8") if params_file is not None else None,
        params_source=str(params_file) if params_file is not None else None,
        overrides=_pairs(args.param, "--param"),
        layers=tuple(args.data),
        patches=tuple(args.patches),
    )
    replayed = runs.replay(job, source, request, snapshot_root=here.snapshot_root, atol=args.atol)
    _say(f"replayed {source.run_id} as {replayed.result.record.run_id}: {replayed.result.record.status}")
    for reason in replayed.result.record.reasons:
        _say(f"  reason: {reason}")
    _print_diffs(replayed.diffs, args.samples)
    if not replayed.result.ok:
        return replayed.result.exit_code
    return EXIT_OK if replayed.same else EXIT_INVALID_DATA


def _resume(args: argparse.Namespace) -> int:
    here = _here(args, local_fallback=False)
    source = snapshots.find(here.root(), args.run, args.job)
    job = _load_for(source.record(), args.job)
    record = runs.resume(job, source, runs.Runtime(here.environment, here.snapshot_root), force=args.force)
    _print_record(record)
    return record.exit_code if record.exit_code is not None else EXIT_ERROR


def _runs(args: argparse.Namespace) -> int:
    here = _here(args)
    found = []
    for snapshot in snapshots.runs_of(here.root(), args.job):
        record = snapshot.record()
        if (args.status is None or record.status == args.status) and (args.env is None or record.environment == args.env):
            found.append(record)
        if len(found) >= args.last:
            break
    if args.json:
        _say(json.dumps([json.loads(record.model_dump_json()) for record in found], indent=2))
        return EXIT_OK
    for record in found:
        _say(f"{record.run_id}  {record.job:<24} {record.kind:<8} {record.status:<10} exit {record.exit_code}  {record.interval or '-':<24} {record.environment or '-'}")
    return EXIT_OK


def _show(args: argparse.Namespace) -> int:
    here = _here(args)
    record = snapshots.find(here.root(), args.run, args.job).record()
    if args.json:
        _say(record.model_dump_json(indent=2))
    else:
        _print_record(record)
    return EXIT_OK


def _diff(args: argparse.Namespace) -> int:
    root = _here(args).root()
    a, b = snapshots.find(root, args.a), snapshots.find(root, args.b)
    try:
        job: Job | None = contract.load(a.record().job)
    except JobError:
        job = None
    diffs = runs.compare_writes(job, a.writes(), b.writes(), atol=args.atol)
    _print_diffs(diffs, args.samples)
    return EXIT_OK if not diffs else EXIT_INVALID_DATA


def _regress(args: argparse.Namespace) -> int:
    job = contract.load(args.job)
    here = _here(args)
    found, skipped = runs.regress(job, here.root(), last=args.last, atol=args.atol)
    errors = [entry for entry in found if entry.error is not None]
    changed = [entry for entry in found if entry.diffs or entry.reasons]
    for entry in found:
        state = f"error: {entry.error}" if entry.error is not None else "changed" if entry.diffs or entry.reasons else "same"
        _say(f"{entry.run_id}  {state}")
        for reason in entry.reasons:
            _say(f"  reason: {reason}")
        _print_diffs(entry.diffs, args.samples, indent="  ")
    _say(f"{len(found)} replayed, {len(changed)} changed, {len(errors)} errors, {skipped} skipped for saving no frames")
    if errors:
        return EXIT_ERROR
    return EXIT_INVALID_DATA if changed else EXIT_OK


def _doctor(args: argparse.Namespace) -> int:
    job = contract.load(args.job)
    here = _here(args, default=runtime.DEV, local_fallback=False)
    checks = doctor.doctor(job, runs.Runtime(here.environment, here.snapshot_root))
    for check in checks:
        _say(f"{'ok  ' if check.ok else 'FAIL'}  {check.name}: {check.detail}")
    return EXIT_OK if all(check.ok for check in checks) else EXIT_ERROR


def _list(_args: argparse.Namespace) -> int:
    for name, module in sorted(contract.listed().items()):
        _say(f"{name}  {module}")
    return EXIT_OK


def _manifest(args: argparse.Namespace) -> int:
    references = args.jobs or sorted(contract.listed())
    here = _here(args, local_fallback=False)
    found = manifest.export([contract.load(reference) for reference in references], args.output, environment=here.environment, image=args.image, repo=args.repo)
    if args.output is None:
        _say(json.dumps(found.to_dict(), indent=2, sort_keys=True))
    return EXIT_OK


def _ddl(args: argparse.Namespace) -> int:
    if args.ledger is not None:
        _say(ddl.ledger(args.ledger, args.dialect), end="")
        return EXIT_OK
    if args.job is None:
        msg = "give a job, or --ledger"
        raise argparse.ArgumentTypeError(msg)
    job = contract.load(args.job)
    for output in job.outputs.declared().values():
        if isinstance(output, TableOutput):
            _say(ddl.create_table(output.table, output.row, output.key, args.dialect))
    return EXIT_OK


def _new(args: argparse.Namespace) -> int:
    if args.what == "repo":
        path = new.repo(Path(args.name).resolve(), args.job, template=args.template, index=args.index, framework_path=args.framework_path, install=not args.no_install)
        _say(f"made {path}: cd {args.name} && uv run job run {args.job} --fixture")
    else:
        path = new.job(contract.repo_root(Path.cwd()), args.name, template=args.template, install=not args.no_install)
        _say(f"made {path}: uv run job run {args.name} --fixture")
    return EXIT_OK


def _docs(args: argparse.Namespace) -> int:
    if args.page is None:
        _say("\n".join(docs.pages()))
    else:
        _say(docs.read(args.page), end="")
    return EXIT_OK


def _print_record(record: snapshots.RunRecord) -> None:
    _say(f"{record.job} {record.run_id}: {record.status} (exit {record.exit_code}){f', {record.interval}' if record.interval is not None else ''}")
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


def _print_diffs(diffs: dict[str, dict[str, FrameDiff]], samples: int, *, indent: str = "") -> None:
    if not diffs:
        _say(f"{indent}no differences")
    for name, operations in diffs.items():
        for operation, difference in operations.items():
            _say(f"{indent}{name} {operation}: " + difference.summary(sample=samples).replace("\n", f"\n{indent}"))


def _say(text: str, *, end: str = "\n") -> None:
    """What a caller reads: stdout, apart from the logs on stderr."""
    sys.stdout.write(text + end)


HANDLERS: dict[str, Callable[[argparse.Namespace], int]] = {
    "run": _run,
    "replay": _replay,
    "resume": _resume,
    "runs": _runs,
    "show": _show,
    "diff": _diff,
    "regress": _regress,
    "doctor": _doctor,
    "list": _list,
    "manifest": _manifest,
    "ddl": _ddl,
    "new": _new,
    "docs": _docs,
}


if __name__ == "__main__":
    sys.exit(main())
