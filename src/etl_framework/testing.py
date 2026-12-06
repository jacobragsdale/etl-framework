"""What a job repo's tests use: the contract tests, and builders for a transform's own tests.

`ContractTests` holds the contract tests of one job, which its `tests/test_contract.py` subclasses. They are plain
tests, which run like any other, in an IDE's test panel too:

    class TestContract(ContractTests):
        job = job

The builders make frames from a few partial rows, each conformed to its row as a load would, so a test states only
the columns it is about:

    trades = frame(Trade, {"trade_id": "T1", "quantity": Decimal("100")})
    outputs = job.transform(inputs(job.Inputs, trades=trades, interval="2026-11-05..2026-11-06"), job.Params())
"""

import json
from collections.abc import Mapping
from datetime import UTC, date, datetime
from pathlib import Path
from types import ModuleType

import grimp
import httpx
import pandas as pd

from etl_framework import api, diff, runs, sinks, sync
from etl_framework import job as jobs
from etl_framework.inputs import Http, Inputs, Query
from etl_framework.interval import Interval
from etl_framework.outputs import FileTarget, HttpTarget, Replace, Target
from etl_framework.publish import Publication
from etl_framework.rows import Row, conform
from etl_framework.settings import GivenSettings
from etl_framework.storage import Root
from etl_framework.version import VERSION

FORBIDDEN = (
    "etl_framework.alerts", "etl_framework.api", "etl_framework.cli", "etl_framework.databases", "etl_framework.environments",
    "etl_framework.loader", "etl_framework.manifest", "etl_framework.new", "etl_framework.publish", "etl_framework.runs",
    "etl_framework.settings", "etl_framework.sinks", "etl_framework.snapshots", "etl_framework.sources",
    "etl_framework.storage", "etl_framework.sync", "etl_framework.testing", "mssql_python", "oracledb", "pyodbc",
    "pymssql", "cx_Oracle", "sqlalchemy", "psycopg", "psycopg2", "snowflake", "httpx", "requests", "urllib3", "aiohttp",
    "pyarrow.fs", "boto3", "azure",
)  # fmt: skip
"""What a job's code may not reach through its imports: the run loop, a database driver, an HTTP client, or storage."""


class ContractError(AssertionError):
    """A job breaks the contract; the message says how, and what to do."""


class ContractTests:
    """The contract tests of one job: its default params validate; its transform runs on its fixture and every check
    passes; and its code cannot reach a database, a file or the network through its imports. `params` and `fixture`
    are relative to the job's folder."""

    job: ModuleType
    params = "params/default.json"
    fixture = "tests/fixture"

    @property
    def _job(self) -> jobs.Job:
        return jobs.read(self.job)

    def test_its_meta_is_complete(self) -> None:
        check_meta(self._job)

    def test_its_default_params_validate(self) -> None:
        check_params(self._job, self._job.directory / self.params)

    def test_its_fixture_passes_every_check(self, tmp_path: Path) -> None:
        check_fixture(self._job, self._job.directory / self.fixture, self._job.directory / self.params, tmp_path)

    def test_its_fixture_is_deterministic_and_idempotent(self, tmp_path: Path) -> None:
        check_idempotency(self._job, self._job.directory / self.fixture, self._job.directory / self.params, tmp_path)

    def test_its_code_cannot_reach_io_through_its_imports(self) -> None:
        check_imports(self._job)


def check_meta(job: jobs.Job) -> None:
    """Architecture check: every job exports a complete `Meta` operational contract and consistent `retry_safe`."""
    __tracebackhide__ = True
    if job.meta is None:
        msg = f"{job.name} exports no Meta = etl.Meta(owner=..., tier=..., runbook=...): every job declares its operational contract"
        raise ContractError(msg)
    if job.meta.tier == "critical":
        if job.meta.sla is None:
            msg = f"{job.name} is tier='critical' and must declare an sla=etl.Sla(deadline=..., timezone=...)"
            raise ContractError(msg)
        if not job.meta.runbook.steps:
            msg = f"{job.name} is tier='critical' and must declare troubleshooting steps in runbook.steps"
            raise ContractError(msg)
    if job.meta.retry_safe is True and any(getattr(sink, "strictly_non_idempotent", False) for sink in job.outputs.declared().values()):
        msg = f"{job.name} sets retry_safe=True, but declares a non-idempotent output sink"
        raise ContractError(msg)


def check_params(job: jobs.Job, params: Path) -> None:
    __tracebackhide__ = True
    if not params.exists():
        msg = f"{job.name} has no default params: add {params}"
        raise ContractError(msg)
    runs.read_params(job, params)


def check_fixture(job: jobs.Job, fixture: Path, params: Path, snapshot_root: Path) -> runs.Result:
    """Run the job on its fixture, which must hold a file for every dataset, and require every check to pass."""
    __tracebackhide__ = True
    datasets = job.inputs.declared()
    if missing := sorted(name for name, dataset in datasets.items() if isinstance(dataset, (Query, Http)) and not any((fixture / f"{name}{suffix}").exists() for suffix in (".csv", ".parquet"))):
        msg = f"{job.name}'s fixture {fixture} has no file for {missing}: add NAME.csv or NAME.parquet for each"
        raise ContractError(msg)
    interval = api.fixture_interval(fixture)
    request = runs.Request(params, Interval.parse(interval) if interval is not None else None, fixture)
    result = runs.run(job, GivenSettings(), request, snapshot_root=Root.at(snapshot_root))
    if not result.ok:
        problems = result.record.reasons + ([result.record.error] if result.record.error is not None else [])
        msg = f"{job.name} fails on its fixture {fixture}:\n" + "\n".join(f"  - {problem}" for problem in problems)
        raise ContractError(msg)
    return result


def check_idempotency(job: jobs.Job, fixture: Path, params: Path, tmp_path: Path) -> None:
    """Conformance check: running the job twice on its fixture yields identical outputs, and publishing twice across
    SQL (planned rerun_safe changes), `FileSink`, and idempotent `HttpSink` leaves the same end state."""
    __tracebackhide__ = True
    first = check_fixture(job, fixture, params, tmp_path / "run1")
    second = check_fixture(job, fixture, params, tmp_path / "run2")
    targets = runs.all_targets_of(job)
    for name, target in targets.items():
        diffs = diff.diff(name, target, first.changes(name), second.changes(name))
        if diffs:
            msg = f"{job.name} is not deterministic on its fixture: {name} differed across two identical runs ({diffs})"
            raise ContractError(msg)
        changes = first.changes(name)
        if changes is None:
            continue
        if isinstance(target, Target):
            _check_sql_conformance(job, name, target, changes)
        elif isinstance(target, FileTarget) and isinstance(target.write, Replace):
            _check_file_sink_idempotency(job, name, target, changes, interval=first.record.parsed_interval(), folder=tmp_path / "files" / name)
        elif isinstance(target, HttpTarget) and target.idempotent:
            _check_http_sink_idempotency(job, name, target, changes, first.record.parsed_interval())


def _check_sql_conformance(job: jobs.Job, name: str, target: Target, changes: runs.Changes) -> None:
    if job.meta is not None and job.meta.retry_safe is True and not changes.rerun_safe:
        msg = f"{job.name}.{name} is not rerun_safe on its fixture, contradicting Meta.retry_safe=True"
        raise ContractError(msg)
    del target


def _check_file_sink_idempotency(  # noqa: PLR0913 -- conformance helper parameters
    job: jobs.Job, name: str, target: FileTarget, changes: runs.Changes, *, interval: Interval | None, folder: Path
) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    fixed_clock = lambda: datetime(2026, 11, 6, 7, 0, tzinfo=UTC)  # noqa: E731
    rel_target = FileTarget(target.row, Path(target.resolve_path(interval)).name, target.format, target.write, destination=None, key=target.key)
    rec1 = sinks.publish_file(Publication("conformance-1", job.name, interval, VERSION, again=False, clock=fixed_clock), name, rel_target, changes, root_for=lambda _d: str(folder))
    if rec1.status != "committed":
        msg = f"{job.name}.{name} failed first FileSink publish: {rec1.error}"
        raise ContractError(msg)
    out_file = folder / rel_target.path
    first_bytes = out_file.read_bytes()
    rec2 = sinks.publish_file(Publication("conformance-2", job.name, interval, VERSION, again=False, clock=fixed_clock), name, rel_target, changes, root_for=lambda _d: str(folder))
    if rec2.status != "committed":
        msg = f"{job.name}.{name} failed second FileSink publish: {rec2.error}"
        raise ContractError(msg)
    if target.format != "xlsx" and out_file.read_bytes() != first_bytes:
        msg = f"{job.name}.{name} FileSink publish-twice did not produce identical bytes"
        raise ContractError(msg)


def _check_http_sink_idempotency(job: jobs.Job, name: str, target: HttpTarget, changes: runs.Changes, interval: Interval | None) -> None:
    seen: list[tuple[str | None, list[dict[str, object]]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode())
        seen.append((request.headers.get(target.idempotency_header), body["records"]))
        return httpx.Response(202, json={"ok": True})

    fixed_clock = lambda: datetime(2026, 11, 6, 7, 0, tzinfo=UTC)  # noqa: E731
    with httpx.Client(base_url="https://conformance.test", transport=httpx.MockTransport(handler)) as client:
        dest = sinks.HttpDestination(url="https://conformance.test", headers={}, client=client)
        rec1 = sinks.publish_http(Publication("conformance-1", job.name, interval, VERSION, again=False, clock=fixed_clock), name, target, changes, destination=dest)
        first_count = len(seen)
        rec2 = sinks.publish_http(Publication("conformance-2", job.name, interval, VERSION, again=False, clock=fixed_clock), name, target, changes, destination=dest)
    if rec1.status != "committed" or rec2.status != "committed":
        msg = f"{job.name}.{name} failed HttpSink conformance publish: {rec1.error or rec2.error}"
        raise ContractError(msg)
    if seen[:first_count] != seen[first_count:]:
        msg = f"{job.name}.{name} HttpSink publish-twice produced different idempotency keys or payloads"
        raise ContractError(msg)


def check_imports(job: jobs.Job) -> None:
    """No module the job's `job.py` imports, directly or not, can reach what `FORBIDDEN` lists. Its `main.py` and its
    tests are not job code."""
    __tracebackhide__ = True
    graph = _graph(job.module.partition(".")[0])
    chains = [
        chain
        for forbidden in FORBIDDEN
        if forbidden in graph.modules or any(module.startswith(f"{forbidden}.") for module in graph.modules)
        for chain in graph.find_shortest_chains(importer=job.module, imported=forbidden, as_packages=True)
    ]
    if chains:
        msg = f"{job.name} can reach I/O through its imports, which job code must not do: its data arrives in its Inputs.\n" + "\n".join(" -> ".join(chain) for chain in sorted(chains))
        raise ContractError(msg)


def _graph(package: str) -> grimp.ImportGraph:
    """The package's import graph, with etl_framework's, built on each check, so it is never stale."""
    packages = dict.fromkeys([package, "etl_framework"])
    graph = grimp.build_graph(*packages, include_external_packages=True, exclude_type_checking_imports=True)
    if graph.direct_import_exists(importer="etl_framework", imported="etl_framework.api"):
        graph.remove_import(importer="etl_framework", imported="etl_framework.api")  # `etl.run` loads on first use, which job code never makes
    return graph


def check_agent_files(repo: Path) -> None:
    """`AGENTS.md`'s block and the `etl-*` skills in the repo at `repo` match the installed etl-framework."""
    __tracebackhide__ = True
    if stale := sync.stale(repo):
        msg = f"the agent files do not match the installed etl-framework: run `uv run etl sync`, which rewrites {', '.join(map(str, stale))}"
        raise ContractError(msg)


def frame(row: type[Row], *rows: Mapping[str, object]) -> pd.DataFrame:
    """`rows` as `row`'s frame, conformed as a load conforms it: a column a row leaves out is null, a naive datetime is
    in its column's zone, and a `Decimal`, `date` or `str` converts as it would from a database or a CSV."""
    if unknown := sorted({name for values in rows for name in values} - set(row.names())):
        msg = f"{row.__qualname__} has no columns {unknown}; it has {row.names()}"
        raise TypeError(msg)
    if not rows:
        return row.empty()
    columns = {name: pd.Series([values.get(name) for values in rows], dtype=object, name=name) for name in row.names()}
    return conform(pd.DataFrame(columns), row, what=f"a {row.__qualname__} frame", naive="in_zone")


def inputs[I: Inputs](cls: type[I], *, interval: Interval | str | None = None, **frames: pd.DataFrame) -> I:
    """A job's `Inputs` from frames by dataset name; a dataset not given has no rows."""
    declared = cls.declared()
    if unknown := sorted(set(frames) - set(declared)):
        msg = f"{cls.__qualname__} reads no datasets named {unknown}; it reads {sorted(declared)}"
        raise TypeError(msg)
    parsed = Interval.parse(interval) if isinstance(interval, str) else interval
    return cls({name: frames[name] if name in frames else dataset.row.empty() for name, dataset in declared.items()}, interval=parsed)


def at(day: date) -> datetime:
    """A date's midnight UTC, as an interval's ends are."""
    return datetime(day.year, day.month, day.day, tzinfo=UTC)
