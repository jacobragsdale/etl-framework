"""Testing a job: frames from a few rows, an `Inputs` from frames, and `ContractTests`, which every job's tests
subclass:

    from job_framework.testing import ContractTests
    from jobs.positions import job

    class TestContract(ContractTests):
        job = job

Its checks need nothing but the job's folder: no database, no network, no credentials. Each is a `check_*` method,
which a test of the same name without the prefix runs, so a job turns one off by overriding its test."""

import re
from collections.abc import Mapping
from contextlib import AbstractContextManager, nullcontext
from datetime import date
from pathlib import Path
from types import ModuleType
from typing import ClassVar

import grimp
import pandas as pd
import pyarrow as pa
from fi_core.data import Row, columns, conform, empty
from fi_core.data import frame as as_frame
from fi_core.environments import NoopDestination
from fi_core.errors import ContractError
from fi_core.files import ParquetDestination
from fi_core.storage import Root

from job_framework import contract, manifest, runs
from job_framework.contract import Job
from job_framework.inputs import Inputs
from job_framework.interval import SCOPE_BINDS, Interval
from job_framework.ledger import LEDGER
from job_framework.outputs import FileSink, TableOutput
from job_framework.publish import Opener

FORBIDDEN = (
    *(f"job_framework.{name}" for name in ("alerts", "api", "cli", "doctor", "manifest", "new", "publish", "runs", "runtime", "sinks", "snapshots", "testing")),
    *(f"fi_core.{name}" for name in ("auth", "cli", "data.loader", "data.layers", "drivers", "environments", "files", "http", "io", "storage")),
    "azure",
    "httpx",
    "msal",
    "mssql_python",
    "oracledb",
    "openpyxl",
    "truststore",
)
"""What a job's module may not reach through its imports: everything that reads, writes or opens a connection."""
_BIND = re.compile(r"%\((\w+)\)s")


def frame(row: type[Row], *rows: Mapping[str, object], defaults: Mapping[str, object] | None = None) -> pd.DataFrame:
    """`rows` as `row`'s frame, each over `defaults`, conformed as a load conforms it: a column left out is null, a
    naive datetime is in its column's zone, and a `Decimal`, `date` or `str` converts as it would from a database."""
    names = [column.name for column in columns(row)]
    filled = [{**(defaults or {}), **values} for values in rows]
    if unknown := sorted({name for values in filled for name in values} - set(names)):
        msg = f"{row.__qualname__} has no columns {unknown}; it has {names}"
        raise TypeError(msg)
    if not filled:
        return empty(row)
    data = pd.DataFrame([{name: values.get(name) for name in names} for values in filled], columns=names, dtype=object)
    return as_frame(conform(data, row, name=f"a {row.__qualname__} frame", naive="in_zone")[0])


def inputs[I: Inputs](cls: type[I], *, as_of: date | str | None = None, interval: Interval | str | None = None, **frames: pd.DataFrame) -> I:
    """A job's `Inputs` from frames by dataset name; a dataset not given has no rows."""
    declared = cls.declared()
    if unknown := sorted(set(frames) - set(declared)):
        msg = f"{cls.__qualname__} reads no datasets named {unknown}; it reads {sorted(declared)}"
        raise TypeError(msg)
    if as_of is not None and interval is not None:
        msg = "give as_of or interval, not both"
        raise TypeError(msg)
    chosen = Interval.parse(str(as_of)) if as_of is not None else Interval.parse(interval) if isinstance(interval, str) else interval
    return cls({name: frames[name] if name in frames else empty(dataset.row) for name, dataset in declared.items()}, interval=chosen)


class ContractTests:
    """The contract tests of one job. `fixture` is relative to the job's folder."""

    job: ClassVar[ModuleType]
    fixture: ClassVar[str] = "tests/fixture"

    @classmethod
    def contract(cls) -> Job:
        return contract.read(cls.job)

    def check_meta(self) -> None:
        """The job exports `Meta`, `Inputs`, `Outputs` and `transform`, and its Meta makes a manifest entry."""
        job = self.contract()
        manifest.build([job])

    def check_params(self) -> None:
        """Its default params validate, strictly, where it takes any."""
        self.contract().default_params()

    def check_sql(self) -> None:
        """Each SQL file exists and binds only the run's scope and its dataset's needs."""
        job = self.contract()
        problems: list[str] = []
        for name, dataset in job.inputs.declared().items():
            for provider in dataset.all_providers().values():
                if isinstance(provider.query, Path):
                    if not provider.query.exists():
                        problems.append(f"{name}: {provider.query} is missing")
                        continue
                    text = provider.query.read_text(encoding="utf-8")
                elif isinstance(provider.query, str):
                    text = provider.query
                else:
                    continue
                if unknown := sorted(set(_BIND.findall(text)) - set(SCOPE_BINDS) - set(dataset.needs)):
                    problems.append(f"{name}: binds {unknown}, which neither the run's scope nor its needs give")
        if problems:
            raise ContractError("\n".join(problems))

    def check_manifest(self) -> None:
        """Its manifest entry is valid for every schedule its Meta names."""
        job = self.contract()
        entries = manifest.build([job]).jobs
        if not entries:
            msg = f"{job.name} has no manifest entry"
            raise ContractError(msg)

    def check_fixture(self, tmp_path: Path) -> None:
        """The transform runs on the fixture, which answers every input, and every check passes."""
        job = self.contract()
        result = self._run(job, tmp_path / "snapshots")
        if not result.ok:
            msg = f"{job.name} on its fixture: {result.record.status}\n" + "\n".join([*result.record.reasons, result.record.error or ""]).strip()
            raise ContractError(msg)

    def check_idempotency(self, tmp_path: Path) -> None:
        """Publishing the fixture's run twice, to Parquet tables and files in `tmp_path`, leaves them as publishing it
        once: a rerun repeats nothing."""
        job = self.contract()
        opener = _local_destinations(job, tmp_path / "destinations")
        once = self._run(job, tmp_path / "snapshots", publish=True, open_destination=opener)
        if once.record.status != "published":
            msg = f"{job.name}: the first publish was {once.record.status}: {once.record.error or once.record.reasons}"
            raise ContractError(msg)
        first = _state(tmp_path / "destinations")
        self._run(job, tmp_path / "snapshots", publish=True, open_destination=opener)
        if (second := _state(tmp_path / "destinations")) != first:
            changed = sorted(name for name in first.keys() | second.keys() if first.get(name) != second.get(name))
            msg = f"{job.name}: publishing twice changed {changed}: an output that appends needs a ReplaceWhere, or the ledger's guard"
            raise ContractError(msg)

    def check_imports(self) -> None:
        """The job's module cannot reach a database, a file or the network through its imports."""
        module = self.job.__name__
        packages = dict.fromkeys((module.partition(".")[0], "job_framework", "fi_core"))
        graph = grimp.build_graph(*packages, include_external_packages=True, exclude_type_checking_imports=True)
        if graph.direct_import_exists(importer="job_framework", imported="job_framework.api"):
            graph.remove_import(importer="job_framework", imported="job_framework.api")  # loaded on first use of jf.run
        chains = sorted(chain for target in FORBIDDEN if target in graph.modules for chain in graph.find_shortest_chains(importer=module, imported=target, as_packages=True))
        if chains:
            msg = f"{module} can reach modules it must not import:\n" + "\n".join(" -> ".join(chain) for chain in chains)
            raise ContractError(msg)

    def test_meta(self) -> None:
        self.check_meta()

    def test_params(self) -> None:
        self.check_params()

    def test_sql(self) -> None:
        self.check_sql()

    def test_manifest(self) -> None:
        self.check_manifest()

    def test_fixture(self, tmp_path: Path) -> None:
        self.check_fixture(tmp_path)

    def test_idempotency(self, tmp_path: Path) -> None:
        self.check_idempotency(tmp_path)

    def test_imports(self) -> None:
        self.check_imports()

    def _run(self, job: Job, snapshots: Path, *, publish: bool = False, open_destination: Opener | None = None) -> runs.Result:
        folder = job.directory / self.fixture
        from fi_core.data.layers import FolderLayer, first_date  # noqa: PLC0415 -- a load-phase module, kept out of a job's reach

        found = first_date([FolderLayer(Root.at(folder))])
        request = runs.Request(interval=Interval.day(found) if found is not None else None, layers=(folder,), publish=publish)
        runtime = runs.Runtime(None, Root.at(snapshots), open_loader=runs.layers_only, open_destination=open_destination)
        return runs.run(job, request, runtime)


def _local_destinations(job: Job, folder: Path) -> Opener:
    kinds = {output.destination: output for output in job.outputs.declared().values()}

    def opened(name: str) -> AbstractContextManager[object]:
        match kinds.get(name):
            case TableOutput():
                return nullcontext(ParquetDestination(Root.at(folder / "tables" / name)))
            case FileSink():
                return nullcontext(Root.at(folder / "files" / name))
            case _:
                return nullcontext(NoopDestination(name))  # an HttpSink is never called in a test

    return opened


def _state(folder: Path) -> dict[str, pa.Table]:
    """Every table and file under `folder`, rows sorted, without the ledgers, which record each publish."""
    found: dict[str, pa.Table] = {}
    for path in sorted(folder.rglob("*")):
        if not path.is_file() or "_job_framework" in path.parts or path.stem == LEDGER or path.name.startswith("."):
            continue
        if path.suffix == ".parquet":
            table = Root.at(path).read_arrow_table()
            table = table.cast(pa.schema([field.with_type(field.type.value_type) if pa.types.is_dictionary(field.type) else field for field in table.schema]))  # sort_by takes no dictionary
            found[path.relative_to(folder).as_posix()] = table.sort_by([(name, "ascending") for name in table.column_names]) if table.num_rows else table
        else:
            found[path.relative_to(folder).as_posix()] = pa.table({"bytes": [path.read_bytes()]})
    return found
