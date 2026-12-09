"""`run` and `replay` from Python, so an IDE runs and debugs a job by running a file:

    import job_framework as jf
    from jobs.positions import job

    if __name__ == "__main__":
        jf.run(job, fixture=True)

A run from Python never publishes: only `job run --publish` writes. It reads the repo's `.env` and environments file
as `job run` does, and saves its snapshot where `job run` would, else in the repo's `snapshots/`."""

from collections.abc import Mapping, Sequence
from pathlib import Path
from types import ModuleType

from fi_core.data.layers import FolderLayer, first_date
from fi_core.storage import Root

from job_framework import contract, runs, runtime, snapshots
from job_framework.interval import Interval


def run(  # noqa: PLR0913 -- every option is a keyword
    job: ModuleType,
    *,
    fixture: bool = False,
    as_of: str | None = None,
    interval: str | None = None,
    params: Mapping[str, object] | None = None,
    data: Sequence[str | Path] = (),
    patches: Sequence[str | Path] = (),
) -> runs.Result:
    """Run a job without publishing. `fixture` lays the job's `tests/fixture` over its sources, and takes its
    `as_of_date` where neither `as_of` nor `interval` is given. `data` and `patches` are folders, relative to the
    job's own."""
    found = contract.read(job)
    repo = contract.repo_root(found.directory)
    runtime.load_dotenv(repo)
    folders = ([found.directory / "tests" / "fixture"] if fixture else []) + [found.directory / folder for folder in data]
    chosen = _interval(as_of, interval, folders)
    environment = runtime.read_environment(repo, default=runtime.DEV if fixture else None)
    request = runs.Request(
        interval=chosen,
        overrides={key: _json(value) for key, value in (params or {}).items()},
        params_source="api",
        layers=tuple(folders),
        patches=tuple(found.directory / folder for folder in patches),
    )
    return runs.run(found, request, runs.Runtime(environment, runtime.snapshot_root(repo, environment)))


def replay(job: ModuleType, run_id: str = "latest", *, params: Mapping[str, object] | None = None, atol: float = 0.0) -> runs.Replayed:
    """Run a saved run's transform again, with the code of the day, and compare its writes to the run's. `latest` is
    the newest original run, so not a fixture run: give a fixture run's id, as `jf.run(...).record.run_id`."""
    found = contract.read(job)
    repo = contract.repo_root(found.directory)
    runtime.load_dotenv(repo)
    environment = runtime.read_environment(repo)
    root = runtime.snapshot_root(repo, environment)
    if root is None:
        msg = "no snapshot root: set JOB_FRAMEWORK_SNAPSHOT_ROOT"
        raise LookupError(msg)
    source = snapshots.find(root, run_id, found.name)
    request = runs.Request(overrides={key: _json(value) for key, value in (params or {}).items()})
    return runs.replay(found, source, request, snapshot_root=root, atol=atol)


def _interval(as_of: str | None, interval: str | None, folders: Sequence[Path]) -> Interval | None:
    if as_of is not None and interval is not None:
        msg = "give as_of or interval, not both"
        raise ValueError(msg)
    if as_of is not None:
        return Interval.parse(as_of)
    if interval is not None:
        return Interval.parse(interval)
    found = first_date([FolderLayer(Root.at(folder)) for folder in folders if folder.exists()])
    return Interval.day(found) if found is not None else None


def _json(value: object) -> str:
    import json  # noqa: PLC0415 -- only for overrides

    return value if isinstance(value, str) else json.dumps(value)
