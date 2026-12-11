"""`run` and `replay` from Python, so an IDE runs and debugs a job by running a file:

    import job_framework as jf
    from jobs.positions import job

    if __name__ == "__main__":
        jf.run(job, fixture=True)

A run from Python never publishes: only `job run --publish` writes. It reads the repo's `.env` (or `env_file`) without
mutating `os.environ`, reads the environments file as `job run` does, and saves its snapshot where `job run` would, else
in the repo's `snapshots/`."""

import os
from collections.abc import Mapping, Sequence
from datetime import date
from pathlib import Path
from types import ModuleType

from fi_core.data.layers import FolderLayer, first_date
from fi_core.manifest import repo_root
from fi_core.storage import Root

from job_framework import contract, runs, runtime, snapshots
from job_framework.interval import Interval


def _load_environ(repo: Path, env_file: str | Path | None) -> dict[str, str]:
    if env_file is None:
        return dict(os.environ)
    is_default = isinstance(env_file, str) and env_file == ".env"
    return runtime.load_env(repo, env_file=env_file, required=not is_default)


def run(  # noqa: PLR0913 -- every option is a keyword
    job: ModuleType,
    *,
    fixture: bool = False,
    as_of: date | str | None = None,
    interval: str | None = None,
    params: Mapping[str, object] | None = None,
    data: Sequence[str | Path] = (),
    patches: Sequence[str | Path] = (),
    env_file: str | Path | None = ".env",
) -> runs.Result:
    """Run a job without publishing. `fixture` lays the job's `tests/fixture` over its sources, and takes its
    `as_of_date` where neither `as_of` nor `interval` is given. `data` and `patches` are folders, relative to the
    job's own. `env_file` defaults to the repo's `.env` (optional); pass another path to require it, or `None` to skip."""
    found = contract.read(job)
    repo = repo_root(found.directory)
    environ = _load_environ(repo, env_file)
    folders = ([found.directory / "tests" / "fixture"] if fixture else []) + [found.directory / folder for folder in data]
    patch_folders = [found.directory / folder for folder in patches]
    for folder in folders:
        if not folder.is_dir():
            msg = f"data folder does not exist: {folder}"
            raise FileNotFoundError(msg)
    for folder in patch_folders:
        if not folder.is_dir():
            msg = f"patches folder does not exist: {folder}"
            raise FileNotFoundError(msg)
    chosen = _interval(as_of, interval, folders)
    environment = runtime.read_environment(repo, default=runtime.DEV if fixture else None, environ=environ)
    effective = runtime.resolve_environ(environment, environ) or environ
    settings = runtime.read_settings(effective)
    request = runs.Request(
        interval=chosen,
        overrides=dict(params or {}),
        params_source="api" if found.params is not None else None,
        layers=tuple(folders),
        patches=tuple(patch_folders),
        git_sha=settings.git_sha,
        image=settings.image,
    )
    root = runtime.snapshot_root(repo, environment, environ=effective)
    return runs.run(found, request, runs.Runtime(environment, root, environ=effective, load_deadline_s=settings.load_deadline_s))


def replay(  # noqa: PLR0913 -- every option is a keyword
    job: ModuleType, run_id: str = "latest", *, params: Mapping[str, object] | None = None, atol: float = 0.0, rtol: float = 0.0, env_file: str | Path | None = ".env"
) -> runs.Replayed:
    """Run a saved run's transform again, with the code of the day, and compare its writes to the run's. `latest` is
    the newest original run, so not a fixture run: give a fixture run's id, as `jf.run(...).record.run_id`."""
    found = contract.read(job)
    repo = repo_root(found.directory)
    environ = _load_environ(repo, env_file)
    environment = runtime.read_environment(repo, environ=environ)
    effective = runtime.resolve_environ(environment, environ) or environ
    root = runtime.snapshot_root(repo, environment, environ=effective)
    if root is None:
        msg = "no snapshot root: set JOB_FRAMEWORK_SNAPSHOT_ROOT"
        raise LookupError(msg)
    source = snapshots.find(root, run_id, found.name)
    request = runs.Request(overrides=dict(params or {}))
    return runs.replay(found, source, request, snapshot_root=root, atol=atol, rtol=rtol)


def _interval(as_of: date | str | None, interval: str | None, folders: Sequence[Path]) -> Interval | None:
    if as_of is not None and interval is not None:
        msg = "give as_of or interval, not both"
        raise ValueError(msg)
    if as_of is not None:
        return Interval.day(as_of) if isinstance(as_of, date) else Interval.parse(as_of)
    if interval is not None:
        return Interval.parse(interval)
    found = first_date([FolderLayer(Root.at(folder)) for folder in folders if folder.exists()])
    return Interval.day(found) if found is not None else None
