"""Deployment and orchestration manifest export (`etl manifest`).

Inspects a repo's jobs without opening any database or network connection and emits a flat, orchestrator-agnostic
`manifest.json` conforming to `fi_job_contract.manifest` (schema v2).
"""

import re
from collections.abc import Sequence
from pathlib import Path

from fi_job_contract.manifest import DateArg, JobManifest, Partitioning, RepoManifest, dump_manifest

from etl_framework import environments
from etl_framework import job as jobs
from etl_framework import meta as meta_mod
from etl_framework.inputs import File, Http, Query
from etl_framework.outputs import FileSink, HttpSink, ReplaceWhere, Table
from etl_framework.storage import Root
from etl_framework.version import VERSION

SCHEMA_VERSION = "2"
_INTERVAL_BIND = re.compile(r"(interval_start|interval_end|\{start|\{end)")


def build_manifest(job_list: Sequence[jobs.Job], *, env: environments.Environment | None = None, image: str | None = None, repo: str | None = None) -> dict[str, object]:
    """Build a deterministic flat v2 manifest dictionary for `job_list`."""
    return build_repo_manifest(job_list, env=env, image=image, repo=repo).to_dict()


def build_repo_manifest(job_list: Sequence[jobs.Job], *, env: environments.Environment | None = None, image: str | None = None, repo: str | None = None) -> RepoManifest:
    """Build a typed `RepoManifest` for `job_list`."""
    ordered = sorted(job_list, key=lambda item: item.name)
    resolved_repo = repo or (jobs.repo_root(ordered[0].directory).name if ordered else "unknown")
    return RepoManifest(
        framework="etl-framework",
        framework_version=VERSION,
        repo=resolved_repo,
        environment=env.name if env is not None else None,
        jobs=tuple(_job_entry(item, env=env, image=image) for item in ordered),
    )


def export_manifest(  # noqa: PLR0913 -- CLI export options are keyword-only
    job_refs: Sequence[str] | None = None, *, environments_path: str | None = None, environment: str | None = None, image: str | None = None, repo: str | None = None, output: Path | None = None
) -> dict[str, object]:
    """Load jobs (explicit refs, or every installed `etl_framework.jobs` entry point), build their manifest, and
    optionally write `manifest.json` atomically to `output`. Without `environments_path` and `environment`, the
    environments file comes from `FI_ENVIRONMENTS` or `ETL_ENVIRONMENTS`, its section from `ETL_ENVIRONMENT` or
    `FI_ENVIRONMENT`."""
    refs = list(job_refs) if job_refs is not None and len(job_refs) > 0 else sorted(jobs.listed())
    loaded = [jobs.load(ref) for ref in refs]
    location, section = environments.locate(environments_path, environment)
    env = environments.read(location, section) if location is not None and section is not None else None
    manifest = build_repo_manifest(loaded, env=env, image=image, repo=repo)
    if output is not None:
        Root.at(output).write_bytes(dump_manifest(manifest).encode("utf-8"))
    return manifest.to_dict()


def _job_entry(job: jobs.Job, *, env: environments.Environment | None, image: str | None) -> JobManifest:
    meta = job.meta
    retry_safe = meta_mod.effective_retry_safe(job.outputs, meta)
    sources = tuple(_used_sources(job))
    destinations = tuple(_used_destinations(job))
    env_vars, secrets = _required_vars(list(sources), list(destinations), env=env)
    uses_interval = _uses_interval(job)
    partitioning: Partitioning = meta.partitioning if (meta is not None and meta.partitioning is not None) else ("daily" if uses_interval else "none")
    date_arg: DateArg | None = "--as-of" if partitioning == "daily" else None
    return JobManifest(
        name=job.name,
        framework="etl-framework",
        module=job.module,
        image=image,
        args=("run", job.name, "--params", f"jobs/{job.name}/params/default.json", "--publish"),
        partitioning=partitioning,
        date_arg=date_arg,
        schedule=meta.schedule if meta is not None else None,
        consumes=meta.consumes if meta is not None else (),
        produces=meta_mod.derived_asset_refs(job.outputs, meta),
        retry_safe=retry_safe,
        compute_profile=meta.compute_profile if meta is not None else "small",
        timeout_minutes=meta.timeout_minutes if meta is not None else None,
        sources=sources,
        destinations=destinations,
        required_env_vars=tuple(env_vars),
        required_secrets=tuple(secrets),
        meta=meta_mod.to_meta_spec(meta, job.outputs) if meta is not None else None,
    )


def _used_sources(job: jobs.Job) -> list[str]:
    names: set[str] = set()
    for dataset in job.inputs.declared().values():
        match dataset:
            case Query(database=name):
                names.add(name)
            case Http(source=name):
                names.add(name)
            case File(source=str() as name):
                names.add(name)
            case _:
                pass
    return sorted(names)


def _used_destinations(job: jobs.Job) -> list[str]:
    names: set[str] = set()
    for sink in job.outputs.declared().values():
        match sink:
            case Table():
                names.add(sink.target.database)
            case HttpSink():
                names.add(sink.target.destination)
            case FileSink() if sink.target.destination is not None:
                names.add(sink.target.destination)
            case _:
                pass
    return sorted(names)


def _uses_interval(job: jobs.Job) -> bool:
    for dataset in job.inputs.declared().values():
        if isinstance(dataset, Query) and dataset.path.exists() and _INTERVAL_BIND.search(dataset.text()):
            return True
        if isinstance(dataset, File) and "{" in dataset.path:
            return True
        if isinstance(dataset, Http) and ("{" in dataset.path or any("{" in val for val in dataset.params.values())):
            return True
    for sink in job.outputs.declared().values():
        if isinstance(sink, Table) and isinstance(sink.target.write, ReplaceWhere) and sink.target.write.interval is not None:
            return True
        if isinstance(sink, (FileSink, HttpSink)) and "{" in sink.target.path:
            return True
    return False


def _required_vars(sources: list[str], destinations: list[str], *, env: environments.Environment | None) -> tuple[list[str], list[str]]:
    env_vars: set[str] = {"ETL_SNAPSHOT_ROOT"}
    secrets: set[str] = set()
    if env is not None:
        env_vars.update({"ETL_ENVIRONMENTS", "ETL_ENVIRONMENT"})
        if env.snapshot_root is not None:
            ev, sv = environments.extract_env_vars(env.snapshot_root)
            env_vars.update(ev)
            secrets.update(sv)
        for name in sources:
            if name in env.sources and name not in destinations:
                # A database the job only reads: its pod never asks for the write block's credentials.
                read_only = {key: value for key, value in env.sources[name].items() if key != "write"}
                ev, sv = environments.extract_env_vars(read_only)
                env_vars.update(ev)
                secrets.update(sv)
        for name in destinations:
            for table in (env.destinations, env.sources):
                if name in table:
                    ev, sv = environments.extract_env_vars(table[name])
                    env_vars.update(ev)
                    secrets.update(sv)
        if env.alerting:
            ev, sv = environments.extract_env_vars(env.alerting)
            env_vars.update(ev)
            secrets.update(sv)
    else:
        for name in sorted(set(sources) | set(destinations)):
            prefix = f"ETL_DATABASES__{name.upper()}"
            env_vars.add(f"{prefix}__KIND")
            secrets.add(f"{prefix}__CONNECTION_STRING")
            if name in destinations:
                secrets.add(f"{prefix}__WRITE__CONNECTION_STRING")
    env_vars -= secrets
    return sorted(env_vars), sorted(secrets)
