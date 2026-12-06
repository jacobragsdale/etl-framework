"""Deployment and orchestration manifest export (`etl manifest`).

Inspects a repo's jobs and emits a deterministic `jobs-manifest.json` split into two contracts:
- `airflow`: Airflow 3 Asset URIs (`consumes` / `produces`), fallback cron schedule, `retry_safe` and retry policy,
  exit-code mapping (`2=NotReady` defer, `3=Unavailable` retry, `4=InvalidData` fail-fast), and alerting targets.
- `kubernetes`: container command/entrypoint and exact required non-secret env vars & secret names derived statically
  from `environments.toml` (sources, destinations, and alerting notifiers) so Kustomize ConfigMaps and Secrets stay
  accurate without hardcoding schedules in Kustomize."""

import json
import re
from collections.abc import Sequence
from pathlib import Path

from etl_framework import environments
from etl_framework import job as jobs
from etl_framework import meta as meta_mod
from etl_framework.errors import EXIT_CODE_MAP
from etl_framework.inputs import File, Http, Query
from etl_framework.outputs import FileSink, HttpSink, ReplaceWhere, Table
from etl_framework.storage import Root
from etl_framework.version import VERSION

SCHEMA_VERSION = "1"
_INTERVAL_BIND = re.compile(r"(interval_start|interval_end|\{start|\{end)")


def build_manifest(job_list: Sequence[jobs.Job], *, env: environments.Environment | None = None, image: str | None = None) -> dict[str, object]:
    """Build a deterministic manifest dictionary for `job_list`."""
    ordered = sorted(job_list, key=lambda item: item.name)
    return {"schema_version": SCHEMA_VERSION, "framework_version": VERSION, "environment": env.name if env is not None else None, "jobs": [_job_entry(item, env=env, image=image) for item in ordered]}


def export_manifest(
    job_refs: Sequence[str] | None = None, *, environments_path: str | None = None, environment: str | None = None, image: str | None = None, output: Path | None = None
) -> dict[str, object]:
    """Load jobs (explicit refs, or every installed `etl_framework.jobs` entry point), build their manifest, and
    optionally write `jobs-manifest.json` atomically to `output`."""
    refs = list(job_refs) if job_refs is not None and len(job_refs) > 0 else sorted(jobs.listed())
    loaded = [jobs.load(ref) for ref in refs]
    env = environments.read(environments_path, environment) if environments_path is not None and environment is not None else None
    manifest = build_manifest(loaded, env=env, image=image)
    if output is not None:
        Root.at(output).write_bytes((json.dumps(manifest, indent=2) + "\n").encode("utf-8"))
    return manifest


def _job_entry(job: jobs.Job, *, env: environments.Environment | None, image: str | None) -> dict[str, object]:
    meta = job.meta
    retry_safe = meta_mod.effective_retry_safe(job.outputs, meta)
    sources = _used_sources(job)
    destinations = _used_destinations(job)
    env_vars, secrets = _required_vars(sources, destinations, env=env)
    command = ["etl", "run", job.name, "--params", f"jobs/{job.name}/params/default.json", "--publish"]
    k8s: dict[str, object] = {
        "command": command,
        "interval_arg": "--interval" if _uses_interval(job) else None,
        "sources": sources,
        "destinations": destinations,
        "required_env_vars": env_vars,
        "required_secrets": secrets,
    }
    if image is not None:
        k8s["image"] = image
    alerting: dict[str, object] = {
        "team": meta.owner.team if meta is not None else None,
        "primary": meta.owner.primary if meta is not None else None,
        "backup": meta.owner.backup if meta is not None else None,
        "slack": meta.owner.slack if meta is not None else None,
        "email": list(meta.owner.email) if meta is not None else [],
        "tier": meta.tier if meta is not None else None,
    }
    return {
        "job": job.name,
        "module": job.module,
        "meta": meta_mod.summary(meta),
        "airflow": {
            "consumes": list(meta.consumes) if meta is not None else [],
            "produces": list(meta_mod.derived_produces(job.outputs, meta)),
            "schedule": meta.schedule if meta is not None else None,
            "retry_safe": retry_safe,
            "retry_policy": ({"retries": 3, "retry_delay_seconds": 60, "exponential_backoff": True} if retry_safe else {"retries": 0, "retry_delay_seconds": 0, "exponential_backoff": False}),
            "exit_codes": dict(EXIT_CODE_MAP),
            "alerting": alerting,
        },
        "kubernetes": k8s,
    }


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
            if name in env.sources:
                ev, sv = environments.extract_env_vars(env.sources[name])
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
