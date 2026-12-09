"""`job manifest`: the repo's jobs as `fi_job_contract`'s `manifest.json`, which a deploy reads to schedule them, from
their contracts alone: nothing is opened. A job with several `Meta.schedules` is one entry for each, named
`<job>_<schedule>`."""

from collections.abc import Sequence
from pathlib import Path

from fi_core import environments
from fi_core.manifest import extract_required_vars, repo_name, write_manifest
from fi_core.meta import Schedule, derived_asset_refs, to_meta_spec
from fi_job_contract.assets import AssetRef, normalize_asset_name, table_asset_uri
from fi_job_contract.manifest import JobManifest, Partitioning, RepoManifest

from job_framework.contract import Job, JobError, repo_root
from job_framework.outputs import TableOutput
from job_framework.runs import scope_problems
from job_framework.version import FRAMEWORK, VERSION

SNAPSHOT_ROOT_VAR = "JOB_FRAMEWORK_SNAPSHOT_ROOT"
DEFAULT_PARAMS = "params/default.json"


def build(jobs: Sequence[Job], *, environment: environments.Environment | None = None, image: str | None = None, repo: str | None = None) -> RepoManifest:
    ordered = sorted(jobs, key=lambda job: job.name)
    name = repo or (repo_name(ordered[0].directory) if ordered else "unknown")
    entries = tuple(entry for job in ordered for entry in _entries(job, environment, image))
    return RepoManifest(framework=FRAMEWORK, framework_version=VERSION, repo=name, environment=environment.name if environment else None, jobs=entries)


def export(jobs: Sequence[Job], output: Path | None, *, environment: environments.Environment | None = None, image: str | None = None, repo: str | None = None) -> RepoManifest:
    manifest = build(jobs, environment=environment, image=image, repo=repo)
    if output is not None:
        write_manifest(output, manifest)
    return manifest


def produced(job: Job) -> tuple[AssetRef, ...]:
    """The tables a job writes, as assets, then those its Meta names."""
    tables = [output for output in job.outputs.declared().values() if isinstance(output, TableOutput)]
    derived = [AssetRef(normalize_asset_name(f"{output.destination}.{output.table}"), table_asset_uri(output.destination, output.table)) for output in tables]
    return derived_asset_refs(derived, job.meta)


def retry_safe(job: Job) -> bool:
    """A job is retry-safe when every output is, and its Meta does not say otherwise."""
    derived = all(output.rerun_safe for output in job.outputs.declared().values())
    return derived and job.meta.retry_safe is not False


def partitioning(job: Job) -> Partitioning:
    """Daily for a job whose queries or paths name `as_of_date`, as `scope_problems` finds them, else none."""
    if job.meta.partitioning is not None:
        return job.meta.partitioning
    return "daily" if scope_problems(job, None) else "none"


def _entries(job: Job, environment: environments.Environment | None, image: str | None) -> list[JobManifest]:
    schedules: Sequence[Schedule | None] = job.meta.schedules or (None,)
    return [_entry(job, schedule, environment, image) for schedule in schedules]


def _entry(job: Job, schedule: Schedule | None, environment: environments.Environment | None, image: str | None) -> JobManifest:
    meta = job.meta
    sources = sorted({provider.source for dataset in job.inputs.declared().values() for provider in dataset.all_providers().values()})
    destinations = sorted({output.destination for output in job.outputs.declared().values()})
    plain, secrets = extract_required_vars(
        sources,
        destinations,
        env_sources=environment.sources if environment else {},
        env_destinations=environment.destinations if environment else {},
        env_snapshot_root=environment.snapshot_root if environment else None,
        snapshot_root_var=SNAPSHOT_ROOT_VAR,
    )
    parts = partitioning(job)
    args = ["run", job.name, *_params_args(job, schedule), "--publish"]
    produced_refs = produced(job)
    return JobManifest(
        name=f"{job.name}_{schedule.name}" if schedule else job.name,
        framework=FRAMEWORK,
        module=job.module,
        image=image,
        args=tuple(args),
        partitioning=parts,
        date_arg="--as-of" if parts == "daily" else None,
        schedule=schedule.cron if schedule else meta.schedule,
        consumes=schedule.consumes if schedule else meta.consumes,
        produces=produced_refs,
        retry_safe=retry_safe(job),
        compute_profile=(schedule.compute_profile if schedule else None) or meta.compute_profile or "small",
        timeout_minutes=(schedule.timeout_minutes if schedule else None) or meta.timeout_minutes,
        sources=tuple(sources),
        destinations=tuple(destinations),
        required_env_vars=tuple(plain),
        required_secrets=tuple(secrets),
        meta=to_meta_spec(meta, produced_refs, sla=schedule.sla if schedule else None),
    )


def _params_args(job: Job, schedule: Schedule | None) -> list[str]:
    """`--params FILE` for a params file that exists. A missing default file means the class's defaults; a missing
    file a schedule names is a mistake."""
    if job.params is None:
        return []
    named = schedule.params if schedule is not None else DEFAULT_PARAMS
    file = job.directory / named
    if not file.exists():
        if named == DEFAULT_PARAMS:
            return []
        msg = f"{job.name}'s schedule {schedule.name if schedule else ''} names {named}, which is not in {job.directory}"
        raise JobError(msg)
    return ["--params", str(file.relative_to(_repo(job)))]


def _repo(job: Job) -> Path:
    return repo_root(job.directory)
