"""`job doctor JOB`: whether a job can run here, checked without loading a row. Each check says what it found:
the contract, the params, each SQL file, that each source and destination can open in the environment (defined, its
variables set), each destination table against its row, and the snapshot root."""

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from fi_core import environments
from fi_core.storage import Root

from job_framework import runs
from job_framework.contract import Job, repo_root
from job_framework.runs import Runtime
from job_framework.runtime import ENVIRONMENTS_FILE


@dataclass(frozen=True)
class Check:
    name: str
    ok: bool
    detail: str


def doctor(job: Job, runtime: Runtime) -> list[Check]:
    checks = [Check("contract", ok=True, detail=f"{job.module}: Meta, Inputs, Outputs and transform; owner {job.meta.owner.team}")]
    checks.append(_attempt("params", lambda: "defaults valid" if job.default_params() is not None else "the job takes none"))
    queries = [(name, provider.query) for name, dataset in job.inputs.declared().items() for provider in dataset.all_providers().values() if isinstance(provider.query, Path)]
    checks += [Check(f"sql {name}", ok=query.exists(), detail=query.name if query.exists() else f"{query} is missing") for name, query in queries]
    environment = runtime.environment
    if environment is None:
        checks.append(Check("environment", ok=False, detail=_no_environment(job, runtime)))
    else:
        checks.append(Check("environment", ok=True, detail=f"{environment.name} from {environment.file}"))
        used = {provider.source for dataset in job.inputs.declared().values() for provider in dataset.all_providers().values()}
        for source in sorted(used - {environments.FILE}):
            reasons = environments.preflight(environment, sources=[source], environ=runtime.environ)
            checks.append(Check(f"source {source}", ok=not reasons, detail="; ".join(reasons) or "defined, and its variables are set"))
    reasons = _attempt_list(lambda: runs.check_destinations(job.outputs.declared(), runtime, publishing=True))
    destinations = sorted({output.destination for output in job.outputs.declared().values()})
    checks.append(Check(f"destinations {', '.join(destinations)}", ok=not reasons, detail="; ".join(reasons) or "defined, and each table fits its row"))
    root = runtime.snapshot_root
    checks.append(_attempt("snapshot root", lambda: _reachable(root)))
    return checks


def _no_environment(job: Job, runtime: Runtime) -> str:
    location, _ = environments.resolve_environment_selector(None, None, environ=runtime.environ)
    if location is not None or (repo_root(job.directory) / ENVIRONMENTS_FILE).exists():
        return "none: set FI_ENVIRONMENT to a section of the environments file"
    return f"none: there is no environments file: add {ENVIRONMENTS_FILE} to the repo, or set FI_ENVIRONMENTS"


def _reachable(root: Root | None) -> str:
    if root is None:
        msg = "none: set JOB_FRAMEWORK_SNAPSHOT_ROOT, or snapshot_root in the environment"
        raise LookupError(msg)
    return f"{root.location} ({'exists' if root.exists() else 'will be created'})"


def _attempt(name: str, check: Callable[[], str]) -> Check:
    try:
        return Check(name, ok=True, detail=check())
    except Exception as error:  # noqa: BLE001 -- every failure is a finding
        return Check(name, ok=False, detail=f"{type(error).__name__}: {error}")


def _attempt_list(check: Callable[[], list[str]]) -> list[str]:
    try:
        return check()
    except Exception as error:  # noqa: BLE001 -- every failure is a finding
        return [f"{type(error).__name__}: {error}"]
