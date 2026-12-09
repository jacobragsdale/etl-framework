"""What a run reads from where it runs: the `JOB_FRAMEWORK_*` settings, the environments file's section
(`FI_ENVIRONMENTS` names the file, else the repo's `environments.toml`; `FI_ENVIRONMENT` the section), and the
snapshot root, in this order: given, `JOB_FRAMEWORK_SNAPSHOT_ROOT`, the section's `snapshot_root`, then the repo's
`snapshots/` for a run that publishes nothing that lasts."""

import os
from collections.abc import Mapping
from pathlib import Path

from dotenv import dotenv_values
from fi_core import environments
from fi_core.storage import Root
from pydantic_settings import BaseSettings, SettingsConfigDict

ENVIRONMENTS_FILE = "environments.toml"
DEV = "dev"
"""The section a `--fixture` run reads when `FI_ENVIRONMENT` names none."""


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="JOB_FRAMEWORK_", extra="ignore", frozen=True)

    snapshot_root: str | None = None
    """Where runs save their snapshots, and where `replay`, `show` and `regress` find them: a path or a URL."""
    git_sha: str | None = None
    """The job repo's commit, which the image sets and every run records."""


def load_dotenv(repo: Path) -> None:
    """The repo's `.env`, for variables the process does not already set: as `uv run --env-file .env` does."""
    file = repo / ".env"
    if file.exists():
        for name, value in dotenv_values(file).items():
            if value is not None:
                os.environ.setdefault(name, value)


def read_environment(repo: Path, *, environment: str | None = None, default: str | None = None, environ: Mapping[str, str] | None = None) -> environments.Environment | None:
    """The environments file's section the process names, else `default`; None where no file or no section is named."""
    location, section = environments.resolve_environment_selector(None, environment, environ=environ)
    if location is None and (repo / ENVIRONMENTS_FILE).exists():
        location = str(repo / ENVIRONMENTS_FILE)
    if section is None and location is None:
        return None  # a --fixture run in a repo without an environments file: it reads files alone
    section = section or default
    if section is None:
        return None
    if location is None:
        msg = f"FI_ENVIRONMENT is {section!r}, and there is no environments file: add {repo / ENVIRONMENTS_FILE}, or set FI_ENVIRONMENTS"
        raise LookupError(msg)
    return environments.read(location, section, relative_to=repo)


def snapshot_root(repo: Path, environment: environments.Environment | None, *, explicit: str | None = None, local_fallback: bool = True, environ: Mapping[str, str] | None = None) -> Root | None:
    """Where the run saves its snapshot; a relative path is the repo's. None where nothing names one and the run
    may not fall back to the repo's `snapshots/`."""
    configured = Settings().snapshot_root
    fallback = str(repo / "snapshots") if local_fallback else None
    if environment is not None:
        found = environment.resolved_snapshot_root(explicit=explicit, env_var_value=configured, fallback=fallback, environ=environ)
    else:
        found = next((value for value in (explicit, configured, fallback) if value is not None and value.strip()), None)
    if found is None:
        return None
    return Root.at(found if "://" in found or Path(found).is_absolute() else repo / found)


def ledger_name(environment: environments.Environment, destination: str, default: str) -> str:
    """The ledger table a destination's definition names, as `write.ledger = "jobs.publishes"`, else `default`."""
    definition = environment.destinations.get(destination) or environment.sources.get(destination) or {}
    write = definition.get("write")
    found = write.get("ledger") if isinstance(write, Mapping) else None
    return str(found) if isinstance(found, str) and found.strip() else default
