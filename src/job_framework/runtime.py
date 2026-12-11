"""What a run reads from where it runs: the `JOB_FRAMEWORK_*` settings, the environments file's section
(`FI_ENVIRONMENTS` names the file, else the repo's `environments.toml`, else a registered bundled default;
`FI_ENVIRONMENT` names the section), and the snapshot root, in this order: given, `JOB_FRAMEWORK_SNAPSHOT_ROOT`, the
section's `snapshot_root`, then the repo's `snapshots/` for a run that publishes nothing that lasts."""

import os
from collections.abc import Mapping
from pathlib import Path
from typing import Annotated

from fi_core import auth, environments
from fi_core.auth import KeyVaultEnviron
from fi_core.storage import Root
from pydantic import Field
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
    image: str | None = None
    """The container image reference, which CI or deployment sets and every run records."""
    load_deadline_s: Annotated[float, Field(gt=0)] | None = None
    """Maximum wall-clock seconds a whole input load may take; past it, the run fails as unavailable (exit 4)."""


def read_settings(environ: Mapping[str, str] | None = None) -> Settings:
    """`Settings` read from `environ` when supplied, else from `os.environ`; blank values count as unset."""
    source = os.environ if environ is None else environ
    upper = {key.upper(): value for key, value in source.items()}
    values: dict[str, object] = {}
    for name in Settings.model_fields:
        raw = upper.get(f"JOB_FRAMEWORK_{name.upper()}")
        values[name] = raw if raw is not None and raw.strip() else None
    return Settings.model_validate(values)


def load_env(repo: Path, *, env_file: str | Path | None = None, environ: Mapping[str, str] | None = None, required: bool = False) -> dict[str, str]:
    """Load `.env` (or `env_file`) under `environ` (default `os.environ`, which always wins) without mutating `os.environ`."""
    merged, _ = environments.load_env_file(env_file, base_dir=repo, environ=environ, required=required)
    return merged


def resolve_environ(environment: environments.Environment | None, environ: Mapping[str, str] | None = None) -> Mapping[str, str] | None:
    """Wrap `environ` with `environment.keyvault` when configured and desktop opt-in is active."""
    if environment is None or environment.keyvault is None or isinstance(environ, KeyVaultEnviron):
        return environ
    return auth.resolve_environ(environment.keyvault.url, secret_map=environment.keyvault.secrets, base=environ)


def read_environment(
    repo: Path, *, location: str | None = None, environment: str | None = None, default: str | None = None, environ: Mapping[str, str] | None = None
) -> environments.Environment | None:
    """The environments file's section the process names, else `default`; None where no file or no section is named."""
    chosen_location, section = environments.resolve_environment_selector(location, environment, environ=environ)
    if chosen_location is None:
        chosen_location = str(repo / ENVIRONMENTS_FILE) if (repo / ENVIRONMENTS_FILE).exists() else environments.discover_default_location()
    if section is None and chosen_location is None:
        return None  # a --fixture run in a repo without an environments file: it reads files alone
    section = section or default
    if section is None:
        return None
    if chosen_location is None:
        msg = f"FI_ENVIRONMENT is {section!r}, and there is no environments file: add {repo / ENVIRONMENTS_FILE}, or set FI_ENVIRONMENTS"
        raise LookupError(msg)
    return environments.read(chosen_location, section, relative_to=repo, environ=environ)


def snapshot_root(repo: Path, environment: environments.Environment | None, *, explicit: str | None = None, local_fallback: bool = True, environ: Mapping[str, str] | None = None) -> Root | None:
    """Where the run saves its snapshot; a relative path is the repo's. None where nothing names one and the run
    may not fall back to the repo's `snapshots/`."""
    effective = resolve_environ(environment, environ)
    configured = read_settings(effective).snapshot_root
    fallback = str(repo / "snapshots") if local_fallback else None
    if environment is not None:
        found = environment.resolved_snapshot_root(explicit=explicit, env_var_value=configured, fallback=fallback, environ=effective)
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
