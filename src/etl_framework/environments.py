"""Unified `environments.toml` configuration (aligned with `trellis` and `fi-data`): named sources, destinations, and
alerting notifiers/routes per environment (`dev`, `qa`, `prod`), with lazy `${VAR}` substitution and pluggable
`package.module:ClassName` adapters. An `mssql` source is either structured fields, from which
`fi_job_contract.connections` builds an `Encrypt=yes;TrustServerCertificate=no` connection string (its `write` block
inheriting the target and TLS settings), or a legacy raw `connection_string`; `MssqlSettings` resolves both.

    [environments.prod.sources.warehouse]
    kind = "mssql"
    server = "sql.contoso.com"
    database = "warehouse"
    timeout_s = 300
    max_rows = 5000000

    [environments.prod.sources.warehouse.write]
    user = "etl_writer"
    password = "${WAREHOUSE_RW_PWD}"
    ledger = "etl.publishes"

    [environments.prod.sources.snowflake_dwh]
    kind = "fi_datasets.adapters:SnowflakeSource"
    account = "firm.us-east-1"
    token = "${SNOWFLAKE_TOKEN}"

    [environments.prod.destinations.exports]
    kind = "file"
    root = "abfs://exports@firm.dfs.core.windows.net/daily"

The reader, `${VAR}` substitution and secret classification are `fi_job_contract.environments` and
`fi_job_contract.env_secrets`, shared with `trellis`: a section with an unknown key is refused, and `FI_ENVIRONMENTS`
overrides `ETL_ENVIRONMENTS`. `${VAR}` is substituted lazily only when a source, destination, or notifier is actually
opened, so unused secrets need not exist in a pod. `extract_env_vars` inspects `${VAR}` references statically without
resolving them so `etl manifest` emits exact Kustomize ConfigMap and Secret requirements; it fails closed, so a
variable it cannot prove safe is a Secret."""

import importlib
import os
from collections.abc import Mapping
from contextlib import AbstractContextManager, ExitStack, nullcontext, suppress
from dataclasses import dataclass, field
from pathlib import Path
from typing import Self, cast

from fi_job_contract.env_secrets import extract_env_vars
from fi_job_contract.environments import FI_ENVIRONMENT_ENV, read_environment_section, resolve_environments_location, substitute_env_vars
from pydantic import SecretStr, ValidationError

from etl_framework.alerts import AlertPolicy, AlertRoute, AlertRouter, EmailNotifier, Notifier, SlackNotifier
from etl_framework.databases import Database, MssqlDatabase, OracleDatabase
from etl_framework.settings import MssqlSettings, OracleSettings
from etl_framework.sources.http import HttpSource, HttpSourceConfig, build_client

ETL_ENVIRONMENTS_ENV = "ETL_ENVIRONMENTS"
ETL_ENVIRONMENT_ENV = "ETL_ENVIRONMENT"
_NOTIFIER_KINDS = frozenset({"slack", "email"})
_MSSQL_KINDS = frozenset({"mssql", "mssql-table"})
"""`mssql-table` is the legacy `trellis` spelling of `mssql`, accepted so one `environments.toml` serves both."""

substitute = substitute_env_vars
"""Replace `${VAR}` in strings lazily from `environ` (default `os.environ`); a missing variable raises `LookupError`."""

__all__ = ["Environment", "RuntimeEnvironment", "extract_env_vars", "locate", "open_adapter", "read", "substitute"]


@dataclass(frozen=True)
class Environment:
    """One named section of an `environments.toml` file, with `${VAR}` still unsubstituted."""

    name: str
    file: str
    snapshot_root: str | None = None
    sources: dict[str, dict[str, object]] = field(default_factory=dict)
    destinations: dict[str, dict[str, object]] = field(default_factory=dict)
    alerting: dict[str, object] = field(default_factory=dict)

    def resolved_snapshot_root(self) -> str | None:
        if self.snapshot_root is None:
            return None
        return str(substitute(self.snapshot_root, where=f"{self.file} [environments.{self.name}] snapshot_root"))


def locate(location: str | None = None, environment: str | None = None, *, environ: Mapping[str, str] | None = None) -> tuple[str | None, str | None]:
    """The environments file and section to use: each as given, else from the environment. The file is
    `FI_ENVIRONMENTS` (a ConfigMap override) before `ETL_ENVIRONMENTS`; the section is `ETL_ENVIRONMENT`, else
    `FI_ENVIRONMENT`. Empty values count as unset."""
    env = os.environ if environ is None else environ
    found = resolve_environments_location(location, env_var_names=(ETL_ENVIRONMENTS_ENV,), environ=env)
    if environment is None or not environment.strip():
        environment = next((value.strip() for name in (ETL_ENVIRONMENT_ENV, FI_ENVIRONMENT_ENV) if (value := env.get(name)) is not None and value.strip()), None)
    return found, environment


def read(location: str, environment: str, *, relative_to: Path | None = None) -> Environment:
    """Read section `environment` from `location` (a filesystem path or `package:file.toml`).

    The section may hold only the keys `etl-framework` and `trellis` share (`snapshot_root`, `sources`,
    `destinations`, `alerting`, `data`, `provider`, `providers`): any other, such as a misspelled one, raises
    `ValueError`. `etl-framework` uses the first four."""
    raw = read_environment_section(location, environment, relative_to=relative_to, label=ETL_ENVIRONMENTS_ENV, env_var_hint=ETL_ENVIRONMENT_ENV)
    return Environment(
        name=raw.name,
        file=raw.file,
        snapshot_root=raw.snapshot_root,
        sources={name: dict(entry) for name, entry in raw.sources.items()},
        destinations={name: dict(entry) for name, entry in raw.destinations.items()},
        alerting=dict(raw.alerting),
    )


def open_adapter(kind: str, config: dict[str, object], *, where: str) -> AbstractContextManager[object]:
    """Load a pluggable adapter `package.module:ClassName` and enter `ClassName.open(config)`."""
    module_name, _, attr_name = kind.partition(":")
    try:
        adapter_cls: object = getattr(importlib.import_module(module_name), attr_name)
    except (ImportError, AttributeError) as error:
        msg = f"{where}: kind {kind!r} names no adapter class: {error}"
        raise LookupError(msg) from error
    opener = getattr(adapter_cls, "open", None)
    if not callable(opener):
        msg = f"{where}: {kind} has no open(config) context manager"
        raise TypeError(msg)
    return cast("AbstractContextManager[object]", opener(config))


class RuntimeEnvironment:
    """Lazily opens databases, HTTP sources, file roots, destinations, custom adapters, and alerting from `Environment`."""

    def __init__(self, env: Environment, *, environ: Mapping[str, str] | None = None) -> None:
        self.env = env
        self._environ = environ
        self._stack = ExitStack()
        self._databases: dict[str, Database] = {}
        self._http_sources: dict[str, HttpSource] = {}
        self._adapters: dict[str, object] = {}

    def has_source(self, name: str) -> bool:
        return name in self.env.sources

    def has_destination(self, name: str) -> bool:
        return name in self.env.destinations or name in self.env.sources

    def database(self, name: str) -> Database:
        if name in self._databases:
            return self._databases[name]
        raw = self.env.sources.get(name) or self.env.destinations.get(name)
        if raw is None:
            msg = f"source or destination {name!r} is not defined in {self.env.file} [environments.{self.env.name}]"
            raise LookupError(msg)
        where = f"{self.env.file} [environments.{self.env.name}.sources.{name}]"
        if name in self.env.sources and "write" in raw:
            base = {k: v for k, v in raw.items() if k != "write"}
            values = cast("dict[str, object]", substitute(base, where=where, environ=self._environ))
            with suppress(LookupError):
                values["write"] = substitute(raw["write"], where=f"{where}.write", environ=self._environ)
        else:
            values = cast("dict[str, object]", substitute(raw, where=where, environ=self._environ))
        kind = str(values["kind"])
        try:
            if kind in _MSSQL_KINDS:
                db: Database = MssqlDatabase(name, MssqlSettings.model_validate({**values, "kind": "mssql"}))
            elif kind == "oracle":
                db = OracleDatabase(name, OracleSettings.model_validate(values))
            elif ":" in kind:
                db = cast("Database", self._stack.enter_context(open_adapter(kind, values, where=where)))
            else:
                msg = f"{where}: kind {kind!r} is not a SQL database"
                raise TypeError(msg)
        except ValidationError as error:
            msg = f"{where}: {error}"
            raise ValueError(msg) from None
        self._databases[name] = db
        return db

    def http_source(self, name: str) -> HttpSource:
        if name in self._http_sources:
            return self._http_sources[name]
        raw = self.env.sources.get(name)
        if raw is None:
            msg = f"HTTP source {name!r} is not defined in {self.env.file} [environments.{self.env.name}.sources]"
            raise LookupError(msg)
        where = f"{self.env.file} [environments.{self.env.name}.sources.{name}]"
        values = cast("dict[str, object]", substitute(raw, where=where, environ=self._environ))
        kind = str(values["kind"])
        if ":" in kind:
            opened = self._stack.enter_context(open_adapter(kind, values, where=where))
            self._adapters[name] = opened
            return cast("HttpSource", opened)
        try:
            config = HttpSourceConfig.model_validate(values)
        except ValidationError as error:
            msg = f"{where}: {error}"
            raise ValueError(msg) from None
        client = self._stack.enter_context(build_client(config))
        source = HttpSource(name=name, client=client, max_rows=config.max_rows, timeout_s=config.timeout_s)
        self._http_sources[name] = source
        return source

    def file_root(self, name: str, *, for_destination: bool = False) -> str:
        table = self.env.destinations if for_destination else self.env.sources
        raw = table.get(name)
        if raw is None:
            section = "destinations" if for_destination else "sources"
            msg = f"file {section[:-1]} {name!r} is not defined in {self.env.file} [environments.{self.env.name}.{section}]"
            raise LookupError(msg)
        where = f"{self.env.file} [environments.{self.env.name}.{'destinations' if for_destination else 'sources'}.{name}]"
        values = cast("dict[str, object]", substitute(raw, where=where, environ=self._environ))
        if values.get("kind") != "file" or not isinstance(values.get("root"), str):
            msg = f"{where}: file target must declare kind = 'file' and root = '...'"
            raise ValueError(msg)
        return str(values["root"])

    def http_destination(self, name: str) -> dict[str, object]:
        raw = self.env.destinations.get(name)
        if raw is None:
            msg = f"HTTP destination {name!r} is not defined in {self.env.file} [environments.{self.env.name}.destinations]"
            raise LookupError(msg)
        where = f"{self.env.file} [environments.{self.env.name}.destinations.{name}]"
        values = cast("dict[str, object]", substitute(raw, where=where, environ=self._environ))
        if values.get("kind") != "http" or not isinstance(values.get("url"), str):
            msg = f"{where}: HTTP destination must declare kind = 'http' and url = '...'"
            raise ValueError(msg)
        return values

    def alert_router(self) -> AlertRouter | None:
        if not self.env.alerting:
            return None
        where = f"{self.env.file} [environments.{self.env.name}.alerting]"
        raw_notifiers = self.env.alerting.get("notifiers", {})
        if not isinstance(raw_notifiers, dict):
            msg = f"{where}.notifiers must be a table"
            raise TypeError(msg)
        notifiers: dict[str, Notifier] = {}
        for name, definition in raw_notifiers.items():
            if not isinstance(definition, dict):
                msg = f"{where}.notifiers.{name} must be a table"
                raise TypeError(msg)
            values = cast("dict[str, object]", substitute(definition, where=f"{where}.notifiers.{name}", environ=self._environ))
            notifiers[str(name)] = _build_notifier(str(name), values, where=f"{where}.notifiers.{name}")
        raw_routes = self.env.alerting.get("routes", [])
        if not isinstance(raw_routes, list):
            msg = f"{where}.routes must be a list of tables"
            raise TypeError(msg)
        routes = [AlertRoute.model_validate(route) for route in raw_routes]
        raw_policy = self.env.alerting.get("policy", {})
        policy = AlertPolicy.model_validate(raw_policy) if raw_policy else AlertPolicy()
        return AlertRouter(notifiers=notifiers, routes=routes, policy=policy)

    def close(self) -> None:
        self._stack.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()


def _build_notifier(name: str, values: dict[str, object], *, where: str) -> Notifier:
    kind = str(values.get("kind", ""))
    if kind == "slack":
        webhook = values.get("webhook_url")
        if not isinstance(webhook, str):
            msg = f"{where}: slack notifier requires webhook_url"
            raise ValueError(msg)
        default_channel = values.get("default_channel")
        timeout = values.get("timeout_s", 10.0)
        return SlackNotifier(name=name, webhook_url=SecretStr(webhook), default_channel=str(default_channel) if default_channel is not None else None, timeout_s=float(str(timeout)))
    if kind == "email":
        host = values.get("host")
        if not isinstance(host, str):
            msg = f"{where}: email notifier requires host"
            raise ValueError(msg)
        raw_recipients = values.get("recipients", [])
        recipients = tuple(str(addr) for addr in raw_recipients) if isinstance(raw_recipients, list) else ()
        raw_password = values.get("password")
        return EmailNotifier(
            name=name,
            host=host,
            port=int(str(values.get("port", 587))),
            sender=str(values.get("sender", "etl-alerts@localhost")),
            recipients=recipients,
            username=str(values["username"]) if values.get("username") is not None else None,
            password=SecretStr(str(raw_password)) if raw_password is not None else None,
            use_tls=bool(values.get("use_tls", True)),
            timeout_s=float(str(values.get("timeout_s", 10.0))),
        )
    if ":" in kind:
        return cast("Notifier", nullcontext(open_adapter(kind, values, where=where)).__enter__())
    msg = f"{where}: notifier kind {kind!r} is none of {sorted(_NOTIFIER_KINDS)}"
    raise ValueError(msg)
