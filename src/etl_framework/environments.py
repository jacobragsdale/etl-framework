"""Unified `environments.toml` configuration (aligned with `trellis` and `fi-data`): named sources, destinations, and
alerting notifiers/routes per environment (`dev`, `qa`, `prod`), with lazy `${VAR}` substitution and pluggable
`package.module:ClassName` adapters.

    [environments.prod.sources.source]
    kind = "mssql"
    connection_string = "${SOURCE_CONNECTION_STRING}"
    isolation = "snapshot"
    timeout_s = 300
    max_rows = 5000000

    [environments.prod.sources.snowflake_dwh]
    kind = "fi_datasets.adapters:SnowflakeSource"
    account = "firm.us-east-1"
    token = "${SNOWFLAKE_TOKEN}"

    [environments.prod.destinations.exports]
    kind = "file"
    root = "abfs://exports@firm.dfs.core.windows.net/daily"

`${VAR}` is substituted lazily only when a source, destination, or notifier is actually opened, so unused secrets need
not exist in a pod. `extract_env_vars` inspects `${VAR}` references statically without resolving them so `etl manifest`
emits exact Kustomize ConfigMap and Secret requirements."""

import importlib
import importlib.resources
import os
import re
import tomllib
from collections.abc import Mapping
from contextlib import AbstractContextManager, ExitStack, nullcontext
from dataclasses import dataclass, field
from pathlib import Path
from typing import Self, cast

from pydantic import SecretStr, ValidationError

from etl_framework.alerts import AlertPolicy, AlertRoute, AlertRouter, EmailNotifier, Notifier, SlackNotifier
from etl_framework.databases import Database, MssqlDatabase, OracleDatabase
from etl_framework.settings import MssqlSettings, OracleSettings
from etl_framework.sources.http import HttpSource, HttpSourceConfig, build_client

_VARIABLE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
_SOURCE_KINDS = frozenset({"mssql", "oracle", "file", "http"})
_DEST_KINDS = frozenset({"file", "http", "mssql", "oracle"})
_NOTIFIER_KINDS = frozenset({"slack", "email"})
_SECRET_HINTS = ("SECRET", "PASSWORD", "PWD", "TOKEN", "KEY", "WEBHOOK", "CONNECTION_STRING", "AUTH", "CREDENTIAL")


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


def read(location: str, environment: str, *, relative_to: Path | None = None) -> Environment:
    """Read section `environment` from `location` (a filesystem path or `package:file.toml`)."""
    text, where = _text(location, relative_to)
    try:
        parsed: object = tomllib.loads(text)
    except tomllib.TOMLDecodeError as error:
        msg = f"{where} is not valid TOML: {error}"
        raise ValueError(msg) from error
    if not isinstance(parsed, dict):
        msg = f"{where}: top-level TOML must be a table"
        raise TypeError(msg)
    environments = parsed.get("environments", {})
    if not isinstance(environments, dict) or environment not in environments:
        available = sorted(str(k) for k in environments) if isinstance(environments, dict) else []
        msg = f"{where} has no environment {environment!r}: it has {available or 'none'}; set ETL_ENVIRONMENT to one of them"
        raise LookupError(msg)
    section = environments[environment]
    if not isinstance(section, dict):
        msg = f"{where} [environments.{environment}] must be a table"
        raise TypeError(msg)

    raw_snapshot = section.get("snapshot_root")
    if raw_snapshot is not None and not isinstance(raw_snapshot, str):
        msg = f"{where} [environments.{environment}] snapshot_root must be a string"
        raise TypeError(msg)

    sources = _read_named_tables(section.get("sources", {}), where=f"{where} [environments.{environment}.sources]", allowed=_SOURCE_KINDS)
    destinations = _read_named_tables(section.get("destinations", {}), where=f"{where} [environments.{environment}.destinations]", allowed=_DEST_KINDS)
    raw_alerting = section.get("alerting", {})
    if not isinstance(raw_alerting, dict):
        msg = f"{where} [environments.{environment}.alerting] must be a table"
        raise TypeError(msg)
    alerting = {str(k): v for k, v in raw_alerting.items()}
    return Environment(name=environment, file=where, snapshot_root=raw_snapshot, sources=sources, destinations=destinations, alerting=alerting)


def _read_named_tables(raw: object, *, where: str, allowed: frozenset[str]) -> dict[str, dict[str, object]]:
    if not isinstance(raw, dict):
        msg = f"{where} must be a table"
        raise TypeError(msg)
    result: dict[str, dict[str, object]] = {}
    for name, definition in raw.items():
        if not isinstance(definition, dict):
            msg = f"{where}.{name}: must be a table with a string 'kind'"
            raise TypeError(msg)
        entry = {str(k): v for k, v in definition.items()}
        kind = entry.get("kind")
        if not isinstance(kind, str):
            msg = f"{where}.{name}: must be a table with a string 'kind'"
            raise TypeError(msg)
        if kind not in allowed and ":" not in kind:
            msg = f"{where}.{name}: kind {kind!r} is none of {sorted(allowed)}, nor an adapter class as package.module:ClassName"
            raise ValueError(msg)
        result[str(name)] = entry
    return result


def _text(location: str, relative_to: Path | None) -> tuple[str, str]:
    package, colon, resource = location.partition(":")
    if colon and resource and not Path(location).drive and "/" not in package and "\\" not in package:
        try:
            return importlib.resources.files(package).joinpath(resource).read_text(encoding="utf-8"), location
        except (ModuleNotFoundError, FileNotFoundError) as error:
            msg = f"ETL_ENVIRONMENTS={location}: there is no {resource} in package {package}: is it installed?"
            raise FileNotFoundError(msg) from error
    path = Path(location)
    if not path.is_absolute() and relative_to is not None:
        path = relative_to / path
    if not path.exists():
        msg = f"ETL_ENVIRONMENTS={location}: there is no {path}"
        raise FileNotFoundError(msg)
    return path.read_text(encoding="utf-8"), str(path)


def substitute(value: object, *, where: str, environ: Mapping[str, str] | None = None) -> object:
    """Replace `${VAR}` in strings lazily from `environ` (default `os.environ`); missing variables raise `LookupError`."""
    env = os.environ if environ is None else environ
    if isinstance(value, str):

        def replace_var(found: re.Match[str]) -> str:
            var_name = found.group(1)
            if var_name not in env:
                msg = f"{where} needs ${{{var_name}}}, which is not set in the environment"
                raise LookupError(msg)
            return env[var_name]

        return _VARIABLE.sub(replace_var, value)
    if isinstance(value, Mapping):
        return {str(k): substitute(v, where=where, environ=env) for k, v in value.items()}
    if isinstance(value, list):
        return [substitute(item, where=where, environ=env) for item in value]
    return value


def extract_env_vars(value: object) -> tuple[set[str], set[str]]:
    """Statically inspect a config tree for `${VAR}` references without resolving them.
    Returns `(env_vars, secret_vars)` partitioned by key/variable naming hints."""
    env_vars: set[str] = set()
    secret_vars: set[str] = set()

    def walk(node: object, *, key_path: str = "") -> None:
        if isinstance(node, str):
            for match in _VARIABLE.finditer(node):
                var = match.group(1)
                if _is_secret(var, key_path):
                    secret_vars.add(var)
                else:
                    env_vars.add(var)
        elif isinstance(node, Mapping):
            for k, v in node.items():
                walk(v, key_path=f"{key_path}.{k}" if key_path else str(k))
        elif isinstance(node, list):
            for item in node:
                walk(item, key_path=key_path)

    walk(value)
    return env_vars, secret_vars


def _is_secret(var_name: str, key_path: str) -> bool:
    upper_var = var_name.upper()
    upper_key = key_path.upper()
    return any(hint in upper_var or hint in upper_key for hint in _SECRET_HINTS)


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
        values = cast("dict[str, object]", substitute(raw, where=where, environ=self._environ))
        kind = str(values["kind"])
        try:
            if kind == "mssql":
                db: Database = MssqlDatabase(name, MssqlSettings.model_validate(values))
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
