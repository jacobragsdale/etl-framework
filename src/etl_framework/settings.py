"""Process configuration, read once from `ETL_*` environment variables and nothing else: no job repo holds a connection
string. Each database a job names is configured by that name, as `ETL_DATABASES__WAREHOUSE__KIND=mssql`, with nested
fields under a double underscore. A database without a `WRITE` block can be read, and never written: a laptop with
read-only credentials runs a job, and writes nothing. A job's `main.py` names the settings file it reads, such as
`.env.prod`; the command line reads the process's environment, as `uv run --env-file .env` sets it."""

from collections.abc import Mapping
from pathlib import Path
from typing import Annotated, Literal, override

from fi_job_contract.connections import MSSQL_STRUCTURED_KEYS, resolve_mssql_connection_string
from pydantic import AliasChoices, ConfigDict, Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, PydanticBaseSettingsSource, SettingsConfigDict

from etl_framework.params import Model
from etl_framework.rows import IDENTIFIER
from etl_framework.storage import Root

LEDGER = r"^[A-Za-z_][A-Za-z0-9_$]{0,127}(\.[A-Za-z_][A-Za-z0-9_$]{0,127})?$"


_SECRET_INPUT = ConfigDict(hide_input_in_errors=True)
"""An error would otherwise print the table it failed on, password and all."""


class Limits(Model):
    model_config = _SECRET_INPUT

    timeout_s: Annotated[int, Field(ge=1)]
    """Seconds each statement may take, the login included, though a login never waits more than 30."""
    max_rows: Annotated[int, Field(ge=1)]
    """The most rows a query may return: one that returns more fails, rather than filling the run's memory."""
    max_concurrent: Annotated[int, Field(ge=1)] | None = None
    """Accepted so a `trellis` source table serves both frameworks; `etl-framework` opens one connection per database
    at a time, so it does not use it."""


def _structured_to_connection_string(data: object, *, parent: Mapping[str, object] | None = None) -> object:
    """`data` with its structured MSSQL keys (`server`, `database`, `user`, ...) replaced by the `connection_string`
    `fi_job_contract.connections` builds from them, inheriting the target and TLS settings from `parent`. Any other key
    is left for the model to check, so a misspelled one is still refused."""
    if not isinstance(data, Mapping):
        return data
    return _resolved({str(key): value for key, value in data.items()}, parent=parent)


def _resolved(values: dict[str, object], *, parent: Mapping[str, object] | None) -> dict[str, object]:
    if values.get("connection_string") is not None and not MSSQL_STRUCTURED_KEYS & values.keys():
        return values
    connection = {key: _revealed(value) for key, value in values.items() if key == "connection_string" or key in MSSQL_STRUCTURED_KEYS}
    rest = {key: value for key, value in values.items() if key != "connection_string" and key not in MSSQL_STRUCTURED_KEYS}
    try:
        resolved = resolve_mssql_connection_string(connection, parent=None if parent is None else {key: _revealed(value) for key, value in parent.items()})
    except TypeError as error:  # pydantic reports a ValueError raised here as a validation error, and lets a TypeError through
        raise ValueError(str(error)) from None
    return {**rest, "connection_string": resolved}


def _revealed(value: object) -> object:
    return value.get_secret_value() if isinstance(value, SecretStr) else value


class MssqlWrite(Model):
    model_config = _SECRET_INPUT

    connection_string: SecretStr
    """A login that may insert, update and delete in the job's tables and in the ledger, and nothing else needs. Or,
    instead, the structured `user` and `password` (or `auth`), taking `server`, `database`, `port`, `encrypt`,
    `trust_server_certificate` and `options` from the database's own block unless set here; a block with neither
    connects as the database's read login."""
    ledger: Annotated[str, Field(pattern=LEDGER)]
    """The ledger table, as `etl ddl --ledger --dialect mssql` creates it, such as `etl.publishes`."""

    @model_validator(mode="before")
    @classmethod
    def _structured(cls, data: object) -> object:
        return _structured_to_connection_string(data)


class MssqlSettings(Limits):
    kind: Literal["mssql"]
    connection_string: SecretStr
    """A login that may read, such as `Server=host;Database=db;Authentication=ActiveDirectoryDefault;Encrypt=yes`. Or,
    instead, the structured `server`, `database`, `port`, `auth` (`entra`, the default without a user; `sql`;
    `integrated`), `user`, `password`, `encrypt` (`yes`, the default; `strict`; `no`), `trust_server_certificate`
    (false by default) and `options`, from which `fi_job_contract.connections` builds the string. Never both."""
    isolation: Literal["snapshot", "read_committed", "none"] = "snapshot"
    """How a run's reads from this database see it: `snapshot`, all of them at one moment, which the database must
    allow (`ALTER DATABASE ... SET ALLOW_SNAPSHOT_ISOLATION ON`); `read_committed`, each query at its own; `none`, in
    no transaction at all, which Azure Synapse's serverless SQL pool needs (its dedicated pool needs `read_committed`
    or `none`)."""
    write: MssqlWrite | None = None
    """How a run writes, where this machine may; without it, the database is never written."""

    @model_validator(mode="before")
    @classmethod
    def _structured(cls, data: object) -> object:
        if not isinstance(data, Mapping):
            return data
        values = {str(key): value for key, value in data.items()}
        resolved = _resolved(values, parent=None)
        if isinstance(write := values.get("write"), Mapping):
            resolved["write"] = _structured_to_connection_string(write, parent=values)
        return resolved


class OracleWrite(Model):
    model_config = _SECRET_INPUT

    user: str
    password: SecretStr
    ledger: Annotated[str, Field(pattern=LEDGER)]
    """The ledger table, as `etl ddl --ledger --dialect oracle` creates it, such as `ETL.PUBLISHES`."""


class OracleSettings(Limits):
    kind: Literal["oracle"]
    dsn: str
    """`host:port/service`, or a TNS alias."""
    user: str
    password: SecretStr
    mode: Literal["thin", "thick"] = "thin"
    """`thin` needs no client libraries; `thick` loads Oracle Instant Client, which native network encryption and older
    servers need."""
    isolation: Literal["read_only", "read_committed"] = "read_only"
    """How a run's reads from this database see it: `read_only`, all of them at one moment, which fails on a table
    whose definition changed in the seconds before (ORA-01466; a TRUNCATE counts); `read_committed`, each query at
    its own."""
    client_lib_dir: Path | None = None
    """Thick mode only, where Oracle Instant Client is not on the library path."""
    write: OracleWrite | None = None


type DatabaseSettings = Annotated[MssqlSettings | OracleSettings, Field(discriminator="kind")]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="ETL_",
        env_nested_delimiter="__",
        extra="forbid",
        frozen=True,
        validate_default=True,
        revalidate_instances="always",
        allow_inf_nan=False,
        hide_input_in_errors=True,  # an error would otherwise print every secret beside the field it is missing
        populate_by_name=True,  # `Settings(environments=...)` as well as the variables the aliases name
    )

    environments: str | None = Field(default=None, validation_alias=AliasChoices("FI_ENVIRONMENTS", "ETL_ENVIRONMENTS"))
    """Optional `environments.toml` file (path or `package:file.toml`, aligned with `trellis`) defining named sources,
    destinations and alerting routes with lazy `${VAR}` substitution. `FI_ENVIRONMENTS`, the platform's ConfigMap
    override, wins over `ETL_ENVIRONMENTS`."""
    environment: str | None = Field(default=None, validation_alias=AliasChoices("ETL_ENVIRONMENT", "FI_ENVIRONMENT"))
    """Section of `environments.toml` to use, such as `dev`, `qa` or `prod`: `ETL_ENVIRONMENT`, else `FI_ENVIRONMENT`."""
    snapshot_root: str | None = None
    """Where `etl run` saves its snapshots, and where a replay finds a run by its id: a path, or a URL such as
    `abfs://runs@account.dfs.core.windows.net/etl`. A run from Python saves in its repo's `snapshots/` instead."""
    databases: dict[str, DatabaseSettings] = Field(default_factory=dict)
    """Each database a job reads or writes, by the name its datasets and tables give (env-var alternative to `environments.toml`)."""

    def snapshots(self) -> Root:
        if self.snapshot_root is None:
            msg = "set ETL_SNAPSHOT_ROOT: where etl run saves its snapshots, and where a replay finds a run by its id"
            raise ValueError(msg)
        return Root.at(self.snapshot_root)

    def database(self, name: str) -> MssqlSettings | OracleSettings:
        if not IDENTIFIER.match(name):
            msg = f"database {name!r}: a database's name is lower-case letters, digits and underscores"
            raise ValueError(msg)
        if (found := self.databases.get(name)) is None:
            msg = f"database {name!r} is not configured: set ETL_DATABASES__{name.upper()}__KIND and the rest of its block (see .env.example)"
            raise LookupError(msg)
        return found


class GivenSettings(Settings):
    """Settings from arguments alone, never the environment or a file: a contract test's, which reads no database."""

    @classmethod
    @override
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        return (init_settings,)
