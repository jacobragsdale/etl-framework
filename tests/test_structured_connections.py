"""Structured SQL Server connections, a `write` block that inherits its database's target, `trellis` source tables read
verbatim, and a manifest that gives a read-only job no write credentials."""

from pathlib import Path
from typing import cast

import pytest
from builders import Price

import etl_framework as etl
from etl_framework import environments, manifest
from etl_framework.databases import MssqlDatabase, OracleDatabase
from etl_framework.databases.mssql import target_of
from etl_framework.job import Job
from etl_framework.settings import GivenSettings, MssqlSettings, OracleSettings, Settings
from etl_framework.sources.http import HttpSourceConfig

SECURE = "Encrypt=yes;TrustServerCertificate=no"

WAREHOUSE = """
[environments.prod.sources.warehouse]
kind = "mssql"
server = "sql.contoso.com"
database = "warehouse"
port = 1433
options = { ApplicationName = "pricing-etl" }
timeout_s = 300
max_rows = 5000000

[environments.prod.sources.warehouse.write]
user = "etl_writer"
password = "${WAREHOUSE_RW_PWD}"
ledger = "etl.publishes"
"""


def _env(tmp_path: Path, text: str) -> environments.Environment:
    file = tmp_path / "environments.toml"
    file.write_text(text, encoding="utf-8")
    return environments.read(str(file), "prod")


def _mssql(runtime: environments.RuntimeEnvironment, name: str) -> MssqlSettings:
    database = runtime.database(name)
    assert isinstance(database, MssqlDatabase)
    return database.settings


def _secret(settings: MssqlSettings, *, write: bool = False) -> str:
    if write:
        assert settings.write is not None
        return settings.write.connection_string.get_secret_value()
    return settings.connection_string.get_secret_value()


def test_a_structured_source_and_its_write_block_build_secure_connection_strings(tmp_path: Path) -> None:
    env = _env(tmp_path, WAREHOUSE)

    with environments.RuntimeEnvironment(env, environ={"WAREHOUSE_RW_PWD": "s3cret;}"}) as runtime:
        settings = _mssql(runtime, "warehouse")

    assert _secret(settings) == f"Server=sql.contoso.com,1433;Database=warehouse;Authentication=ActiveDirectoryDefault;{SECURE};ApplicationName=pricing-etl"
    assert _secret(settings, write=True) == f"Server=sql.contoso.com,1433;Database=warehouse;UID=etl_writer;PWD={{s3cret;}}}}}};{SECURE};ApplicationName=pricing-etl"
    assert settings.write is not None
    assert settings.write.ledger == "etl.publishes"
    assert settings.isolation == "snapshot"


def test_a_write_block_may_override_what_it_inherits_but_never_inherits_a_login() -> None:
    settings = MssqlSettings.model_validate(
        {
            "kind": "mssql",
            "server": "sql.contoso.com",
            "database": "warehouse",
            "user": "reader",
            "password": "read-pwd",
            "timeout_s": 60,
            "max_rows": 10,
            "write": {"database": "warehouse_stage", "auth": "entra", "ledger": "etl.publishes"},
        }
    )

    assert _secret(settings) == f"Server=sql.contoso.com;Database=warehouse;UID=reader;PWD=read-pwd;{SECURE}"
    assert _secret(settings, write=True) == f"Server=sql.contoso.com;Database=warehouse_stage;Authentication=ActiveDirectoryDefault;{SECURE}"


def test_a_write_block_with_only_a_ledger_connects_as_its_database() -> None:
    settings = MssqlSettings.model_validate(
        {"kind": "mssql", "server": "sql.contoso.com", "database": "warehouse", "auth": "integrated", "timeout_s": 60, "max_rows": 10, "write": {"ledger": "etl.publishes"}}
    )

    assert _secret(settings, write=True) == _secret(settings) == f"Server=sql.contoso.com;Database=warehouse;Trusted_Connection=yes;{SECURE}"


def test_without_auth_user_or_password_the_login_is_entra_default() -> None:
    settings = MssqlSettings.model_validate({"kind": "mssql", "server": "sql.contoso.com", "database": "warehouse", "timeout_s": 60, "max_rows": 10})

    assert _secret(settings) == f"Server=sql.contoso.com;Database=warehouse;Authentication=ActiveDirectoryDefault;{SECURE}"
    assert settings.write is None


def test_structured_fields_come_from_etl_databases_variables_too(monkeypatch: pytest.MonkeyPatch) -> None:
    for name, value in {
        "KIND": "mssql",
        "SERVER": "sql.contoso.com",
        "DATABASE": "warehouse",
        "PORT": "1433",
        "TRUST_SERVER_CERTIFICATE": "false",
        "TIMEOUT_S": "60",
        "MAX_ROWS": "10",
        "WRITE__USER": "etl_writer",
        "WRITE__PASSWORD": "rw-pwd",
        "WRITE__LEDGER": "etl.publishes",
    }.items():
        monkeypatch.setenv(f"ETL_DATABASES__WAREHOUSE__{name}", value)

    settings = Settings().database("warehouse")

    assert isinstance(settings, MssqlSettings)
    assert _secret(settings) == f"Server=sql.contoso.com,1433;Database=warehouse;Authentication=ActiveDirectoryDefault;{SECURE}"
    assert _secret(settings, write=True) == f"Server=sql.contoso.com,1433;Database=warehouse;UID=etl_writer;PWD=rw-pwd;{SECURE}"


def test_a_raw_connection_string_still_works_and_its_write_block_keeps_its_own() -> None:
    raw = "Server=legacy.contoso.com;Database=warehouse;Authentication=ActiveDirectoryDefault;Encrypt=yes"
    settings = GivenSettings(
        databases={"warehouse": {"kind": "mssql", "connection_string": raw, "timeout_s": 60, "max_rows": 10, "write": {"connection_string": raw + ";UID=w", "ledger": "etl.publishes"}}}
    ).database("warehouse")

    assert isinstance(settings, MssqlSettings)
    assert _secret(settings) == raw
    assert _secret(settings, write=True) == raw + ";UID=w"
    assert target_of(raw) == "legacy.contoso.com, database warehouse"


def test_a_structured_write_block_inherits_nothing_from_a_raw_connection_string() -> None:
    with pytest.raises(ValueError, match="server and database"):
        MssqlSettings.model_validate({"kind": "mssql", "connection_string": "Server=a;Database=b", "timeout_s": 60, "max_rows": 10, "write": {"user": "w", "password": "p", "ledger": "etl.publishes"}})


@pytest.mark.parametrize(
    ("table", "message"),
    [
        ({"connection_string": "Server=a;Database=b", "server": "a"}, "both connection_string"),
        ({"server": "a"}, "server and database"),
        ({}, "server and database"),
        ({"server": "a", "database": "b", "auth": "kerberos"}, "auth must be one of"),
        ({"server": "a", "database": "b", "options": {"PWD": "x"}}, "would override"),
        ({"server": 1, "database": "b"}, "server must be a string"),
        ({"server": "a", "database": "b", "serverr": "c"}, "Extra inputs are not permitted"),
    ],
)
def test_a_bad_table_fails_validation_cleanly(table: dict[str, object], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        MssqlSettings.model_validate({"kind": "mssql", "timeout_s": 60, "max_rows": 10, **table})


def test_a_failed_validation_never_prints_the_password(tmp_path: Path) -> None:
    env = _env(tmp_path, WAREHOUSE.replace('ledger = "etl.publishes"', 'ledger = "not a ledger!"'))

    with environments.RuntimeEnvironment(env, environ={"WAREHOUSE_RW_PWD": "do-not-print"}) as runtime, pytest.raises(ValueError, match="ledger") as raised:
        runtime.database("warehouse")

    assert "do-not-print" not in str(raised.value)


def test_trellis_style_source_tables_load_verbatim(tmp_path: Path) -> None:
    env = _env(
        tmp_path,
        """
[environments.prod.sources.warehouse]
kind = "mssql"
server = "sql.contoso.com"
database = "warehouse"
max_concurrent = 8
timeout_s = 120
max_rows = 1000000

[environments.prod.sources.risk]
kind = "oracle"
dsn = "risk.contoso.com:1521/RISK"
user = "reader"
password = "${RISK_PWD}"
max_concurrent = 2
timeout_s = 120
max_rows = 1000000

[environments.prod.sources.vendor]
kind = "http"
url = "https://api.contoso.com"
max_concurrent = 4
""",
    )

    with environments.RuntimeEnvironment(env, environ={"RISK_PWD": "pwd"}) as runtime:
        warehouse = _mssql(runtime, "warehouse")
        risk = runtime.database("risk")
        runtime.http_source("vendor")

    assert warehouse.isolation == "snapshot"
    assert warehouse.max_concurrent == 8
    assert isinstance(risk, OracleDatabase)
    assert (risk.settings.isolation, risk.settings.mode, risk.settings.max_concurrent) == ("read_only", "thin", 2)
    assert HttpSourceConfig.model_validate({"url": "https://api.contoso.com", "max_concurrent": 4}).max_concurrent == 4
    assert OracleSettings.model_validate({"kind": "oracle", "dsn": "d", "user": "u", "password": "p", "timeout_s": 1, "max_rows": 1}).max_concurrent is None


def test_target_of_names_server_and_database_never_the_login() -> None:
    assert target_of("Server={sql.contoso.com,1433};Database=warehouse;UID=w;PWD=secret") == "sql.contoso.com,1433, database warehouse"
    assert target_of("UID=w;PWD=secret") == "<unknown>, database <unknown>"


def _job(tmp_path: Path, name: str, *, writes: bool) -> Job:
    class Inputs(etl.Inputs):
        prices = etl.Query(Price, database="warehouse", sql="sql/prices.sql", empty="allow")

    class Writes(etl.Outputs):
        prices = etl.Table(Price, database="warehouse", table="prices", key=("day", "security_id"), write=etl.Upsert())

    class Exports(etl.Outputs):
        prices = etl.FileSink(Price, path="prices.parquet", destination="lake")

    outputs = Writes if writes else Exports
    return Job(name, f"tests.{name}", etl.Params, Inputs, outputs, lambda i, _: outputs(prices=i.prices), None, tmp_path)


def test_a_read_only_job_is_never_given_its_databases_write_credentials(tmp_path: Path) -> None:
    env = _env(tmp_path, WAREHOUSE + '\n[environments.prod.destinations.lake]\nkind = "file"\nroot = "${LAKE_ROOT}"\n')

    built = manifest.build_manifest([_job(tmp_path, "reader", writes=False), _job(tmp_path, "writer", writes=True)], env=env)

    reader, writer = cast("list[dict[str, object]]", built["jobs"])
    assert reader["name"] == "reader"
    assert reader["required_env_vars"] == ["ETL_ENVIRONMENT", "ETL_ENVIRONMENTS", "ETL_SNAPSHOT_ROOT", "LAKE_ROOT"]
    assert reader["required_secrets"] == []
    assert writer["name"] == "writer"
    assert writer["required_secrets"] == ["WAREHOUSE_RW_PWD"]


def test_a_read_only_pod_opens_a_source_when_its_write_secret_is_unset(tmp_path: Path) -> None:
    env = _env(tmp_path, WAREHOUSE)

    with environments.RuntimeEnvironment(env, environ={}) as runtime:
        db = runtime.database("warehouse")

    assert isinstance(db, MssqlDatabase)
    assert not db.writable
    assert db.settings.write is None
