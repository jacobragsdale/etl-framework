import subprocess
import sys
from datetime import time
from pathlib import Path
from typing import cast

import pytest

import etl_framework as etl
from etl_framework import environments, manifest, meta, new
from etl_framework.settings import Settings

_SECTION = """
[environments.prod.sources.warehouse]
kind = "oracle"
dsn = "${ORACLE_DSN}"
user = "reader"
password = "${ORACLE_PWD}"
mode = "thin"
isolation = "read_only"
timeout_s = 60
max_rows = 100

[environments.prod.destinations.legacy]
kind = "mssql-table"
connection_string = "${LEGACY_CONNECTION_STRING}"
"""


def _toml(tmp_path: Path, body: str, name: str = "environments.toml") -> Path:
    path = tmp_path / name
    path.write_text(body, encoding="utf-8")
    return path


@pytest.mark.parametrize(("value", "key"), [("${ORACLE_PWD}", "password"), ("${ORACLE_DSN}", "dsn"), ("${FOO}", "anything"), ("${FOO}", "")])
def test_a_variable_not_proven_safe_is_a_secret(value: str, key: str) -> None:
    env_vars, secrets = environments.extract_env_vars({key: value} if key else value)
    assert env_vars == set()
    assert secrets == {value[2:-1]}


def test_a_variable_proven_safe_by_its_name_or_key_is_a_configmap_value() -> None:
    env_vars, secrets = environments.extract_env_vars({"host": "${WAREHOUSE_HOST}", "root": "${EXPORT_DIR}", "token": "${API_TOKEN}"})
    assert env_vars == {"WAREHOUSE_HOST", "EXPORT_DIR"}
    assert secrets == {"API_TOKEN"}


def test_the_unified_keys_and_kinds_read_and_an_unknown_section_key_is_refused(tmp_path: Path) -> None:
    good = _toml(tmp_path, f'[environments.prod]\nsnapshot_root = "/runs"\ndata = ["mock"]\nprovider = "fixture"\n\n[environments.prod.providers]\n{_SECTION}')
    env = environments.read(str(good), "prod")
    assert env.destinations["legacy"]["kind"] == "mssql-table"
    assert env.sources["warehouse"]["dsn"] == "${ORACLE_DSN}"

    typo = _toml(tmp_path, '[environments.prod]\nsnapshot_root = "/runs"\nsourcse = {}\n', "typo.toml")
    with pytest.raises(ValueError, match=r"unknown keys \['sourcse'\]"):
        environments.read(str(typo), "prod")


def test_fi_environments_overrides_etl_environments_and_fi_environment_fills_in(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ETL_ENVIRONMENTS", "etl.toml")
    monkeypatch.setenv("FI_ENVIRONMENTS", "fi.toml")
    monkeypatch.delenv("ETL_ENVIRONMENT", raising=False)
    monkeypatch.setenv("FI_ENVIRONMENT", "qa")
    assert environments.locate() == ("fi.toml", "qa")
    assert environments.locate("given.toml", "dev") == ("given.toml", "dev")
    settings = Settings()
    assert (settings.environments, settings.environment) == ("fi.toml", "qa")

    monkeypatch.setenv("ETL_ENVIRONMENT", "prod")
    monkeypatch.delenv("FI_ENVIRONMENTS")
    assert environments.locate() == ("etl.toml", "prod")
    settings = Settings()
    assert (settings.environments, settings.environment) == ("etl.toml", "prod")


def test_etl_manifest_reads_the_environments_file_fi_environments_names(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = _toml(tmp_path, '[environments.prod]\nsnapshot_root = "${ETL_SNAPSHOT_ROOT}"\n\n[environments.prod.sources.source]\nkind = "mssql"\nconnection_string = "${SOURCE_DSN}"\n')
    monkeypatch.delenv("ETL_ENVIRONMENTS", raising=False)
    monkeypatch.delenv("ETL_ENVIRONMENT", raising=False)
    monkeypatch.setenv("FI_ENVIRONMENTS", str(path))
    monkeypatch.setenv("FI_ENVIRONMENT", "prod")
    data = manifest.export_manifest(["etl_framework.example.job"])
    assert data["environment"] == "prod"
    jobs = cast("list[dict[str, list[str]]]", data["jobs"])
    assert "SOURCE_DSN" in jobs[0]["required_secrets"]


def test_meta_keeps_its_constructors_on_the_shared_specs() -> None:
    owner = etl.Owner(team="Contoso Quant", primary="ops", slack="#contoso-etl")
    assert owner.label() == "Contoso Quant (ops)"
    assert etl.Sla(deadline="07:30").deadline == time(7, 30)
    assert etl.Sla(deadline=time(7, 30)).to_spec().deadline == "07:30:00"
    with pytest.raises(ValueError, match="IANA time zone"):
        etl.Sla(deadline="07:30", timezone="Mars/Olympus")
    with pytest.raises(ValueError, match="impact must not be empty"):
        etl.Runbook(impact=" ")
    job_meta = etl.Meta(owner=owner, tier="critical", runbook=etl.Runbook(impact="Late prices."), sla=etl.Sla(deadline=time(7, 30)))
    summary = meta.summary(job_meta)
    assert summary is not None
    assert summary["sla"] == {"deadline": "07:30:00", "timezone": "America/New_York", "warn_before_minutes": 15}


def test_a_new_repo_takes_its_index_from_etl_package_index_and_writes_lf(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ETL_PACKAGE_INDEX", "https://pkgs.contoso.example/simple/")
    repo = new.repo(tmp_path / "pricing-etl", "prices", index=None, framework_path=None, install=False)
    pyproject = (repo / "pyproject.toml").read_bytes()
    assert b'url = "https://pkgs.contoso.example/simple/"' in pyproject
    assert b"github.com" not in pyproject
    assert b"\r\n" not in pyproject


def test_python_dash_m_runs_the_cli() -> None:
    done = subprocess.run([sys.executable, "-m", "etl_framework", "--help"], capture_output=True, text=True, check=False)
    assert done.returncode == 0
    assert "manifest" in done.stdout
