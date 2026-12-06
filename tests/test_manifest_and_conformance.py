import json
from datetime import time
from pathlib import Path
from typing import cast

import pytest
from builders import Price, params_file, prices

import etl_framework as etl
from etl_framework import cli, manifest
from etl_framework.job import Job
from etl_framework.storage import Root
from etl_framework.testing import ContractError, check_idempotency


def test_etl_manifest_emits_deterministic_airflow3_and_kustomize_contract(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = tmp_path / "environments.toml"
    env_file.write_text(
        """
[environments.prod]
snapshot_root = "${ETL_SNAPSHOT_ROOT}"

[environments.prod.sources.source]
kind = "mssql"
connection_string = "${SOURCE_DB_CONNECTION_STRING}"
isolation = "snapshot"
timeout_s = 300
max_rows = 5000000

[environments.prod.sources.warehouse]
kind = "mssql"
connection_string = "${WAREHOUSE_READ_CONNECTION_STRING}"
isolation = "read_committed"
timeout_s = 300
max_rows = 5000000

[environments.prod.sources.warehouse.write]
connection_string = "${WAREHOUSE_WRITE_CONNECTION_STRING}"
ledger = "etl.publishes"

[environments.prod.sources.unused_oracle]
kind = "oracle"
dsn = "${UNUSED_ORACLE_DSN}"
user = "r"
password = "${UNUSED_ORACLE_PASSWORD}"
mode = "thin"
isolation = "read_only"
timeout_s = 60
max_rows = 100

[environments.prod.alerting.notifiers.slack]
kind = "slack"
webhook_url = "${SLACK_WEBHOOK_URL}"
""",
        encoding="utf-8",
    )
    out_file = tmp_path / "jobs-manifest.json"
    code = cli.main(["manifest", "etl_framework.example.job", "--environments", str(env_file), "--environment", "prod", "--image", "acr.firm.internal/pricing-etl:abc123", "--output", str(out_file)])
    assert code == 0
    first_bytes = out_file.read_bytes()

    # Running a second time is byte-for-byte deterministic
    code2 = cli.main(["manifest", "etl_framework.example.job", "--environments", str(env_file), "--environment", "prod", "--image", "acr.firm.internal/pricing-etl:abc123"])
    assert code2 == 0
    stdout_bytes = capsys.readouterr().out.encode("utf-8")
    assert stdout_bytes == first_bytes

    data = json.loads(first_bytes.decode("utf-8"))
    assert data["schema_version"] == "2"
    assert data["contract_version"] == 1
    assert data["framework"] == "etl-framework"
    assert data["environment"] == "prod"
    assert len(data["jobs"]) == 1
    entry = data["jobs"][0]
    assert "airflow" not in entry
    assert entry["consumes"] == []
    assert entry["produces"] == [
        {"name": "warehouse_daily_positions", "uri": "fi://table/warehouse/daily_positions"},
        {"name": "warehouse_account_activity", "uri": "fi://table/warehouse/account_activity"},
    ]
    assert entry["schedule"] == "0 6 * * 1-5"
    assert entry["retry_safe"] is True
    assert entry["compute_profile"] == "small"
    assert entry["image"] == "acr.firm.internal/pricing-etl:abc123"
    assert entry["args"][0] == "run"
    assert entry["partitioning"] == "daily"
    assert entry["date_arg"] == "--as-of"
    assert entry["sources"] == ["source"]
    assert entry["destinations"] == ["warehouse"]
    assert entry["required_env_vars"] == ["ETL_ENVIRONMENT", "ETL_ENVIRONMENTS", "ETL_SNAPSHOT_ROOT"]
    # Unused oracle secrets are NOT pulled into this job's secret list
    assert entry["required_secrets"] == ["SLACK_WEBHOOK_URL", "SOURCE_DB_CONNECTION_STRING", "WAREHOUSE_READ_CONNECTION_STRING", "WAREHOUSE_WRITE_CONNECTION_STRING"]
    assert entry["meta"]["owner"]["slack"] == "#fi-etl-alerts"


def test_python_api_manifest_works_with_non_sql_sinks_and_non_retry_safe_override(tmp_path: Path) -> None:
    class Inputs(etl.Inputs):
        feed = etl.Http(Price, source="vendor_api", path="/v1/prices/{start:%Y-%m-%d}", empty="fail")

    class Outputs(etl.Outputs):
        export = etl.FileSink(Price, path="daily/prices_{start:%Y-%m-%d}.parquet", destination="lake")
        webhook = etl.HttpSink(Price, destination="downstream", path="/ingest", idempotent=False)

    meta = etl.Meta(
        owner=etl.Owner(team="CSC", primary="csc-oncall", slack="#csc-ops"),
        tier="critical",
        sla=etl.Sla(deadline=time(8, 0), timezone="America/New_York"),
        runbook=etl.Runbook(impact="Client statements delayed.", steps=("Check API",)),
    )
    job = Job("csc_prices", "tests.csc_prices", etl.Params, Inputs, Outputs, lambda i, _p: Outputs(export=i.feed, webhook=i.feed), None, tmp_path, meta=meta)
    built = manifest.build_manifest([job])
    jobs_list = cast("list[dict[str, object]]", built["jobs"])
    entry = jobs_list[0]
    assert entry["retry_safe"] is False
    assert entry["produces"] == [{"name": "export", "uri": "fi://file/lake/export"}, {"name": "webhook", "uri": "fi://http/downstream/webhook"}]


def test_conformance_idempotency_checks_file_and_http_sinks_and_catches_nondeterminism(tmp_path: Path) -> None:
    fixture = tmp_path / "fixture"
    fixture.mkdir()
    (fixture / "fixture.json").write_text('{"interval": "2026-11-05..2026-11-06"}', encoding="utf-8")
    (Root.at(fixture) / "prices.parquet").write_frame(prices({"security_id": "S1"}, {"security_id": "S2"}))
    params = params_file(tmp_path)

    class Inputs(etl.Inputs):
        prices = etl.File(Price, path="prices.parquet", empty="fail")

    class Outputs(etl.Outputs):
        parquet_out = etl.FileSink(Price, path="daily_{start:%Y-%m-%d}.parquet", write=etl.Replace())
        http_out = etl.HttpSink(Price, destination="ingest", path="/v1/prices", idempotent=True)

    deterministic = Job("det_job", "tests.det_job", etl.Params, Inputs, Outputs, lambda i, _p: Outputs(parquet_out=i.prices, http_out=i.prices), None, tmp_path)
    check_idempotency(deterministic, fixture, params, tmp_path / "conformance")

    counter = {"n": 0}

    def nondet(i: Inputs, _p: etl.Params) -> Outputs:
        counter["n"] += 1
        df = i.prices.copy()
        df["price"] = df["price"] * counter["n"]
        return Outputs(parquet_out=df, http_out=df)

    flaky = Job("flaky_job", "tests.flaky_job", etl.Params, Inputs, Outputs, nondet, None, tmp_path)
    with pytest.raises(ContractError, match="not deterministic"):
        check_idempotency(flaky, fixture, params, tmp_path / "conformance_fail")
