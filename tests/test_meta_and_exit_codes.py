import json
from datetime import UTC, datetime, time
from pathlib import Path

import pytest
from builders import DAY, Price, make_job, params_file, prices
from pydantic import ValidationError

import etl_framework as etl
from etl_framework import cli, meta, runs, snapshots
from etl_framework.errors import EXIT_ERROR, EXIT_INVALID_DATA, EXIT_NOT_READY, EXIT_OK, EXIT_PARTIAL_PUBLISH, EXIT_UNAVAILABLE, EXIT_USAGE, NotReady, Unavailable
from etl_framework.job import Job
from etl_framework.settings import GivenSettings
from etl_framework.storage import Root
from etl_framework.testing import ContractError, check_meta


def _owner() -> etl.Owner:
    return etl.Owner(team="Fixed Income Quant", primary="fi-oncall", backup="fi-backup", slack="#fi-etl", email=("fi@example.com",))


def _runbook(*, steps: tuple[str, ...] = ("Check run.json",)) -> etl.Runbook:
    return etl.Runbook(impact="Morning optimizers lack prices.", upstream="Vendor feed.", steps=steps)


def test_owner_requires_team_primary_and_contact_channel() -> None:
    with pytest.raises(ValidationError, match="at least one alert target"):
        etl.Owner(team="Quant", primary="fi-oncall")
    with pytest.raises(ValidationError, match="team must not be empty"):
        etl.Owner(team="  ", primary="fi-oncall", slack="#alerts")


def test_sla_rejects_unknown_timezone() -> None:
    with pytest.raises(ValidationError, match="IANA time zone"):
        etl.Sla(deadline=time(7, 30), timezone="Mars/Olympus")


def test_derived_produces_combines_outputs_and_explicit_assets() -> None:
    class Outputs(etl.Outputs):
        prices = etl.Table(Price, database="warehouse", table="daily_prices", write=etl.ReplaceWhere(interval="day"))

    job_meta = etl.Meta(owner=_owner(), tier="standard", runbook=_runbook(), produces=("fi://custom/signal", "warehouse_daily_prices"))
    assert meta.derived_produces(Outputs, job_meta) == ("fi://table/warehouse/daily_prices", "fi://custom/signal")


@pytest.mark.parametrize(
    ("write", "override", "expected"),
    [(etl.ReplaceWhere(interval="day"), None, True), (etl.Upsert(), None, True), (etl.Append(), None, False), (etl.ReplaceWhere(interval="day"), False, False), (etl.Append(), True, True)],
)
def test_effective_retry_safe_derives_from_outputs_and_honors_override(write: etl.outputs.FrameWrite, *, override: bool | None, expected: bool) -> None:
    class Outputs(etl.Outputs):
        prices = etl.Table(Price, database="warehouse", table="daily_prices", write=write, key=("day", "security_id"))

    job_meta = etl.Meta(owner=_owner(), tier="standard", runbook=_runbook(), retry_safe=override)
    assert meta.effective_retry_safe(Outputs, job_meta) is expected


def test_check_meta_enforces_completeness_and_critical_tier_rules() -> None:
    bare = make_job(write=etl.ReplaceWhere(interval="day"))
    with pytest.raises(ContractError, match="exports no Meta"):
        check_meta(bare)

    critical_no_sla = Job(
        bare.name, bare.module, bare.params, bare.inputs, bare.outputs, bare.transform, bare.check, bare.directory, meta=etl.Meta(owner=_owner(), tier="critical", runbook=_runbook())
    )
    with pytest.raises(ContractError, match="must declare an sla"):
        check_meta(critical_no_sla)

    critical_no_steps = Job(
        bare.name,
        bare.module,
        bare.params,
        bare.inputs,
        bare.outputs,
        bare.transform,
        bare.check,
        bare.directory,
        meta=etl.Meta(owner=_owner(), tier="critical", sla=etl.Sla(deadline=time(7, 0)), runbook=_runbook(steps=())),
    )
    with pytest.raises(ContractError, match="troubleshooting steps"):
        check_meta(critical_no_steps)

    complete = Job(
        bare.name,
        bare.module,
        bare.params,
        bare.inputs,
        bare.outputs,
        bare.transform,
        bare.check,
        bare.directory,
        meta=etl.Meta(owner=_owner(), tier="critical", sla=etl.Sla(deadline=time(7, 0)), runbook=_runbook()),
    )
    check_meta(complete)


def test_older_run_record_without_meta_or_exit_code_still_loads() -> None:
    legacy = {
        "run_id": "0193f200-0000-7000-8000-000000000001",
        "job": "prices",
        "module": "jobs.prices.job",
        "version": "0.1.0",
        "started_at": datetime(2026, 11, 5, 6, 0, tzinfo=UTC).isoformat(),
        "params_path": "params/default.json",
        "params_sha256": "abc",
        "status": "checked",
    }
    record = snapshots.RunRecord.model_validate_json(json.dumps(legacy))
    assert record.owner is None
    assert record.tier is None
    assert record.meta is None
    assert record.exit_code is None
    assert record.frames_saved is True
    assert record.failure_kind is None


def test_structured_exit_codes_for_not_ready_unavailable_invalid_data_and_error(tmp_path: Path) -> None:
    folder = tmp_path / "data"
    folder.mkdir()
    (Root.at(folder) / "prices.parquet").write_frame(Price.empty())
    params = params_file(tmp_path)
    root = Root.at(tmp_path / "snapshots")

    # 2: NotReady (empty="fail")
    not_ready = runs.run(make_job(write=etl.Append()), GivenSettings(), runs.Request(params, DAY, folder), snapshot_root=root)
    assert not_ready.exit_code == EXIT_NOT_READY
    assert not_ready.record.failure_kind == "not_ready"

    # 2: NotReady raised from job check
    (Root.at(folder) / "prices.parquet").write_frame(prices({}))

    def check_not_ready(_i: object, _o: object, _p: object) -> list[str]:
        msg = "Control-M feed has not landed"
        raise NotReady(msg)

    deferred = runs.run(make_job(write=etl.Append(), check=check_not_ready), GivenSettings(), runs.Request(params, DAY, folder), snapshot_root=root)
    assert deferred.exit_code == EXIT_NOT_READY
    assert deferred.record.failure_kind == "not_ready"

    # 4: InvalidData / CheckFailed when check returns reasons
    def check_bad(_i: object, _o: object, _p: object) -> list[str]:
        return ["stale prices"]

    check_failed = runs.run(make_job(write=etl.Append(), check=check_bad), GivenSettings(), runs.Request(params, DAY, folder), snapshot_root=root)
    assert check_failed.exit_code == EXIT_INVALID_DATA
    assert check_failed.record.failure_kind == "check_failed"

    # 1: Unexpected runtime error in transform
    def crash(_i: object, _p: object) -> object:
        msg = "boom"
        raise RuntimeError(msg)

    crashed = runs.run(make_job(write=etl.Append(), transform=crash), GivenSettings(), runs.Request(params, DAY, folder), snapshot_root=root)
    assert crashed.exit_code == EXIT_ERROR
    assert crashed.record.failure_kind == "error"

    # 0: Success records owner/tier/meta in run.json
    base = make_job(write=etl.ReplaceWhere(interval="day"))
    with_meta = Job(base.name, base.module, base.params, base.inputs, base.outputs, base.transform, base.check, base.directory, meta=etl.Meta(owner=_owner(), tier="standard", runbook=_runbook()))
    ok = runs.run(with_meta, GivenSettings(), runs.Request(params, DAY, folder), snapshot_root=root)
    assert ok.exit_code == EXIT_OK
    assert ok.record.owner == "Fixed Income Quant (fi-oncall)"
    assert ok.record.tier == "standard"
    assert ok.record.meta is not None


def test_cli_exits_with_structured_codes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ETL_SNAPSHOT_ROOT", str(tmp_path / "snapshots"))
    # CLI usage error exits 2 (standard POSIX/argparse; NotReady is 3)
    with pytest.raises(SystemExit) as exited:
        cli.main(["run"])
    assert exited.value.code == EXIT_USAGE

    assert NotReady.exit_code == EXIT_NOT_READY == 3
    assert Unavailable.exit_code == EXIT_UNAVAILABLE == 4
    assert EXIT_INVALID_DATA == 5
    assert EXIT_PARTIAL_PUBLISH == 6
