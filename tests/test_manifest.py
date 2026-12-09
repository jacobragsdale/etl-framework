from pathlib import Path

import pytest
from builders import META, AppendOutputs, price_job
from fi_core.environments import Environment
from fi_core.meta import Schedule

import job_framework as jf
from job_framework import manifest
from job_framework.contract import JobError


def test_a_job_without_params_runs_without_them(tmp_path: Path) -> None:
    entry = manifest.build([price_job(tmp_path)], repo="contoso-jobs").jobs[0]
    assert entry.args == ("run", "contoso_job", "--publish")
    assert (entry.partitioning, entry.date_arg, entry.retry_safe) == ("daily", "--as-of", True)
    assert [ref.uri for ref in entry.produces] == ["fi://table/warehouse/daily_prices"]


def test_an_append_is_not_retry_safe(tmp_path: Path) -> None:
    assert manifest.build([price_job(tmp_path, Outputs=AppendOutputs)], repo="contoso-jobs").jobs[0].retry_safe is False


def test_the_variables_a_run_reads_come_from_its_environment(tmp_path: Path) -> None:
    environment = Environment(
        "prod",
        "environments.toml",
        snapshot_root="${RUNS_URL}",
        sources={"db": {"kind": "mssql", "connection_string": "${DB_CONNECTION_STRING}", "write": {"connection_string": "${DB_WRITE}"}}},
        destinations={"warehouse": {"kind": "mssql", "connection_string": "${WH_CONNECTION_STRING}"}},
    )
    entry = manifest.build([price_job(tmp_path)], environment=environment, repo="contoso-jobs").jobs[0]
    assert {"FI_ENVIRONMENT", "FI_ENVIRONMENTS", "JOB_FRAMEWORK_SNAPSHOT_ROOT", "RUNS_URL"} <= set(entry.required_env_vars)
    assert set(entry.required_secrets) == {"DB_CONNECTION_STRING", "WH_CONNECTION_STRING"}


class Floor(jf.Params):
    floor: int = 0


def test_params_are_scheduled_only_from_a_file_that_exists(tmp_path: Path) -> None:
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "contoso-jobs"\n', encoding="utf-8")
    job = price_job(tmp_path, Params=Floor)
    assert manifest.build([job], repo="contoso-jobs").jobs[0].args == ("run", "contoso_job", "--publish")  # the class's defaults
    (tmp_path / "params").mkdir()
    (tmp_path / "params" / "default.json").write_text('{"floor": 1}', encoding="utf-8")
    assert manifest.build([job], repo="contoso-jobs").jobs[0].args == ("run", "contoso_job", "--params", "params/default.json", "--publish")


def test_a_schedule_naming_a_missing_params_file_is_refused(tmp_path: Path) -> None:
    meta = META.model_copy(update={"schedules": (Schedule(name="eod", cron="0 18 * * 1-5", params="params/eod.json"),)})
    with pytest.raises(JobError, match=r"params/eod\.json"):
        manifest.build([price_job(tmp_path, Params=Floor, Meta=meta)], repo="contoso-jobs")
