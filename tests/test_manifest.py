from pathlib import Path

from builders import AppendOutputs, price_job
from fi_core.environments import Environment

from job_framework import manifest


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
