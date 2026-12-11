import json
import os
import tomllib
from pathlib import Path

import pytest
from fi_core.manifest import Manifest

from job_framework import docs, new
from job_framework.cli import main

EXAMPLE = "job_framework.example.job"
ENVIRONMENTS = """
[environments.dev]
snapshot_root = "snapshots"

[environments.dev.destinations.warehouse]
kind = "parquet-table"
root = "warehouse"

[environments.prod]
"""


@pytest.fixture
def here(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A repo folder to run `job` in, with a dev environment that writes Parquet tables."""
    (tmp_path / "pyproject.toml").write_text('[project]\nname = "contoso-jobs"\n', encoding="utf-8")
    (tmp_path / "environments.toml").write_text(ENVIRONMENTS, encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    for name in ("FI_ENVIRONMENT", "FI_ENVIRONMENTS", "JOB_FRAMEWORK_SNAPSHOT_ROOT"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("JOB_FRAMEWORK_LOG_LEVEL", "WARNING")
    return tmp_path


def test_docs_print_to_stdout_alone(here: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["docs"]) == 0
    assert capsys.readouterr().out.split() == docs.pages()
    assert main(["docs", "agent-guide"]) == 0
    printed = capsys.readouterr()
    assert printed.out == docs.read("agent-guide")
    assert printed.err == ""
    del here


def test_run_on_the_fixture_then_publish_to_dev_tables(here: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["run", EXAMPLE, "--fixture"]) == 0
    assert "checked (exit 0)" in capsys.readouterr().out
    assert main(["run", EXAMPLE, "--fixture", "--publish"]) == 0
    assert (here / "warehouse" / "daily_positions.parquet").exists()
    assert (here / "warehouse" / "job_publishes.parquet").exists()


def test_runs_show_diff_replay_and_regress(here: Path, capsys: pytest.CaptureFixture[str]) -> None:
    main(["run", EXAMPLE, "--fixture", "--publish"])
    main(["run", EXAMPLE, "--fixture", "--param", "include_closed_accounts=true", "--publish"])
    capsys.readouterr()
    assert main(["runs", "--json"]) == 0
    listed = json.loads(capsys.readouterr().out)
    assert [record["status"] for record in listed] == ["published", "published"]
    newer, older = (record["run_id"] for record in listed)
    assert main(["show", newer, "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["run_id"] == newer
    assert main(["diff", older, newer]) == 5
    assert "1 added" in capsys.readouterr().out
    assert main(["replay", newer]) == 0
    capsys.readouterr()
    assert main(["runs"]) == 0
    assert [line.split()[2] for line in capsys.readouterr().out.splitlines()] == ["replay", "what-if", "what-if"]
    assert main(["show", "latest"]) == 1  # fixture runs and replays are never latest
    assert main(["regress", EXAMPLE, "--last", "2"]) == 0
    assert "0 replayed, 0 changed" in capsys.readouterr().out  # nor replayed by regress
    assert len(list((here / "snapshots").rglob("run.json"))) == 3  # two runs and a replay; regress saves nothing


def test_a_from_run_without_a_day_takes_the_saved_runs(here: Path, capsys: pytest.CaptureFixture[str]) -> None:
    main(["run", EXAMPLE, "--fixture"])
    saved = capsys.readouterr().out.split()[1].rstrip(":")
    assert main(["run", EXAMPLE, "--from-run", saved]) == 0
    assert "2026-11-05" in capsys.readouterr().out.splitlines()[0]


def test_a_run_from_a_saved_run_is_refused_in_prod(here: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    main(["run", EXAMPLE, "--fixture"])
    monkeypatch.setenv("FI_ENVIRONMENT", "prod")
    monkeypatch.setenv("JOB_FRAMEWORK_SNAPSHOT_ROOT", str(here / "snapshots"))
    assert main(["run", EXAMPLE, "--from-run", "latest"]) == 1


def test_a_publish_to_an_undefined_destination_exits_1(here: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FI_ENVIRONMENT", "prod")
    monkeypatch.setenv("JOB_FRAMEWORK_SNAPSHOT_ROOT", str(here / "snapshots"))
    assert main(["run", EXAMPLE, "--fixture", "--publish"]) == 1


def test_a_bad_param_is_a_usage_error(here: Path) -> None:
    assert main(["run", EXAMPLE, "--fixture", "--param", "nothing"]) == 2
    del here


def test_doctor_reads_dev_as_a_fixture_run_does_and_lists_what_is_missing(here: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["doctor", EXAMPLE]) == 1
    out = capsys.readouterr().out
    assert "ok    environment: dev" in out
    assert "ok    sql trades" in out
    assert "FAIL  source source: source 'source' is not defined" in out
    del here


def test_doctor_fails_a_source_whose_variable_is_not_set(here: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    source = '[environments.dev.sources.source]\nkind = "mssql"\nserver = "${CONTOSO_SQL_HOST}"\ndatabase = "trading"\n'
    (here / "environments.toml").write_text(ENVIRONMENTS + source, encoding="utf-8")
    monkeypatch.delenv("CONTOSO_SQL_HOST", raising=False)
    assert main(["doctor", EXAMPLE]) == 1
    assert "FAIL  source source:" in (out := capsys.readouterr().out)
    assert "CONTOSO_SQL_HOST" in out
    monkeypatch.setenv("CONTOSO_SQL_HOST", "sql.contoso.com")
    main(["doctor", EXAMPLE])
    assert "ok    source source: defined, and its variables are set" in capsys.readouterr().out


def test_doctor_names_the_missing_environments_file(here: Path, capsys: pytest.CaptureFixture[str]) -> None:
    (here / "environments.toml").unlink()
    assert main(["doctor", EXAMPLE]) == 1
    assert "FAIL  environment: none: there is no environments file" in capsys.readouterr().out


def test_manifest_and_ddl(here: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["manifest", EXAMPLE]) == 0
    found = Manifest.model_validate_json(capsys.readouterr().out)
    entry = found.jobs[0]
    assert (found.framework, entry.partitioning, entry.date_arg) == ("job-framework", "daily", "--as-of")
    assert "--params" not in entry.args  # it has Params, and no params/default.json: the class's defaults
    assert "JOB_FRAMEWORK_SNAPSHOT_ROOT" in entry.required_env_vars
    assert main(["ddl", EXAMPLE, "--dialect", "mssql"]) == 0
    assert "CREATE TABLE daily_positions" in capsys.readouterr().out
    assert main(["ddl", "--ledger", "dbo.job_publishes", "--dialect", "oracle"]) == 0
    assert '"FRAMEWORK_VERSION" VARCHAR2(50 CHAR) NOT NULL' in capsys.readouterr().out
    del here


def test_new_repo_and_job(here: Path) -> None:
    assert main(["new", "repo", "contoso-jobs", "prices", "--no-install", "--framework-path", str(Path(__file__).parents[1])]) == 0
    repo = here / "contoso-jobs"
    assert len((repo / "AGENTS.md").read_text(encoding="utf-8").splitlines()) <= 12
    assert "uv run job docs agent-guide" in (repo / "AGENTS.md").read_text(encoding="utf-8")
    env_example = (repo / ".env.example").read_text(encoding="utf-8")
    assert len(env_example.splitlines()) <= 8
    assert "FI_ENVIRONMENT=dev" in env_example
    assert "ficore auth login" in env_example
    assert (repo / "azure-pipelines.yml").exists()
    assert "ficore auth check-no-desktop" in (repo / "Dockerfile").read_text(encoding="utf-8")
    assert len((repo / "jobs" / "prices" / "job.py").read_text(encoding="utf-8").splitlines()) <= 45
    environments = tomllib.loads((repo / "environments.toml").read_text(encoding="utf-8"))["environments"]
    assert environments["dev"]["destinations"]["warehouse"]["kind"] == "parquet-table"
    pyproject = tomllib.loads((repo / "pyproject.toml").read_text(encoding="utf-8"))
    assert pyproject["project"]["entry-points"]["job_framework.jobs"] == {"prices": "jobs.prices.job"}
    assert "job_framework.templates" not in (repo / "jobs" / "prices" / "tests" / "test_job.py").read_text(encoding="utf-8")
    (here / "pyproject.toml").unlink()
    with pytest.MonkeyPatch.context() as patched:
        patched.chdir(repo)
        assert main(["new", "job", "positions", "--template", "full", "--no-install"]) == 0
    assert (repo / "jobs" / "positions" / "sql" / "trades.sql").exists()
    assert "positions" in tomllib.loads((repo / "pyproject.toml").read_text(encoding="utf-8"))["project"]["entry-points"]["job_framework.jobs"]


def test_prod_blocks_mock_overrides_and_missing_data_folder_fails_fast(here: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    data_dir = here / "custom_data"
    data_dir.mkdir()
    monkeypatch.setenv("FI_ENVIRONMENT", "prod")
    monkeypatch.setenv("JOB_FRAMEWORK_SNAPSHOT_ROOT", str(here / "snapshots"))
    assert main(["run", EXAMPLE, "--fixture"]) == 1
    assert main(["run", EXAMPLE, "--data", str(data_dir)]) == 1
    assert main(["run", EXAMPLE, "--patches", str(data_dir)]) == 1
    monkeypatch.delenv("FI_ENVIRONMENT")
    assert main(["run", EXAMPLE, "--data", str(here / "missing_folder")]) == 1
    assert main(["run", EXAMPLE, "--fixture", "--patches", str(here / "missing_patches")]) == 1


def test_global_env_file_flag_and_no_os_environ_mutation(here: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    custom_snap = here / "envfile-snaps"
    env_path = here / "custom.env"
    env_path.write_text(f"JOB_FRAMEWORK_SNAPSHOT_ROOT={custom_snap}\nCONTOSO_CLI_MARKER=1\n", encoding="utf-8")
    assert main(["--env-file", str(env_path), "run", EXAMPLE, "--fixture"]) == 0
    assert "CONTOSO_CLI_MARKER" not in os.environ
    assert list(custom_snap.rglob("run.json"))
    # Also accepted after the subcommand
    assert main(["runs", "--env-file", str(env_path)]) == 0
    # Missing --env-file fails fast
    assert main(["--env-file", str(here / "missing.env"), "runs"]) == 1
    # os.environ wins over --env-file
    override_snap = here / "env-override-snaps"
    monkeypatch.setenv("JOB_FRAMEWORK_SNAPSHOT_ROOT", str(override_snap))
    assert main(["--env-file", str(env_path), "run", EXAMPLE, "--fixture"]) == 0
    assert list(override_snap.rglob("run.json"))


def test_describe_manifest_env_diff_job_runs_last_zero_and_new_dir(here: Path, capsys: pytest.CaptureFixture[str]) -> None:
    # describe emits valid JSON
    assert main(["describe", EXAMPLE]) == 0
    described = json.loads(capsys.readouterr().out)
    assert described["job"] == EXAMPLE
    assert "trades" in described["inputs"]
    assert "positions" in described["outputs"]

    # manifest --environments and --environment flags
    assert main(["manifest", "--environments", str(here / "environments.toml"), "--environment", "dev", EXAMPLE]) == 0
    found = Manifest.model_validate_json(capsys.readouterr().out)
    assert found.jobs[0].name == EXAMPLE

    # diff --job --rtol and diff refusing metadata_only run without frames
    assert main(["run", EXAMPLE, "--fixture", "--snapshot-mode", "metadata_only"]) == 0
    meta_out = capsys.readouterr().out
    assert "frames_saved=false" in meta_out
    meta_id = meta_out.split()[1].rstrip(":")
    assert main(["run", EXAMPLE, "--fixture"]) == 0
    full_id = capsys.readouterr().out.split()[1].rstrip(":")
    assert main(["diff", meta_id, full_id, "--job", EXAMPLE]) == 1
    assert main(["diff", full_id, full_id, "--job", EXAMPLE, "--rtol", "0.01"]) == 0

    # runs --last 0 returns empty cleanly; --last -1 is usage error (2)
    capsys.readouterr()
    assert main(["runs", "--last", "0"]) == 0
    assert capsys.readouterr().out == ""
    assert main(["runs", "--last", "-1"]) == 2

    # new repo --dir --no-sync, upper bound helper, duplicate entry point refused
    target_parent = here / "scaffolds"
    target_parent.mkdir()
    assert main(["new", "repo", "contoso-alt", "prices", "--dir", str(target_parent), "--no-sync", "--framework-path", str(Path(__file__).parents[1])]) == 0
    repo = target_parent / "contoso-alt"
    assert (repo / "jobs" / "prices" / "job.py").exists()
    assert (new._upper_bound("0.4.0"), new._upper_bound("1.2.3")) == ("0.5", "2")  # noqa: SLF001 -- checking version bound formula
    with pytest.raises(FileExistsError):
        new.job(repo, "prices", install=False)


def test_doctor_catches_broken_contract_and_kind_mismatch_and_bad_log_level(here: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    broken_mod = here / "broken_contoso_job.py"
    broken_mod.write_text("X = 1\n", encoding="utf-8")
    monkeypatch.syspath_prepend(str(here))
    assert main(["doctor", "broken_contoso_job"]) == 1
    assert "FAIL  contract:" in capsys.readouterr().out

    # Destination kind mismatch reported by doctor
    bad_env = '[environments.dev]\nsnapshot_root = "snapshots"\n[environments.dev.destinations.warehouse]\nkind = "file"\nroot = "warehouse"\n'
    (here / "environments.toml").write_text(bad_env, encoding="utf-8")
    assert main(["doctor", EXAMPLE]) == 1
    assert "FAIL  destination" in capsys.readouterr().out

    # Invalid log level fails cleanly inside try: with exit 1
    monkeypatch.setenv("JOB_FRAMEWORK_LOG_LEVEL", "NOT_A_LEVEL")
    assert main(["runs"]) == 1


def test_resume_cli_supports_again_and_sends_alert_check(here: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    # Write a run with partial status and resume it via CLI with --again; verify _notify runs on resume
    (here / "environments.toml").write_text(ENVIRONMENTS + '\n[environments.dev.alerting]\nslack_webhook_url = "${CONTOSO_MISSING_SLACK}"\n', encoding="utf-8")
    monkeypatch.setenv("FI_ENVIRONMENT", "dev")
    monkeypatch.delenv("CONTOSO_MISSING_SLACK", raising=False)
    assert main(["run", EXAMPLE, "--fixture", "--label", "run_kind=manual"]) == 0
    out = capsys.readouterr().out
    assert "labels: run_kind=manual" in out
    run_id = out.split()[1].rstrip(":")
    record_file = here / "snapshots" / EXAMPLE / run_id / "run.json"
    raw = json.loads(record_file.read_text(encoding="utf-8"))
    raw["status"] = "partial"
    raw["publishes"] = {}
    record_file.write_text(json.dumps(raw), encoding="utf-8")
    assert main(["resume", run_id, "--job", EXAMPLE, "--again"]) == 0
    captured = capsys.readouterr()
    assert "published (exit 0)" in captured.out
    assert "alerting is configured" in captured.err


def test_manifest_cli_works_offline_when_snapshot_root_has_unset_var(here: Path, capsys: pytest.CaptureFixture[str]) -> None:
    env_file = here / "prod.toml"
    env_file.write_text(
        '[environments.prod]\nsnapshot_root = "abfs://runs@contoso.dfs.core.windows.net/jobs?sig=${ADLS_SAS}"\n'
        '[environments.prod.sources.source]\nkind = "mssql"\nconnection_string = "${SRC_CONN}"\n'
        '[environments.prod.destinations.warehouse]\nkind = "mssql"\nconnection_string = "${WH_CONN}"\n',
        encoding="utf-8",
    )
    assert main(["manifest", "--environments", str(env_file), "--environment", "prod", EXAMPLE]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["environment"] == "prod"
    assert "ADLS_SAS" in payload["jobs"][0]["required_secrets"]
