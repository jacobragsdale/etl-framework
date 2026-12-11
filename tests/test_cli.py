import json
import tomllib
from pathlib import Path

import pytest
from fi_core.manifest import Manifest

from job_framework import docs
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
    assert len((repo / ".env.example").read_text(encoding="utf-8").splitlines()) == 5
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
