"""`job new repo` and `job new job`: a job repo, or a job in one, from the templates of the installed version, so a new
repo matches the job-framework that made it. A repo's package is `jobs`, each job a folder in it. `lean` is one query
and one table; `full` is the example, two inputs and two tables with params and a check."""

import os
import re
import shutil
import subprocess
from pathlib import Path

from job_framework.version import VERSION

_PACKAGE = Path(__file__).parent
TEMPLATES = ("lean", "full")
_SOURCES = {"lean": (_PACKAGE / "templates" / "lean", "job_framework.templates.lean"), "full": (_PACKAGE / "example", "job_framework.example")}
_REPO_FILES = _PACKAGE / "templates" / "repo"
_DOTTED = {"gitignore", "dockerignore", "env.example", "python-version", "pre-commit-config.yaml"}
_REPO = re.compile(r"^[a-z0-9][a-z0-9._-]{0,99}$")
_JOB = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
# PORT: at work, set JOB_FRAMEWORK_PACKAGE_INDEX to the internal index, so a new repo never falls back to GitHub.
_INDEX_ENV = "JOB_FRAMEWORK_PACKAGE_INDEX"
_GIT = {
    "job-framework": ("https://github.com/jacobragsdale/job-framework", f"v{VERSION}"),
    "fi-core": ("https://github.com/jacobragsdale/fi-core", "v0.1.0"),
    "fi-job-contract": ("https://github.com/jacobragsdale/fi-job-contract", "v0.3.1"),
}


def repo(path: Path, job_name: str, *, template: str = "lean", index: str | None = None, framework_path: Path | None = None, install: bool = True) -> Path:  # noqa: PLR0913 -- every option is a keyword
    """A new repo at `path` with one job. job-framework comes from `index`, from a checkout at `framework_path`
    (installed editable, with fi-core and fi-job-contract beside it), or, with neither, from the index
    `JOB_FRAMEWORK_PACKAGE_INDEX` names, else from git at this version's tag. `install=False` leaves out `git init`
    and `uv sync`."""
    _check_job_name(job_name)
    if path.exists():
        msg = f"{path} already exists: give a new folder"
        raise FileExistsError(msg)
    if not _REPO.match(path.name):
        msg = f"{path.name}: a repo's name is lower-case letters, digits, '.', '_' and '-'"
        raise ValueError(msg)
    if index is not None and framework_path is not None:
        msg = "give --index or --framework-path, not both"
        raise ValueError(msg)
    if index is None and framework_path is None:
        index = os.environ.get(_INDEX_ENV, "").strip() or None
    source = _source(index, framework_path)
    for file in sorted(_REPO_FILES.rglob("*")):
        if file.is_dir() or "__pycache__" in file.parts:
            continue
        relative = file.relative_to(_REPO_FILES)
        name = f".{relative.name}" if relative.name in _DOTTED else relative.name.removesuffix(".in")
        target = path / relative.parent / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(_render(file.read_text(encoding="utf-8"), path.name, job_name, source), encoding="utf-8", newline="\n")
    (path / "jobs").mkdir()
    (path / "jobs" / "__init__.py").write_text("", encoding="utf-8", newline="\n")
    _copy(template, path / "jobs" / job_name, job_name)
    if install:
        _run(["git", "init", "--quiet", "--initial-branch=main"], path)
        _run(["uv", "sync", "--quiet"], path)
    return path


def job(repo_path: Path, name: str, *, template: str = "lean", install: bool = True) -> Path:
    """A new job in the repo at `repo_path`, listed as an entry point."""
    _check_job_name(name)
    pyproject = repo_path / "pyproject.toml"
    if not pyproject.exists() or not (repo_path / "jobs").is_dir():
        msg = f"{repo_path} is not a job repo: it has no pyproject.toml and jobs/; make one with `job new repo`"
        raise FileNotFoundError(msg)
    target = repo_path / "jobs" / name
    if target.exists():
        msg = f"{target} already exists"
        raise FileExistsError(msg)
    text = pyproject.read_text(encoding="utf-8")
    header = '[project.entry-points."job_framework.jobs"]\n'
    if header not in text:
        msg = f"{pyproject} has no {header.strip()} table to list the job in"
        raise ValueError(msg)
    _copy(template, target, name)
    pyproject.write_text(text.replace(header, f'{header}{name} = "jobs.{name}.job"\n'), encoding="utf-8", newline="\n")
    if install:
        _run(["uv", "sync", "--quiet"], repo_path)
    return target


def _check_job_name(name: str) -> None:
    if not _JOB.match(name):
        msg = f"{name}: a job's name is lower-case letters, digits and underscores, starting with a letter"
        raise ValueError(msg)


def _copy(template: str, target: Path, name: str) -> None:
    if template not in _SOURCES:
        msg = f"no template {template!r}: the templates are {', '.join(TEMPLATES)}"
        raise ValueError(msg)
    folder, module = _SOURCES[template]
    shutil.copytree(folder, target, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    for path in target.rglob("*"):
        if path.suffix in {".py", ".md"}:
            path.write_text(path.read_text(encoding="utf-8").replace(module, f"jobs.{name}"), encoding="utf-8", newline="\n")


def _source(index: str | None, framework_path: Path | None) -> str:
    packages = list(_GIT)
    if index is not None:
        lines = "\n".join(f'{package} = {{ index = "internal" }}' for package in packages)
        return f'[[tool.uv.index]]\nname = "internal"\nurl = "{index}"\nexplicit = true\n\n[tool.uv.sources]\n{lines}\n'
    if framework_path is not None:
        base = framework_path.resolve()
        lines = "\n".join(f'{package} = {{ path = "{(base.parent / package if package != "job-framework" else base).as_posix()}", editable = true }}' for package in packages)
        return f"[tool.uv.sources]\n{lines}\n"
    lines = "\n".join(f'{package} = {{ git = "{url}", tag = "{tag}" }}' for package, (url, tag) in _GIT.items())
    return f"[tool.uv.sources]\n{lines}\n"


def _render(text: str, repo_name: str, job_name: str, source: str) -> str:
    minor = int(VERSION.split(".")[1])
    return text.replace("{repo}", repo_name).replace("{job}", job_name).replace("{version}", VERSION).replace("{next_minor}", str(minor + 1)).replace("{source}", source)


def _run(argv: list[str], cwd: Path) -> None:
    subprocess.run(argv, cwd=cwd, check=True)
