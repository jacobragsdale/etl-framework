"""The docs that ship with the package: every page runs, and the exit codes they list are the contract's."""

import re
from pathlib import Path

import pytest
from fi_job_contract.exit_codes import EXIT_CODE_TO_OUTCOME, EXIT_PARTIAL_PUBLISH

from job_framework import docs

ROOT = Path(__file__).parents[1]
PAGES = ["agent-guide", "how-a-run-works", "how-to", "operations", "reference", "tutorial"]
FENCE = re.compile(r"^```python\n(.*?)^```", re.MULTILINE | re.DOTALL)
CODE_ROW = re.compile(r"^\| (\d) \| (\w+) \|", re.MULTILINE)


def test_the_pages_are_the_ones_the_readme_promises() -> None:
    assert docs.pages() == PAGES


@pytest.mark.parametrize("page", PAGES)
def test_every_python_snippet_runs(page: str, tmp_path: Path) -> None:
    namespace: dict[str, object] = {"__name__": f"docs_{page.replace('-', '_')}", "__file__": str(tmp_path / "job.py")}
    for snippet in FENCE.findall(docs.read(page)):
        exec(compile(snippet, f"{page}.md", "exec"), namespace)  # noqa: S102 -- the docs' own snippets


@pytest.mark.parametrize("page", ["reference", "operations"])
def test_the_exit_code_tables_are_the_contracts(page: str) -> None:
    rows = {int(code): outcome for code, outcome in CODE_ROW.findall(docs.read(page))}
    assert rows == {code: outcome for code, outcome in EXIT_CODE_TO_OUTCOME.items() if code <= EXIT_PARTIAL_PUBLISH}


def test_the_readme_snippets_run(tmp_path: Path) -> None:
    namespace: dict[str, object] = {"__name__": "docs_readme", "__file__": str(tmp_path / "job.py")}
    for snippet in FENCE.findall((ROOT / "README.md").read_text(encoding="utf-8")):
        exec(compile(snippet, "README.md", "exec"), namespace)  # noqa: S102 -- the README's own snippets
