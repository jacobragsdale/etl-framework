"""The rename is complete, and the repo stays fit to publish."""

import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).parents[1]
ALLOWED = {"docs/design.md", "PLAN.md"}
"""Files that tell the history of the rename, and may name what it renamed."""
ETL = re.compile(r"\betl(?:\b|_)|ETL_", re.IGNORECASE)
HOME = re.compile(r"/home/\w+/")


def tracked() -> list[str]:
    listed = subprocess.run(["git", "ls-files", "--cached", "--others", "--exclude-standard"], cwd=ROOT, capture_output=True, text=True, check=True)  # noqa: S607 -- git from PATH
    return [name for name in listed.stdout.splitlines() if (ROOT / name).is_file() and name != "uv.lock"]


def test_nothing_names_the_old_framework() -> None:
    found = []
    for name in tracked():
        if name in ALLOWED or name == "tests/test_hygiene.py":
            continue
        text = (ROOT / name).read_text(encoding="utf-8", errors="ignore")
        found += [f"{name}:{text.count(chr(10), 0, match.start()) + 1}: {match.group()}" for match in ETL.finditer(text)]
    assert found == []


def test_no_file_names_a_home_folder() -> None:
    assert [name for name in tracked() if name != "tests/test_hygiene.py" and HOME.search((ROOT / name).read_text(encoding="utf-8", errors="ignore"))] == []
