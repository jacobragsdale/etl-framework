"""The snapshot root on Azure Data Lake: a URL names its account's full host and never shows its query, a write that
cannot rename into place leaves no temporary file and says why, and a container's root is never created."""

from dataclasses import dataclass, field
from pathlib import Path
from typing import cast

import pandas as pd
import pyarrow as pa
import pyarrow.fs as pafs
import pytest

from etl_framework import storage
from etl_framework.storage import Root


@pytest.mark.parametrize("url", ["abfs://runs@contoso/etl", "abfss://runs@contoso/etl", "abfs://runs/etl"])
def test_a_data_lake_url_without_the_accounts_full_host_is_refused(url: str) -> None:
    with pytest.raises(ValueError, match=r"dfs\.core\.windows\.net"):
        Root.at(url)


def test_a_data_lake_urls_query_never_appears_in_its_location() -> None:
    root = Root.at("abfs://runs@contoso.dfs.core.windows.net/etl?credential_kind=cli")

    assert root.path == "runs/etl"
    assert root.location == "abfs://runs@contoso.dfs.core.windows.net/etl"
    assert (root / "run.json").location == "abfs://runs@contoso.dfs.core.windows.net/etl/run.json"


def test_a_write_that_cannot_rename_into_place_says_so_and_leaves_no_temporary_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(_self: Root, _other: Root) -> None:
        msg = "FileSystem::Move() is not implemented for Azure Storage accounts without Hierarchical Namespace support"
        raise pa.ArrowNotImplementedError(msg)

    monkeypatch.setattr(Root, "move_to", refuse)

    with pytest.raises(OSError, match="hierarchical namespace"):
        Root.at(tmp_path / "run.json").write_bytes(b"{}")

    assert list(tmp_path.iterdir()) == []


def test_a_write_whose_rename_fails_otherwise_still_deletes_its_temporary_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def fail(_self: Root, _other: Root) -> None:
        msg = "403 This request is not authorized"
        raise OSError(msg)

    monkeypatch.setattr(Root, "move_to", fail)

    with pytest.raises(OSError, match="403"):
        Root.at(tmp_path / "frame.parquet").write_frame(pd.DataFrame({"x": [1.0]}))

    assert list(tmp_path.iterdir()) == []


@dataclass
class Container:
    """A filesystem that holds one container, recording each directory it is asked to create."""

    there: bool
    created: list[str] = field(default_factory=list)

    def get_file_info(self, path: str) -> pafs.FileInfo:
        return pafs.FileInfo(path, pafs.FileType.Directory if self.there else pafs.FileType.NotFound)

    def create_dir(self, path: str, *, recursive: bool = True) -> None:  # noqa: ARG002 -- pyarrow's signature
        self.created.append(path)


def test_a_containers_root_is_never_created_only_checked(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(storage, "_is_azure", lambda _fs: True)
    there = Container(there=True)
    Root(cast("pafs.FileSystem", there), "runs", "abfs://runs@contoso.dfs.core.windows.net").make_dir()
    assert there.created == []

    missing = Container(there=False)
    with pytest.raises(FileNotFoundError, match="never creates one"):
        Root(cast("pafs.FileSystem", missing), "runs", "abfs://runs@contoso.dfs.core.windows.net").make_dir()
    assert missing.created == []

    Root(cast("pafs.FileSystem", there), "runs/etl/2026", "abfs://runs@contoso.dfs.core.windows.net/etl/2026").make_dir()
    assert there.created == ["runs/etl/2026"]
