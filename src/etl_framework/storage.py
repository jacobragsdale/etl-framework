"""Files under a root that is a local path or a URL, read and written through `pyarrow.fs`, so the snapshot root moves
from local disk to a mounted volume, NFS, Azure Data Lake or S3 by changing its setting alone. A write goes to
a temporary name and is renamed into place, so a reader never sees half a file; the root's filesystem must support
renames, as local disk, SMB and NFS mounts, and Data Lake with a hierarchical namespace do.

Azure Data Lake Storage Gen2 is named by its account's full host, `abfs://container@account.dfs.core.windows.net/runs`
(or `abfss://`): pyarrow reads `abfs://container@account/runs` as the account `container` and the path `account/runs`,
so a host without a dot is refused. Its sign-in is pyarrow's: `?credential_kind=cli` on a desktop, which signs in as
`az login` did, and `?credential_kind=workload_identity` in an AKS pod; name one of those rather than leave pyarrow's
default chain, which on an Azure-hosted desktop, as a Citrix VDI, asks the VM's managed identity first. The URL's query
never appears in a location, a log or a message, since it may hold a secret. A container's root is never created: a
role scoped to the container cannot, so it must exist."""

import logging
import uuid
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from etl_framework.rows import from_arrow_table, to_arrow_table

log = logging.getLogger(__name__)
PARQUET_COMPRESSION = "zstd"
PARQUET_COMPRESSION_LEVEL = 3
"""Zstandard at level 3: smaller files than Snappy, pyarrow's default, for about the same write time."""


@dataclass(frozen=True)
class Root:
    fs: pafs.FileSystem
    path: str  # the root inside `fs`, `/`-separated, without a trailing `/`
    location: str  # as configured, without a URL's query, for messages

    @classmethod
    def at(cls, location: str | Path) -> Root:
        """A path, relative to the working directory or absolute, or a URL such as
        `abfs://container@account.dfs.core.windows.net/runs?credential_kind=cli`."""
        text = str(location)
        if "://" in text:
            _check_azure(text)
            fs, path = pafs.FileSystem.from_uri(text)
            return cls(fs, path.rstrip("/"), text.split("?", 1)[0])
        # pyarrow takes absolute paths only, with `/` on Windows too
        return cls(pafs.LocalFileSystem(), Path(location).resolve().as_posix().rstrip("/"), text)

    def __truediv__(self, name: str) -> Root:
        return Root(self.fs, f"{self.path}/{name}", f"{self.location.rstrip('/')}/{name}")

    @property
    def name(self) -> str:
        return self.path.rsplit("/", 1)[-1]

    @property
    def parent(self) -> Root:
        parent, _, _ = self.path.rpartition("/")
        location, _, _ = self.location.rstrip("/").rpartition("/")
        return Root(self.fs, parent, location)

    def exists(self) -> bool:
        return bool(self.fs.get_file_info(self.path).type != pafs.FileType.NotFound)  # pyarrow is untyped: bool() types it

    def is_dir(self) -> bool:
        return bool(self.fs.get_file_info(self.path).type == pafs.FileType.Directory)

    def children(self) -> list[Root]:
        """What the root holds, files and directories, by name."""
        if not self.is_dir():
            return []
        return sorted((self / info.base_name for info in self.fs.get_file_info(pafs.FileSelector(self.path))), key=lambda root: root.name)

    def read_bytes(self) -> bytes:
        with self.fs.open_input_stream(self.path) as stream:
            return bytes(stream.read())

    def write_bytes(self, data: bytes) -> None:
        with _replacing(self) as temporary, self.fs.open_output_stream(temporary.path) as stream:
            stream.write(data)

    def read_frame(self) -> pd.DataFrame:
        """A Parquet file as an ADR 0001 pandas DataFrame: decimals keep their precision, datetimes their zone."""
        return from_arrow_table(pq.read_table(self.path, filesystem=self.fs))

    def write_frame(self, frame: pd.DataFrame) -> None:
        with _replacing(self) as temporary:
            pq.write_table(to_arrow_table(frame), temporary.path, filesystem=self.fs, compression=PARQUET_COMPRESSION, compression_level=PARQUET_COMPRESSION_LEVEL)

    def make_dir(self) -> None:
        if _is_azure(self.fs) and "/" not in self.path.strip("/"):
            # a container's root: creating it asks to create the container, which a role scoped to it may not do
            if not self.exists():
                msg = f"{self.location}: the container is not there, and etl-framework never creates one: create it, or correct the URL"
                raise FileNotFoundError(msg)
            return
        self.fs.create_dir(self.path, recursive=True)

    def delete_dir(self) -> None:
        self.fs.delete_dir(self.path)

    def move_to(self, other: Root) -> None:
        self.fs.move(self.path, other.path)


@contextmanager
def _replacing(target: Root) -> Generator[Root]:
    """A temporary name beside `target`, renamed onto it when the block succeeds and deleted when it fails."""
    temporary = target.parent / f".{target.name}.{uuid.uuid4().hex}.tmp"
    target.parent.make_dir()
    try:
        yield temporary
        try:
            temporary.move_to(target)
        except pa.ArrowNotImplementedError as error:  # as on a Data Lake account without the hierarchical namespace
            msg = (
                f"could not rename {temporary.location} onto {target.location}: an atomic write renames into place, which Azure Data Lake"
                " supports only with the hierarchical namespace: use an ADLS Gen2 account with it on"
            )
            raise OSError(msg) from error
    except BaseException:
        try:
            if temporary.exists():
                temporary.fs.delete_file(temporary.path)
        except Exception:  # logged: the error that ended the write is the one to raise
            log.warning("could not delete the temporary file %s", temporary.location, exc_info=True)
        raise


_AZURE_SCHEMES = ("abfs://", "abfss://")


def _check_azure(url: str) -> None:
    """Refuse an Azure Data Lake URL whose host is not the account's full host, which pyarrow would read backwards."""
    if not url.lower().startswith(_AZURE_SCHEMES):
        return
    authority = url.split("://", 1)[1].split("/", 1)[0].split("?", 1)[0]
    host = authority.rpartition("@")[2]
    if "." not in host and ":" not in host:
        scheme = url.split("://", 1)[0]
        msg = (
            f"{scheme}:// URL with the host {host!r}: name the account by its full host, as {scheme}://CONTAINER@ACCOUNT.dfs.core.windows.net/PATH,"
            " since pyarrow reads a host without a dot as a container, and what comes before the @ as the account"
        )
        raise ValueError(msg)


def _is_azure(fs: pafs.FileSystem) -> bool:
    azure = getattr(pafs, "AzureFileSystem", None)
    return azure is not None and isinstance(fs, azure)
