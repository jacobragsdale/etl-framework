"""The snapshot of a run, under the snapshot root:

    JOB/RUN_ID/
      run.json                          the record: the request, each input's source, each output's writes, every
                                        reason not to write, and each destination's publish
      params.json                       the params, as the run read them
      inputs/NAME.parquet               each input as it loaded, in its row's Arrow schema
      shadow/NAME.parquet               where an input's shadow source differed from it, `fi_core.diff`'s columns
      outputs/NAME/OPERATION.parquet    each output's rows: upsert, insert_new, insert and delete_matching

It is written whole, under a hidden name renamed into place, before anything is published, so a run that fails leaves
what it read for a replay. Once it is in place only `run.json` changes, through `Snapshot.save_record`. Inputs are kept as loaded, never derived frames: a replay runs the transform again on them,
with the code of the day. The Parquet files are left out of a run that was not ready, and of a run its snapshot mode
keeps light: `run.json` then says `"frames_saved": false`, and such a run neither replays nor resumes."""

import hashlib
import uuid
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime
from itertools import islice
from typing import Literal

import pandas as pd
import pyarrow as pa
from fi_core.data.loader import DatasetRead
from fi_core.data.shadow import ShadowReport
from fi_core.storage import Root
from pydantic import Field

from job_framework.changes import Removal, Writes
from job_framework.interval import Interval
from job_framework.outputs import Range
from job_framework.params import Model

type Status = Literal["failed", "checked", "publishing", "published", "partial"]
"""`failed`: an error, or a reason not to write; `checked`: every check passed, and the run did not publish;
`publishing`: writes began and have not finished; `published`: every destination committed; `partial`: some did and
one failed, which `job resume` finishes."""
type SnapshotMode = Literal["full", "on_failure", "metadata_only"]
type Kind = Literal["table", "file", "http"]


class DeleteRecord(Model):
    column: str | None = None
    start: datetime | None = None
    end: datetime | None = None
    matching: bool = False
    """Whether `outputs/NAME/delete_matching.parquet` holds the values it matches."""


class OutputRecord(Model):
    kind: Kind
    destination: str
    target: str
    """The table, or the path."""
    write: str | None = None
    rerun_safe: bool = True
    delete: DeleteRecord | None = None
    rows: dict[str, int] = Field(default_factory=dict)
    """Rows by operation: upsert, insert_new, insert, delete_matching."""


class PublishRecord(Model):
    status: Literal["committed", "partial", "failed", "skipped"]
    """`skipped`: the environment names the destination `noop`."""
    at: datetime
    counts: dict[str, dict[str, int]] = Field(default_factory=dict)
    """What the destination counted, by output and operation."""
    error: str | None = None
    exit_code: int | None = None
    failure_kind: str | None = None


class RunRecord(Model):
    run_id: str
    job: str
    module: str
    version: str
    """The job-framework version it ran with."""
    git_sha: str | None = None
    """The job repo's commit, from the image's `JOB_FRAMEWORK_GIT_SHA`."""
    environment: str | None = None
    """The environments file's section it ran in, as `dev` or `prod`."""
    started_at: datetime
    finished_at: datetime | None = None
    interval: str | None = None
    """`START..END`, or None for a run without one."""
    params_source: str | None = None
    """Where its params came from: a file, `defaults`, and any `--param` overrides."""
    params_sha256: str | None = None
    labels: dict[str, str] = Field(default_factory=dict)
    layers: list[str] = Field(default_factory=list)
    """Folders and runs that answered datasets before their sources, as a fixture."""
    patches: list[str] = Field(default_factory=list)
    replay_of: str | None = None
    from_run: str | None = None
    status: Status
    inputs: dict[str, DatasetRead] = Field(default_factory=dict)
    """How each input was read: its source and provider, or the layer that answered it, its rows, and its shadow's."""
    outputs: dict[str, OutputRecord] = Field(default_factory=dict)
    reasons: list[str] = Field(default_factory=list)
    """Every reason the run may not write: from the destinations, the outputs and the job's own check."""
    error: str | None = None
    publishes: dict[str, PublishRecord] = Field(default_factory=dict)
    owner: str | None = None
    tier: str | None = None
    exit_code: int | None = None
    failure_kind: str | None = None
    frames_saved: bool = True

    def parsed_interval(self) -> Interval | None:
        return Interval.parse(self.interval) if self.interval is not None else None

    @property
    def original(self) -> bool:
        """A run of the job as its environment's sources gave it: not a replay, and given no data (a fixture, `--data`,
        `--from-run`) and no patches. Only an original run is `latest` or `prev`, and only one is replayed by `job regress`."""
        return self.replay_of is None and not self.layers and not self.patches

    @property
    def kind(self) -> Literal["run", "replay", "what-if"]:
        """`run`, an original run; `replay`, a saved run's transform run again; `what-if`, a run given data or patches."""
        return "run" if self.original else "replay" if self.replay_of is not None else "what-if"


def new_run_id() -> str:
    """A UUIDv7: run ids sort by when their runs started."""
    return str(uuid.uuid7())


@dataclass(frozen=True)
class Snapshot:
    root: Root
    """The run's folder."""

    @property
    def run_id(self) -> str:
        return self.root.name

    def record(self) -> RunRecord:
        return RunRecord.model_validate_json((self.root / "run.json").read_bytes())

    def params_json(self) -> str | None:
        file = self.root / "params.json"
        return file.read_bytes().decode() if file.exists() else None

    def writes(self) -> dict[str, Writes]:
        """Each output's writes, as the run computed them."""
        return {name: self._writes(name, output) for name, output in self.record().outputs.items() if output.rows or output.delete is not None}

    def _writes(self, name: str, output: OutputRecord) -> Writes:
        folder = self.root / "outputs" / name

        def table(operation: str) -> pa.Table | None:
            return (folder / f"{operation}.parquet").read_arrow_table() if operation in output.rows else None

        removal = None
        if (record := output.delete) is not None:
            within = Range(record.column, record.start, record.end) if record.column is not None and record.start is not None and record.end is not None else None
            removal = Removal(within, table("delete_matching") if record.matching else None)
        return Writes(removal, table("upsert"), table("insert_new"), table("insert"))

    def save_record(self, record: RunRecord) -> None:
        (self.root / "run.json").write_bytes(record.model_dump_json(indent=2).encode())

    def drop_frames(self) -> None:
        for folder in (self.root / "inputs", self.root / "outputs"):
            if folder.exists():
                folder.delete_dir()

    def save_frames(self, inputs: Mapping[str, pa.Table], writes: Mapping[str, Writes]) -> None:
        """Add a run's Parquet inputs and outputs to a snapshot saved without them."""
        _write_frames(self.root, inputs, writes)


WRITERS = 4
"""Parquet files a snapshot writes at once: enough to overlap the uploads to a remote root, few enough to bound memory."""


def write(  # noqa: PLR0913 -- the record, and each kind of file the snapshot holds
    root: Root, record: RunRecord, params_json: str | None, inputs: Mapping[str, pa.Table], writes: Mapping[str, Writes], *, shadow: Mapping[str, ShadowReport] | None = None
) -> Snapshot:
    """Write a run's snapshot whole, and return it. A run's snapshot is written once: what fails here leaves nothing."""
    final = root / record.job / record.run_id
    staging = root / record.job / f".{record.run_id}.tmp"
    staging.make_dir()
    try:
        if params_json is not None:
            (staging / "params.json").write_bytes(params_json.encode())
        _write_frames(staging, inputs, writes, {name: report.diffs for name, report in (shadow or {}).items() if len(report.diffs)})
        (staging / "run.json").write_bytes(record.model_dump_json(indent=2).encode())
        staging.move_to(final)
    except BaseException:
        if staging.exists():
            staging.delete_dir()
        raise
    return Snapshot(final)


def _write_frames(folder: Root, inputs: Mapping[str, pa.Table], writes: Mapping[str, Writes], shadow: Mapping[str, pd.DataFrame] | None = None) -> None:
    files = [(folder / "inputs" / f"{name}.parquet", table) for name, table in inputs.items()]
    files += [(folder / "outputs" / name / f"{operation}.parquet", table) for name, entry in writes.items() for operation, table in entry.tables().items()]
    files += [(folder / "shadow" / f"{name}.parquet", pa.Table.from_pandas(diffs, preserve_index=False)) for name, diffs in (shadow or {}).items()]
    if not files:
        return
    for parent in {target.parent.path: target.parent for target, _ in files}.values():
        parent.make_dir()
    with ThreadPoolExecutor(max_workers=min(WRITERS, len(files)), thread_name_prefix="snapshot") as pool:
        for written in [pool.submit(target.write_arrow_table, table) for target, table in files]:
            written.result()


def output_record(  # noqa: PLR0913 -- an output's record, field by field
    kind: Kind, destination: str, target: str, write: str | None, writes: Writes | None, *, rerun_safe: bool
) -> OutputRecord:
    if writes is None:
        return OutputRecord(kind=kind, destination=destination, target=target, write=write, rerun_safe=rerun_safe)
    delete = None
    if (removal := writes.delete) is not None:
        within = removal.within
        delete = DeleteRecord(
            column=within.column if within is not None else None,
            start=within.start if within is not None else None,
            end=within.end if within is not None else None,
            matching=removal.matching is not None,
        )
    rows = {operation: table.num_rows for operation, table in writes.tables().items()}
    return OutputRecord(kind=kind, destination=destination, target=target, write=write, rerun_safe=rerun_safe, delete=delete, rows=rows)


def runs_of(root: Root, job: str | None = None) -> list[Snapshot]:
    """Runs newest first: one job's, or every job's."""
    folders = [root / job] if job is not None else [child for child in root.children() if child.is_dir() and not child.name.startswith(".")]
    found = [Snapshot(run) for folder in folders for run in folder.children() if not run.name.startswith(".") and (run / "run.json").exists()]
    return sorted(found, key=lambda snapshot: snapshot.run_id, reverse=True)


def find(root: Root, reference: str, job: str | None = None) -> Snapshot:
    """A run by its id, or `latest` or `prev` (the original run before it): any job's, unless `job` is given."""
    if reference in {"latest", "prev"}:
        originals = (snapshot for snapshot in runs_of(root, job) if snapshot.record().original)
        found = next(islice(originals, 0 if reference == "latest" else 1, None), None)
        if found is None:
            msg = f"no {reference} run{f' of {job}' if job is not None else ''} under {root.location} (replays and runs on given data do not count)"
            raise LookupError(msg)
        return found
    folders = [root / job] if job is not None else root.children()
    for folder in folders:
        if (candidate := folder / reference).is_dir() and (candidate / "run.json").exists():
            return Snapshot(candidate)
    msg = f"no run {reference} under {root.location}: is it the right snapshot root?"
    raise LookupError(msg)


def params_digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()
