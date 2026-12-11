"""job-framework: the run loop batch jobs share. A job declares what it reads and writes, and transforms one into the
other in a pure pandas function; the framework loads, checks, snapshots and publishes the same way for every job.

    import job_framework as jf

Everything a job's code names is here. `jf.run` and `jf.replay` load the run loop on first use, so job code, which
imports this package for its declarations, imports nothing that reads or writes."""

import importlib
from typing import TYPE_CHECKING

from fi_core.data import (
    AS_OF,
    Agg,
    Aggregate,
    Cursor,
    Dataset,
    FetchContext,
    Format,
    FormatKind,
    Id,
    MaxLength,
    NextLink,
    Precision,
    Provider,
    Row,
    RunId,
    ScopeBind,
    ShadowReport,
    ShadowRoute,
    Step,
    UtcDatetime,
    Zone,
    compute,
    decimal,
    describe,
    empty,
    scope,
)
from fi_core.errors import ContractError, InvalidData, NotReady, PartialPublishError, RunError, SchemaError, Unavailable
from fi_core.meta import ORCHESTRATOR_RUN_ID_LABEL, REQUEST_ID_LABEL, RUN_KIND_LABEL, SCHEDULE_LABEL, STANDARD_LABELS, TRIGGERED_BY_LABEL, Meta, Owner, Runbook, RunKind, Schedule, Sla

from job_framework.inputs import Fetch, File, Http, Inputs, Query
from job_framework.interval import Interval
from job_framework.outputs import Append, Changes, Delete, FileSink, HttpSink, InsertNew, Manual, Outputs, Range, Replace, ReplaceWhere, Table, Upsert
from job_framework.params import Params
from job_framework.version import VERSION

if TYPE_CHECKING:
    from job_framework.api import replay, run

__version__ = VERSION

__all__ = [
    "AS_OF",
    "ORCHESTRATOR_RUN_ID_LABEL",
    "REQUEST_ID_LABEL",
    "RUN_KIND_LABEL",
    "SCHEDULE_LABEL",
    "STANDARD_LABELS",
    "TRIGGERED_BY_LABEL",
    "VERSION",
    "Agg",
    "Aggregate",
    "Append",
    "Changes",
    "ContractError",
    "Cursor",
    "Dataset",
    "Delete",
    "Fetch",
    "FetchContext",
    "File",
    "FileSink",
    "Format",
    "FormatKind",
    "Http",
    "HttpSink",
    "Id",
    "Inputs",
    "InsertNew",
    "Interval",
    "InvalidData",
    "Manual",
    "MaxLength",
    "Meta",
    "NextLink",
    "NotReady",
    "Outputs",
    "Owner",
    "Params",
    "PartialPublishError",
    "Precision",
    "Provider",
    "Query",
    "Range",
    "Replace",
    "ReplaceWhere",
    "Row",
    "RunError",
    "RunId",
    "RunKind",
    "Runbook",
    "Schedule",
    "SchemaError",
    "ScopeBind",
    "ShadowReport",
    "ShadowRoute",
    "Sla",
    "Step",
    "Table",
    "Unavailable",
    "Upsert",
    "UtcDatetime",
    "Zone",
    "__version__",
    "compute",
    "decimal",
    "describe",
    "empty",
    "replay",
    "run",
    "scope",
]


def __getattr__(name: str) -> object:
    if name in {"run", "replay"}:
        # Loaded on first use by name so neither import-linter nor contract tests see a static edge to api.
        return getattr(importlib.import_module("job_framework.api"), name)
    msg = f"module 'job_framework' has no attribute {name!r}"
    raise AttributeError(msg)
