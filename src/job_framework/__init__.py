"""job-framework: the run loop batch jobs share. A job declares what it reads and writes, and transforms one into the
other in a pure pandas function; the framework loads, checks, snapshots and publishes the same way for every job.

    import job_framework as jf

Everything a job's code names is here. `jf.run` and `jf.replay` load the run loop on first use, so job code, which
imports this package for its declarations, imports nothing that reads or writes."""

from typing import TYPE_CHECKING

from fi_core.data import AS_OF, Cursor, Dataset, FetchContext, Id, MaxLength, NextLink, Precision, Provider, Row, ShadowReport, ShadowRoute, UtcDatetime, Zone, compute, decimal, empty
from fi_core.errors import ContractError, InvalidData, NotReady, PartialPublishError, RunError, SchemaError, Unavailable
from fi_core.meta import Meta, Owner, Runbook, Schedule, Sla

from job_framework.inputs import Fetch, File, Http, Inputs, Query
from job_framework.interval import Interval
from job_framework.outputs import Append, Changes, Delete, FileSink, HttpSink, InsertNew, Manual, Outputs, Range, Replace, ReplaceWhere, Table, Upsert
from job_framework.params import Params
from job_framework.version import VERSION

if TYPE_CHECKING:
    from job_framework.api import replay, run

__all__ = [
    "AS_OF",
    "VERSION",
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
    "Runbook",
    "Schedule",
    "SchemaError",
    "ShadowReport",
    "ShadowRoute",
    "Sla",
    "Table",
    "Unavailable",
    "Upsert",
    "UtcDatetime",
    "Zone",
    "compute",
    "decimal",
    "empty",
    "replay",
    "run",
]


def __getattr__(name: str) -> object:
    if name in {"run", "replay"}:
        from job_framework import api  # noqa: PLC0415 -- the run loop loads on first use, which job code never makes

        return getattr(api, name)
    msg = f"module 'job_framework' has no attribute {name!r}"
    raise AttributeError(msg)
