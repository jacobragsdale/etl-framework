"""etl-framework: the run loop ETL jobs share. A job declares its params, inputs and outputs, and transforms inputs to
outputs in a pure function; the framework loads, checks, snapshots and publishes the same way for every job.

    import etl_framework as etl

`etl.run` and `etl.replay` load the run loop on first use, so job code, which imports this package for its
declarations, imports nothing that reads or writes."""

from typing import TYPE_CHECKING

from etl_framework.errors import CheckFailed, InvalidData, NotReady, PartialPublishError, Unavailable
from etl_framework.inputs import File, Http, Inputs, Query
from etl_framework.interval import Interval
from etl_framework.meta import JobMeta, Meta, Owner, Runbook, Sla, Tier
from etl_framework.outputs import Append, Changes, Delete, FileSink, HttpSink, InsertNew, Manual, Outputs, Range, Replace, ReplaceWhere, Table, Upsert
from etl_framework.params import Params
from etl_framework.rows import MaxLength, Precision, Row, Zone
from etl_framework.version import VERSION

if TYPE_CHECKING:
    from etl_framework.api import export_manifest, replay, run

__all__ = [
    "VERSION",
    "Append",
    "Changes",
    "CheckFailed",
    "Delete",
    "File",
    "FileSink",
    "Http",
    "HttpSink",
    "Inputs",
    "InsertNew",
    "Interval",
    "InvalidData",
    "JobMeta",
    "Manual",
    "MaxLength",
    "Meta",
    "NotReady",
    "Outputs",
    "Owner",
    "Params",
    "PartialPublishError",
    "Precision",
    "Query",
    "Range",
    "Replace",
    "ReplaceWhere",
    "Row",
    "Runbook",
    "Sla",
    "Table",
    "Tier",
    "Unavailable",
    "Upsert",
    "Zone",
    "export_manifest",
    "replay",
    "run",
]


def __getattr__(name: str) -> object:
    if name in {"run", "replay", "export_manifest"}:
        from etl_framework import api  # noqa: PLC0415 -- the run loop loads on first use, which job code never makes

        return getattr(api, name)
    msg = f"module 'etl_framework' has no attribute {name!r}"
    raise AttributeError(msg)
