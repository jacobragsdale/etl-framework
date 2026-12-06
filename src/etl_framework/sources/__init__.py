"""Non-SQL sources and pluggable source adapter protocol (aligned with `trellis` / `fi-data`)."""

from etl_framework.sources.http import HttpSource, HttpSourceConfig, HttpSourceProtocol

__all__ = ["HttpSource", "HttpSourceConfig", "HttpSourceProtocol"]
