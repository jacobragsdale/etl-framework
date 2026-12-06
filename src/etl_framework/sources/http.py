"""HTTP/REST JSON source (`kind = "http"` in `environments.toml`).

A failed connection, timeout, or 429/502/503/504 reply raises `Unavailable` (exit code 3, so Airflow auto-retries when
`retry_safe=True`). Client errors (4xx) raise `InvalidData` (exit code 4, fail fast). Responses exceeding `max_rows`
raise `TooManyRowsError` (exit code 4)."""

import json
import logging
import time
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Annotated, Literal, Protocol

import httpx
import pandas as pd
from pydantic import Field, HttpUrl

from etl_framework.databases.base import TooManyRowsError
from etl_framework.errors import InvalidData, Unavailable
from etl_framework.logs import ms_since
from etl_framework.params import Model

log = logging.getLogger(__name__)
_TRANSIENT_STATUS = frozenset({429, 502, 503, 504})


class HttpSourceConfig(Model):
    kind: Literal["http"] = "http"
    url: HttpUrl
    """Base URL; each `etl.Http(path=...)` resolves relative to this URL."""
    headers: dict[str, str] = Field(default_factory=dict)
    """Headers sent on every call, e.g. `{ Authorization = "Bearer ${API_TOKEN}" }`."""
    timeout_s: Annotated[float, Field(gt=0)] = 30.0
    """Per-request timeout in seconds."""
    max_rows: Annotated[int, Field(ge=1)] = 1_000_000
    """Maximum records accepted from a single endpoint call."""
    max_concurrent: Annotated[int, Field(ge=1)] | None = None
    """Accepted so a `trellis` source table serves both frameworks; `etl-framework` does not use it."""


class HttpSourceProtocol(Protocol):
    @property
    def name(self) -> str: ...

    def fetch(self, path: str, *, method: Literal["GET", "POST"], params: Mapping[str, str], records_path: str | None, what: str) -> pd.DataFrame: ...


def build_client(config: HttpSourceConfig, *, transport: httpx.BaseTransport | None = None) -> httpx.Client:
    """HTTP client with an explicit deadline on every call and connection-only retries."""
    chosen = transport if transport is not None else httpx.HTTPTransport(retries=3)
    return httpx.Client(base_url=str(config.url), headers=config.headers, timeout=config.timeout_s, transport=chosen)


@dataclass(frozen=True)
class HttpSource:
    name: str
    client: httpx.Client
    max_rows: int
    timeout_s: float

    def fetch(self, path: str, *, method: Literal["GET", "POST"], params: Mapping[str, str], records_path: str | None, what: str) -> pd.DataFrame:
        start = time.perf_counter()
        try:
            response = self.client.request(method, path, params=params or None, timeout=self.timeout_s)
        except (httpx.TransportError, TimeoutError, OSError) as error:
            msg = f"{what}: HTTP transport error calling {path}: {error}"
            raise Unavailable(msg) from error
        log.info("http", extra={"source": self.name, "method": method, "url": str(response.request.url), "status": response.status_code, "ms": ms_since(start)})
        if response.status_code in _TRANSIENT_STATUS:
            msg = f"{what}: {path} replied HTTP {response.status_code}"
            raise Unavailable(msg)
        if response.status_code >= 400:  # noqa: PLR2004 -- HTTP error threshold
            msg = f"{what}: {path} replied HTTP {response.status_code}: {response.text[:500]}"
            raise InvalidData(msg)
        try:
            payload: object = json.loads(response.content)
        except json.JSONDecodeError as error:
            msg = f"{what}: {path} returned invalid JSON: {error}"
            raise InvalidData(msg) from error
        records = _extract_records(payload, records_path, what=what)
        if len(records) > self.max_rows:
            raise TooManyRowsError(what, self.max_rows)
        if not records:
            return pd.DataFrame()
        return _records_to_frame(records, what=what)


def _extract_records(payload: object, records_path: str | None, *, what: str) -> list[dict[str, object]]:
    current: object = payload
    if records_path is not None:
        for segment in records_path.split("."):
            if not isinstance(current, Mapping):
                msg = f"{what}: JSON response has no key path {records_path!r} (missing {segment!r})"
                raise InvalidData(msg)
            mapping = {str(k): v for k, v in current.items()}
            if segment not in mapping:
                msg = f"{what}: JSON response has no key path {records_path!r} (missing {segment!r})"
                raise InvalidData(msg)
            current = mapping[segment]
    if not isinstance(current, list):
        msg = f"{what}: expected a JSON array of objects, got {type(current).__name__}"
        raise InvalidData(msg)
    records: list[dict[str, object]] = []
    for index, item in enumerate(current):
        if not isinstance(item, Mapping):
            msg = f"{what}: record {index} is {type(item).__name__}, expected JSON object"
            raise InvalidData(msg)
        records.append({str(k): v for k, v in item.items()})
    return records


def _records_to_frame(records: list[dict[str, object]], *, what: str) -> pd.DataFrame:
    keys = list(records[0])
    if any(list(record) != keys and set(record) != set(keys) for record in records):
        msg = f"{what}: JSON records do not all have the same fields"
        raise InvalidData(msg)
    return pd.DataFrame({name: pd.Series([record[name] for record in records], dtype=object, name=name) for name in keys})
