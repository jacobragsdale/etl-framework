"""What the tests share: a small job built in code, a fake SQL source that records what it is asked, and a runtime that
loads through it and publishes to Parquet tables and files under `tmp_path`."""

from collections.abc import Callable, Generator, Mapping
from contextlib import AbstractContextManager, contextmanager, nullcontext
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from types import ModuleType
from typing import Annotated

import httpx
import pyarrow as pa
from fi_core.data import Bind
from fi_core.data.loader import Loader
from fi_core.environments import NoopDestination
from fi_core.files import FileSource, ParquetDestination
from fi_core.storage import Root

import job_framework as jf
from job_framework import contract, runs
from job_framework.contract import Job

DAY = date(2026, 11, 5)
CLOCK = datetime(2026, 11, 6, 7, 0, tzinfo=UTC)
META = jf.Meta(owner=jf.Owner(team="Contoso Data", primary="data-oncall", email="data@contoso.com"), runbook="Reports that read daily_prices go stale.")


class Price(jf.Row):
    security_id: Annotated[str, jf.MaxLength(12)]
    price_date: date
    close: Annotated[Decimal, jf.Precision(18, 6)]


PRICES_SQL = "SELECT security_id, price_date, close FROM dbo.prices WHERE price_date = %(as_of_date)s"


def prices(*rows: tuple[str, date, str]) -> pa.Table:
    return pa.table(
        {"security_id": [row[0] for row in rows], "price_date": pa.array([row[1] for row in rows], pa.date32()), "close": pa.array([Decimal(row[2]) for row in rows], pa.decimal128(18, 6))}
    )


@dataclass
class FakeSql:
    """A SQL source: each query's answer, and every call in order, `begin` and `end` for a read-only transaction."""

    answers: Mapping[str, pa.Table]
    events: list[str] = field(default_factory=list)

    def fetch(self, query: object, binds: Mapping[str, Bind], /) -> pa.Table:
        self.events.append(f"fetch {sorted(binds)}")
        return self.answers[str(query)]

    @contextmanager
    def read_only(self) -> Generator[FakeSql]:
        self.events.append("begin")
        yield self
        self.events.append("end")


def module(folder: Path, name: str = "contoso_job", **exports: object) -> ModuleType:
    """A job module, as though `folder / "job.py"` defined `exports`."""
    made = ModuleType(name)
    made.__file__ = str(folder / "job.py")
    for key, value in exports.items():
        setattr(made, key, value)
    return made


class PriceInputs(jf.Inputs):
    prices = jf.Query(Price, source="db", sql=PRICES_SQL, empty="allow")


class PriceOutputs(jf.Outputs):
    daily_prices = jf.Table(Price, destination="warehouse", table="daily_prices", key=("security_id", "price_date"), write=jf.ReplaceWhere(date="price_date"))


class AppendOutputs(jf.Outputs):
    daily_prices = jf.Table(Price, destination="warehouse", table="daily_prices", write=jf.Append())


def copy(inputs: PriceInputs) -> PriceOutputs:
    return PriceOutputs(daily_prices=inputs.prices)


def price_job(folder: Path, **exports: object) -> Job:
    """A job that reads the day's prices from `db` and writes them to `warehouse.daily_prices`, unless `exports`
    replace its parts."""
    found: dict[str, object] = {"Meta": META, "Inputs": PriceInputs, "Outputs": PriceOutputs, "transform": copy}
    if exports.get("Outputs") is AppendOutputs and "transform" not in exports:
        found["transform"] = lambda inputs: AppendOutputs(daily_prices=inputs.prices)
    made = module(folder)
    for key, value in (found | exports).items():
        setattr(made, key, value)
    return contract.read(made)


@dataclass
class Harness:
    """A runtime over a fake SQL source named `db`, publishing tables to `tmp/warehouse` and files to `tmp/files`."""

    folder: Path
    sql: FakeSql
    broken: set[str] = field(default_factory=set)
    """Destinations that fail when opened."""
    api: Callable[[httpx.Request], httpx.Response] = lambda _request: httpx.Response(200)
    """The `api` destination's answer to each request."""
    sent: list[httpx.Request] = field(default_factory=list)

    @property
    def snapshots(self) -> Root:
        return Root.at(self.folder / "snapshots")

    def loader(self) -> AbstractContextManager[Loader]:
        return nullcontext(Loader({"db": self.sql, "file": FileSource()}))

    def destination(self, name: str) -> AbstractContextManager[object]:
        if name in self.broken:
            msg = f"{name} is down"
            raise ConnectionError(msg)
        if name.startswith("files"):
            return nullcontext(Root.at(self.folder / name))
        if name == "api":

            def answer(request: httpx.Request) -> httpx.Response:
                self.sent.append(request)
                return self.api(request)

            return httpx.Client(base_url="https://api.contoso.com", transport=httpx.MockTransport(answer))
        if name == "noop":
            return nullcontext(NoopDestination(name))
        return nullcontext(ParquetDestination(Root.at(self.folder / name)))

    def runtime(self) -> runs.Runtime:
        return runs.Runtime(None, self.snapshots, clock=lambda: CLOCK, open_loader=self.loader, open_destination=self.destination)

    def run(self, job: Job, **request: object) -> runs.Result:
        options: dict[str, object] = {"interval": jf.Interval.day(DAY), **request}
        return runs.run(job, runs.Request(**options), self.runtime())  # ty: ignore[invalid-argument-type] -- a test's options

    def table(self, name: str, destination: str = "warehouse") -> pa.Table:
        return Root.at(self.folder / destination / f"{name}.parquet").read_arrow_table()


def harness(folder: Path, *rows: tuple[str, date, str]) -> Harness:
    return Harness(folder, FakeSql({PRICES_SQL: prices(*(rows or (("XS1", DAY, "101.5"), ("XS2", DAY, "99"))))}))
