# Reference for job authors

Every name a job's code uses, as `import job_framework as jf`. Operators' reference is `job docs operations`.

## A job module

| Name | Required | What |
|---|---|---|
| `Meta` | yes | `jf.Meta(owner=jf.Owner(...), runbook=...)`: who owns it, what breaks when it fails, when it runs |
| `Inputs` | yes | a subclass of `jf.Inputs` |
| `Outputs` | yes | a subclass of `jf.Outputs` |
| `transform` | yes | `transform(inputs) -> Outputs`, or `transform(inputs, params) -> Outputs` |
| `Params` | no | a subclass of `jf.Params`; then `transform` and `check` may take `params` |
| `check` | no | `check(inputs, outputs) -> list[str]`, or `check(inputs, outputs, params)`: reasons not to write |

`check` receives the outputs as they will be written, conformed to their rows. It does not run when an output
already fails to conform: that run exits 5 with the conformance reasons alone.

## Meta

`jf.Meta(owner, runbook, tier="standard", sla=None, schedule=None, schedule_timezone="America/New_York", schedules=(),
consumes=(), produces=(), retry_safe=None, compute_profile=None, timeout_minutes=None, partitioning=None,
blast_radius=())`

| Field | What |
|---|---|
| `owner` | `jf.Owner(team=, primary=, backup=None, slack=None, email=())`, with at least one of `slack` and `email` |
| `runbook` | `jf.Runbook(impact=, upstream=, steps=())`, or its impact alone as a string |
| `tier` | `"critical"`, `"standard"` or `"best_effort"`; critical needs an `sla` and runbook steps |
| `sla` | `jf.Sla(deadline=time(7, 30), timezone="America/New_York")`, or `"07:30"` |
| `schedule` | a 5-field cron (in `schedule_timezone`); or `schedules=(jf.Schedule(name=, cron=, timezone=, params=), ...)`; or `consumes` assets |
| `retry_safe` | None: derived from the outputs; set, it wins |
| `partitioning` | None: `"daily"` when a query or path names a scope bind (`as_of_date`, `interval_start`, `interval_end`), else `"none"` |

## Rows

A `jf.Row` is a table's columns, one annotation each. Frames are pandas, by one mapping from `fi_core.data.row`:

| Annotation | Frame dtype | Arrow |
|---|---|---|
| `float` | `float64` | `float64` |
| `int`, `int \| None` | `int64`, `Int64` | `int64` |
| `bool`, `bool \| None` | `bool`, `boolean` | `bool` |
| `str` | `str` | `string` |
| `date` | `datetime64[ms]` | `date32` |
| `datetime` (with `jf.Zone`), `jf.UtcDatetime` | `datetime64[us, UTC]` | `timestamp[us, UTC]` |
| `Literal["A", "B"]` | ordered `category` | dictionary |
| `Annotated[Decimal, jf.Precision(p, s)]` | `decimal128(p, s)[pyarrow]` | `decimal128(p, s)` |

No column is ever `object`. Annotations: `jf.MaxLength(n)` for a string, `jf.Precision(p, s)` for a `Decimal`,
`jf.Zone("America/New_York")` for a naive database `datetime`, `jf.Id` (max 64 chars) and `jf.RunId` for ids, and
optional display/rollup markers `jf.Format`, `jf.FormatKind`, `jf.Agg`, `jf.Aggregate`, `jf.Step`. Compare a date
column with `pd.Timestamp(day)`.

## Inputs

Each attribute of an `Inputs` subclass is a `jf.Dataset`, named by the attribute (shared datasets are copied on
assignment, never mutated in place). On an instance it is a frame: `inputs.trades`. `inputs.interval` is the run's
`jf.Interval`, and `inputs.as_of_date` its day, or None for a run of several days. Batch jobs do not pass portfolios,
so an input `Dataset` that declares `per=` is refused when the job loads.

| Factory | Reads |
|---|---|
| `jf.Query(row, source=, sql=, empty=)` | a SQL source. `sql` ending `.sql` is a file beside the module; anything else is inline SQL |
| `jf.File(row, path=, empty=)` | `.parquet`, `.csv`, `.json`, `.jsonl` beside the module, or under `source`'s root |
| `jf.Http(row, source=, path=, empty=)` | a JSON API: `method`, `params`, `body`, `records_path`, `paginate=jf.NextLink(...)` or `jf.Cursor(...)`, `max_pages`, `on_404` |
| `jf.Fetch(row, source=, using=, empty=)` | `using(ctx: jf.FetchContext)`, for an API `Http` cannot describe |

Every factory takes `empty` (`"not_ready"`, `"error"` or `"allow"`), `key`, `rename` (source column or dot-path to
row field, as `{"instrument.id": "security_id"}`), `needs` (`{"ids": list[str]}`), `extra_columns`, `on_invalid`,
`max_invalid`, `check` (`(frame)` or `(frame, as_of_date)`), `max_rows` and `cacheable`; `Query`, `Http` and `Fetch`
also take `batch_on`, `batch_size` and `timeout`. `.given(ids=other["column"])` or `.given(x=jf.compute(fn, other, jf.AS_OF))`
(or `jf.scope("interval_start")`) fills a need from another input. A query binds `as_of_date`, `interval_start`,
`interval_end` and its needs, and nothing else. `jf.describe(dataset)` inspects a dataset's schema and metadata.

## Outputs

| Declaration | Writes | Derived asset URI |
|---|---|---|
| `jf.Table(row, destination=, table=, write=, key=None)` | a SQL table (mssql, oracle), or a dev `parquet-table` | `fi://table/<destination>/<table>` |
| `jf.FileSink(row, destination=, path=, write=, key=None)` | `.parquet`, `.csv`, `.json`, `.jsonl` or `.xlsx` under a `file` destination; `write` is `jf.Replace()` or `jf.Append()`; `.xlsx` only `Replace()`; `key` matches rows in `job diff` and `job replay` | `fi://file/<destination>/<clean_path>` |
| `jf.HttpSink(row, destination=, path=, idempotent=, batch_size=None, format_body=None)` | records POSTed under an `http` destination | `fi://http/<destination>/<clean_path>` |

A `path` may format the scope: `"prices/{as_of_date}.csv"`. Outputs publish in the order declared, table
destinations first. The transform returns `Outputs(name=frame, ...)` with every output.

| Write mode | Operations, in one transaction |
|---|---|
| `jf.Append()` | insert; a second publish of an overlapping interval is refused without `--again`, which refuses its whole destination: give it a destination of its own |
| `jf.Replace()` | delete every row, insert |
| `jf.ReplaceWhere(date=COLUMN)` | delete the run's interval's rows, insert; every inserted row must fall in it |
| `jf.ReplaceWhere(interval=COLUMN, matching=(...))` | the same on a datetime column, and/or rows matching the frame's values |
| `jf.Upsert()` | update or insert by `key` |
| `jf.InsertNew()` | insert rows whose `key` is not there |
| `jf.Manual()` | the transform returns `jf.Changes(delete=jf.Delete(within=jf.Range(...), matching=frame), upsert=, insert_new=, insert=)`; `upsert` and `insert_new` require `key=` |

## Params

`jf.Params` is a strict, frozen pydantic model. `params/default.json` beside the job is its default, else the class's
defaults. `job run --params FILE` and `--param key=value` (including dotted nested paths like `limits.cap=0.1`)
override it through `fi_core.params.apply_overrides`: `Decimal` stays exact, `date` parses from ISO text, and
string-only fields preserve numeric-looking strings such as `"00123"`.

## Standard labels

`jf.RUN_KIND_LABEL`, `jf.SCHEDULE_LABEL`, `jf.TRIGGERED_BY_LABEL`, `jf.ORCHESTRATOR_RUN_ID_LABEL`,
`jf.REQUEST_ID_LABEL`, `jf.STANDARD_LABELS` and `jf.RunKind` are re-exported from `fi_core.meta`. Scheduled manifest
entries emit `--label run_kind=scheduled --label schedule=<name>`.

## Errors and exit codes

Raise these from a transform or a check to end the run with their code:

| Code | Outcome | Raise |
|---|---|---|
| 0 | ok | |
| 1 | error | `jf.RunError` |
| 2 | usage | |
| 3 | not_ready | `jf.NotReady`: the data has not landed; reschedule |
| 4 | unavailable | `jf.Unavailable`: a source is down; retry |
| 5 | invalid_data | `jf.InvalidData`, `jf.SchemaError`, or a failed check: fail fast |
| 6 | partial_publish | `jf.PartialPublishError`: some destinations committed; run `job resume` |

`jf.ContractError` is a contract test's failure.

## Testing

```python
from datetime import date
from decimal import Decimal
from typing import Annotated

import job_framework as jf
from job_framework.testing import frame, inputs


class Price(jf.Row):
    security_id: Annotated[str, jf.MaxLength(12)]
    price_date: date
    close: Annotated[Decimal, jf.Precision(18, 6)]


class Inputs(jf.Inputs):
    prices = jf.Query(Price, source="source", sql="SELECT security_id, price_date, close FROM prices", empty="allow")


prices = frame(Price, {"security_id": "XS1", "close": "1.5"}, defaults={"price_date": date(2026, 11, 5)})
given = inputs(Inputs, as_of="2026-11-05", prices=prices)
assert given.prices["close"].tolist() == [Decimal("1.5")]
assert given.as_of_date == date(2026, 11, 5)
```

- `frame(row, *rows, defaults=None)`: a row's frame, conformed as a load conforms it.
- `inputs(Inputs, as_of=None, interval=None, **frames)`: an `Inputs`; a dataset not given has no rows.
- `ContractTests`: subclass it with `job = module`. Its tests, each running a `check_*` method: `test_meta`,
  `test_params`, `test_sql` (every SQL file exists and binds only the scope and its needs for SQL Server and Oracle,
  and every File/Http/sink template names only allowed binds), `test_manifest`, `test_fixture` (the transform and
  check run on `tests/fixture` under `fi_core.testing.audit_no_io()` and every check passes), `test_idempotency`
  (publishing the fixture's run twice to Parquet tables and files — comparing `.xlsx` by cell values — leaves them
  unchanged and confirms the second run's outcome) and `test_imports` (the job cannot reach I/O through its imports).
