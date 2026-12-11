# How-to recipes

Each recipe is one task, in a job that already runs. Every name is in `job docs reference`.

The recipes share these rows:

```python
from datetime import date
from decimal import Decimal
from typing import Annotated

import pandas as pd

import job_framework as jf


class Position(jf.Row):
    account_id: Annotated[str, jf.MaxLength(20)]
    security_id: Annotated[str, jf.MaxLength(12)]
    as_of: date
    quantity: Annotated[Decimal, jf.Precision(18, 4)]


class Price(jf.Row):
    security_id: Annotated[str, jf.MaxLength(12)]
    close: Annotated[Decimal, jf.Precision(18, 6)]
```

## Call an API with ids from a table

Declare the need, and fill it from the other input with `.given`. The API is called once the table has loaded,
in batches of `batch_size` ids:

```python
class Inputs(jf.Inputs):
    positions = jf.Query(Position, source="warehouse", sql="SELECT account_id, security_id, as_of, quantity FROM positions WHERE as_of = %(as_of_date)s", empty="not_ready")
    prices = jf.Http(
        Price,
        source="pricing_api",
        path="/v1/prices",
        method="POST",
        body={"ids": "{ids}", "date": "{as_of_date}"},
        records_path="data.prices",
        rename={"instrument.id": "security_id", "close.value": "close"},
        needs={"ids": list[str]},
        batch_size=500,
        empty="not_ready",
    ).given(ids=positions["security_id"])
```

`pricing_api` is an `http` source in `environments.toml`, with its base URL and headers. For pages, pass
`paginate=jf.NextLink(path="links.next")` or `jf.Cursor(...)`.

## Read a file

`jf.File(Row, path="reference/calendar.csv", empty="error")` reads a file beside the job. With `source=` it reads
under that source's root instead, and `{as_of_date}` in the path is the run's day.

## Write a file for another team

```python
class Report(jf.Outputs):
    positions = jf.FileSink(Position, destination="drop_zone", path="positions/{as_of_date}.csv", write=jf.Replace())
```

`drop_zone` is a `file` destination (`root = "abfs://..."` or a folder). The file is written whole or not at all, and
derives the asset URI `fi://file/drop_zone/positions`. `.xlsx` writes datetimes as the wall time of their column's
`Zone`, and takes `Replace()` only. `Append()` serializes concurrent writes to the same target file via
`_job_framework/locks/<sha256>.lock` (atomic `O_EXCL` on local/SMB/NFS; check-then-write on ADLS, so keep
`max_active_runs=1` when appending to ADLS). Pass `key=("account_id", "security_id")` when the file's rows have one,
as the table it shares a row with does: `job replay` and `job diff` then match rows by it, rather than listing each
changed row as one removed and one added.

## POST records to an API

```python
class Feed(jf.Outputs):
    positions = jf.HttpSink(Position, destination="risk_api", path="/v1/positions", idempotent=True, batch_size=1000)
```

Say whether the endpoint applies a request sent twice once. It derives the asset URI `fi://http/risk_api/v1/positions`.
Each request carries an `Idempotency-Key` that is the same for the same rows of the same day. A sink that fails is
recorded as partial. When `idempotent=False`, a failed request is not retried, and `job resume` refuses to send again
until you have checked the endpoint and pass `--force`.

## Choose a write mode

- A daily snapshot table: `ReplaceWhere(date="as_of")`.
- A table keyed by id that the job keeps current: `Upsert()` with `key=`.
- An event log the job only adds to: `InsertNew()` with `key=`, or `Append()` when there is no key; a second
  append of the same day is refused unless `--again`.

A destination's tables commit in one transaction, so an `Append()` that refuses a rerun refuses its whole
destination. Give an `Append()` table its own destination (a second entry in `environments.toml` for the same
database) when the tables beside it must be rerun on their own, as a corrected day's `ReplaceWhere`.
- Anything else: `Manual()`, and return `jf.Changes(...)` from the transform.

## Run for another day or several

`job run JOB --as-of 2026-11-04` runs one day. `--interval 2026-11-01..2026-11-08` (or compact `20261101..20261108`)
runs a week: a query then binds `%(interval_start)s` and `%(interval_end)s`, and one that names `%(as_of_date)s` is
refused before anything is read.

## Try a change on real data

- `job run JOB --from-run RUN` answers every input from a saved run, for its day unless `--as-of` says another (never
  in `prod`).
- `job run JOB --data DIR` answers the datasets DIR has a file for, and reads the rest (never in `prod`).
- `job run JOB --patches DIR` applies patch files to the inputs as they land (never in `prod`).
- `job replay RUN --param key=value --atol 1e-6 --rtol 1e-5` reruns a saved run with other params and diffs the writes
  using absolute and relative tolerances.
- Use `--env-file .env.qa` to load non-secret selectors from another `.env` file, and run `ficore auth login` once on
  your workstation for desktop Key Vault secret lookup.

## Finish a publish that failed

`job show RUN` says which destinations committed, and the termination status's `recover_cmd` names the run. After
fixing the cause, `job resume RUN` publishes the rest from the snapshot (pass `--again` if re-appending an overlapping
interval); what committed is not written again. A sink that began and did not finish, and is not safe to send again
(an `HttpSink` that is not idempotent, a `FileSink` that appends), is refused until you have checked what it wrote
and pass `--force`.

A process killed while publishing (SIGKILL, out of memory) leaves `publish.lock` in the run's folder, and `job resume`
refuses while it is there, naming the host and pid that held it. Check that the process is gone, check the
destinations as above, then delete `SNAPSHOT_ROOT/JOB/RUN_ID/publish.lock` and resume.

## Create the tables in SQL Server or Oracle

`job ddl JOB --dialect mssql` prints the job's tables; `job ddl --ledger dbo.job_publishes --dialect mssql` the
ledger, once per destination. Name the ledger in the destination's `write.ledger`. String primary key columns must
carry `MaxLength(n)` with `n <= 4000` (or `jf.Id` / `Literal[...]`).

## Deploy

Build the image with `docker build --build-arg GIT_SHA=$(git rev-parse HEAD) --build-arg IMAGE=... .` (which runs
`ficore auth check-no-desktop` to verify dev-only desktop auth packages are absent), export
`job manifest --environments environments.toml --environment prod --image ... --output manifest.json` (or set
`FI_ENVIRONMENT=prod`), and give the scheduler both. The manifest lists the active sources, variables, alerting
secrets and `fi://` assets of the section it is exported in, so export it in `prod`, not in the `dev` a `.env` may
set. Each job runs as `job run JOB --label run_kind=scheduled --label schedule=JOB --publish` with `--as-of DATE` in
the `prod` section; `job doctor JOB` there says what is missing (including missing ledger tables or mismatched
destination kinds). A job's `--params` is scheduled only for a params file that exists; without one the run takes the
class's defaults.
