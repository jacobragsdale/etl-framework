# Tutorial: your first job

In this tutorial you make a job repo, run its job on its fixture, change what it computes, add a check, and publish
to dev's Parquet tables. No database is needed. It takes about fifteen minutes.

## 1. Make a repo

```sh
uv run --with job-framework job new repo contoso-prices prices
cd contoso-prices
```

At work, `JOB_FRAMEWORK_PACKAGE_INDEX` names the package index. The repo has one job, `jobs/prices/`:

```text
jobs/prices/
  job.py                  the job
  sql/prices.sql          its query
  tests/fixture/          a CSV per input, and fixture.json with the day it stands for
  tests/test_job.py       its contract tests and transform tests
```

## 2. Run it on its fixture

```sh
uv run job run prices --fixture
```

The output names each input, where it came from, and what each output would write:

```text
prices 01...: checked (exit 0), 2026-11-05..2026-11-06
  input  prices: 2 rows from file:.../jobs/prices/tests/fixture/prices.csv
  output daily_prices: insert 2 -> warehouse/daily_prices
```

`checked` means every check passed and nothing was written. The run's snapshot is in `snapshots/`; `uv run job runs`
lists it, and `uv run job show RUN` prints it again. (`latest` names the newest run on real sources, never a fixture
run.)

## 3. Read the job

Open `jobs/prices/job.py`. It is the whole contract:

```python
from datetime import date
from decimal import Decimal
from typing import Annotated

import job_framework as jf

Meta = jf.Meta(owner=jf.Owner(team="Contoso Data", primary="data-oncall", email="data@contoso.com"), runbook="Reports that read daily_prices show yesterday's prices.")


class Price(jf.Row):
    security_id: Annotated[str, jf.MaxLength(12)]
    price_date: date
    close: Annotated[Decimal, jf.Precision(18, 6)]


class Inputs(jf.Inputs):
    prices = jf.Query(Price, source="source", sql="SELECT security_id, price_date, close_price AS close FROM dbo.prices WHERE price_date = %(as_of_date)s", empty="not_ready")


class Outputs(jf.Outputs):
    daily_prices = jf.Table(Price, destination="warehouse", table="daily_prices", key=("security_id", "price_date"), write=jf.ReplaceWhere(date="price_date"))


def transform(inputs: Inputs) -> Outputs:
    return Outputs(daily_prices=inputs.prices.drop_duplicates(["security_id", "price_date"], keep="last"))
```

- `Price` is a table's columns. A decimal says its precision; a string its longest value.
- `Inputs` reads one query from the source named `source`. `empty="not_ready"` says no rows means the data has not
  landed: the run exits 3, and the scheduler tries again later.
- `Outputs` writes one table. `ReplaceWhere(date="price_date")` deletes the run's day and inserts the frame, so
  rerunning a day replaces it.
- `transform` is pandas in, pandas out. It never opens a connection.

## 4. Change what it computes

Keep only positive prices. Change `transform`:

```python
def transform(inputs: Inputs) -> Outputs:
    prices = inputs.prices.loc[inputs.prices["close"] > 0]
    return Outputs(daily_prices=prices.drop_duplicates(["security_id", "price_date"], keep="last"))
```

Run the tests: `uv run pytest`. The contract tests run the job on its fixture, check it cannot reach a database
through its imports, and publish the fixture twice to Parquet tables in a temporary folder to show a rerun changes
nothing.

## 5. Add a check

A check is a reason not to write. Add one to `job.py`:

```python
def check(inputs: Inputs, outputs: Outputs) -> list[str]:
    if missing := sorted(set(inputs.prices["security_id"]) - set(outputs.daily_prices["security_id"])):
        return [f"{len(missing)} securities lost their price, such as {missing[0]}"]
    return []
```

A run whose check returns a reason exits 5 and writes nothing; `uv run job show RUN` lists the reason.

## 6. Publish to dev

`environments.toml` defines `dev`'s `warehouse` as a folder of Parquet tables. Publish:

```sh
uv run job run prices --fixture --publish
```

`warehouse/daily_prices.parquet` now holds the day, and `warehouse/job_publishes.parquet` the ledger's row for the
run. Run it again: the day is replaced, not doubled.

## 7. Replay

Change the transform again, then replay the last run on its saved inputs, by its id from `uv run job runs`:

```sh
uv run job replay RUN
```

It prints how the writes differ from the run's, and exits 5 when they do. In production, `job regress prices`
replays a job's recent runs the same way before a change ships.

Next: `uv run job docs how-to` for recipes, and `uv run job docs reference` for every name.
