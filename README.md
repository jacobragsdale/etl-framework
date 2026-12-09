# job-framework

The run loop batch jobs share. A job declares what it reads and writes, and transforms one into the other in a pure
pandas function; the framework loads, checks, snapshots and publishes the same way for every job:

- **Checks before any write.** Destination tables are checked against their rows before anything loads, outputs are
  conformed and checked after the transform, and nothing is written unless every check passed.
- **One transaction per destination**, with a ledger row written in it, so `job resume` finishes a failed publish
  without writing anything twice, and a rerun of a day replaces it.
- **Snapshots that replay.** Every run saves its inputs as loaded; `job replay` runs today's code on them and diffs the
  writes, and `job regress` does it for a job's recent runs.
- **A laptop is enough.** `job run JOB --fixture --publish` runs on the job's fixture and writes Parquet tables in dev,
  with no database and no Docker.

It is built on `fi-core` (rows, datasets, the loader, drivers, files, HTTP, storage, logs, environments) and
`fi-job-contract` (exit codes, termination status, the manifest, alert formatting), and adds the batch shape:
intervals, write modes and their change plan, the ledger, file and HTTP sinks, snapshots, and the `job` command.

## A job

```python
from datetime import date
from decimal import Decimal
from typing import Annotated

import job_framework as jf

Meta = jf.Meta(owner=jf.Owner(team="Contoso Data", primary="data-oncall", email="data@contoso.com"), runbook="Reports that read daily_prices go stale.", schedule="0 6 * * 1-5")


class Price(jf.Row):
    security_id: Annotated[str, jf.MaxLength(12)]
    price_date: date
    close: Annotated[Decimal, jf.Precision(18, 6)]


class Inputs(jf.Inputs):
    prices = jf.Query(Price, source="source", sql="SELECT security_id, price_date, close FROM dbo.prices WHERE price_date = %(as_of_date)s", empty="not_ready")


class Outputs(jf.Outputs):
    daily_prices = jf.Table(Price, destination="warehouse", table="daily_prices", key=("security_id", "price_date"), write=jf.ReplaceWhere(date="price_date"))


def transform(inputs: Inputs) -> Outputs:
    return Outputs(daily_prices=inputs.prices.drop_duplicates(["security_id", "price_date"], keep="last"))
```

## Start

```sh
uv run --with job-framework job new repo contoso-prices prices
cd contoso-prices
uv run job run prices --fixture              # load from the fixture, transform, check; writes nothing
uv run job run prices --fixture --publish    # and write dev's Parquet tables
uv run pytest                                # the job's contract tests
```

## Docs

They ship with the package, so `uv run job docs PAGE` prints the ones for the installed version.

| Page | For |
|---|---|
| `tutorial` | A first job, from `job new repo` to a dev publish |
| `how-to` | Recipes: APIs called with a table's ids, files, HTTP outputs, write modes, reruns, deploys |
| `reference` | Every name job code uses |
| `operations` | Commands, settings, the environments file, snapshots, the ledger, exit codes |
| `how-a-run-works` | The six steps of a run, and why it is shaped this way |
| `agent-guide` | What an agent working in a job repo needs |

[docs/design.md](docs/design.md) records the first design and [docs/platform-and-airflow3-design.md](docs/platform-and-airflow3-design.md)
how jobs are scheduled and deployed.

## Developing

```sh
uv sync
uv run ruff check . && uv run ruff format --check . && uv run ty check && uv run lint-imports && uv run pytest
```

`fi-core` and `fi-job-contract` are path dependencies on sibling checkouts (see `pyproject.toml`).
