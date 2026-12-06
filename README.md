# etl-framework

The run loop that firm-wide Python ETL jobs share. A job is a folder of plain Python whose `job.py` declares its
operational contract (`Meta`), what it reads, what it writes and how, and transforms Arrow-backed pandas frames in a
pure function. etl-framework runs everything else the same way for every job: reading from SQL Server, Oracle, HTTP
APIs, files, and pluggable `environments.toml` adapters; checking every output against its row and destination;
saving a snapshot that replays; publishing SQL tables in one transaction with a ledger or writing atomic `FileSink`
and idempotent `HttpSink` outputs; emitting structured exit codes and Slack/Email alerts; and exporting a
deterministic `jobs-manifest.json` for Airflow 3 and Kustomize. Jobs live in their own repos and run in a container.

```python
Meta = etl.Meta(
    owner=etl.Owner(team="Fixed Income Quant", primary="jacob", slack="#fi-etl-alerts"),
    tier="standard",
    runbook=etl.Runbook(impact="Morning optimizers lack updated daily positions."),
    consumes=("etl://source/dbo.trades",),
    schedule="0 6 * * 1-5",
)


class Inputs(etl.Inputs):
    trades = etl.Query(Trade, database="source", sql="sql/trades.sql", empty="allow")
    accounts = etl.Query(Account, database="source", sql="sql/accounts.sql", empty="fail")


class Outputs(etl.Outputs):
    positions = etl.Table(DailyPosition, database="warehouse", table="daily_positions", key=("trade_date", "account_id", "security_id"), write=etl.ReplaceWhere(interval="trade_date"))


def transform(inputs: Inputs, params: Params) -> Outputs: ...
```

## Start a job repo

You need [uv](https://docs.astral.sh/uv/) and git.

```sh
uvx --from git+https://github.com/jacobragsdale/etl-framework@v0.1.0 etl new repo pricing-etl prices
cd pricing-etl
uv run pytest
```

The repo holds one job, `jobs/prices/`, copied from the package's example: daily positions from trades. Around it are
a README that maps each kind of change to the file it goes in, a `Dockerfile`, a `.env.example`, and the agent files
`etl sync` keeps current. `uv run etl new job NAME` adds a job, and `uv run etl manifest` exports
`jobs-manifest.json` for Airflow 3 and Kustomize. To take etl-framework from an internal package index instead of
GitHub, pass `--index URL`, or set `ETL_PACKAGE_INDEX` once so every `etl new repo` uses it.

## Documentation

The docs ship with the package, so a job repo reads the ones for the version it installed: `uv run etl docs` lists
them and `uv run etl docs PAGE` prints one.

- [Run, replay and check your first job](src/etl_framework/docs/tutorial.md): a tutorial, on the example's fixture,
  with no database.
- [How-to guides](src/etl_framework/docs/how-to.md): publish to a database for the first time, finish a run that
  published partly, find out why a run failed, check a change against production runs, and write a table whose changes
  depend on what it holds.
- [Reference](src/etl_framework/docs/reference.md): the job contract (`Meta`, `Params`, `Inputs`, `Outputs`), Arrow-backed
  pandas rows, write modes, non-SQL sinks, structured exit codes, `environments.toml`, alerting, commands, snapshot
  files, the ledger and the testing API.
- [How etl-framework is put together](src/etl_framework/docs/explanation.md): why the framework owns the loop, why
  nothing about a table is assumed, and how reruns, the ledger and all-or-nothing publishing fit together.
- [Platform architecture and Airflow 3 orchestration](docs/platform-and-airflow3-design.md): the Airflow 3 DAG
  factory blueprint driven by `etl manifest`, morning-chain synergy with `trellis`, Control-M bridging on exit code 3,
  Kustomize boundaries, Slack/Email Cloud Agent alerting, `fi-data` / `fi-datasets` convergence, and The thirty-line test.
- [The design](docs/design.md): the v0.1 core design decisions and [ADR 0001](docs/adr/0001-pandas-with-arrow-backed-columns.md).

## Develop etl-framework

```sh
uv sync
uv run pre-commit run --all-files   # ruff, ty, the lockfile and the import contract
uv run pytest                        # the unit tests and the example's own
uv run pytest -m integration         # against real SQL Server and Oracle: see tests/integration/README.md
```

[AGENTS.md](AGENTS.md) maps every module and lists the rules to keep.
