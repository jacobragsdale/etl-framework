## etl-framework

This repo's jobs run on etl-framework {version}. A job is a folder in `jobs/`, whose `job.py` exports `Meta`, `Params`,
`Inputs`, `Outputs` and `transform(inputs, params) -> Outputs`, and may export `check(inputs, outputs, params) ->
list[str]`. Frames are Arrow-backed `pandas.DataFrame` (numpy `float64` for floats, `pd.ArrowDtype` for every other
column, never `object`). The framework loads the inputs, runs the transform, checks every output, saves a snapshot,
and only then, with `etl run --publish`, writes each SQL database in one transaction with a ledger (or writes atomic
`FileSink` / idempotent `HttpSink` outputs) and dispatches configured Slack/Email alerts.

Rules to keep:

- Job code does no I/O: `job.py`, `rows.py` and what they import never reach a database, a file or the network. The
  Architecture tests fail on any import chain that could. Data arrives in `Inputs`; results leave in `Outputs`.
- Every job exports `Meta = etl.Meta(owner=..., tier=..., runbook=...)`. `tier="critical"` jobs also require `sla` and
  `runbook.steps`. `etl manifest` uses `Meta` and `Outputs` to generate `jobs-manifest.json` for Airflow 3 and Kustomize.
- A query binds only the run's interval (`%(interval_start)s`/`%(interval_end)s` in SQL Server,
  `:interval_start`/`:interval_end` in Oracle). Params never change what is read, so a replay with other params reads
  the same snapshot.
- Every SQL output names its write mode: `Append`, `Replace`, `ReplaceWhere`, `Upsert`, `InsertNew`, or `Manual` with
  `Changes`. Non-SQL outputs use `FileSink` (Parquet/CSV/JSON/Excel) or `HttpSink` (`idempotent=True|False`).
- Every `Decimal` column names its `Precision`, every `datetime` column its `Zone`; in a frame, datetimes are UTC.
- Every input (`Query`, `File`, `Http`) names `empty="fail"` or `empty="allow"`.
- Exit codes (`fi-job-contract`): `0` success, `1` unexpected/config error, `2` CLI usage, `3` `NotReady` (reschedule
  cleanly), `4` `Unavailable` (retry), `5` `InvalidData`/`CheckFailed` (fail fast), `6` `PartialPublish` (fail fast,
  run `etl resume`). Phase status is written to `JOB_STATUS_PATH` / `/dev/termination-log`.
- Every dataset has a file in the job's `tests/fixture/`, and `fixture.json` gives the fixture's interval.

Commands:

```sh
uv run pytest                                     # Architecture, Conformance, and job tests on fixtures
uv run etl describe JOB                           # meta, params, inputs and outputs as JSON
uv run etl manifest                               # deterministic jobs-manifest.json for Airflow 3 & Kustomize
uv run etl run JOB --params jobs/JOB/params/default.json --data jobs/JOB/tests/fixture
uv run etl replay JOB RUN_ID [--params FILE]      # a saved run again, with the code of the day
uv run etl regress JOB --last 10                  # recent published runs replayed; exit 1 if anything changed
uv run etl ddl JOB --dialect mssql                # CREATE TABLE for the job's SQL tables
uv run etl docs reference                         # the job contract, write modes, sinks, settings, exit codes
```

The README's table maps each kind of change to the file it goes in. The skills in `.agents/skills/etl-*` cover making
a job, porting an existing one, and finding out why a run failed.
