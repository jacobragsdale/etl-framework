# Reference

The job contract, Arrow-backed pandas rows, inputs, sinks, `Meta`, exit codes, alerting, commands, settings and files
of etl-framework.

## Job module

A job is a module, `jobs/JOB/job.py` in a job repo, listed as an entry point in the `etl_framework.jobs` group of the
repo's `pyproject.toml`. The entry point's name is the job's name in snapshots, logs, manifests and the ledger; a
module that is not listed is named by its module path. The module exports:

| Name | Required | What it is |
|---|---|---|
| `Meta` | yes (checked by Architecture tests) | An `etl.Meta(...)` operational contract: owner, tier, SLA, runbook, Asset URIs, schedule, retry safety. |
| `Params` | yes | A subclass of `etl.Params`: the job's parameters. |
| `Inputs` | yes | A subclass of `etl.Inputs`: one `Query`, `File` or `Http` attribute per dataset. |
| `Outputs` | yes | A subclass of `etl.Outputs`: one `Table`, `FileSink` or `HttpSink` attribute per output sink. |
| `transform(inputs, params)` | yes | Pure function returning an instance of `Outputs`, with every declared output by name. |
| `check(inputs, outputs, params)` | no | Returns a list of reasons not to publish; may raise `etl.NotReady` to defer or `etl.InvalidData` to fail fast. |

The module, and everything it imports, must not reach a database driver, an HTTP client, alerting, storage, or the run
loop's modules; the Architecture tests list the import chain if it does. `main.py` and tests are not job code.

## Operational contract (`Meta`)

```python
Meta = etl.Meta(
    owner=etl.Owner(team="Fixed Income Quant", primary="fi-oncall", backup="fi-backup", slack="#fi-etl-alerts", email=("fi-quant@example.com",)),
    tier="standard",  # "critical" | "standard" | "best_effort"
    sla=etl.Sla(deadline=time(7, 30), timezone="America/New_York", warn_before_minutes=15),
    runbook=etl.Runbook(impact="...", upstream="...", steps=("...",), url=None),
    consumes=("etl://source/dbo.trades",),
    produces=(),  # extra Asset URIs beyond auto-derived Outputs sinks
    schedule="0 6 * * 1-5",
    retry_safe=None,  # None derives from Outputs; False prevents blind Airflow auto-retries
    blast_radius=(),
    snapshot_mode="full",  # "full" | "on_failure" | "metadata_only": which runs keep Parquet frames
)
```

`Owner` requires a non-empty `team`, `primary`, and at least one of `slack` or `email`. `Runbook` requires a non-empty
`impact`. `tier="critical"` jobs must also declare `sla` and non-empty `runbook.steps`.

`snapshot_mode` says which runs keep their Parquet inputs and outputs in the snapshot; every run keeps `run.json` and
`params.json`. `full` keeps them for every run. `on_failure` keeps them only for a run that failed (a check, the
transform, or a publish, including a partial one), so `etl replay` and `etl resume` still work on failures, but a run
that passed cannot be replayed or regressed. `metadata_only` keeps none, so no run can be replayed or resumed. In every
mode, a run that is not ready (exit `3`) keeps none, so a polling run writes two small files.

## Rows (ADR 0001)

A row is a subclass of `etl.Row` with one annotated attribute per column, in column order. Frames are
`pandas.DataFrame` where float columns are numpy `float64`, every other column is Arrow-backed (`pd.ArrowDtype`), and
no column is `object`. `Row.schema()` returns the pandas dtype mapping and `Row.arrow_schema()` returns the canonical
`pyarrow.Schema`.

| Annotation | Pandas dtype | PyArrow type | Requires |
|---|---|---|---|
| `int` | `int64[pyarrow]` | `int64` | |
| `float` | `float64` (numpy) | `double` | |
| `Annotated[Decimal, etl.Precision(P, S)]` | `decimal128(P, S)[pyarrow]` | `decimal128(P, S)` | `1 <= P <= 38`, `0 <= S <= P` |
| `str`, or `Annotated[str, etl.MaxLength(N)]` | `string[pyarrow]` | `string` | `N >= 1` |
| `bool` | `bool[pyarrow]` | `bool` | |
| `date` | `date32[day][pyarrow]` | `date32[day]` | |
| `Annotated[datetime, etl.Zone(NAME)]` | `timestamp[us, tz=UTC][pyarrow]` | `timestamp[us, tz=UTC]` | an IANA zone name |

`T | None`, or `Annotated[T, ...] | None`, makes a column nullable. A column name is lower-case letters, digits and
underscores, starting with a letter or an underscore. `Zone` names the zone a datetime's naive values are in, in
sources and destinations; in a frame, every datetime is UTC.

Every frame that enters or leaves a job passes through `rows.conform`:

- Its columns must match the row's exactly, matched without regard to case.
- A value converts only without loss: an integer type to `int`, a decimal or integer to a `Decimal` whose exact cast
  preserves every digit, a datetime at midnight to `date`, `0` and `1` to `bool`, text to any type. A float never
  converts to an `int` or a `Decimal`.
- A naive datetime from a source is localized in its column's zone (raising on ambiguous or nonexistent DST times). A
  naive datetime in a transform's output is refused.
- Non-null columns have no nulls, floats are finite, and strings are at most their `MaxLength`.

## Inputs

### `etl.Query(row, *, database, sql, empty)`

Rows a SQL file selects from a database configured via `environments.toml` (`[environments.<env>.sources.NAME]`) or
`ETL_DATABASES__NAME__*`. Binds only the run's interval as naive UTC datetimes: `%(interval_start)s` /
`%(interval_end)s` in SQL Server, `:interval_start` / `:interval_end` in Oracle.

### `etl.File(row, *, path, empty, source=None)`

A `.csv` or `.parquet` file by path, URL, or named `file` source in `environments.toml`. `{start}` and `{end}` in
`path` format the interval's ends. CSV values are read as raw text and converted by `rows.conform`; empty fields are
null.

### `etl.Http(row, *, source, path, empty, method="GET", params=None, records_path=None)`

Rows fetched as JSON records from a named `http` source in `environments.toml`. `{start}` and `{end}` format in both
`path` and `params`. Set `records_path="data.items"` when the array is nested inside an envelope object. Transport
errors, timeouts, and HTTP 429/502/503/504 raise `Unavailable` (exit code `3`); 4xx responses raise `InvalidData`
(exit code `4`).

### A run on files

A run given a folder of files (`--data DIR`, or `data=` from Python) reads each dataset that has `NAME.csv` or
`NAME.parquet` there instead of its source.

## Outputs

### `etl.Table(row, *, database, table, write, key=None)`

Writes to a SQL Server or Oracle table in one transaction per database, alongside a ledger row per table.

| Mode | Operations | Needs `key` | Derived `retry_safe` |
|---|---|---|---|
| `etl.Append()` | insert | no | `False` (ledger refuses overlapping interval unless `--again`) |
| `etl.Replace()` | delete every row, insert | no | `True` |
| `etl.ReplaceWhere(interval=COLUMN, matching=(COLUMN, ...))` | delete matching/interval rows, insert | no | `True` |
| `etl.Upsert()` | update existing keys, insert new keys | yes | `True` |
| `etl.InsertNew()` | insert keys not in table | yes | `True` |
| `etl.Manual()` | `Changes` returned by `transform` | for upsert/insert_new | `False` (override on `Meta` if idempotent) |

### `etl.FileSink(row, *, path, format=None, write=Replace(), destination=None, key=None)`

Writes a conformed frame atomically (write to temporary file, rename into place) as `"parquet"`, `"csv"`, `"json"`, or
`"xlsx"` (inferred from extension when `format=None`), plus a companion `.FILENAME.etl-ledger.json` sidecar recording
`run_id`, `interval`, `rows`, `sha256`, and `rerun_safe`. `Replace()` is `retry_safe=True`; `Append()` refuses
overlapping intervals unless `--again` and is `retry_safe=False`.

### `etl.HttpSink(row, *, destination, path, method="POST", idempotent=True, idempotency_header="Idempotency-Key", batch_size=1000, key=None)`

Posts conformed records in JSON batches to a named `http` destination in `environments.toml`. When `idempotent=True`,
attaches a content-addressed SHA-256 `Idempotency-Key` header per `(job, output, interval, batch, content_hash)` and sets
`retry_safe=True`. When `idempotent=False`, forces `retry_safe=False` so schedulers never blindly auto-retry.

## Unified exit codes (`fi-job-contract`)

Shared identically across `etl-framework`, `trellis`, and orchestrators (alongside phase-written JSON status to `JOB_STATUS_PATH` / `/dev/termination-log`):

| Exit code | Exception / Failure kind | Orchestrator action |
|---|---|---|
| `0` | Success (`checked` or `published`) | Emit declared `produces` Assets. |
| `1` | `EtlError` / unexpected code or config error | Fail fast; inspect `run.json`. |
| `2` | CLI usage / bad arguments | Fail fast (standard POSIX/argparse). |
| `3` | `etl.NotReady` (`empty="fail"` or readiness check) | Reschedule cleanly without false-alarm paging (payload-confirmed). |
| `4` | `etl.Unavailable` (transient DB/HTTP/network outage before any write) | Auto-retry with backoff (payload-confirmed). |
| `5` | `etl.InvalidData` / `etl.CheckFailed` (bad upstream data, schema mismatch, check failed) | Fail fast, save snapshot + reasons, never retry. |
| `6` | `etl.PartialPublishError` (partial publish across sinks or batches) | Fail fast, alert immediately with `etl resume JOB RUN_ID`. |

## Alerting (`etl_framework.alerts`)

Configure `[environments.<env>.alerting]` in `environments.toml` with `notifiers` (`slack`, `email`, or custom
`package.module:ClassName` adapters), `routes` (filtering by `tiers`, `owners`, `events`), and `policy`
(`suppress_dry_run=True`, `suppress_retriable_unavailable=True`, `notify_not_ready_after_attempt`,
`notify_on_success=False`). `SlackNotifier` emits Block Kit blocks plus machine-readable JSON `metadata` for automated
Cloud Agent triage; `EmailNotifier` sends plain-text + HTML via SMTP.

## Commands

| Command | Does |
|---|---|
| `etl run JOB --params FILE [--as-of YYYY-MM-DD \| --interval START..END] [--data DIR] [--label KEY=VALUE]... [--publish] [--again] [--snapshot-mode MODE]` | Runs a job, saves its snapshot, publishes with `--publish`, writes phase status, and exits `0..6`. `--snapshot-mode` overrides `Meta.snapshot_mode`. |
| `etl replay JOB RUN_ID [--params FILE]` | Replays a saved run's inputs with current code; prints status, reasons and diffs as JSON. |
| `etl resume JOB RUN_ID` | Finishes publishing a `partial` run from its saved snapshot. |
| `etl regress JOB [--last N] [--label KEY=VALUE]... [--snapshots ROOT]` | Replays recent published runs and reports diffs as JSON (exits `1` if anything changed). |
| `etl manifest [JOBS...] [--environments FILE] [--environment ENV] [--image IMAGE] [--repo REPO] [--output FILE]` | Exports deterministic flat v2 `manifest.json` (`fi-job-contract`) for orchestrators and Kustomize env/secret validation. |
| `etl describe JOB` | Prints `meta`, `produces`, `retry_safe`, `params`, `inputs` and `outputs` as JSON. |
| `etl list` | Prints every registered `etl_framework.jobs` entry point. |
| `etl ddl JOB --dialect mssql\|oracle` | Prints `CREATE TABLE` for each SQL `Table` output. |
| `etl ddl --ledger TABLE --dialect mssql\|oracle` | Prints `CREATE TABLE` and `CREATE INDEX` for the SQL ledger. |
| `etl new repo REPO JOB [--dir DIR] [--index URL \| --framework-path PATH]` | Scaffolds a new job repo; with neither option, etl-framework comes from the index `ETL_PACKAGE_INDEX` names, else GitHub. |
| `etl new job NAME` | Scaffolds a new job in the current repo. |
| `etl sync` | Rewrites `AGENTS.md`'s etl-framework block and `.agents/skills/etl-*`. |
| `etl docs [PAGE]` | Lists docs or prints one. |

## Settings and `environments.toml`

Set `ETL_ENVIRONMENTS` (path or `package:file.toml`) and `ETL_ENVIRONMENT` (`dev`, `qa`, `prod`) to configure named
sources (`mssql`, `oracle`, `file`, `http`, or `package.module:ClassName` adapters), destinations (the same, plus
`mssql-table`, `trellis`'s spelling of `mssql`), and alerting with lazy `${VAR}` substitution from environment variables
or Kustomize Secrets.

The file is the same dialect `trellis` reads (`fi-job-contract` >= 0.3). The location is the one given on the command
line (`etl manifest --environments`), else `FI_ENVIRONMENTS`, the platform's ConfigMap override, else
`ETL_ENVIRONMENTS`; the section is `ETL_ENVIRONMENT`, else `FI_ENVIRONMENT`. An `[environments.<env>]` section may
hold only `snapshot_root`, `sources`, `destinations`, `alerting`, `data`, `provider` and `providers`; any other key,
such as a misspelling, fails with `ValueError` rather than being ignored.

### SQL Server connections

An `mssql` source is given either as a raw `connection_string` (legacy) or as structured fields, never both in one
table. From the structured fields `fi_job_contract.connections` builds a connection string that is secure by default,
`Encrypt=yes;TrustServerCertificate=no`, so Key Vault holds only a password, never a whole connection string:

| Field | Meaning |
|---|---|
| `server`, `database` | Required. `server` may carry its port as `host,port`. |
| `port` | Optional; appended as `server,port`. |
| `auth` | `entra` (`Authentication=ActiveDirectoryDefault`, the default without `user` / `password`), `sql` (the default with them; needs both) or `integrated` (`Trusted_Connection=yes`). |
| `user`, `password` | A SQL login, with `auth = "sql"`. |
| `encrypt` | `yes` (default), `strict` or `no`. |
| `trust_server_certificate` | `false` (default) or `true`. |
| `options` | A table of further driver keys, such as `{ ApplicationName = "pricing-etl" }`; none may set the target, the login or TLS. |

A `write` block takes `server`, `database`, `port`, `encrypt`, `trust_server_certificate` and `options` from its
database unless it sets them, and never its login, so it needs only a `user` and `password` (or `auth`) and a
`ledger`; a block that sets no login connects as the database's own:

    [environments.prod.sources.warehouse]
    kind = "mssql"
    server = "sql.contoso.com"
    database = "warehouse"
    timeout_s = 300
    max_rows = 5000000

    [environments.prod.sources.warehouse.write]
    user = "etl_writer"
    password = "${WAREHOUSE_RW_PWD}"
    ledger = "etl.publishes"

The same fields work as variables, such as `ETL_DATABASES__WAREHOUSE__SERVER` and
`ETL_DATABASES__WAREHOUSE__WRITE__PASSWORD`. So that one table serves `trellis` too, `isolation` defaults to
`snapshot` (`mssql`) or `read_only` (`oracle`), Oracle's `mode` to `thin`, and `max_concurrent`, which `trellis` uses,
is accepted and ignored.

`etl manifest` sorts each `${VAR}` a job's sources, destinations and alerting use into `required_env_vars` (ConfigMap)
or `required_secrets` (Secret), and fails closed: a variable is a Secret unless its name or key is provably safe (such
as `*_HOST`, `*_PORT`, `*_ROOT`, or a `host` key) and neither carries a sensitive marker (`PWD`, `PASSWORD`, `DSN`,
`TOKEN`, `KEY`, `CONN`, ...). So `${ORACLE_DSN}`, `${ORACLE_PWD}` and an unrecognised `${FOO}` are all Secrets. A
job that only reads a database is not given its `write` block's variables; a job that writes it is.

Legacy `ETL_DATABASES__NAME__*` environment variables remain fully supported alongside `ETL_SNAPSHOT_ROOT`,
`ETL_LOG_LEVEL`, `ETL_LOG_FORMAT`, `ETL_GIT_SHA`, `JOB_STATUS_PATH`, `JOB_ATTEMPT`, and `JOB_MAX_ATTEMPTS`.

## Snapshot files

```text
ETL_SNAPSHOT_ROOT/JOB/RUN_ID/
  run.json
  params.json
  inputs/NAME.parquet
  outputs/NAME/upsert.parquet, insert_new.parquet, insert.parquet, delete_matching.parquet
```

Parquet files are zstd-compressed (level 3) and written up to four at a time. They are left out of a run that is not
ready and as `Meta.snapshot_mode` says; `run.json`'s `frames_saved` is then `false`.

`run.json` records `run_id`, `job`, `module`, `version`, `git_sha`, `started_at`, `finished_at`, `interval`,
`params_path`, `params_sha256`, `labels`, `data`, `replay_of`, `status`, `owner`, `tier`, `meta`, `exit_code`,
`failure_kind`, `frames_saved`, `inputs`, `outputs`, `reasons`, `error`, and `publishes`.

## Testing (`etl_framework.testing`)

- `ContractTests`: subclass with `job = job`. Runs Architecture tests (`check_meta`, `check_params`, `check_imports`)
  and Conformance tests (`check_fixture`, `check_idempotency` verifying determinism and publish-twice idempotency across
  SQL, `FileSink`, and `HttpSink`).
- `frame(row, *rows)`: builds a conformed ADR 0001 Arrow-backed pandas DataFrame from partial rows.
- `inputs(Inputs, *, interval=None, **frames)`: builds an `Inputs` instance (omitted datasets are empty frames).
- `check_meta`, `check_params`, `check_fixture`, `check_idempotency`, `check_imports`, `check_agent_files`.
