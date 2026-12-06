# Agent guide

This repo is etl-framework, the firm-wide Python Jobs Framework package that ETL job repos depend on. A job is a
folder in a repo's `jobs/`, whose `job.py` exports `Meta`, `Params`, `Inputs`, `Outputs`, `transform` and optionally
`check`; the framework loads its inputs into Arrow-backed pandas DataFrames (ADR 0001), runs its transform, checks
its changes, saves a snapshot, publishes SQL tables in one transaction with a ledger (or atomic `FileSink` /
idempotent `HttpSink` outputs) when given `--publish`, dispatches structured Slack/Email alerts with noise
suppression, and exits with structured codes (`0` ok, `1` error, `2` NotReady, `3` Unavailable, `4` InvalidData /
CheckFailed). [docs/platform-and-airflow3-design.md](docs/platform-and-airflow3-design.md) documents the Airflow 3,
Kustomize, `trellis`, and `fi-data` / `fi-datasets` platform architecture; [docs/design.md](docs/design.md) and
[docs/adr/0001-pandas-with-arrow-backed-columns.md](docs/adr/0001-pandas-with-arrow-backed-columns.md) record core
decisions; the docs for job authors are in `src/etl_framework/docs/` and ship with the package.

## Where things are

A run flows top to bottom through this table. All paths are under `src/etl_framework/`.

| Path | Holds |
|---|---|
| `__init__.py` | The job contract's names (`Meta`, `Owner`, `Sla`, `Runbook`, `Params`, `Inputs`, `Outputs`, `Query`, `File`, `Http`, `Table`, `FileSink`, `HttpSink`, errors); `etl.run`, `etl.replay`, `etl.export_manifest` load `api.py` on first use. |
| `api.py` | `run`, `replay` and `export_manifest`, as a job's `main.py` calls them: paths from the job's folder, a settings file set for the call alone, snapshots in the repo's `snapshots/`, never a publish. |
| `cli.py` | Every `etl` command (`run`, `replay`, `resume`, `regress`, `describe`, `list`, `ddl`, `manifest`, `new`, `sync`, `docs`), one handler each, its arguments as a frozen dataclass, structured exit codes `0/1/2/3/4`. |
| `errors.py` | Pure failure hierarchy and exit code constants: `NotReady` (`2`), `Unavailable` (`3`), `InvalidData` / `CheckFailed` (`4`), `EtlError` (`1`). |
| `meta.py` | Pure operational contract (`Meta` / `JobMeta`, `Owner`, `Sla`, `Runbook`, `Tier`), Asset URI derivation (`derived_produces`), and `effective_retry_safe`. |
| `settings.py` | `ETL_*` variables: `ETL_ENVIRONMENTS`, `ETL_ENVIRONMENT`, `ETL_SNAPSHOT_ROOT`, and `ETL_DATABASES__*` fallback blocks. |
| `environments.py` | `environments.toml` reader (aligned with `trellis`), lazy `${VAR}` substitution, pluggable `package.module:ClassName` adapters, static `extract_env_vars`, and `RuntimeEnvironment`. |
| `job.py` | Finding a job by entry point or module path, and reading its contract (`Meta`, `Params`, `Inputs`, `Outputs`, `transform`, `check`). |
| `_arrow.py`, `rows.py` | Narrow typed wrapper over `pyarrow.compute`; `Row`, its column types and annotations, ADR 0001 Arrow-backed pandas frames (numpy `float64` for floats, `pd.ArrowDtype` for everything else, never `object`), `Row.arrow_schema()`, and exact `conform`. |
| `params.py` | `Params` (strict) and the lax `Model` base for boundary records. |
| `inputs.py`, `outputs.py` | `Query`, `File`, `Http` and `Inputs`; `Table`, `FileSink`, `HttpSink`, the write modes, `Changes`, `Delete`, `Range` and `Outputs`. |
| `interval.py` | `Interval`: a run's span, its parsing and its binds. |
| `sources/` | Non-SQL source adapters: `http.py` (`HttpSource` over `httpx` mapping 429/502/503/504 and transport errors to `Unavailable`). |
| `loader.py` | Loading a job's inputs: each SQL database in one read-only transaction, HTTP sources, or files / fixture folder. |
| `changes.py` | From outputs (`Table`, `FileSink`, `HttpSink`) to conformed `Changes`, and the core's checks on them. |
| `destination.py` | `TableSpec`, a SQL destination as its database describes it, and the checks that a row and its values fit it. |
| `databases/` | `base.py`, the reader and writer protocols and what the dialects share; `mssql.py` and `oracle.py`, each dialect's reads (Arrow -> ADR 0001 pandas), table descriptions, writes and ledger. |
| `publish.py`, `sinks.py` | SQL transactional publish with ledger (`publish.py`); non-SQL `FileSink` (atomic Parquet/CSV/JSON/Excel + sidecar `.etl-ledger.json`) and `HttpSink` (batched JSON + `Idempotency-Key` header) in `sinks.py`. |
| `alerts.py` | Structured `Alert` payload, `Notifier` protocol, `SlackNotifier` (Block Kit + Cloud Agent JSON metadata), `EmailNotifier` (SMTP plain-text + HTML), `MemoryNotifier`, and `AlertRouter` routing/noise suppression. |
| `manifest.py` | Deterministic `jobs-manifest.json` builder for Airflow 3 DAG factories and Richard's Kustomize env/secret contract. |
| `snapshots.py`, `storage.py` | The snapshot's files and `run.json`; the snapshot root through `pyarrow.fs`, with atomic writes. |
| `runs.py` | `run`, `replay`, `resume` and `regress`, which `cli.py` and `api.py` share. |
| `diff.py` | How two runs' changes differ (by key or multiset). |
| `ddl.py` | `CREATE TABLE` for a job's SQL tables and for the ledger. |
| `logs.py` | JSON lines, run fields on every record, and the exception record. |
| `testing.py` | `ContractTests` (Architecture tests: `check_meta`, `check_params`, `check_imports`; Conformance tests: `check_fixture`, `check_idempotency`), `FORBIDDEN`, `check_agent_files`, and the builders `frame` and `inputs`. |
| `new.py`, `sync.py`, `templates/`, `skills/` | `etl new repo`, `etl new job` and `etl sync`: a job repo from the example and the templates, and its agent files. |
| `example/` | The example job, laid out as a job's folder, with its fixture and tests; `etl new` copies it, leaving out its `ruff.toml`. |
| `docs/` | The docs for job authors, which `etl docs` prints. |

## Rules to keep

- Job code does no I/O. `lint-imports` enforces it for the core's pure modules and the example's job; each job's
  contract tests enforce it in job repos. Pure modules (`_arrow`, `rows`, `params`, `inputs`, `outputs`, `interval`,
  `errors`, `meta`, `changes`, `destination`, `diff`, `ddl`, `job`) must never import I/O modules (`alerts`,
  `environments`, `loader`, `manifest`, `publish`, `runs`, `sinks`, `snapshots`, `sources`, `storage`, `settings`,
  `api`, `cli`, `new`, `sync`, `testing`, `mssql_python`, `oracledb`, `httpx`).
- Frames follow ADR 0001: `pandas.DataFrame` where float columns are numpy `float64`, every other column is
  Arrow-backed (`pd.ArrowDtype`), and no column is `object`.
- Nothing about a table is assumed: a write mode, a `Precision`, a `Zone` and an input's `empty` are always declared.
  A new option gets no default that depends on how jobs usually look.
- A query binds only the interval, as `interval_start` and `interval_end` (Oracle reserves `START`). Params never
  change what is read.
- Nothing is written to any sink unless every check passed for every output, and only from `etl run --publish` or
  `etl resume`. Each SQL database's tables and ledger rows commit in one transaction; `FileSink` writes atomically
  with a sidecar ledger; `HttpSink` marks `retry_safe` strictly from declared `idempotent`.
- Identifiers in SQL are a row's column names and a table's name, restricted by `rows.IDENTIFIER` and
  `outputs.TABLE_NAME`; every value is bound.
- A conversion at a boundary loses nothing; `rows.conform` refuses silent rounding, truncation, overflow, and
  implicit float-to-decimal/int casts.
- Exit codes are a scheduler contract: `0` ok, `1` error/usage/partial, `2` NotReady (defer), `3` Unavailable
  (retry when `retry_safe`), `4` InvalidData/CheckFailed (fail fast). Never let argparse or another tool collide
  with `2`.
- A field added to `RunRecord` or `OutputRecord` gets a default, so snapshots from older versions still load.
- After changing the example, the templates or the skills, generate a repo and run its checks (see Checks).

## Changing the framework

- A database dialect is a module in `databases/` with a reader, a writer, its settings in `settings.py`, its wiring in
  `environments.py`, its types in `destination._TYPES` and `ddl._FIXED`, and its ledger columns in `ddl._LEDGER`; add
  its driver to the import contract and to `testing.FORBIDDEN`, and its container to the integration tier and CI.
- A write mode is a frozen dataclass in `outputs.py`, a case in `changes.build`, and a row in the reference's table.
- A command is a handler in `cli.py`; its Python twin, if any, is in `api.py`.

## Checks

```sh
uv run pre-commit run --all-files   # ruff, ty, the lockfile and the import contract
uv run pytest                        # unit tests and the example's own
uv run pytest -m integration         # real SQL Server and Oracle: tests/integration/README.md
```

To check what `etl new` generates:

```sh
uv run etl new repo pricing-etl prices --dir SCRATCH --framework-path .
cd SCRATCH/pricing-etl && uv run etl new job rates
uv run pytest && uv run ruff check . && uv run ruff format --check . && uv run ty check
```
