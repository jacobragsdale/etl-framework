# Reference for operators

How a job runs where it is deployed: the commands, the settings, the environments file, and what a run leaves
behind. Job authors' reference is `job docs reference`.

## Commands

| Command | What |
|---|---|
| `job run JOB [--fixture] [--as-of DATE \| --interval A..B] [--params FILE] [--param K=V] [--data DIR] [--patches DIR] [--from-run RUN] [--label K=V] [--publish] [--again] [--snapshot-mode full\|on_failure\|metadata_only]` | Load, transform, check and save a snapshot; with `--publish`, write the outputs when every check passed |
| `job replay RUN\|latest\|prev [--job JOB] [--params FILE] [--param K=V] [--data DIR] [--patches DIR] [--samples N] [--atol X]` | Run a saved run's transform again on its saved inputs, with the code of the day; print how its writes differ. Exits 5 on a difference |
| `job resume RUN\|latest [--job JOB] [--force]` | Finish publishing a run that failed partway, from its snapshot |
| `job runs [JOB] [--last N] [--status S] [--env E] [--json]` | Recent runs, newest first |
| `job show RUN\|latest\|prev [--json]` | One run's record |
| `job diff A B [--samples N] [--atol X]` | How two runs' writes differ. Exits 5 on a difference |
| `job regress JOB [--last N] [--samples N] [--atol X]` | Replay the last published runs; exits 5 when any changed, 1 when any failed; runs saved without frames are skipped |
| `job doctor JOB` | Whether the job can run here: its contract, params, SQL files, sources, destination tables and snapshot root |
| `job manifest [JOB ...] [--image IMAGE] [--repo NAME] [--output FILE]` | The repo's `manifest.json` for a scheduler |
| `job ddl JOB --dialect mssql\|oracle`, `job ddl --ledger [TABLE] --dialect ...` | `CREATE TABLE` for a job's tables, or the ledger |
| `job new repo NAME JOB [--template lean\|full]`, `job new job NAME [--template ...]` | A job repo, or a job in this one |
| `job list` | The jobs the installed packages list |
| `job docs [PAGE]` | The docs, on stdout alone |

`--fixture` answers the inputs from the job's `tests/fixture`, runs in `dev` unless `FI_ENVIRONMENT` says otherwise,
and takes the fixture's `as_of_date` from its `fixture.json`. `--from-run` answers every input from a saved run, and
is refused in `prod`. A run without `--as-of` or `--interval` has no interval: a query that names `as_of_date` then
fails before anything is read.

## Exit codes

| Code | Outcome | A scheduler should |
|---|---|---|
| 0 | ok | carry on |
| 1 | error | page the owner |
| 2 | usage | fix the command |
| 3 | not_ready | reschedule |
| 4 | unavailable | retry |
| 5 | invalid_data | fail, and page the owner |
| 6 | partial_publish | fail, then `job resume RUN` |

Every run writes its phase as it goes (`started`, `loaded`, `publishing`, `done`) with `fi_job_contract`'s
`TerminationTracker`, to `JOB_STATUS_PATH`, else `/dev/termination-log`. Once publishing has begun, it never
reports that nothing was written.

## Settings

| Variable | What |
|---|---|
| `FI_ENVIRONMENT` | The environments file's section: `dev`, `qa`, `prod` |
| `FI_ENVIRONMENTS` | The environments file, a path or `package:file.toml`; else the repo's `environments.toml` |
| `JOB_FRAMEWORK_SNAPSHOT_ROOT` | Where runs save snapshots: a path or an `abfs://` URL. Else the section's `snapshot_root`, else, for a run that does not publish, the repo's `snapshots/` |
| `JOB_FRAMEWORK_GIT_SHA` | The job repo's commit, which every run records |
| `JOB_FRAMEWORK_LOG_LEVEL`, `JOB_FRAMEWORK_LOG_FORMAT` | `INFO`; `json` or `text` (default: text on a terminal, JSON otherwise) |
| `JOB_FRAMEWORK_PACKAGE_INDEX` | For `job new repo`: the index job-framework is installed from |
| `JOB_STATUS_PATH` | Where the termination status goes |

`job` reads the repo's `.env` for any variable the process does not set.

## The environments file

```toml
[environments.prod]
snapshot_root = "abfs://runs@contosodata.dfs.core.windows.net/jobs"

[environments.prod.sources.source]
kind = "mssql"
connection_string = "${SOURCE_CONNECTION_STRING}"

[environments.prod.destinations.warehouse]
kind = "mssql"
connection_string = "${WAREHOUSE_CONNECTION_STRING}"

[environments.prod.destinations.warehouse.write]
connection_string = "${WAREHOUSE_WRITE_CONNECTION_STRING}"
ledger = "dbo.job_publishes"

[environments.prod.alerting]
slack_webhook_url = "${SLACK_WEBHOOK_URL}"
```

Destination kinds: `mssql` and `oracle` (tables, with a `write` login and the `ledger` table's name), `parquet-table`
(a folder of Parquet tables, `root = "warehouse"`, for dev; refused in `prod`), `file` (`root`, under which each
`FileSink` writes its path), `http` (`url`, `headers`), and `noop` (skipped on purpose). Sources are `fi_core`'s:
`mssql`, `oracle`, `http`, and the built-in `file`. `${VAR}` reads the process's environment when the definition is
first opened; `job manifest` lists every variable a job needs, split into plain values and secrets.

## What a run leaves

```text
SNAPSHOT_ROOT/JOB/RUN_ID/
  run.json                          the record: request, inputs, outputs, reasons, publishes, exit code
  params.json                       the params as read
  inputs/NAME.parquet               each input as loaded
  outputs/NAME/OPERATION.parquet    each output's rows: upsert, insert_new, insert, delete_matching
```

The snapshot is saved before anything is published. A run that was not ready keeps no Parquet frames;
`--snapshot-mode on_failure` keeps them for a failure alone, and `metadata_only` never, once a publish has committed.
`run.json` then says `"frames_saved": false`, and such a run neither replays nor resumes.

Each SQL or Parquet destination holds a ledger table, `job_publishes` unless the destination's `write.ledger` names
another, one row per run and output, written in the same transaction as the output's rows. `job ddl --ledger TABLE
--dialect mssql` prints its `CREATE TABLE`. A `FileSink` that appends keeps its own, `_job_framework/ledger/JOB/OUTPUT.jsonl`
under its destination's root. Alerts go to Slack only where the section's `alerting.slack_webhook_url` is set.
