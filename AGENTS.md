# Agent guide

This repo is job-framework, the package batch job repos depend on. A job is a folder in a repo's `jobs/`, whose
`job.py` exports `Meta`, `Inputs`, `Outputs`, `transform`, and optionally `Params` and `check`. The framework loads
its inputs, runs its transform, conforms and checks its outputs, saves a snapshot, and with `--publish` writes each
destination in one transaction with a ledger row. Exit codes are `fi_job_contract`'s.

job-framework is thin on purpose. Rows, datasets, the loader, drivers, files, HTTP, storage, logs, environments and
diffs are `fi_core`'s; exit codes, termination status, the manifest and alert formatting are `fi_job_contract`'s.
Never copy what either already does: call it. The docs for job authors are in `src/job_framework/docs/` and ship with
the package; [docs/design.md](docs/design.md) records the first design.

## Where things are

All paths are under `src/job_framework/`. A run flows top to bottom.

| Path | Holds |
|---|---|
| `__init__.py` | Every name job code uses, re-exported; `jf.run` and `jf.replay` load `api.py` on first use |
| `params.py`, `interval.py` | `Params`; `Interval` (UTC), its day and its binds |
| `inputs.py` | `Query`, `File`, `Http`, `Fetch`: thin factories over `fi_core.data.Dataset`; `Inputs` names each by its attribute |
| `outputs.py` | `Table`, `FileSink`, `HttpSink`, the write modes, `Changes`, `Outputs` |
| `contract.py` | Finding a job by entry point (`job_framework.jobs`) or module, and reading its exports |
| `changes.py` | From outputs to conformed writes, and the framework's checks on them |
| `ledger.py` | `LedgerRow`: the ledger is one more table, written through `fi_core.data.table.Writer` |
| `ddl.py` | `CREATE TABLE` for a job's tables and the ledger |
| `runtime.py` | `.env`, `JOB_FRAMEWORK_*` settings, the environment section and the snapshot root |
| `runs.py` | `run`, `replay`, `resume`, `regress` and `compare_writes`, which `cli.py`, `api.py` and `testing.py` share |
| `snapshots.py` | The snapshot's files and `RunRecord` |
| `publish.py`, `sinks.py` | Table destinations in one transaction with the ledger; `FileSink` and `HttpSink` |
| `alerts.py`, `manifest.py`, `doctor.py` | An alert per run and opt-in Slack; `manifest.json`; `job doctor` |
| `cli.py`, `api.py` | The `job` command; `jf.run` and `jf.replay` |
| `testing.py` | `frame`, `inputs`, `ContractTests` |
| `new.py`, `templates/`, `example/` | `job new`: the repo files, the lean job, and the example (`--template full`) |
| `docs/` | The docs `job docs` prints |

## Rules to keep

- Job code does no I/O. `lint-imports` checks the pure modules and both templates' jobs; each job's
  `ContractTests.test_imports` checks it in job repos.
- No `Any` in a first-party interface. Tests use fakes and direct injection, never `unittest.mock.patch`.
- Nothing is written unless every check passed, and only from `job run --publish` or `job resume`.
- A write mode, a decimal's `Precision`, a naive datetime's `Zone`, an input's `empty` and an `HttpSink`'s
  `idempotent` are always declared.
- A query binds the run's scope (`as_of_date`, `interval_start`, `interval_end`) and its needs; params never change
  what is read.
- A field added to `RunRecord` gets a default, so older snapshots load.
- Public-repo hygiene: `contoso` placeholders only; `tests/test_hygiene.py` refuses the old name and home folders.

## Checks

```sh
uv run ruff check . && uv run ruff format --check . && uv run ty check && uv run lint-imports && uv run pytest
```

After changing `new.py`, a template or the example, make a repo and run its checks:

```sh
cd "$(mktemp -d)" && uv run --project "$OLDPWD" job new repo contoso-jobs prices --framework-path "$OLDPWD"
cd contoso-jobs && uv run pytest && uv run ruff check . && uv run ty check && uv run job run prices --fixture --publish
```
