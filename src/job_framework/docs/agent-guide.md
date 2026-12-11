# Agent guide

For an agent working in a job repo. It matches the job-framework version installed here, so trust it over memory.

## The shape of a repo

- Each job is a folder in `jobs/`. Its `job.py` is the whole contract: `Meta`, `Inputs`, `Outputs`, `transform`,
  and optionally `Params` and `check`. SQL files sit beside it in `sql/`; its tests and fixture in `tests/`.
- `pyproject.toml` lists each job under `[project.entry-points."job_framework.jobs"]`.
- `environments.toml` says where each source and destination is, per environment (`dev`, `prod`). Jobs name them
  (`source="source"`, `destination="warehouse"`), never a connection.

## Where each change goes

| To | Edit |
|---|---|
| Add a column | the `Row` class in `job.py`, then the SQL that reads it or the transform that writes it, then the fixture's CSV |
| Read another table | a `jf.Query` in `Inputs`, its SQL in `sql/`, a file named after it in `tests/fixture/` |
| Call an API | a `jf.Http` in `Inputs`; `.given(ids=other["column"])` to call it with another input's values |
| Write another table | a `jf.Table` in `Outputs`, naming its write mode |
| Write a file or POST records | a `jf.FileSink` (`write=jf.Replace()` or `jf.Append()`) or `jf.HttpSink(idempotent=...)` |
| Change what the job computes | `transform`, and its tests |
| Add a reason not to write | `check`, returning a list of reasons |
| Change owner, SLA or schedule | `Meta`, then `FI_ENVIRONMENT=prod uv run job manifest` |
| Add a job | `uv run job new job NAME` (`--template full` for the multi-table example) |

## Rules

- `transform` and `check` are pure: pandas in, pandas out. Never open a file, a connection or a URL in `job.py`;
  the contract test `test_imports` and runtime `audit_no_io()` fail if anything it imports or calls does.
- Every input says what no rows means: `empty="not_ready"`, `"error"` or `"allow"`.
- Every table output names its write mode. `Upsert()` and `InsertNew()` need a `key`, and string key columns need
  `MaxLength(n)` with `n <= 4000` (or `jf.Id` / `Literal[...]`).
- A query binds only the run's scope (`%(as_of_date)s` / `:as_of_date`, `interval_start`, `interval_end`) and
  its dataset's `needs`. Params never change what is read.
- A `date` column is `datetime64[ms]` in a frame: compare it with `pd.Timestamp(day)`, not a `date`.
- A `Decimal` column says its `jf.Precision`; a naive `datetime` column its `jf.Zone`.
- No connection string, host or credential in code or `.env`: put `${VAR}` in `environments.toml`, keep `.env` to
  non-secret selectors (`FI_ENVIRONMENT=dev`), and run `ficore auth login` for desktop Key Vault lookup.

## Commands

```sh
uv run job describe JOB                      # JSON description of contract, params, inputs, outputs and meta
uv run job run JOB --fixture                 # load from tests/fixture, transform, check; writes nothing
uv run job run JOB --fixture --publish       # and write dev's Parquet tables
uv run job runs JOB                          # recent runs; latest/prev skip fixture runs and replays
uv run job show RUN                          # what a run read, wrote and why it stopped
uv run job replay RUN --atol 0 --rtol 0      # rerun a run's transform on its saved inputs, and diff
uv run job doctor JOB                        # can this job run here (sources, destination kinds, tables, ledger)?
uv run pytest && uv run ruff check . && uv run ruff format --check . && uv run ty check
```

Exit codes: 0 ok, 1 error, 2 usage, 3 not ready, 4 unavailable, 5 invalid data or a failed check, 6 partial publish.
`uv run job docs reference` has every name; `uv run job docs how-to` has recipes.
