# {repo}

Batch jobs on job-framework. Each job is a folder in `jobs/`: its `job.py` is the whole contract.

- Read the guide for the installed version first: `uv run job docs agent-guide`.
- Run a job without a database: `uv run job run JOB --fixture`. Add `--publish` to write dev's Parquet tables.
- Before finishing: `uv run ruff check . && uv run ruff format --check . && uv run ty check && uv run pytest`.
- Never put a connection string, a host or a credential in code: they go in `environments.toml` as `${VAR}`.
- Every other page: `uv run job docs`.
