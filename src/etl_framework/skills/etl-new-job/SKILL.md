---
name: etl-new-job
description: Make a new ETL job in an etl-framework repo, from its Meta contract and tables to its first passing Architecture and Conformance tests. Use when the user wants a new job, pipeline or load added to the repo.
---

# Make a job

1. Run `uv run etl new job NAME`. It copies the example into `jobs/NAME/` and lists it in `pyproject.toml`.
2. Read `uv run etl docs reference` once: it is the contract.
3. In `jobs/NAME/rows.py`, declare one row per dataset the job reads or writes. Ask for the real column types: every
   `Decimal` needs its precision and scale, every `datetime` its zone, every nullable column `| None`.
4. In `jobs/NAME/job.py`:
   - Fill in `Meta = etl.Meta(owner=..., tier=..., runbook=..., consumes=..., schedule=...)` (critical jobs also
     require `sla` and `runbook.steps`).
   - Declare inputs (`Query`, `File`, or `Http`), each with `empty="fail"` or `empty="allow"`; SQL queries bind only
     the interval.
   - Declare outputs (`Table`, `FileSink`, or `HttpSink`), with key and write mode (never guess a write mode for the
     user).
5. Write the Arrow-backed pandas `transform` and its tests in `jobs/NAME/tests/`, with `etl_framework.testing.frame`
   and `inputs`.
6. Replace the fixture in `jobs/NAME/tests/fixture/` with a few real-looking rows per dataset, and set its interval
   in `fixture.json`.
7. Run `uv run pytest`, `uv run ruff check .`, `uv run ruff format --check .` and `uv run ty check`; fix every finding.
8. Run `uv run etl manifest` to verify the Airflow 3 and Kustomize manifest, and `uv run etl ddl NAME --dialect mssql`
   (or oracle) to show the SQL tables the job needs if they do not exist yet.
