# batch framework

The language of a framework that runs batch data jobs: it loads typed inputs, calls a job's pure logic, and writes
typed outputs. This page defines the words; it holds no design decisions.

## Language

**Framework**:
The package that owns a run from start to finish and calls a job's code.
_Avoid_: Template, library, engine

**Job**:
One unit of user code that turns a declared set of inputs into a declared set of outputs.
_Avoid_: Pipeline, task, script, DAG

**Contract**:
The set of names a job must define for the framework to run it (`Meta`, `Inputs`, `Outputs`, `transform`, and optional `Params`, `check`).
_Avoid_: Interface, template, hooks

**Scaffold**:
The files generated for a new job or a new job repo (`job new repo`, `job new job`).
_Avoid_: Template, boilerplate, skeleton

**Input**:
A typed `Dataset` together with the source it is declared to come from (`Query`, `File`, `Http`, `Fetch`).
_Avoid_: Extract, feed

**Output**:
A typed table, file or HTTP delivery (`Table`, `FileSink`, `HttpSink`) together with its destination and write mode. Alerts are not outputs.
_Avoid_: Effect, result, target

**Source**:
A named place an input is read from in `environments.toml`, such as a SQL database, a file root, or an HTTP API.
_Avoid_: Connector, reader, origin

**Destination**:
A named place an output is written to in `environments.toml` (`mssql`, `oracle`, `parquet-table`, `file`, `http`, `noop`).
_Avoid_: Target, writer, connector

**Meta**:
A job's declared operational contract: its owner, tier, SLA, runbook, Asset dependencies, schedule(s), timezone, and retry safety.
_Avoid_: Config, annotations, tags

**Manifest**:
The deterministic `manifest.json` (`fi_core.manifest.Manifest`, schema 3) exported from a repo's jobs for scheduler DAG generation and Kubernetes configuration checks.
_Avoid_: Spec, blueprint, catalog

**Alert**:
A structured operational notification emitted on failures, check failures, not-ready or success; never an output of a job's transform.
_Avoid_: Page, message, webhook

## Runs

**Run**:
One execution of a job for one interval (or one UTC day via `--as-of`), or unscoped where the job declares no interval.
_Avoid_: Execution, invocation, batch

**Interval**:
The explicit half-open UTC span `[start, end)` a run is for; a single UTC day exposes `as_of_date`.
_Avoid_: Window, date range

**Check**:
A reason-giving judgement on a run's inputs and conformed outputs that decides whether they may be published.
_Avoid_: Audit, validation, test, assertion

**Publish**:
To write a run's outputs to their destinations. A run publishes only when asked (`--publish` or `job resume`), and only when every check passed.
_Avoid_: Load, write, commit, deploy

**Snapshot**:
What a run saved: its inputs as loaded, its outputs as computed, its params, and its run record.
_Avoid_: Cache, archive, checkpoint

**Run record**:
The facts about one run (`run.json`): the job, owner, interval, params digest, framework version, image/git SHA, inputs, outputs, publishes, and exit code.
_Avoid_: Manifest, metadata, log

**Replay**:
To run a job's logic again on a snapshot's saved inputs, reaching nothing outside it, and diff the writes.
_Avoid_: Rerun, retry, resume

**Regress**:
To replay saved original published runs through changed code and report how their outputs differ.
_Avoid_: Shadow run, diff, backtest

## Tests

**Contract tests**:
The test suite shipped by the framework (`ContractTests`) that checks a job's metadata, params, SQL/template binds, manifest, fixture execution under `audit_no_io()`, double-publish idempotency, and pure imports without reaching any database or network.
_Avoid_: Layout test, lint

**Fixture**:
A small, committed set of input data (`tests/fixture/`) that a job runs on without reaching any source.
_Avoid_: Sample data, test data, mock data
