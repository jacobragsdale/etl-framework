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
The set of names a job must define for the framework to run it.
_Avoid_: Interface, template, hooks

**Scaffold**:
The files generated for a new job or a new job repo.
_Avoid_: Template, boilerplate, skeleton

**Input**:
A typed dataset together with the source it is declared to come from.
_Avoid_: Dataset, extract, feed

**Output**:
A typed dataset together with the sink it is declared to go to. Messages and notifications are not outputs.
_Avoid_: Effect, result, target

**Source**:
A kind of place an input is read from, such as a database or a file.
_Avoid_: Connector, reader, origin

**Sink**:
A kind of place an output is written to, such as a database table, a file, or an HTTP endpoint.
_Avoid_: Destination, target, writer, connector

**Meta**:
A job's declared operational contract: its owner, tier, SLA, runbook, Asset dependencies, fallback schedule, and retry safety.
_Avoid_: Config, annotations, tags

**Manifest**:
The deterministic `jobs-manifest.json` exported from a repo's jobs for Airflow 3 DAG generation and Kubernetes configuration checks.
_Avoid_: Spec, blueprint, catalog

**Alert**:
A structured operational notification emitted on failures, check failures, SLA risk, or recovery; never an output of a job's transform.
_Avoid_: Page, message, webhook

## Runs

**Run**:
One execution of a job for one interval, or for the whole dataset where the job declares no interval.
_Avoid_: Execution, invocation, batch

**Interval**:
The explicit span of time a run is for. A job either always takes one or never does.
_Avoid_: Partition, window, date range, as-of date

**Check**:
A reason-giving judgement on a run's inputs and outputs that decides whether they may be published.
_Avoid_: Audit, validation, test, assertion

**Publish**:
To write a run's outputs to their sinks. A run publishes only when asked to, and only when every check passed.
_Avoid_: Load, write, commit, deploy

**Snapshot**:
What a run saved: its inputs as loaded, its outputs as computed, and its run record.
_Avoid_: Cache, archive, checkpoint

**Run record**:
The facts about one run: the job, its owner, its interval, its params, the framework's version, and what happened.
_Avoid_: Manifest, metadata, log

**Replay**:
To run a job's logic again on a snapshot's inputs, reaching nothing outside it.
_Avoid_: Rerun, retry, resume

**Regress**:
To replay saved runs through changed code and report how their outputs differ.
_Avoid_: Shadow run, diff, backtest

## Tests

**Architecture test**:
A test shipped by the framework that checks a job's code is laid out and wired as the contract requires. It never
looks at data.
_Avoid_: Contract test, layout test, lint

**Conformance test**:
A test shipped by the framework that runs a job on its fixture and checks it behaves as every job must: the same
inputs give the same outputs, and publishing twice leaves the same end state.
_Avoid_: Contract test, behaviour test, smoke test

**Fixture**:
A small, committed set of input data that a job runs on without reaching any source.
_Avoid_: Sample data, test data, mock data
