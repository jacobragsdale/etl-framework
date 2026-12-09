# How a run works

A job says what it reads, what it writes and how, and the pure function between them. The framework owns the rest:
loading, checking, saving and publishing happen the same way for every job, so a job's own code is small and a run
of any job can be read, replayed and resumed the same way.

## The steps

Every run takes the same six steps. Each can stop it, with an exit code a scheduler acts on.

1. **Read the request.** The params validate strictly. Every query, path and URL is checked against the run's scope:
   one that names `as_of_date` in a run of several days stops here, before anything is read (exit 1).
2. **Check the destinations.** Each destination table is described and compared with its row. A table that drifted,
   a column that is too short or a missing column stops the run before it loads (exit 5). A run that will not publish
   skips a destination it cannot reach.
3. **Load.** Every SQL source the run reads is held in one read-only transaction, so all its queries see one moment.
   A fixture, a data folder or a saved run answers the datasets it holds first, and those sources are never opened.
   Each dataset is conformed to its row as it lands (exit 3 when data has not landed, 4 when a source is down, 5 when
   it is wrong).
4. **Transform and check.** The transform runs on the frames. Each output is conformed to its row; then the
   framework's checks run: no key repeats, and every row an insert adds is one its delete covers, so a rerun cannot
   add it twice. The job's own `check` then sees the outputs as they will be written. Any reason stops the run
   (exit 5).
5. **Save the snapshot**: the record, the params, every input as loaded and every output's rows.
6. **Publish**, when asked and nothing gave a reason not to. Each table destination is one transaction: the tables
   are described and checked again inside it, the ledger is consulted, the rows and the ledger's row are written,
   and all of it commits together. Files and HTTP outputs follow, in the order declared, the least reversible last.

## Why it is shaped this way

**Checks before writes.** Nothing is written unless every check passed for every output. A run that finds a reason
not to write has still saved what it read and what it would have written, so the reason can be looked at and the run
replayed.

**One transaction per destination, with its ledger.** The ledger is one more table, written through the same writer
as the outputs, so a destination either holds a run's rows and its ledger row or neither. `job resume` reads the
ledger and the record to publish only what did not commit, from the snapshot: the same rows, not a fresh extract.

**Replaying from inputs, not outputs.** A snapshot keeps each input as it loaded. `job replay` runs today's code on
yesterday's inputs and diffs the writes, so a change to a transform is tested on real data before it ships, and
`job regress` does that for a job's recent runs.

**Rerunning is safe by construction.** `ReplaceWhere`, `Replace`, `Upsert` and `InsertNew` give the same table
however often they run. `Append` cannot, so the ledger refuses a second append of an interval unless the run says
`--again`. Each publish is saved as begun before it is sent and with its outcome after, so a run killed mid-publish
leaves exactly one publish unfinished; `job resume` sends that one again only when it is safe (a table destination,
an idempotent `HttpSink`, a `FileSink` that replaces) or with `--force`.

**Pure job code.** `transform` and `check` see pandas frames and return them. They cannot reach a database, a file
or the network through their imports, which each job's contract tests check. That is what makes a fixture run, a
replay and a contract test the same code path as production.

**Explicit where a guess corrupts data.** A write mode, a decimal's precision, a naive datetime's zone and what no
rows means are always declared. Paths, the environment for a fixture run and the snapshot folder on a laptop are
defaulted, since a wrong guess there is visible and cheap.

## Where the pieces come from

job-framework is thin. `fi_core` owns rows and conformance, datasets and the loader, the drivers, files, HTTP,
storage, logs, the environments file and diffs; `fi_job_contract` owns exit codes, termination status, the manifest
and alert formatting. job-framework adds the batch shape: the interval and its day, write modes and the change plan,
the ledger, sinks, snapshots, and the `job` command.
