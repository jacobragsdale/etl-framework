# The etl-framework design

etl-framework is a package that ETL job repos depend on, modelled on
[portfolio-optim](https://github.com/jacobragsdale/portfolio-optim)'s idea: the core owns the run loop, so job code is
pure and every run replays. It was designed on 2026-11-06 and built as 0.1.0 the same day. The docs for job authors,
in `src/etl_framework/docs/`, describe the result; this page records the initial 0.1.0 decisions and their reasons.

> [!NOTE]
> 0.2.0 renamed etl-framework to job-framework and moved its plumbing (rows, the loader, drivers, storage, logs,
> environments, diffs) into `fi-core`, and its contract (exit codes, status, the manifest) into a separate contract
> package, which 0.3.0 folded into `fi-core` too.
> `job docs how-a-run-works` describes the result.
>
> Later architecture decisions superseded several 0.1.0 choices below: frames moved from Polars to Arrow-backed Pandas
> in [ADR 0001](adr/0001-pandas-with-arrow-backed-columns.md), and firm-wide Airflow 3 Asset orchestration, `Meta`,
> structured exit codes (`0/1/2/3/4`), built-in Slack/Email alerting, `environments.toml`, non-SQL sinks, and
> `etl manifest` are documented in [Platform architecture and Airflow 3 orchestration](platform-and-airflow3-design.md).

## The problem

Software developers and quants write a few hundred ETL jobs. Each reinvents the same plumbing, jobs fail on bad code
and bad checks, they are hard to test, and they are hard to observe. Their data usually fits in memory, they usually
read and write SQL Server or Oracle, and they do not feed each other.

## Decisions

| Decision | Reason |
|---|---|
| A package separate from portfolio-optim, sharing its patterns but not its code | The two are similar, but separate on purpose; the generic modules were adapted from optim rather than shared. |
| Generic: every table shape, every number of databases, nothing assumed | A framework for hundreds of jobs cannot lean on the common case. Every output names its write mode, every `Decimal` its precision, every `datetime` its zone, every input what empty means. |
| All or nothing | A run writes nothing unless every check passes for every output; each database commits in one transaction. |
| Runs in a container; no scheduler is assumed | The CLI is the entry point, `tini` the first process, the exit code the contract. Anything a scheduler wants recorded arrives as `--label`. |
| Four operations under every write mode: delete, upsert, insert of new keys, insert | Every write mode, and `Manual()`, reduces to them, so one writer per dialect covers every table. |
| No custom SQL write hook | A SQL side effect is the one write that a replay and `regress` could not see. A job that needs the table's current rows reads the table as an input. |
| A ledger table per destination database, written in the same transaction | It is never wrong about whether a publish happened. It guards plain appends against a second publish of an overlapping interval, and tells `resume` which databases have a run. It is the only DDL the framework asks for. |
| Databases commit one at a time, in name order; `resume` finishes a partial run from its snapshot | Distributed transactions are not dependable from these drivers; resuming the same rows gives the same end state. |
| No DDL at run time | Whether job logins have DDL rights is unknown, so runs never need them: SQL Server stages in `#temp` tables, Oracle binds frames to batched statements, and `etl ddl` prints the tables. |
| polars, not pandas | ETL moves values that must arrive exactly: integers with nulls, decimals at their scale, zone-aware datetimes. polars keeps those types; pandas would turn nullable integers into floats and decimals into objects. |
| No worker processes or partitions | Data fits in memory, and polars already uses every core. optim's process pool exists for CPU-bound solves. |
| Destination checks against what the database says the table is | A drifted table fails a run in seconds, before it loads; a value too long or too precise fails it before the database would truncate it or fail halfway. |
| Read isolation is a required setting per database | SQL Server's snapshot isolation must be enabled, and Oracle's read-only transactions fail on a table truncated seconds before; the trade-off is each database's own. |

## Found while building

- Oracle reserves `START`, so `:start` is not a valid bind name (ORA-01745). The interval binds as `interval_start` and
  `interval_end` in both dialects.
- With autocommit off, mssql-python's implicit transaction begins at `SET TRANSACTION ISOLATION LEVEL SNAPSHOT` itself,
  under the default level, and SQL Server then refuses snapshot reads of user tables. Reads connect with autocommit on
  and begin the transaction explicitly. portfolio-optim's `sources/mssql.py` reads the same way it first did here, and
  likely has the same defect.
- mssql-python's bulk copy opens a connection of its own, outside the run's transaction, so writes use `executemany`.
- Oracle's read-only transactions raise ORA-01466 for a table whose definition changed in the last few seconds, which
  is why Oracle's isolation is a setting.
- polars rounds a decimal cast to a smaller scale and truncates a decimal cast to an integer, even with `strict=True`,
  so `conform` casts back and compares.
- A settings file read by pydantic-settings rejects any line the settings do not declare, such as `ETL_LOG_LEVEL`. The
  Python API sets the file's variables for the call alone instead, as the command line's `uv run --env-file` does.
- The generated image's dependencies install in a build stage with git, since `uv sync` fetches an etl-framework taken
  from GitHub with git, which `python:3.14-slim` lacks.
- Oracle has no range locks, so the append guard locks the ledger table for its check, as SQL Server's `HOLDLOCK` locks
  the range.

## Decided against

| Option | Why not |
|---|---|
| A shared core with portfolio-optim | Kept separate by choice. |
| Defaults for write modes, decimal precision, time zones or empty inputs | Each would be wrong for some jobs, silently. |
| A `Custom(sql)` write mode | Invisible to replay and regression. |
| Plain appends without a guard | A rerun would duplicate them; the ledger refuses a second publish unless `--again`. |
| Lineage and asset-triggered scheduling | Jobs do not feed each other. |
| SQL Server `MERGE` | Its history of defects; upserts are an UPDATE then an INSERT of missing keys. |
| Creating or altering tables at run time | Rights are unknown, and a run that changes a schema cannot be replayed. |

## Verified, and not yet

Verified on 2026-11-06: the unit tests, the example's tests, ruff, ty with every rule an error, the import contract,
the integration tier against SQL Server 2022 and Oracle 23 Free (every write mode rerun, the append guard, a failure
mid-transaction, a drifted table, a value that does not fit, a partial publish resumed, typed reads, the row cap, time
zones), the example job published to SQL Server twice, a generated repo with two jobs passing its own checks, the
tutorial run from the GitHub tag, and a generated repo's image built, run on its fixture, and published to SQL Server
from inside the container.

Not yet verified: a run on Windows, Oracle thick mode, publishing to Oracle from the image, Azure Data Lake or another
remote snapshot root, real production databases and their logins' rights, and a job ported from an existing one.
