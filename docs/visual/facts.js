const FACTS = {
  "page": {
    "system": "etl-framework",
    "version": "0.1.0",
    "commit": "1af81ec",
    "root": "../.."
  },

  "intro": {
    "claims": [
      {
        "id": "what",
        "text": "etl-framework is the shared run loop for batch Python ETL jobs. Each job is a folder whose `job.py` declares `Meta`, `Params`, `Inputs`, `Outputs`, a pure `transform`, and an optional `check`.",
        "src": [
          ["src/etl_framework/__init__.py", "A job declares its params, inputs and outputs, and transforms inputs to outputs in a pure function"],
          ["src/etl_framework/job.py", "exports `Params`, `Inputs`, `Outputs` and `transform(inputs, params) -> Outputs`, and may export `check(inputs, outputs, params) -> list[str]`"]
        ]
      },
      {
        "id": "loop",
        "text": "The framework loads sources into Arrow-backed pandas frames, validates every output against its row (and every SQL table against its destination), writes a replayable snapshot, publishes sinks only on `--publish` or `etl resume`, emits exit codes 0 to 6, and exports a flat v2 manifest.",
        "src": [
          ["src/etl_framework/runs.py", "Every run takes the same steps:"],
          ["src/etl_framework/cli.py", "only with `--publish`."],
          ["src/etl_framework/manifest.py", "conforming to `fi_job_contract.manifest` (schema v2)."]
        ]
      }
    ]
  },

  "run": {
    "lanes": [
      {
        "id": "ext",
        "title": "External inputs",
        "where": "in external inputs",
        "note": "`--params FILE` and SQL, HTTP, or File sources.",
        "src": [
          ["src/etl_framework/runs.py", "def read_params(job: Job, path: Path)"],
          ["src/etl_framework/loader.py", "def load("]
        ]
      },
      {
        "id": "io",
        "title": "etl-framework I/O",
        "where": "in framework I/O",
        "role": "io",
        "note": "Reads settings, schemas, and sources; writes termination log; dispatches alerts.",
        "src": [["src/etl_framework/runs.py", "def _run_core("]]
      },
      {
        "id": "pure",
        "title": "Job code and checks",
        "where": "in pure job code and checks",
        "role": "pure",
        "note": "Pure Python on Arrow-backed frames. No I/O.",
        "src": [
          ["src/etl_framework/changes.py", "Pure: it reads frames and declarations, and nothing else."],
          ["src/etl_framework/testing.py", "can reach I/O through its imports, which job code must not do"]
        ]
      },
      {
        "id": "saved",
        "title": "Snapshot storage",
        "where": "in snapshot storage",
        "role": "saved",
        "note": "Atomic writes under `JOB/RUN_ID/`.",
        "src": [["src/etl_framework/snapshots.py", "The snapshot of a run, under the snapshot root:"]]
      },
      {
        "id": "dest",
        "title": "Sinks and ledger",
        "where": "in destination sinks",
        "role": "saved",
        "note": "SQL databases, files, or HTTP endpoints.",
        "src": [["src/etl_framework/runs.py", "def _publish_all("]]
      }
    ],
    "modes": {
      "dry": {
        "id": "dry",
        "label": "Dry run",
        "note": "`etl run` without `--publish` loads, transforms, checks, and saves a snapshot. It never writes to any destination sink, and `AlertRouter` suppresses dry-run alerts by default.",
        "src": [
          ["src/etl_framework/runs.py", "if reasons or not request.publish or result.snapshot is None:"],
          ["src/etl_framework/alerts.py", "suppress_dry_run: bool = True"]
        ],
        "things": [
          {
            "id": "t_params",
            "label": ["`params.json`", "`--params FILE`"],
            "lane": "ext",
            "col": 1,
            "src": [["src/etl_framework/runs.py", "def read_params(job: Job, path: Path)"]]
          },
          {
            "id": "t_sources",
            "label": ["Sources", "SQL, HTTP, File"],
            "lane": "ext",
            "col": 3,
            "src": [["src/etl_framework/loader.py", "def load("]]
          },
          {
            "id": "t_term",
            "label": ["Termination log", "started / loaded / done"],
            "lane": "io",
            "col": 6,
            "src": [
              ["src/etl_framework/runs.py", "phase=\"started\", side_effects=\"none\""],
              ["src/etl_framework/runs.py", "phase=\"loaded\", side_effects=\"none\""],
              ["src/etl_framework/runs.py", "def _emit_done(record: RunRecord, *, partition: str | None, path: Path | None) -> None:"]
            ]
          }
        ],
        "edges": [
          ["t_params", "params", {"role": "io"}],
          ["t_sources", "load", {"role": "io"}],
          ["snap", "t_term", {"role": "io", "dash": true}]
        ],
        "steps": [
          {
            "id": "params",
            "short": ["Read params", "and start"],
            "title": "Read params and start the run",
            "lane": "io",
            "col": 1,
            "what": "Reads `params.json` with strict Pydantic validation, assigns a time-ordered UUIDv7 `run_id`, binds structured logs, and writes `phase=\"started\"` with `side_effects=\"none\"` to the termination log.",
            "who": "`runs.read_params`, `snapshots.new_run_id`, and `_emit_phase`.",
            "fail": "Unknown keys or wrong types raise `ValidationError` before any connection opens. Exit code 1.",
            "writes": "Termination log (`JOB_STATUS_PATH` or `/dev/termination-log`).",
            "src": [
              ["src/etl_framework/runs.py", "params, params_text = read_params(job, request.params)"],
              ["src/etl_framework/params.py", "model_config = ConfigDict(strict=True)"],
              ["src/etl_framework/snapshots.py", "return str(uuid.uuid7())"]
            ]
          },
          {
            "id": "dests",
            "short": ["Check", "destinations"],
            "title": "Check configured destinations",
            "lane": "io",
            "col": 2,
            "what": "Describes each SQL destination table whose database is configured and runs `check_table`. Unconfigured databases are skipped on a dry run so laptops and fixtures run without database credentials.",
            "who": "`runs._check_destinations` and `destination.check_table`.",
            "fail": "Missing tables or schema drift record reasons and stop before loading any data. Exit code 5.",
            "writes": "Writes a failed snapshot if destination checks report reasons.",
            "src": [
              ["src/etl_framework/runs.py", "A run that does not publish may leave a database unconfigured, as on files."],
              ["src/etl_framework/destination.py", "def check_table(target: Target, spec: TableSpec) -> list[str]:"]
            ]
          },
          {
            "id": "load",
            "short": ["Load and", "conform"],
            "title": "Load inputs and conform them",
            "lane": "io",
            "col": 3,
            "what": "Reads `--data` fixture files first, then loads remaining HTTP, File, and SQL sources. Each SQL database runs all its queries in one read-only transaction, with databases loading in parallel via `ThreadPoolExecutor`. Every frame passes `conform(..., naive=\"in_zone\")`.",
            "who": "`loader.load` and `rows.conform`.",
            "fail": "Empty `empty=\"fail\"` input exits 3 (`NotReady`), transient DB/HTTP failure exits 4 (`Unavailable`), and schema mismatch exits 5 (`SchemaError`).",
            "writes": "Updates termination log to `phase=\"loaded\"`.",
            "src": [
              ["src/etl_framework/loader.py", "with ThreadPoolExecutor(max_workers=max(len(by_database), 1)) as pool:"],
              ["src/etl_framework/loader.py", "frame = conform(reader.fetch(query.text(), interval, what=what), query.row, what=what, naive=\"in_zone\")"],
              ["src/etl_framework/runs.py", "phase=\"loaded\", side_effects=\"none\""]
            ]
          },
          {
            "id": "transform",
            "short": ["Run", "transform"],
            "title": "Run the pure transform",
            "lane": "pure",
            "col": 4,
            "what": "Calls `job.transform(inputs, params)` on the conformed Arrow-backed pandas frames. The job has no database connections or file handles.",
            "who": "Job author code in `job.py`.",
            "fail": "`NotReady` exits 3, `InvalidData` exits 5, and any other exception exits 1 while naming the job file and line number.",
            "writes": "Writes nothing; outputs stay in memory.",
            "src": [
              ["src/etl_framework/runs.py", "outputs = job.run_transform(inputs, params)"],
              ["src/etl_framework/runs.py", "def _at(error: BaseException, directory: Path) -> str:"]
            ]
          },
          {
            "id": "check",
            "short": ["Plan and", "check"],
            "title": "Plan changes and run all checks",
            "lane": "pure",
            "col": 5,
            "what": "Builds `Changes` per write mode, runs `conform(..., naive=\"reject\")`, checks for duplicate keys and uncovered inserts, runs optional `job.check(inputs, outputs, params)`, then runs `check_values` against each described SQL table.",
            "who": "`changes.plan`, optional `job.check`, and `destination.check_values`.",
            "fail": "Any reason sets status to `failed` with exit code 5 (`check_failed`), 3 (`NotReady`), or 1 if `check` raises.",
            "writes": "Writes nothing; reasons are collected into `RunRecord.reasons`.",
            "src": [
              ["src/etl_framework/runs.py", "planned = plan(outputs, interval)"],
              ["src/etl_framework/runs.py", "check_reasons = job.run_check(inputs, outputs, params)"],
              ["src/etl_framework/runs.py", "reasons.extend(f\"{name}: {reason}\" for reason in check_values(entry.target, spec, entry.changes))"],
              ["src/etl_framework/runs.py", "reasons.append(f\"the job's check raised {_headline(error)}{_at(error, job.directory)}\")"]
            ]
          },
          {
            "id": "snap",
            "short": ["Save", "snapshot"],
            "title": "Save snapshot and stop",
            "lane": "saved",
            "col": 6,
            "what": "Writes `params.json`, zstd Parquet inputs and planned output frames (up to 4 writers concurrently), and `run.json` with status `checked` into `.RUN_ID.tmp`, then renames atomically to `JOB/RUN_ID/`. Emits final termination status and exits 0.",
            "who": "`snapshots.write` and `runs._emit_done`.",
            "fail": "A storage error aborts before moving `.RUN_ID.tmp` and removes the staging folder.",
            "writes": "`JOB/RUN_ID/` snapshot and termination log (`side_effects=\"none\"`). No sink is touched.",
            "src": [
              ["src/etl_framework/snapshots.py", "staging = root / record.job / f\".{record.run_id}.tmp\""],
              ["src/etl_framework/snapshots.py", "staging.move_to(final)"],
              ["src/etl_framework/runs.py", "if reasons or not request.publish or result.snapshot is None:"]
            ]
          }
        ]
      },
      "publish": {
        "id": "publish",
        "label": "Publish (--publish)",
        "note": "With `--publish`, every sink must be configured and writable before inputs load. The snapshot is written first, then SQL databases commit in name order with their ledger, followed by each `FileSink` and `HttpSink` output in sorted output-name order, stopping at the first failure.",
        "src": [
          ["src/etl_framework/runs.py", "publishes = _publish_all(publication, all_targets, changes, databases, runtime_env=runtime_env, http_destinations=http_destinations)"],
          ["src/etl_framework/publish.py", "each database in one transaction, in name order"],
          ["src/etl_framework/runs.py", "for name, target in sorted(targets.items()):"]
        ],
        "things": [
          {
            "id": "t_params_p",
            "label": ["`params.json`", "`--params FILE`"],
            "lane": "ext",
            "col": 1,
            "src": [["src/etl_framework/runs.py", "def read_params(job: Job, path: Path)"]]
          },
          {
            "id": "t_sources_p",
            "label": ["Sources", "SQL, HTTP, File"],
            "lane": "ext",
            "col": 3,
            "src": [["src/etl_framework/loader.py", "def load("]]
          },
          {
            "id": "t_term_p",
            "label": ["Termination log", "4 phases to done"],
            "lane": "io",
            "col": 6,
            "src": [
              ["src/etl_framework/runs.py", "phase=\"publishing\", side_effects=\"unknown\""],
              ["src/etl_framework/runs.py", "def _emit_done(record: RunRecord, *, partition: str | None, path: Path | None) -> None:"]
            ]
          },
          {
            "id": "t_alerts_p",
            "label": ["`AlertRouter`", "Slack, Email"],
            "lane": "io",
            "col": 7,
            "src": [["src/etl_framework/runs.py", "router.dispatch(alert, dry_run=dry_run"]]
          }
        ],
        "edges": [
          ["t_params_p", "params", {"role": "io"}],
          ["t_sources_p", "load", {"role": "io"}],
          ["snap", "t_term_p", {"role": "io", "dash": true}],
          ["publish", "t_alerts_p", {"role": "io"}]
        ],
        "steps": [
          {
            "id": "params",
            "short": ["Read params", "and start"],
            "title": "Read params and start the run",
            "lane": "io",
            "col": 1,
            "what": "Validates `params.json` strictly, mints a UUIDv7 `run_id`, and writes `phase=\"started\"` to the termination log.",
            "who": "`runs.read_params` and `runs._emit_phase`.",
            "fail": "Invalid params fail immediately with exit code 1.",
            "writes": "Termination log (`phase=\"started\"`).",
            "src": [["src/etl_framework/runs.py", "params, params_text = read_params(job, request.params)"]]
          },
          {
            "id": "dests",
            "short": ["Verify write", "targets"],
            "title": "Verify all destinations and write access",
            "lane": "io",
            "col": 2,
            "what": "Requires every SQL database to be configured with write credentials, checks every SQL table via `check_table`, and confirms every named `FileSink` destination (`destination` not `None`) and non-overridden `HttpSink` destination exists in `environments.toml`.",
            "who": "`runs._check_destinations` and `runs._check_non_sql_destinations`.",
            "fail": "Missing write settings or unconfigured sinks exit 1 (`error`). Table drift exits 5 (`check_failed`).",
            "writes": "Writes a failed snapshot if destination checks stop the run.",
            "src": [
              ["src/etl_framework/runs.py", "if publishing and not opened.writable:"],
              ["src/etl_framework/runs.py", "def _check_non_sql_destinations("]
            ]
          },
          {
            "id": "load",
            "short": ["Load and", "conform"],
            "title": "Load inputs and conform them",
            "lane": "io",
            "col": 3,
            "what": "Loads every declared dataset and conforms each column to its `Row` schema with `naive=\"in_zone\"`.",
            "who": "`loader.load` and `rows.conform`.",
            "fail": "Empty required input exits 3 (`NotReady`); transient source error exits 4 (`Unavailable`); bad data exits 5 (`InvalidData`).",
            "writes": "Termination log (`phase=\"loaded\"`).",
            "src": [["src/etl_framework/loader.py", "raise EmptyInputError(msg)"]]
          },
          {
            "id": "transform",
            "short": ["Run", "transform"],
            "title": "Run the pure transform",
            "lane": "pure",
            "col": 4,
            "what": "Executes `job.transform(inputs, params)` on conformed Arrow-backed pandas frames.",
            "who": "Job author code in `job.py`.",
            "fail": "Stops before any sink write. Exit code 3, 5, or 1 depending on the exception.",
            "writes": "Writes nothing; outputs stay in memory.",
            "src": [["src/etl_framework/runs.py", "outputs = job.run_transform(inputs, params)"]]
          },
          {
            "id": "check",
            "short": ["Plan and", "check"],
            "title": "Plan changes and gate publishing",
            "lane": "pure",
            "col": 5,
            "what": "Builds `Changes`, conforms with `naive=\"reject\"`, checks keys and uncovered inserts, runs optional `job.check`, then checks SQL value ranges via `check_values`. Nothing publishes unless every check passes.",
            "who": "`changes.plan`, optional `job.check`, and `destination.check_values`.",
            "fail": "Stops before publishing with `side_effects=\"none\"` and exit code 5, 3 (`NotReady`), or 1 if `check` raises.",
            "writes": "Writes nothing yet; reasons are saved in the snapshot next.",
            "src": [["src/etl_framework/runs.py", "if reasons or not request.publish or result.snapshot is None:"]]
          },
          {
            "id": "snap",
            "short": ["Save snapshot", "first"],
            "title": "Write snapshot and mark publishing",
            "lane": "saved",
            "col": 6,
            "what": "Writes the snapshot atomically before touching any sink, then saves `run.json` with `status=\"publishing\"` and writes `phase=\"publishing\", side_effects=\"unknown\"` to the termination log.",
            "who": "`snapshots.write` and `snapshot.save_record`.",
            "fail": "If snapshot storage fails, no destination is modified.",
            "writes": "`JOB/RUN_ID/` snapshot and termination log (`side_effects=\"unknown\"`).",
            "src": [
              ["src/etl_framework/runs.py", "publishing_record = record.done(\"publishing\", reasons=[], finished_at=clock(), exit_code=EXIT_PARTIAL_PUBLISH, failure_kind=\"publishing\")"],
              ["src/etl_framework/runs.py", "phase=\"publishing\", side_effects=\"unknown\""]
            ]
          },
          {
            "id": "publish",
            "short": ["Publish sinks", "and ledger"],
            "title": "Publish sinks, update snapshot, alert",
            "lane": "dest",
            "col": 7,
            "what": "Commits each SQL database's tables and ledger rows in one transaction in sorted database order, then publishes each `FileSink` and `HttpSink` output in sorted output-name order, stopping at the first failure. Updates `run.json` and dispatches alerts.",
            "who": "`runs._publish_all`, `publish.publish`, `sinks.publish_file`, `sinks.publish_http`, and `AlertRouter.dispatch`.",
            "fail": "First failing sink stops the rest. After an earlier commit (or partial HTTP batches), status is `partial` and exit code is 6.",
            "writes": "Destination sinks, ledger entries, final `run.json`, termination log, and alerts.",
            "src": [
              ["src/etl_framework/publish.py", "writer.record(entry)"],
              ["src/etl_framework/publish.py", "writer.commit()"],
              ["src/etl_framework/runs.py", "for name, target in sorted(targets.items()):"],
              ["src/etl_framework/runs.py", "final = _save_frames_late(snapshot, final, mode, frames, changes)"]
            ]
          }
        ]
      },
      "resume": {
        "id": "resume",
        "label": "Resume (etl resume)",
        "note": "`etl resume JOB RUN_ID` finishes a run that stopped in `partial`, `publishing`, or publish-time `failed` state (with `publishes` and no `reasons`). It reads saved output frames from the snapshot and never runs `transform` or queries sources again.",
        "src": [
          ["src/etl_framework/runs.py", "Finish publishing a run that failed partway across SQL, FileSink, or HttpSink outputs, from its snapshot."],
          ["src/etl_framework/runs.py", "if record.reasons or (not record.publishes and record.status != \"publishing\"):"],
          ["src/etl_framework/publish.py", "`etl resume` writes the others from the run's snapshot, the same rows, not a fresh extract."]
        ],
        "things": [
          {
            "id": "t_snap_r",
            "label": ["Saved snapshot", "`JOB/RUN_ID/`"],
            "lane": "saved",
            "col": 1,
            "src": [["src/etl_framework/runs.py", "def resume("]]
          },
          {
            "id": "t_ledger_r",
            "label": ["Ledger guard", "committed runs"],
            "lane": "dest",
            "col": 3,
            "src": [["src/etl_framework/publish.py", "if writer.published(publication.run_id):"]]
          },
          {
            "id": "t_term_r",
            "label": ["Termination log", "publishing / done"],
            "lane": "io",
            "col": 5,
            "src": [
              ["src/etl_framework/runs.py", "phase=\"publishing\", side_effects=\"unknown\""],
              ["src/etl_framework/runs.py", "def _emit_done(record: RunRecord, *, partition: str | None, path: Path | None) -> None:"]
            ]
          }
        ],
        "edges": [
          ["t_snap_r", "read_snap", {"role": "saved"}],
          ["t_ledger_r", "publish_rest", {"role": "saved", "dash": true}],
          ["update_snap", "t_term_r", {"role": "io", "dash": true}]
        ],
        "steps": [
          {
            "id": "read_snap",
            "short": ["Load", "`run.json`"],
            "title": "Load snapshot record and check eligibility",
            "lane": "io",
            "col": 1,
            "what": "Reads `run.json` for `RUN_ID`. Returns immediately with exit 0 if already `published`. Accepts `partial`, `publishing`, or `failed` runs that have `publishes` and no `reasons`, and refuses runs with `frames_saved=false`.",
            "who": "`runs.resume` and `Snapshot.record`.",
            "fail": "Raises `ValueError` (exit 1) if the run never started publishing or saved no Parquet frames.",
            "writes": "Writes nothing during eligibility checks.",
            "src": [
              ["src/etl_framework/runs.py", "if record.status == \"published\":"],
              ["src/etl_framework/runs.py", "if record.reasons or (not record.publishes and record.status != \"publishing\"):"],
              ["src/etl_framework/runs.py", "a resume needs its changes; run it again instead"]
            ]
          },
          {
            "id": "verify_targets",
            "short": ["Verify", "targets"],
            "title": "Verify code matches snapshot outputs",
            "lane": "io",
            "col": 2,
            "what": "Compares every output's `(sink_kind, database, table)` in `job.py` against `record.outputs` so a resume cannot publish saved rows to a different destination.",
            "who": "`runs.resume` and `runs._output_identity`.",
            "fail": "Raises `ValueError` telling the operator to resume with the code the run ran.",
            "writes": "Termination log (`phase=\"publishing\", side_effects=\"unknown\"`).",
            "src": [
              ["src/etl_framework/runs.py", "if now != (output.sink_kind, output.database, output.table):"],
              ["src/etl_framework/runs.py", "resume with the code the run ran"]
            ]
          },
          {
            "id": "read_changes",
            "short": ["Read saved", "changes"],
            "title": "Read saved output Parquet frames",
            "lane": "saved",
            "col": 3,
            "what": "Loads the exact `Changes` from `outputs/NAME/OPERATION.parquet`. No input source is queried and `transform` does not run again.",
            "who": "`Snapshot.changes`.",
            "fail": "Missing Parquet files fail before any write.",
            "writes": "Writes nothing while reading saved changes.",
            "src": [
              ["src/etl_framework/snapshots.py", "def changes(self) -> dict[str, Changes]:"],
              ["src/etl_framework/publish.py", "`etl resume` writes the others from the run's snapshot, the same rows, not a fresh extract."]
            ]
          },
          {
            "id": "publish_rest",
            "short": ["Publish", "remaining"],
            "title": "Publish only uncommitted sinks",
            "lane": "dest",
            "col": 4,
            "what": "Skips sinks already marked `committed` in `record.publishes`. Inside each remaining SQL transaction and `FileSink`, the ledger also checks `run_id` so a sink that committed before a crash is never written twice.",
            "who": "`runs._publish_all` with `existing=record.publishes`.",
            "fail": "Stops on the next failure: status `partial` (exit 6), or `failed` with `failure_kind=\"unavailable\"` (exit 4) or exit 1.",
            "writes": "Remaining destination sinks and their ledger entries.",
            "src": [
              ["src/etl_framework/runs.py", "committed_keys = {key for key, rec in existing.items() if rec.status == \"committed\"}"],
              ["src/etl_framework/runs.py", "if failed and all(rec.error is not None and rec.error.startswith(f\"{Unavailable.__name__}:\") for rec in failed):"],
              ["src/etl_framework/publish.py", "if writer.published(publication.run_id):"],
              ["src/etl_framework/sinks.py", "if any(entry.run_id == publication.run_id and entry.output == name for entry in ledger.entries):"]
            ]
          },
          {
            "id": "update_snap",
            "short": ["Update", "`run.json`"],
            "title": "Save updated record and exit",
            "lane": "saved",
            "col": 5,
            "what": "Merges the new `PublishRecord` map into `run.json`, updates `status` (`published`, `partial`, or `failed`) and `exit_code`, and emits final termination status.",
            "who": "`Snapshot.save_record` and `runs._emit_done`.",
            "fail": "Exits 0 when every sink commits; otherwise exits 6 (`partial`), 4 (`unavailable`), or 1.",
            "writes": "Updated `JOB/RUN_ID/run.json` and termination log.",
            "src": [
              ["src/etl_framework/runs.py", "source.save_record(final)"],
              ["src/etl_framework/cli.py", "return EXIT_OK if record.status == \"published\" else (record.exit_code or EXIT_ERROR)"]
            ]
          }
        ]
      }
    }
  },

  "job": {
    "claims": [
      {
        "id": "example_rule",
        "text": "The interactive example mirrors `src/etl_framework/example/job.py`: it joins `trades` to `accounts`, filters out closed accounts unless `Params.include_closed_accounts` is true, signs `SELL` quantities negative, aggregates `DailyPosition` and `AccountActivity`, and runs `check` for unlisted accounts.",
        "src": [
          ["src/etl_framework/example/job.py", "if not params.include_closed_accounts:"],
          ["src/etl_framework/example/job.py", "trades = trades.assign(signed_qty=trades[\"quantity\"].where(trades[\"side\"] == \"BUY\", -trades[\"quantity\"]), notional=trades[\"quantity\"] * trades[\"price\"])"],
          ["src/etl_framework/example/job.py", "reasons.append(f\"{unknown} trades are in accounts the accounts table does not list\")"]
        ]
      },
      {
        "id": "contract_summary",
        "text": "A job module exports three required declarations (`Params`, `Inputs`, `Outputs`), an optional `Meta` checked by `ContractTests.check_meta`, a required `transform` hook, and an optional `check` hook. `job.read` validates the module contract before any source loads.",
        "src": [
          ["src/etl_framework/job.py", "raw_meta = getattr(module, \"Meta\", None)"],
          ["src/etl_framework/job.py", "exports `Params`, `Inputs`, `Outputs` and `transform(inputs, params) -> Outputs`, and may export `check(inputs, outputs, params) -> list[str]`"],
          ["src/etl_framework/testing.py", "def check_meta(job: jobs.Job) -> None:"]
        ]
      }
    ],
    "strip": [
      {
        "id": "s_load",
        "title": "Load fixture",
        "role": "io",
        "text": "Reads `trades.csv` and `accounts.csv` and conforms both to their rows.",
        "src": [["src/etl_framework/example/job.py", "trades = etl.Query(Trade, database=\"source\", sql=\"sql/trades.sql\", empty=\"allow\")"]]
      },
      {
        "id": "s_transform",
        "title": "`transform`",
        "role": "pure",
        "text": "Joins accounts, filters closed accounts by `Params`, and aggregates positions and activity.",
        "src": [["src/etl_framework/example/job.py", "def transform(inputs: Inputs, params: Params) -> Outputs:"]]
      },
      {
        "id": "s_check",
        "title": "`check`",
        "role": "pure",
        "text": "Checks that every trade account is listed, every side is BUY or SELL, and no position date is after the interval end.",
        "src": [
          ["src/etl_framework/example/job.py", "reasons.append(f\"{unknown} trades are in accounts the accounts table does not list\")"],
          ["src/etl_framework/example/job.py", "reasons.append(f\"{late} positions are for trade dates after {date.isoformat(end_day)}\")"]
        ]
      },
      {
        "id": "s_plan",
        "title": "Plan changes",
        "role": "pure",
        "text": "Builds `ReplaceWhere` for `positions` and `Upsert` for `activity`.",
        "src": [
          ["src/etl_framework/example/job.py", "write=etl.ReplaceWhere(interval=\"trade_date\")"],
          ["src/etl_framework/example/job.py", "write=etl.Upsert()"]
        ]
      }
    ],
    "outputs": [
      {
        "id": "out_positions",
        "name": "positions",
        "write_tag": "ReplaceWhere(interval=\"trade_date\")",
        "src": [["src/etl_framework/example/job.py", "write=etl.ReplaceWhere(interval=\"trade_date\")"]]
      },
      {
        "id": "out_activity",
        "name": "activity",
        "write_tag": "Upsert()",
        "src": [["src/etl_framework/example/job.py", "write=etl.Upsert()"]]
      }
    ],
    "fixture": {
      "id": "example_fixture",
      "interval": "2026-11-05..2026-11-06",
      "accounts": [
        {"account_id": "A1", "name": "Alpha Fund", "closed": false},
        {"account_id": "A2", "name": "Beta Fund", "closed": false},
        {"account_id": "A3", "name": "Closed Fund", "closed": true}
      ],
      "trades": [
        {"trade_id": "T1", "account_id": "A1", "security_id": "XS0001", "trade_date": "2026-11-05", "side": "BUY", "quantity": 100.0, "price": 101.25, "booked_utc": "2026-11-05 14:31:00Z"},
        {"trade_id": "T2", "account_id": "A1", "security_id": "XS0001", "trade_date": "2026-11-05", "side": "SELL", "quantity": 40.0, "price": 101.5, "booked_utc": "2026-11-05 19:02:00Z"},
        {"trade_id": "T3", "account_id": "A1", "security_id": "XS0002", "trade_date": "2026-11-05", "side": "BUY", "quantity": 25.5, "price": 99.0, "booked_utc": "2026-11-05 15:15:00Z"},
        {"trade_id": "T4", "account_id": "A2", "security_id": "XS0001", "trade_date": "2026-11-05", "side": "BUY", "quantity": 10.0, "price": 101.3, "booked_utc": "2026-11-05 16:45:00Z"},
        {"trade_id": "T5", "account_id": "A3", "security_id": "XS0002", "trade_date": "2026-11-05", "side": "BUY", "quantity": 5.0, "price": 99.1, "booked_utc": "2026-11-05 17:00:00Z"}
      ],
      "extra_unlisted_trade": {
        "trade_id": "T6", "account_id": "A9", "security_id": "XS0001", "trade_date": "2026-11-05", "side": "BUY", "quantity": 10.0, "price": 100.0, "booked_utc": "2026-11-05 18:00:00Z"
      },
      "src": [
        ["src/etl_framework/example/tests/fixture/accounts.csv", "A3,Closed Fund,true"],
        ["src/etl_framework/example/tests/fixture/trades.csv", "T1,A1,XS0001,2026-11-05,BUY,100.0000,101.250000,2026-11-05T09:31:00"],
        ["src/etl_framework/example/tests/fixture/fixture.json", "\"interval\": \"2026-11-05..2026-11-06\""],
        ["src/etl_framework/example/tests/test_transform.py", "reasons == [\"1 trades are in accounts the accounts table does not list\"]"]
      ],
      "made_up": "the optional T6 trade in account A9 toggled in the Job anatomy example"
    },
    "snippet": {
      "id": "example_snippet",
      "file": "src/etl_framework/example/job.py",
      "code": "class Params(etl.Params):\n    include_closed_accounts: bool = False\n\nclass Inputs(etl.Inputs):\n    trades = etl.Query(Trade, database=\"source\", sql=\"sql/trades.sql\", empty=\"allow\")\n    accounts = etl.Query(Account, database=\"source\", sql=\"sql/accounts.sql\", empty=\"fail\")\n\nclass Outputs(etl.Outputs):\n    positions = etl.Table(DailyPosition, database=\"warehouse\", table=\"daily_positions\",\n        key=(\"trade_date\", \"account_id\", \"security_id\"),\n        write=etl.ReplaceWhere(interval=\"trade_date\"))\n    activity = etl.Table(AccountActivity, database=\"warehouse\", table=\"account_activity\",\n        key=(\"account_id\",), write=etl.Upsert())",
      "src": [
        ["src/etl_framework/example/job.py", "include_closed_accounts: bool = False"],
        ["src/etl_framework/example/job.py", "trades = etl.Query(Trade, database=\"source\", sql=\"sql/trades.sql\", empty=\"allow\")"],
        ["src/etl_framework/example/job.py", "write=etl.ReplaceWhere(interval=\"trade_date\")"]
      ]
    },
    "contract": [
      {
        "id": "Meta",
        "kind": "Declaration",
        "required": "Required by ContractTests",
        "purpose": "Operational contract: `owner`, `tier`, `runbook`, optional `sla`, `schedule` or `consumes` (mutually exclusive), `compute_profile`, `snapshot_mode`, and `retry_safe`.",
        "checks": "Critical jobs must declare `sla` and `runbook.steps`. Cannot set both `schedule` and `consumes`.",
        "role": "pure",
        "src": [
          ["src/etl_framework/meta.py", "Meta cannot set both schedule and consumes"],
          ["src/etl_framework/testing.py", "if job.meta.tier == \"critical\":"]
        ]
      },
      {
        "id": "Params",
        "kind": "Declaration",
        "required": "Required",
        "purpose": "Strict Pydantic model (`strict=True`, `extra=\"forbid\"`) for runtime parameters from JSON.",
        "checks": "Validated before any database opens. Never bound to input queries, so replays with new params read the same snapshot.",
        "role": "pure",
        "src": [
          ["src/etl_framework/params.py", "Params never change what a run reads, so a replay with other params reads the same snapshot."],
          ["src/etl_framework/job.py", "params=exported(\"Params\", Params)"]
        ]
      },
      {
        "id": "Inputs",
        "kind": "Declaration",
        "required": "Required",
        "purpose": "Class attributes declaring `etl.Query`, `etl.File`, or `etl.Http` datasets, each naming its `Row` and `empty=\"fail\"` or `\"allow\"`.",
        "checks": "Queries bind only `interval_start` and `interval_end`. Empty `empty=\"fail\"` datasets raise `NotReady` (exit 3).",
        "role": "io",
        "src": [
          ["src/etl_framework/inputs.py", "A query binds only the run's interval, as `interval_start` and `interval_end`, never a param"],
          ["src/etl_framework/loader.py", "datasets[name].empty == \"fail\""]
        ]
      },
      {
        "id": "Outputs",
        "kind": "Declaration",
        "required": "Required",
        "purpose": "Class attributes declaring `etl.Table`, `etl.FileSink`, or `etl.HttpSink`, each naming its `Row`, destination, write mode, and optional `key`.",
        "checks": "Key columns must exist and be non-nullable. `Upsert` and `InsertNew` require a `key`.",
        "role": "saved",
        "src": [
          ["src/etl_framework/outputs.py", "needs the table's key, as key=('id',)"],
          ["src/etl_framework/outputs.py", "its key's columns may not be null"]
        ]
      },
      {
        "id": "transform",
        "kind": "Hook",
        "required": "Required",
        "purpose": "Pure function `transform(inputs: Inputs, params: Params) -> Outputs` operating on Arrow-backed pandas frames.",
        "checks": "Must return an instance of the job's `Outputs` with every declared output present.",
        "role": "pure",
        "src": [
          ["src/etl_framework/job.py", "exports no transform(inputs, params) -> Outputs"],
          ["src/etl_framework/outputs.py", "is missing outputs"]
        ]
      },
      {
        "id": "check",
        "kind": "Hook",
        "required": "Optional",
        "purpose": "Pure function `check(inputs: Inputs, outputs: Outputs, params: Params) -> list[str]` returning domain reasons not to publish.",
        "checks": "Non-empty return list fails the run with exit code 5 before any sink is written. May raise `NotReady` (exit 3) or `InvalidData` (exit 5).",
        "role": "pure",
        "src": [
          ["src/etl_framework/job.py", "is not check(inputs, outputs, params) -> list[str]"],
          ["src/etl_framework/runs.py", "check_reasons = job.run_check(inputs, outputs, params)"]
        ]
      }
    ]
  },

  "rows": {
    "claims": [
      {
        "id": "adr0001",
        "text": "Under ADR 0001, every frame is a `pandas.DataFrame` where float columns use numpy `float64`, every other column uses `pd.ArrowDtype`, and no column has dtype `object`.",
        "src": [
          ["docs/adr/0001-pandas-with-arrow-backed-columns.md", "a float column is numpy's float64, every other column is Arrow-backed, and no column is `object`."],
          ["src/etl_framework/rows.py", "def _frame_dtype(kind: Kind, arrow_type: pa.DataType) -> FrameDtype:"]
        ]
      },
      {
        "id": "boundary",
        "text": "`rows.conform` guards both boundaries. On load it uses `naive=\"in_zone\"` to attach each `datetime` column's declared `Zone` and convert to UTC. On output it uses `naive=\"reject\"` so a transform cannot accidentally emit naive timestamps.",
        "src": [
          ["src/etl_framework/rows.py", "What a naive datetime in a frame means: `in_zone`, a value in the column's zone, as a source gives it; `reject`, a mistake, as in a transform's output, where every datetime is UTC."],
          ["src/etl_framework/changes.py", "return conform(frame, target.row, what=f\"{name}'s {operation}\", naive=\"reject\")"]
        ]
      }
    ],
    "types": [
      {
        "id": "int",
        "python": "int",
        "annotation": "None (optional `| None`)",
        "pandas": "int64[pyarrow]",
        "arrow": "pa.int64()",
        "mssql": "BIGINT",
        "oracle": "NUMBER(19)",
        "src": [
          ["src/etl_framework/rows.py", "\"int\": pa.int64()"],
          ["src/etl_framework/ddl.py", "(\"int\", \"mssql\"): \"BIGINT\""],
          ["src/etl_framework/ddl.py", "(\"int\", \"oracle\"): \"NUMBER(19)\""]
        ]
      },
      {
        "id": "float",
        "python": "float",
        "annotation": "None (rejects inf, `NaN` is null)",
        "pandas": "numpy float64",
        "arrow": "pa.float64()",
        "mssql": "FLOAT",
        "oracle": "BINARY_DOUBLE",
        "src": [
          ["src/etl_framework/rows.py", "if kind == \"float\": return np.dtype(\"float64\")"],
          ["src/etl_framework/ddl.py", "(\"float\", \"mssql\"): \"FLOAT\""],
          ["src/etl_framework/ddl.py", "(\"float\", \"oracle\"): \"BINARY_DOUBLE\""]
        ]
      },
      {
        "id": "decimal",
        "python": "Decimal",
        "annotation": "Required `etl.Precision(p, s)` (`p <= 38`)",
        "pandas": "decimal128(p, s)[pyarrow]",
        "arrow": "pa.decimal128(p, s)",
        "mssql": "DECIMAL(p,s)",
        "oracle": "NUMBER(p,s)",
        "src": [
          ["src/etl_framework/rows.py", "MAX_PRECISION = 38"],
          ["src/etl_framework/rows.py", "arrow_type = pa.decimal128(decimal.precision, decimal.scale)"],
          ["src/etl_framework/ddl.py", "f\"{'DECIMAL' if dialect == 'mssql' else 'NUMBER'}({column.precision},{column.scale})\""]
        ]
      },
      {
        "id": "str",
        "python": "str",
        "annotation": "Optional `etl.MaxLength(chars)`",
        "pandas": "string[pyarrow]",
        "arrow": "pa.string()",
        "mssql": "NVARCHAR(n) / NVARCHAR(MAX)",
        "oracle": "VARCHAR2(n CHAR) / CLOB",
        "src": [
          ["src/etl_framework/rows.py", "\"str\": pa.string()"],
          ["src/etl_framework/ddl.py", "NVARCHAR({column.max_length if column.max_length is not None else 'MAX'})"],
          ["src/etl_framework/ddl.py", "ORACLE_VARCHAR_LIMIT = 4000"]
        ]
      },
      {
        "id": "bool",
        "python": "bool",
        "annotation": "None (accepts only bool, 0, 1)",
        "pandas": "bool[pyarrow]",
        "arrow": "pa.bool_()",
        "mssql": "BIT",
        "oracle": "NUMBER(1)",
        "src": [
          ["src/etl_framework/rows.py", "\"bool\": pa.bool_()"],
          ["src/etl_framework/ddl.py", "(\"bool\", \"mssql\"): \"BIT\""],
          ["src/etl_framework/ddl.py", "(\"bool\", \"oracle\"): \"NUMBER(1)\""]
        ]
      },
      {
        "id": "date",
        "python": "date",
        "annotation": "None (rejects non-midnight timestamps)",
        "pandas": "date32[day][pyarrow]",
        "arrow": "pa.date32()",
        "mssql": "DATE",
        "oracle": "DATE",
        "src": [
          ["src/etl_framework/rows.py", "\"date\": pa.date32()"],
          ["src/etl_framework/rows.py", "datetimes with a time of day are not dates"],
          ["src/etl_framework/ddl.py", "(\"date\", \"mssql\"): \"DATE\""]
        ]
      },
      {
        "id": "datetime",
        "python": "datetime",
        "annotation": "Required `etl.Zone(iana)` (UTC in frames)",
        "pandas": "timestamp[us, tz=UTC][pyarrow]",
        "arrow": "pa.timestamp(\"us\", tz=\"UTC\")",
        "mssql": "DATETIME2(6)",
        "oracle": "TIMESTAMP(6)",
        "src": [
          ["src/etl_framework/rows.py", "\"datetime\": pa.timestamp(\"us\", tz=\"UTC\")"],
          ["src/etl_framework/rows.py", "a datetime column names the zone its naive values are in"],
          ["src/etl_framework/ddl.py", "(\"datetime\", \"oracle\"): \"TIMESTAMP(6)\""]
        ]
      }
    ],
    "errors": [
      {
        "id": "float_to_decimal",
        "label": "Float into Decimal",
        "code": "class Sample(etl.Row):\n    quantity: Annotated[Decimal, etl.Precision(10, 2)]\n\n# transform produced numpy float64\nframe[\"quantity\"] = [101.25]",
        "message": "positions's insert does not match its row:\n  - quantity: double is inexact: convert it to decimal128(10, 2) in the transform, rounding as the data needs",
        "why": "Binary floating point cannot represent exact decimal fractions. `conform` refuses implicit float-to-Decimal or float-to-int casts so rounding is always explicit in `transform`.",
        "src": [
          ["src/etl_framework/rows.py", "is inexact: convert it to {column.arrow_type} in the transform, rounding as the data needs"]
        ],
        "ran": "conform(df, Sample, what=\"positions's insert\", naive=\"reject\")"
      },
      {
        "id": "rounding",
        "label": "Silent rounding",
        "code": "class Sample(etl.Row):\n    quantity: Annotated[Decimal, etl.Precision(10, 2)]\n\n# 3 decimal places for a scale-2 column\nframe[\"quantity\"] = [Decimal(\"12.345\")]",
        "message": "positions's insert does not match its row:\n  - quantity: 1 of 1 values change when stored as decimal128(10, 2)",
        "why": "`conform` verifies exact round-trip precision and scale. Any value that would lose digits or overflow `precision - scale` fails the run with exit code 5.",
        "src": [
          ["src/etl_framework/rows.py", "values change when stored as {column.arrow_type}"]
        ],
        "ran": "conform(df, Sample, what=\"positions's insert\", naive=\"reject\")"
      },
      {
        "id": "max_length",
        "label": "String truncation",
        "code": "class Sample(etl.Row):\n    code: Annotated[str, etl.MaxLength(6)]\n\n# 8-character code exceeds MaxLength(6)\nframe[\"code\"] = [\"XS000199\"]",
        "message": "positions's insert does not match its row:\n  - code: values up to 8 characters, longer than its MaxLength(6)",
        "why": "String length is checked via `pyarrow.compute.utf8_length` at `conform` time, and against the database's column width (characters or Oracle UTF-8 bytes) in `check_values`.",
        "src": [
          ["src/etl_framework/rows.py", "values up to {longest} characters, longer than its MaxLength({column.max_length})"],
          ["src/etl_framework/destination.py", "measure = _arrow.byte_length if found.unit == \"bytes\" else _arrow.utf8_length"]
        ],
        "ran": "conform(df, Sample, what=\"positions's insert\", naive=\"reject\")"
      },
      {
        "id": "naive_output",
        "label": "Naive output datetime",
        "code": "class Sample(etl.Row):\n    booked_at: Annotated[datetime, etl.Zone(\"America/New_York\")]\n\n# transform returned a naive timestamp\nframe[\"booked_at\"] = [datetime(2026, 11, 5, 9, 30)]",
        "message": "positions's insert does not match its row:\n  - booked_at: naive datetimes: give them a zone, as .dt.tz_localize('America/New_York'), or convert them to UTC",
        "why": "Inside frames, every datetime is UTC. `changes._conformed` passes `naive=\"reject\"`, refusing timezone-naive output timestamps; database writers later convert UTC back to the column's `Zone`.",
        "src": [
          ["src/etl_framework/rows.py", "naive datetimes: give them a zone, as .dt.tz_localize({column.zone!r}), or convert them to UTC"],
          ["src/etl_framework/databases/base.py", "each datetime as a naive time in its column's zone."]
        ],
        "ran": "conform(df, Sample, what=\"positions's insert\", naive=\"reject\")"
      },
      {
        "id": "null_nonnull",
        "label": "Null in non-nullable column",
        "code": "class Sample(etl.Row):\n    code: Annotated[str, etl.MaxLength(6)]\n\n# no `| None` on Sample.code\nframe[\"code\"] = [None]",
        "message": "positions's insert does not match its row:\n  - code: 1 nulls in a column that may not be null",
        "why": "Columns without `| None` forbid nulls on both input load and output planning, catching missing values before any SQL `NOT NULL` error occurs.",
        "src": [
          ["src/etl_framework/rows.py", "{nulls} nulls in a column that may not be null"]
        ],
        "ran": "conform(df, Sample, what=\"positions's insert\", naive=\"reject\")"
      },
      {
        "id": "bad_bool",
        "label": "Non-0/1 boolean",
        "code": "class Sample(etl.Row):\n    active: bool\n\n# integer column holds 2\nframe[\"active\"] = [2]",
        "message": "positions's insert does not match its row:\n  - active: int64 values other than 0 and 1 are not booleans",
        "why": "Oracle stores booleans in `NUMBER(1)`. `conform` accepts `0` and `1` (or text `true`/`false`/`1`/`0` from CSV) and refuses any other integer instead of silently casting non-zero values to `True`.",
        "src": [
          ["src/etl_framework/rows.py", "values other than 0 and 1 are not booleans"]
        ],
        "ran": "conform(df, Sample, what=\"positions's insert\", naive=\"reject\")"
      }
    ]
  },

  "publish": {
    "claims": [
      {
        "id": "order",
        "text": "Every SQL table output names its write mode explicitly because nothing about a table is assumed. The core expresses every SQL table write through four operations executed in one transaction in fixed order: `delete`, `upsert`, `insert_new`, and `insert`. Each database commits all its tables and its ledger rows together.",
        "src": [
          ["src/etl_framework/outputs.py", "and how it is written, which every table names, since nothing about a table is assumed."],
          ["src/etl_framework/outputs.py", "The core writes a table through four operations, applied in one transaction in this order: delete"],
          ["src/etl_framework/publish.py", "each database in one transaction, in name order, which commits only once every table the run writes there, and a ledger row for each, is written."]
        ]
      },
      {
        "id": "sink_order",
        "text": "When `--publish` runs, SQL databases commit first in sorted name order, followed by each `FileSink` and `HttpSink` output in sorted output-name order, stopping at the first failure.",
        "src": [
          ["src/etl_framework/runs.py", "for name, target in sorted(targets.items()):"],
          ["src/etl_framework/runs.py", "if records[sink_key].status != \"committed\": break"]
        ]
      }
    ],
    "modes": [
      {
        "id": "ReplaceWhere",
        "syntax": "etl.ReplaceWhere(interval=\"trade_date\", matching=())",
        "ops": ["delete (within range and/or matching values)", "insert"],
        "key_req": "Optional",
        "retry_safe": true,
        "rerun_safe": "Yes, because `changes.check` verifies every inserted row is covered by the delete.",
        "guard": "No overlap refusal needed; rerunning replaces the exact slice idempotently.",
        "example": "Delete rows where `trade_date` is in `2026-11-05..2026-11-06`, then insert the conformed frame.",
        "src": [
          ["src/etl_framework/outputs.py", "class ReplaceWhere:"],
          ["src/etl_framework/changes.py", "inserted rows are outside what the delete removes, so a rerun would insert them twice"],
          ["src/etl_framework/meta.py", "case Replace() | ReplaceWhere() | Upsert() | InsertNew(): return True"]
        ]
      },
      {
        "id": "Upsert",
        "syntax": "etl.Upsert()",
        "ops": ["upsert by key"],
        "key_req": "Required",
        "retry_safe": true,
        "rerun_safe": "Yes, duplicate keys within the frame are refused in `changes.check`.",
        "guard": "Merging by key is idempotent, so automatic retries on exit code 4 are safe.",
        "example": "Merge `account_activity` rows by `key=(\"account_id\",)`.",
        "src": [
          ["src/etl_framework/outputs.py", "class Upsert:"],
          ["src/etl_framework/outputs.py", "case Upsert() | InsertNew() if target.key is None:"]
        ]
      },
      {
        "id": "InsertNew",
        "syntax": "etl.InsertNew()",
        "ops": ["insert_new by key"],
        "key_req": "Required",
        "retry_safe": true,
        "rerun_safe": "Yes, existing keys in the table are left untouched.",
        "guard": "Inserting missing keys is idempotent, so automatic retries on exit code 4 are safe.",
        "example": "Insert only rows whose declared `key` is not yet in the destination table.",
        "src": [
          ["src/etl_framework/outputs.py", "class InsertNew:"],
          ["src/etl_framework/outputs.py", "insert the rows whose key is not in the table"]
        ]
      },
      {
        "id": "Replace",
        "syntax": "etl.Replace()",
        "ops": ["delete (every row)", "insert"],
        "key_req": "Optional",
        "retry_safe": true,
        "rerun_safe": "Yes, `Delete()` covers every inserted row inside one transaction.",
        "guard": "Full-table replacement inside a single database transaction (or atomic file swap on `FileSink`).",
        "example": "Delete every row in a small reference table, then insert the new snapshot.",
        "src": [
          ["src/etl_framework/outputs.py", "class Replace:"],
          ["src/etl_framework/changes.py", "return Changes(delete=Delete(), insert=value)"]
        ]
      },
      {
        "id": "Append",
        "syntax": "etl.Append()",
        "ops": ["insert"],
        "key_req": "Optional",
        "retry_safe": false,
        "rerun_safe": "No (`changes.rerun_safe` is false because `delete` is None).",
        "guard": "When the run has an interval, the ledger locks and refuses overlapping intervals unless `--again` is passed.",
        "example": "Append immutable event rows; a second publish for an overlapping interval raises `PublishRefusedError`.",
        "src": [
          ["src/etl_framework/outputs.py", "return self.insert is None or self.delete is not None"],
          ["src/etl_framework/publish.py", "interval = publication.interval if not changes[name].rerun_safe and not publication.again else None"],
          ["src/etl_framework/publish.py", "pass --again to insert its rows a second time"],
          ["src/etl_framework/meta.py", "case Append() | Manual(): return False"]
        ]
      },
      {
        "id": "Manual",
        "syntax": "etl.Manual()",
        "ops": ["whatever `Changes(delete, upsert, insert_new, insert)` the transform returns"],
        "key_req": "Required if using `upsert` or `insert_new`",
        "retry_safe": false,
        "rerun_safe": "Depends on the returned `Changes`, where `rerun_safe` is true unless `insert` has no `delete`.",
        "guard": "A `Manual` `Changes` with `insert` and no `delete` gets the same interval-overlap refusal as `Append` when the run has an interval. `retry_safe` defaults to false unless `Meta.retry_safe=True` passes conformance tests.",
        "example": "Return `etl.Changes(delete=etl.Delete(matching=...), insert=...)` directly from `transform`.",
        "src": [
          ["src/etl_framework/outputs.py", "A table written with `Manual()` takes `Changes` from the transform"],
          ["src/etl_framework/changes.py", "case Manual(), Changes(): return value"],
          ["src/etl_framework/publish.py", "interval = publication.interval if not changes[name].rerun_safe and not publication.again else None"]
        ]
      }
    ],
    "sinks": [
      {
        "id": "sql",
        "label": "SQL Table",
        "class_name": "etl.Table",
        "formats": "SQL Server (`mssql`) and Oracle (`oracle`), batched in 50,000-row slices.",
        "atomicity": "One transaction per database covering every output table on that database plus one ledger row per table. Table schema and values are re-checked inside the transaction before writing.",
        "idempotency": "Configured ledger table per database (such as `etl.publishes`), keyed by `(run_id, output)` with index on `(job, output, interval_start, interval_end)`. `writer.published(run_id)` prevents double publish on resume; `writer.overlapping(...)` blocks duplicate `Append` intervals.",
        "retry_safe": "True for `Replace`, `ReplaceWhere`, `Upsert`, `InsertNew`; false for `Append` and `Manual`.",
        "failure": "Failed database rolls back completely and stops remaining sinks. If an earlier database already committed, the run ends `partial` (exit 6).",
        "src": [
          ["src/etl_framework/databases/base.py", "WRITE_ROWS = 50_000"],
          ["src/etl_framework/publish.py", "if writer.published(publication.run_id):"],
          ["src/etl_framework/publish.py", "if reasons := check_table(target, spec) + check_values(target, spec, changes[name]):"],
          ["src/etl_framework/settings.py", "The ledger table, as `etl ddl --ledger --dialect mssql` creates it, such as `etl.publishes`."],
          ["src/etl_framework/ddl.py", "CONSTRAINT pk_{bare} PRIMARY KEY (run_id, output)"]
        ]
      },
      {
        "id": "file",
        "label": "FileSink",
        "class_name": "etl.FileSink",
        "formats": "Parquet, CSV, JSON, or Excel (`.xlsx`) on local disk, SMB/NFS, ADLS Gen2 (`abfs://` / `abfss://` with hierarchical namespace), or S3.",
        "atomicity": "Serializes full payload in memory and writes via `Root.write_bytes`, which writes to `.NAME.<uuid>.tmp` and renames atomically into place.",
        "idempotency": "Sidecar `.NAME.etl-ledger.json` beside the output file stores `run_id`, `sha256`, `rows`, and interval. Skips already-recorded `run_id` and blocks overlapping `Append` intervals unless `--again` is set.",
        "retry_safe": "True for `Replace()` (default); false for `Append()`.",
        "failure": "Temp file is deleted on failure. `Append()` on an existing `.xlsx` file is refused.",
        "src": [
          ["src/etl_framework/sinks.py", "def publish_file("],
          ["src/etl_framework/sinks.py", "return file_root.parent / f\".{file_root.name}.etl-ledger.json\""],
          ["src/etl_framework/storage.py", "temporary = target.parent / f\".{target.name}.{uuid.uuid4().hex}.tmp\""],
          ["src/etl_framework/sinks.py", "Append() is not supported on existing {target.format} file"]
        ]
      },
      {
        "id": "http",
        "label": "HttpSink",
        "class_name": "etl.HttpSink",
        "formats": "`POST`, `PUT`, or `PATCH` JSON batches (default `batch_size=1000`), with `Decimal` encoded as string and dates/datetimes as ISO 8601.",
        "atomicity": "Not transactional across batches. If batch 1 succeeds and batch 2 fails, `PublishRecord.status` is `partial` with the sent row count.",
        "idempotency": "When `idempotent=True` (default), sends header `Idempotency-Key` containing SHA-256 of `job:output:scope:batch_index:content_hash`.",
        "retry_safe": "When `idempotent=False`, `strictly_non_idempotent` is true and forces `effective_retry_safe` to false even if `Meta.retry_safe=True`.",
        "failure": "HTTP 429/502/503/504 and transport errors raise `Unavailable`: exit 4 if no sink or batch committed yet, or `partial` (exit 6) after an earlier SQL/file commit or sent batch. Non-transient 4xx/5xx responses raise `InvalidData`, which records a failed publish and exits 1 (or 6 if partial).",
        "src": [
          ["src/etl_framework/sinks.py", "token = hashlib.sha256(f\"{publication.job}:{name}:{scope}:{batch_index}:{content_hash}\".encode()).hexdigest()"],
          ["src/etl_framework/sinks.py", "status = \"partial\" if batches_sent > 0 else \"failed\""],
          ["src/etl_framework/runs.py", "if committed > 0 or any(record.status == \"partial\" for record in publishes.values()): return \"partial\""],
          ["src/etl_framework/runs.py", "if failed and all(rec.error is not None and rec.error.startswith(f\"{Unavailable.__name__}:\") for rec in failed):"],
          ["src/etl_framework/outputs.py", "def strictly_non_idempotent(self) -> bool: return not self.target.idempotent"],
          ["src/etl_framework/meta.py", "if any(getattr(sink, \"strictly_non_idempotent\", False) for sink in sinks): return False"]
        ]
      }
    ]
  },

  "snapshots": {
    "claims": [
      {
        "id": "atomic",
        "text": "Snapshots are staged in `JOB/.RUN_ID.tmp`, write Parquet with Zstandard level 3 using up to 4 concurrent writers, and rename atomically into `JOB/RUN_ID/`. Inputs are stored as loaded, never derived, so replays recompute from raw inputs.",
        "src": [
          ["src/etl_framework/snapshots.py", "WRITERS = 4"],
          ["src/etl_framework/storage.py", "PARQUET_COMPRESSION = \"zstd\""],
          ["src/etl_framework/storage.py", "PARQUET_COMPRESSION_LEVEL = 3"],
          ["src/etl_framework/snapshots.py", "Inputs are stored as loaded, never derived frames: a replay runs the transform again on them, with the code of the day."]
        ]
      }
    ],
    "files": [
      {
        "id": "run_json",
        "path": "JOB/RUN_ID/run.json",
        "what": "Full `RunRecord`: request metadata, `owner`/`tier`, `inputs` counts and timings, `outputs` plan, `reasons`, `error`, `publishes`, `exit_code`, `failure_kind`, and `frames_saved`.",
        "src": [["src/etl_framework/snapshots.py", "class RunRecord(Model):"]]
      },
      {
        "id": "params_json",
        "path": "JOB/RUN_ID/params.json",
        "what": "Exact JSON text of the parameters the run validated, hashed into `params_sha256`.",
        "src": [["src/etl_framework/snapshots.py", "(staging / \"params.json\").write_bytes(params_json.encode())"]]
      },
      {
        "id": "inputs_pq",
        "path": "JOB/RUN_ID/inputs/NAME.parquet",
        "what": "One zstd Parquet file per loaded input dataset, preserving Arrow decimal precision and UTC timestamps.",
        "src": [["src/etl_framework/snapshots.py", "files = [(folder / \"inputs\" / f\"{name}.parquet\", frame) for name, frame in inputs.items()]"]]
      },
      {
        "id": "outputs_pq",
        "path": "JOB/RUN_ID/outputs/NAME/OPERATION.parquet",
        "what": "One Parquet file per planned write operation (`insert`, `upsert`, `insert_new`, `delete_matching`), read directly by `etl resume` and diffed by `etl replay` and `etl regress`.",
        "src": [["src/etl_framework/snapshots.py", "files += [(folder / \"outputs\" / name / f\"{operation}.parquet\", frame)"]]
      }
    ],
    "tasks": [
      {
        "id": "t_dry",
        "label": "Dry run (full)",
        "writes": ["run_json", "params_json", "inputs_pq", "outputs_pq"],
        "reads": [],
        "note": "Writes all four paths atomically in `.RUN_ID.tmp` and renames into place with `status=\"checked\"` and `frames_saved=true`.",
        "src": [["src/etl_framework/runs.py", "return job.meta.snapshot_mode if job.meta is not None else \"full\""]]
      },
      {
        "id": "t_pub",
        "label": "Publish (on_failure)",
        "writes": ["run_json", "params_json"],
        "reads": [],
        "note": "In `snapshot_mode=\"on_failure\"`, a passing publish keeps only `run.json` and `params.json` (`frames_saved=false`). If publishing fails or goes partial, `_save_frames_late` adds the Parquet frames before saving the failed `run.json` so `etl resume` still works.",
        "src": [
          ["src/etl_framework/runs.py", "def _save_frames_late("],
          ["src/etl_framework/runs.py", "The frames are written before the record that says they are."]
        ]
      },
      {
        "id": "t_not_ready",
        "label": "NotReady / metadata_only",
        "writes": ["run_json", "params_json"],
        "reads": [],
        "note": "`keeps_frames` always returns false on exit code 3 (`NotReady`) and in `metadata_only` mode. Such runs set `frames_saved=false` and cannot be replayed or resumed.",
        "src": [
          ["src/etl_framework/runs.py", "if record.exit_code == EXIT_NOT_READY: return False"],
          ["src/etl_framework/meta.py", "`metadata_only` keeps none, so no run can be replayed or resumed."]
        ]
      },
      {
        "id": "t_replay",
        "label": "etl replay",
        "writes": ["run_json", "params_json", "inputs_pq", "outputs_pq"],
        "reads": ["run_json", "params_json", "inputs_pq", "outputs_pq"],
        "note": "Reads saved `inputs/` and `params.json` (or `--params`), reruns `transform` and `check` with current code, saves a new snapshot with `replay_of`, and diffs new changes against the original `outputs/`. Touches no database.",
        "src": [
          ["src/etl_framework/runs.py", "def replay(job: Job, source: Snapshot"],
          ["src/etl_framework/cli.py", "result, diffs = runs.replay(job, snapshots.find(root, args.run_id, job.name), params=args.params, snapshot_root=root)"],
          ["src/etl_framework/diff.py", "def diff(name: str, target: SinkTarget, before: Changes | None, after: Changes | None)"]
        ]
      },
      {
        "id": "t_resume",
        "label": "etl resume",
        "writes": ["run_json"],
        "reads": ["run_json", "outputs_pq"],
        "note": "Reads `outputs/NAME/OPERATION.parquet` directly without reading `inputs/` or running `transform`, publishes remaining sinks, and rewrites `run.json` in place.",
        "src": [
          ["src/etl_framework/runs.py", "def resume("],
          ["src/etl_framework/runs.py", "source.save_record(final)"]
        ]
      },
      {
        "id": "t_regress",
        "label": "etl regress",
        "writes": [],
        "reads": ["run_json", "params_json", "inputs_pq", "outputs_pq"],
        "note": "Finds the newest `--last N` `published` snapshots matching `--label` filters, replays each in memory with current code, and exits 1 if any diff or check reason appears. Writes nothing.",
        "src": [
          ["src/etl_framework/runs.py", "def regress(job: Job, root: Root, *, last: int, labels: Mapping[str, str]) -> list[Regression]:"],
          ["src/etl_framework/cli.py", "return 1 if any(entry.diffs or entry.reasons for entry in found) else 0"]
        ]
      }
    ],
    "states": [
      {
        "id": "failed",
        "label": "failed",
        "role": "bad",
        "col": 1,
        "row": 2,
        "note": "Destination drift, load error, transform exception, check failure, or first sink failure before any write committed. A publish-time `failed` run (with `publishes` and no `reasons`) can be resumed with `etl resume`, ending `published`, `partial`, or `failed`.",
        "src": [
          ["src/etl_framework/snapshots.py", "`failed`: an error, or a reason not to write"],
          ["src/etl_framework/runs.py", "if record.reasons or (not record.publishes and record.status != \"publishing\"):"]
        ]
      },
      {
        "id": "checked",
        "label": "checked",
        "role": "pure",
        "col": 1,
        "row": 1,
        "note": "Every check passed for every output. Terminal state on dry runs (`--publish` omitted).",
        "src": [["src/etl_framework/snapshots.py", "`checked`: every check passed, and the run was not asked to publish"]]
      },
      {
        "id": "publishing",
        "label": "publishing",
        "role": "io",
        "col": 2,
        "row": 1,
        "note": "Written to `run.json` immediately before `_publish_all` starts. If the container dies mid-publish (OOM or SIGTERM), `etl resume` recognizes this state and finishes in `published`, `partial`, or `failed`.",
        "src": [
          ["src/etl_framework/snapshots.py", "`publishing`: writes have started and have not yet completed"],
          ["src/etl_framework/runs.py", "if record.reasons or (not record.publishes and record.status != \"publishing\"):"]
        ]
      },
      {
        "id": "published",
        "label": "published",
        "role": "saved",
        "col": 3,
        "row": 2,
        "note": "Every expected SQL database, `FileSink`, and `HttpSink` committed. Exit code 0.",
        "src": [["src/etl_framework/snapshots.py", "`published`: every sink committed"]]
      },
      {
        "id": "partial",
        "label": "partial",
        "role": "bad",
        "col": 2,
        "row": 3,
        "note": "At least one sink committed (or HTTP sent some batches) and a later sink failed. Exit code 6. Run `etl resume JOB RUN_ID` to finish; if a remaining sink fails again it stays `partial`.",
        "src": [
          ["src/etl_framework/snapshots.py", "`partial`: some committed or partially wrote and one failed, which `etl resume` finishes."],
          ["src/etl_framework/runs.py", "if status == \"partial\": return EXIT_PARTIAL_PUBLISH, \"partial_publish\""]
        ]
      }
    ],
    "transitions": [
      ["checked", "publishing", {"label": "--publish", "role": "io"}],
      ["publishing", "published", {"label": "all commit / resume", "role": "saved"}],
      ["publishing", "partial", {"label": "later fails / resume", "role": "bad"}],
      ["publishing", "failed", {"label": "1st fails / resume", "role": "bad", "leave": "v"}],
      ["partial", "published", {"label": "etl resume", "role": "saved", "dash": true}],
      ["failed", "published", {"label": "etl resume", "role": "saved", "dash": true}],
      ["failed", "partial", {"label": "etl resume", "role": "bad", "leave": "v", "dash": true}]
    ]
  },

  "exits": {
    "claims": [
      {
        "id": "contract",
        "text": "Exit codes 0 to 6 come from `fi-job-contract`, matching `trellis`. At `started`, `loaded`, `publishing`, and `done`, `runs.py` writes a `TerminationStatus` JSON record to `JOB_STATUS_PATH` (default `/dev/termination-log`).",
        "src": [
          ["src/etl_framework/errors.py", "from fi_job_contract.exit_codes import EXIT_CODE_TO_OUTCOME, EXIT_ERROR, EXIT_INVALID_DATA, EXIT_NOT_READY, EXIT_OK, EXIT_PARTIAL_PUBLISH"],
          ["src/etl_framework/runs.py", "write_status(TerminationStatus(framework=\"etl-framework\""]
        ]
      },
      {
        "id": "sigterm",
        "text": "On `SIGTERM`, `cli._stopped` logs the signal and re-raises with default disposition so the container exits with code 143.",
        "src": [["src/etl_framework/cli.py", "Log scheduler/container SIGTERM, then re-raise with default disposition so exit code is 143."]]
      },
      {
        "id": "router_rule",
        "text": "The interactive AlertRouter simulator mirrors `AlertRouter.should_emit`, `AlertRouter.targets`, `DEFAULT_ROUTE_EVENTS`, `_event_for`, and `_severity_for` in `src/etl_framework/alerts.py`. `JOB_MAX_ATTEMPTS` defaults to 1 in `cli.py`; the simulator uses an illustrative max of 3 attempts.",
        "src": [
          ["src/etl_framework/alerts.py", "DEFAULT_ROUTE_EVENTS: tuple[AlertEvent, ...] = (\"failure\", \"check_failed\", \"sla_warning\", \"recovered\")"],
          ["src/etl_framework/alerts.py", "def should_emit(self, alert: Alert, *, dry_run: bool, attempt: int = 1, max_attempts: int = 1, sla_risk: bool = False) -> bool:"],
          ["src/etl_framework/alerts.py", "def targets(self, alert: Alert) -> list[Notifier]:"],
          ["src/etl_framework/alerts.py", "def _severity_for(event: AlertEvent, tier: Tier | None) -> AlertSeverity:"],
          ["src/etl_framework/cli.py", "max_attempts = _int_env(\"JOB_MAX_ATTEMPTS\", default=1)"]
        ],
        "made_up": "the AlertRouter simulator job name prices, run id 019a..., and illustrative max_attempts=3 (CLI default is 1)"
      }
    ],
    "simulator": {
      "id": "sim_config",
      "job": "prices",
      "run_id": "019a...",
      "max_attempts": 3,
      "default_route_events": ["failure", "check_failed", "sla_warning", "recovered"],
      "codes": [
        {"value": 0, "label": "0 (ok)"},
        {"value": 3, "label": "3 (NotReady)"},
        {"value": 4, "label": "4 (Unavailable)", "selected": true},
        {"value": 5, "label": "5 (InvalidData / CheckFailed)"},
        {"value": 6, "label": "6 (PartialPublish)"},
        {"value": 1, "label": "1 (Unexpected error)"}
      ],
      "tiers": [
        {"value": "critical", "label": "critical"},
        {"value": "standard", "label": "standard", "selected": true},
        {"value": "best_effort", "label": "best_effort"}
      ],
      "attempts": [
        {"value": 1, "label": "Attempt 1 of 3", "selected": true},
        {"value": 2, "label": "Attempt 2 of 3"},
        {"value": 3, "label": "Attempt 3 of 3 (final)"}
      ],
      "caption": "`AlertPolicy` defaults: `suppress_dry_run=True`, `suppress_retriable_unavailable=True`, `notify_not_ready_after_attempt=None`, `notify_on_success=False`. `DEFAULT_ROUTE_EVENTS` is `(\"failure\", \"check_failed\", \"sla_warning\", \"recovered\")`. `JOB_MAX_ATTEMPTS` defaults to 1 in the CLI; this example uses 3 attempts.",
      "src": [
        ["src/etl_framework/alerts.py", "DEFAULT_ROUTE_EVENTS: tuple[AlertEvent, ...] = (\"failure\", \"check_failed\", \"sla_warning\", \"recovered\")"],
        ["src/etl_framework/alerts.py", "suppress_dry_run: bool = True"],
        ["src/etl_framework/cli.py", "max_attempts = _int_env(\"JOB_MAX_ATTEMPTS\", default=1)"]
      ],
      "made_up": "the AlertRouter simulator job name prices, run id 019a..., and illustrative max_attempts=3 (CLI default is 1)"
    },
    "codes": [
      {
        "id": "code_0",
        "code": "0",
        "outcome": "ok",
        "exception": "None",
        "side_effects": "none (dry run) or committed (`--publish`)",
        "scheduler": "Marks the task succeeded and emits produced assets.",
        "recover": "No recovery action is needed.",
        "role": "",
        "src": [["src/etl_framework/runs.py", "if record.status == \"published\": side_effects = \"committed\""]]
      },
      {
        "id": "code_1",
        "code": "1",
        "outcome": "error",
        "exception": "`EtlError`, config error, or unexpected exception",
        "side_effects": "none",
        "scheduler": "Fails fast; inspect the traceback and `run.json`.",
        "recover": "`etl replay JOB RUN_ID`",
        "role": "bad",
        "src": [
          ["src/etl_framework/errors.py", "exit_code: int = EXIT_ERROR"],
          ["src/etl_framework/runs.py", "elif code in {EXIT_INVALID_DATA, EXIT_ERROR}: recover_cmd = f\"etl replay {record.job} {record.run_id}\""]
        ]
      },
      {
        "id": "code_2",
        "code": "2",
        "outcome": "usage",
        "exception": "`argparse` CLI argument error",
        "side_effects": "none",
        "scheduler": "Fails fast; fix the CLI flags or invocation arguments.",
        "recover": "Fix the CLI arguments and run again.",
        "role": "bad",
        "src": [["src/etl_framework/cli.py", "2 CLI usage error"]]
      },
      {
        "id": "code_3",
        "code": "3",
        "outcome": "not_ready",
        "exception": "`NotReady` / `EmptyInputError`",
        "side_effects": "none",
        "scheduler": "Defers or reschedules without paging until SLA risk or an attempt threshold.",
        "recover": "Reschedule the run.",
        "role": "",
        "src": [
          ["src/etl_framework/errors.py", "class NotReady(EtlError):"],
          ["src/etl_framework/loader.py", "class EmptyInputError(NotReady):"]
        ]
      },
      {
        "id": "code_4",
        "code": "4",
        "outcome": "unavailable",
        "exception": "`Unavailable` (HTTP 429/502/503/504, transport, DB outage before write)",
        "side_effects": "none",
        "scheduler": "Auto-retries with backoff when `retry_safe=true`, suppressing alerts before the final attempt.",
        "recover": "Retry the run.",
        "role": "",
        "src": [
          ["src/etl_framework/errors.py", "class Unavailable(EtlError):"],
          ["src/etl_framework/sources/http.py", "_TRANSIENT_STATUS = frozenset({429, 502, 503, 504})"]
        ]
      },
      {
        "id": "code_5",
        "code": "5",
        "outcome": "invalid_data",
        "exception": "`InvalidData`, `SchemaError`, `TooManyRowsError`, or validation/check reasons (`CheckFailed` is exported in `errors.py` for callers, not raised by `runs.py`)",
        "side_effects": "none",
        "scheduler": "Fails fast without retry because upstream data or job checks rejected the output.",
        "recover": "`etl replay JOB RUN_ID`",
        "role": "bad",
        "src": [
          ["src/etl_framework/errors.py", "class InvalidData(EtlError, ValueError):"],
          ["src/etl_framework/errors.py", "class CheckFailed(InvalidData):"],
          ["src/etl_framework/runs.py", "exit_code: int | None = EXIT_INVALID_DATA if reasons else None"]
        ]
      },
      {
        "id": "code_6",
        "code": "6",
        "outcome": "partial_publish",
        "exception": "Returned by `runs._publish_outcome` when `RunRecord.status` is `partial` (`PartialPublishError` is exported in `errors.py`, not raised by `runs.py`)",
        "side_effects": "partial",
        "scheduler": "Fails fast without re-running `etl run`; resume from the snapshot.",
        "recover": "`etl resume JOB RUN_ID`",
        "role": "bad",
        "src": [
          ["src/etl_framework/errors.py", "class PartialPublishError(EtlError):"],
          ["src/etl_framework/runs.py", "if status == \"partial\": return EXIT_PARTIAL_PUBLISH, \"partial_publish\""],
          ["src/etl_framework/runs.py", "if record.status == \"partial\": recover_cmd = f\"etl resume {record.job} {record.run_id}\""]
        ]
      }
    ]
  },

  "manifest": {
    "claims": [
      {
        "id": "static",
        "text": "`etl manifest` inspects installed jobs and `environments.toml` statically without opening any database or network connection, emitting flat schema v2 JSON for Airflow 3 and Kustomize.",
        "src": [
          ["src/etl_framework/manifest.py", "Inspects a repo's jobs without opening any database or network connection"],
          ["src/etl_framework/manifest.py", "SCHEMA_VERSION = \"2\""],
          ["AGENTS.md", "for Airflow 3 DAG factories and the infrastructure team's Kustomize env/secret contract"]
        ]
      },
      {
        "id": "override",
        "text": "When locating `environments.toml`, `FI_ENVIRONMENTS` (platform ConfigMap override) takes precedence over `ETL_ENVIRONMENTS`, and `ETL_ENVIRONMENT` takes precedence over `FI_ENVIRONMENT`. `${VAR}` values resolve lazily only when a source, destination, or notifier is opened.",
        "src": [
          ["src/etl_framework/environments.py", "The file is `FI_ENVIRONMENTS` (a ConfigMap override) before `ETL_ENVIRONMENTS`; the section is `ETL_ENVIRONMENT`, else `FI_ENVIRONMENT`."],
          ["src/etl_framework/environments.py", "`${VAR}` is substituted lazily only when a source, destination, or notifier is actually opened, so unused secrets need not exist in a pod."]
        ]
      },
      {
        "id": "derived_uris",
        "text": "Every declared output sink derives a neutral RFC 3986 Asset URI and logical asset name automatically, merged with any extra entries in `Meta.produces`.",
        "src": [
          ["src/etl_framework/meta.py", "Deterministic RFC 3986 Asset URIs produced by a job: auto-derived from `Outputs` plus `meta.produces`."]
        ]
      }
    ],
    "presets": [
      {
        "id": "prod_toml",
        "label": "With environments.toml",
        "title": "Configured environment (example job reading source, writing warehouse)",
        "input_title": "environments.toml (contoso illustrative)",
        "input": "[environments.prod]\nsnapshot_root = \"abfs://runs@contoso.dfs.core.windows.net/etl\"\n\n[environments.prod.sources.source]\nkind = \"mssql\"\nserver = \"${SOURCE_HOST}\"\ndatabase = \"trading\"\nuser = \"etl_reader\"\npassword = \"${SOURCE_RO_PWD}\"\ntimeout_s = 60\nmax_rows = 500_000\n\n[environments.prod.sources.source.write]\nuser = \"etl_writer\"\npassword = \"${UNUSED_SOURCE_RW_PWD}\"  # stripped for read-only jobs\nledger = \"etl.publishes\"\n\n[environments.prod.sources.warehouse]\nkind = \"mssql\"\nserver = \"warehouse.contoso.internal\"\ndatabase = \"warehouse\"\ntimeout_s = 60\nmax_rows = 500_000\n\n[environments.prod.sources.warehouse.write]\nuser = \"etl_writer\"\npassword = \"${WAREHOUSE_RW_PWD}\"\nledger = \"etl.publishes\"\n\n[environments.prod.alerting.notifiers.slack_ops]\nkind = \"slack\"\nwebhook_url = \"${SLACK_WEBHOOK_URL}\"\ndefault_channel = \"${ALERT_CHANNEL}\"",
        "configmap": ["ALERT_CHANNEL", "ETL_ENVIRONMENT", "ETL_ENVIRONMENTS", "ETL_SNAPSHOT_ROOT", "SOURCE_HOST"],
        "secrets": ["SLACK_WEBHOOK_URL", "SOURCE_RO_PWD", "WAREHOUSE_RW_PWD"],
        "note": "For the example job (which reads `source` and writes `warehouse`), `_required_vars` strips `source.write` so `UNUSED_SOURCE_RW_PWD` is never mounted into the pod. `SOURCE_HOST` (`_HOST` suffix) and `ALERT_CHANNEL` (`_CHANNEL` suffix) go to ConfigMap; passwords and webhooks go to Secrets.",
        "src": [
          ["src/etl_framework/manifest.py", "read_only = {key: value for key, value in env.sources[name].items() if key != \"write\"}"],
          ["src/etl_framework/manifest.py", "env_vars.update({\"ETL_ENVIRONMENTS\", \"ETL_ENVIRONMENT\"})"],
          ["src/etl_framework/manifest.py", "env_vars -= secrets"]
        ],
        "made_up": "the contoso environments.toml snippet in the Manifest section"
      },
      {
        "id": "fail_closed",
        "label": "Fail-closed unknown var",
        "title": "Fail-closed variable classification",
        "input_title": "environments.toml (for a job reading vendor_api and vendor_api_2)",
        "input": "# Illustrative job reading sources vendor_api and vendor_api_2\n[environments.prod.sources.vendor_api]\nkind = \"http\"\nurl = \"https://api.contoso.com\"\nheaders = { X-Custom = \"${VENDOR_HEADER_VAL}\" }\ntimeout_s = \"${API_TIMEOUT_S}\"\n\n[environments.prod.sources.vendor_api_2]\nkind = \"http\"\n# Even in a safe key (url), a sensitive substring (TOKEN) wins\nurl = \"https://${API_TOKEN_HOST}/v1\"",
        "configmap": ["API_TIMEOUT_S", "ETL_ENVIRONMENT", "ETL_ENVIRONMENTS", "ETL_SNAPSHOT_ROOT"],
        "secrets": ["API_TOKEN_HOST", "VENDOR_HEADER_VAL"],
        "note": "For a job reading `vendor_api` and `vendor_api_2`, `extract_env_vars` (from `fi_job_contract.env_secrets`) fails closed. `API_TIMEOUT_S` matches safe suffix `_TIMEOUT_S` and key `timeout_s`. `VENDOR_HEADER_VAL` has no known-safe suffix or key, so it becomes a Secret. `API_TOKEN_HOST` contains `TOKEN`, and sensitive indicators always win over safe keys.",
        "src": [
          ["src/etl_framework/environments.py", "it fails closed, so a variable it cannot prove safe is a Secret."],
          ["src/etl_framework/environments.py", "from fi_job_contract.env_secrets import extract_env_vars"]
        ],
        "made_up": "the illustrative job reading vendor_api and vendor_api_2 and its variable names in the fail-closed secret example"
      },
      {
        "id": "env_fallback",
        "label": "Without environments.toml",
        "title": "Fallback without environments.toml",
        "input_title": "Job declarations alone (no --environments)",
        "input": "# Inputs reads database=\"source\"\n# Outputs writes database=\"warehouse\"\n\netl manifest prices --image registry.contoso.com/contoso-etl@sha256:9f3a",
        "configmap": ["ETL_DATABASES__SOURCE__KIND", "ETL_DATABASES__WAREHOUSE__KIND", "ETL_SNAPSHOT_ROOT"],
        "secrets": ["ETL_DATABASES__SOURCE__CONNECTION_STRING", "ETL_DATABASES__WAREHOUSE__CONNECTION_STRING", "ETL_DATABASES__WAREHOUSE__WRITE__CONNECTION_STRING"],
        "note": "When no `environments.toml` is provided, `_required_vars` falls back to emitting `ETL_DATABASES__<NAME>__KIND` as ConfigMap env vars and the read/write `CONNECTION_STRING` variables as Secrets.",
        "src": [
          ["src/etl_framework/manifest.py", "env_vars.add(f\"{prefix}__KIND\")"],
          ["src/etl_framework/manifest.py", "secrets.add(f\"{prefix}__CONNECTION_STRING\")"],
          ["src/etl_framework/manifest.py", "secrets.add(f\"{prefix}__WRITE__CONNECTION_STRING\")"]
        ],
        "made_up": "the illustrative job name prices and contoso container image URI in the manifest fallback example"
      }
    ],
    "uris": [
      {
        "id": "uri_table",
        "sink": "`etl.Table`",
        "pattern": "`fi://table/{database}/{table}`",
        "example": "`fi://table/warehouse/daily_positions`",
        "logical_name": "`warehouse_daily_positions`",
        "src": [
          ["src/etl_framework/meta.py", "return table_asset_uri(sink.target.database, sink.target.table)"],
          ["src/etl_framework/meta.py", "raw = f\"{sink.target.database}_{sink.target.table}\".lower() if isinstance(sink, Table) else attr_name.lower()"]
        ],
        "ran": "manifest.build_manifest([example_job])"
      },
      {
        "id": "uri_file",
        "sink": "`etl.FileSink`",
        "pattern": "`fi://file/{destination or local}/{attr_name}`",
        "example": "`fi://file/exports/positions_csv`",
        "logical_name": "`positions_csv`",
        "src": [["src/etl_framework/outputs.py", "return f\"fi://file/{dest}/{label}\""]],
        "made_up": "the exports/positions_csv FileSink URI example"
      },
      {
        "id": "uri_http",
        "sink": "`etl.HttpSink`",
        "pattern": "`fi://http/{destination}/{attr_name}`",
        "example": "`fi://http/risk_api/position_events`",
        "logical_name": "`position_events`",
        "src": [["src/etl_framework/outputs.py", "return f\"fi://http/{self.target.destination}/{label}\""]],
        "made_up": "the risk_api/position_events HttpSink URI example"
      }
    ]
  },

  "commands": {
    "claims": [
      {
        "id": "cli_surface",
        "text": "Every command in `etl` is a handler in `cli.py`. Logs are JSON lines on stderr, and structured outputs from `describe`, `list`, `replay`, `regress`, and `manifest` go to stdout.",
        "src": [
          ["src/etl_framework/logs.py", "Each record is one JSON object per line on stderr"],
          ["src/etl_framework/cli.py", "def _print(value: object) -> None:"]
        ]
      }
    ],
    "effects": [
      {"id": "src_r", "label": "Reads sources", "role": "io", "src": [["src/etl_framework/cli.py", "def _run(args: RunArgs) -> int:"]]},
      {"id": "snap_r", "label": "Reads snapshot", "role": "saved", "src": [["src/etl_framework/cli.py", "def _replay(args: ReplayArgs) -> int:"]]},
      {"id": "snap_w", "label": "Writes snapshot", "role": "saved", "src": [["src/etl_framework/runs.py", "snapshots.write("]]},
      {"id": "sink_w", "label": "Writes sinks", "role": "saved", "src": [["src/etl_framework/cli.py", "write the changes to their databases, if every check passes"]]},
      {"id": "repo_w", "label": "Writes files", "role": "", "src": [["src/etl_framework/cli.py", "def _new(args: NewArgs) -> int:"]]},
      {"id": "stdout", "label": "Stdout data", "role": "", "src": [["src/etl_framework/cli.py", "def _print(value: object) -> None:"]]}
    ],
    "rows": [
      {
        "id": "run",
        "group": "Execute and recover",
        "syntax": "etl run JOB --params FILE [--interval START..END | --as-of YYYY-MM-DD] [--data DIR] [--label K=V] [--publish] [--again] [--snapshot-mode MODE]",
        "summary": "Runs the six-step loop. Writes to sinks only when `--publish` is given and every check passes.",
        "fx": {"src_r": "opt", "snap_r": "", "snap_w": "always", "sink_w": "opt", "repo_w": "", "stdout": ""},
        "exits": "0 ok, 1 error, 2 usage, 3 NotReady, 4 Unavailable, 5 InvalidData/CheckFailed, 6 PartialPublish.",
        "python": "`etl.run(...)` in `etl_framework.api` (never publishes; saves under repo `snapshots/`).",
        "src": [
          ["src/etl_framework/cli.py", "run = commands.add_parser(\"run\""],
          ["src/etl_framework/api.py", "A run from Python saves its snapshot in the repo's `snapshots/`, and never publishes"]
        ]
      },
      {
        "id": "replay",
        "group": "Execute and recover",
        "syntax": "etl replay JOB RUN_ID [--params FILE]",
        "summary": "Re-runs `transform` and `check` on a saved run's snapshot inputs using current code and prints the diff JSON to stdout. Never touches a database.",
        "fx": {"src_r": "", "snap_r": "always", "snap_w": "always", "sink_w": "", "repo_w": "", "stdout": "always"},
        "exits": "0 if checked, else check/transform exit code (3, 5, or 1).",
        "python": "`etl.replay(...)` in `etl_framework.api`.",
        "src": [
          ["src/etl_framework/cli.py", "replay = commands.add_parser(\"replay\""],
          ["src/etl_framework/runs.py", "Reads no database and writes none."]
        ]
      },
      {
        "id": "resume",
        "group": "Execute and recover",
        "syntax": "etl resume JOB RUN_ID",
        "summary": "Finishes publishing a `partial`, `publishing`, or publish-time `failed` run (with `publishes` and no `reasons`) from its saved output Parquet frames, skipping committed sinks. Returns immediately without writing if the run is already `published`.",
        "fx": {"src_r": "", "snap_r": "always", "snap_w": "opt", "sink_w": "opt", "repo_w": "", "stdout": ""},
        "exits": "Exits 0 when all sinks commit, 6 if still partial, 4 if unavailable, or 1 on error.",
        "python": "`runs.resume(...)` (CLI only on top-level `etl`).",
        "src": [
          ["src/etl_framework/cli.py", "resume = commands.add_parser(\"resume\""],
          ["src/etl_framework/runs.py", "if record.status == \"published\":"],
          ["src/etl_framework/runs.py", "if record.reasons or (not record.publishes and record.status != \"publishing\"):"]
        ]
      },
      {
        "id": "regress",
        "group": "Execute and recover",
        "syntax": "etl regress JOB [--last 10] [--label K=V] [--snapshots ROOT]",
        "summary": "Replays the newest published snapshots matching `--label` with current code and prints JSON differences. Writes nothing.",
        "fx": {"src_r": "", "snap_r": "always", "snap_w": "", "sink_w": "", "repo_w": "", "stdout": "always"},
        "exits": "0 if every replayed run is unchanged and valid; 1 if any diff or check reason is found.",
        "python": "`runs.regress(...)`.",
        "src": [
          ["src/etl_framework/cli.py", "regress = commands.add_parser(\"regress\""],
          ["src/etl_framework/cli.py", "return 1 if any(entry.diffs or entry.reasons for entry in found) else 0"]
        ]
      },
      {
        "id": "describe",
        "group": "Inspect and export",
        "syntax": "etl describe JOB",
        "summary": "Prints a job's `Meta`, derived `produces`, `retry_safe`, `Params` JSON schema, `Inputs`, `Outputs`, and `check` flag as JSON.",
        "fx": {"src_r": "", "snap_r": "", "snap_w": "", "sink_w": "", "repo_w": "", "stdout": "always"},
        "exits": "0 on success, 1 on load error.",
        "python": "`cli.describe(job)`.",
        "src": [["src/etl_framework/cli.py", "def describe(job: jobs.Job) -> dict[str, object]:"]]
      },
      {
        "id": "list",
        "group": "Inspect and export",
        "syntax": "etl list",
        "summary": "Prints a JSON map of every installed `etl_framework.jobs` entry point and its module path.",
        "fx": {"src_r": "", "snap_r": "", "snap_w": "", "sink_w": "", "repo_w": "", "stdout": "always"},
        "exits": "Exits 0.",
        "python": "`job.listed()`.",
        "src": [["src/etl_framework/cli.py", "commands.add_parser(\"list\""]]
      },
      {
        "id": "ddl",
        "group": "Inspect and export",
        "syntax": "etl ddl [JOB | --ledger TABLE] --dialect {mssql,oracle}",
        "summary": "Prints `CREATE TABLE` statements for a job's SQL output tables or for a configured ledger table (such as `etl.publishes`). Never alters a database.",
        "fx": {"src_r": "", "snap_r": "", "snap_w": "", "sink_w": "", "repo_w": "", "stdout": "always"},
        "exits": "Exits 0 on success, or 1 on missing job or ledger argument.",
        "python": "`ddl.create_table(...)` and `ddl.ledger(...)`.",
        "src": [
          ["src/etl_framework/cli.py", "create = commands.add_parser(\"ddl\""],
          ["src/etl_framework/ddl.py", "A run never creates or alters a table"]
        ]
      },
      {
        "id": "manifest",
        "group": "Inspect and export",
        "syntax": "etl manifest [JOBS...] [--environments FILE] [--environment ENV] [--image URI] [--repo NAME] [--output FILE]",
        "summary": "Exports deterministic flat v2 `manifest.json` with Asset URIs, `retry_safe`, and Kustomize env/secret lists. Prints to stdout by default, or writes a file when `--output` is passed.",
        "fx": {"src_r": "", "snap_r": "", "snap_w": "", "sink_w": "", "repo_w": "opt", "stdout": "opt"},
        "exits": "Exits 0 on success, or 1 on config or job error.",
        "python": "`etl.export_manifest(...)`.",
        "src": [
          ["src/etl_framework/cli.py", "export = commands.add_parser(\"manifest\""],
          ["src/etl_framework/cli.py", "if args.output is not None:"]
        ]
      },
      {
        "id": "new",
        "group": "Scaffold and docs",
        "syntax": "etl new {repo,job} NAME [JOB] [--dir DIR] [--index URL] [--framework-path PATH]",
        "summary": "Scaffolds a new job repository (with Dockerfile, templates, example job, and agent files) or adds a new job folder in the current repo.",
        "fx": {"src_r": "", "snap_r": "", "snap_w": "", "sink_w": "", "repo_w": "always", "stdout": ""},
        "exits": "0 on success, 1 if target exists or arguments are missing.",
        "python": "`new.repo(...)` and `new.job(...)`.",
        "src": [["src/etl_framework/cli.py", "make = commands.add_parser(\"new\""]]
      },
      {
        "id": "sync",
        "group": "Scaffold and docs",
        "syntax": "etl sync",
        "summary": "Rewrites the current job repo's `AGENTS.md` block and `etl-*` skills to match the installed `etl-framework` version.",
        "fx": {"src_r": "", "snap_r": "", "snap_w": "", "sink_w": "", "repo_w": "always", "stdout": ""},
        "exits": "0 on success.",
        "python": "`sync.write(Path.cwd())`.",
        "src": [["src/etl_framework/cli.py", "commands.add_parser(\"sync\""]]
      },
      {
        "id": "docs",
        "group": "Scaffold and docs",
        "syntax": "etl docs [PAGE]",
        "summary": "Lists the documentation pages bundled with the installed package, or prints one page to stdout.",
        "fx": {"src_r": "", "snap_r": "", "snap_w": "", "sink_w": "", "repo_w": "", "stdout": "always"},
        "exits": "0 on success.",
        "python": "`docs.pages()` and `docs.read(page)`.",
        "src": [["src/etl_framework/cli.py", "read = commands.add_parser(\"docs\""]]
      }
    ]
  },

  "checks": {
    "claims": [
      {
        "id": "ladder_intro",
        "text": "Job repos inherit `ContractTests` alongside standard pytest, Ruff, and ty checks. Each tier proves a wider part of the contract, from static imports to real SQL Server and Oracle containers.",
        "src": [
          ["src/etl_framework/testing.py", "`ContractTests` holds the contract tests of one job"],
          ["pyproject.toml", "integration: needs a real SQL Server or Oracle"]
        ]
      },
      {
        "id": "import_wall",
        "text": "The import boundary is enforced twice: `lint-imports` guards the framework's 13 pure modules and `example` job in CI, and `ContractTests.test_its_code_cannot_reach_io_through_its_imports` uses `grimp` to reject any import path from a job's `job.py` to 33 forbidden I/O modules and drivers.",
        "src": [
          ["pyproject.toml", "name = \"Job code and the checks it runs through do no I/O: the run loop loads, saves and publishes\""],
          ["src/etl_framework/testing.py", "graph = grimp.build_graph(*packages, include_external_packages=True, exclude_type_checking_imports=True)"]
        ]
      }
    ],
    "ladder": [
      {
        "id": "static",
        "level": "Static analysis",
        "role": "pure",
        "runs_on": "`uv run pre-commit run --all-files` (`ruff`, `ty`, `lint-imports`)",
        "proves": "Strict typing (`ty` with `all = \"error\"`), lint rules (`ruff` `ALL`), and no pure-to-I/O imports inside the framework.",
        "misses": "Runtime data edge cases, SQL syntax against live engines, and business logic correctness.",
        "src": [
          ["pyproject.toml", "all = \"error\""],
          ["AGENTS.md", "uv run pre-commit run --all-files"]
        ]
      },
      {
        "id": "arch",
        "level": "Architecture tests",
        "role": "pure",
        "runs_on": "`ContractTests`: `check_meta`, `check_params`, `check_imports`",
        "proves": "`Meta` completeness (including critical SLA and runbook steps), strict `params/default.json` validation, and zero transitive imports from `job.py` to `FORBIDDEN` I/O modules.",
        "misses": "Whether `transform` or `check` succeeds on actual data.",
        "src": [
          ["src/etl_framework/testing.py", "def check_meta(job: jobs.Job) -> None:"],
          ["src/etl_framework/testing.py", "def check_params(job: jobs.Job, params: Path) -> None:"],
          ["src/etl_framework/testing.py", "def check_imports(job: jobs.Job) -> None:"]
        ]
      },
      {
        "id": "conformance",
        "level": "Conformance tests",
        "role": "saved",
        "runs_on": "`ContractTests`: `check_fixture`, `check_idempotency`",
        "proves": "Every `Query` and `Http` input has a fixture file, a dry run passes every check, running twice yields zero diffs, SQL `rerun_safe` is checked when `Meta.retry_safe is True`, `Replace` non-xlsx `FileSink`s produce identical bytes, and idempotent `HttpSink`s send identical `Idempotency-Key` headers.",
        "misses": "Live destination table drift and SQL query correctness on production databases.",
        "src": [
          ["src/etl_framework/testing.py", "def check_fixture("],
          ["src/etl_framework/testing.py", "def check_idempotency("]
        ]
      },
      {
        "id": "unit",
        "level": "Transform unit tests",
        "role": "pure",
        "runs_on": "`pytest` using `testing.frame` and `testing.inputs`",
        "proves": "Domain rules in `transform` and `check` on small partial rows conformed into exact Arrow-backed pandas frames.",
        "misses": "End-to-end SQL dialect binds and database transaction commits.",
        "src": [
          ["src/etl_framework/testing.py", "def frame(row: type[Row], *rows: Mapping[str, object]) -> pd.DataFrame:"],
          ["src/etl_framework/testing.py", "def inputs[I: Inputs](cls: type[I], *, interval: Interval | str | None = None, **frames: pd.DataFrame) -> I:"]
        ]
      },
      {
        "id": "regress_tier",
        "level": "Regression replay",
        "role": "saved",
        "runs_on": "`etl regress JOB --last N` against production snapshots",
        "proves": "Code changes produce expected row-level diffs across recent published production inputs without touching databases.",
        "misses": "Changes in SQL queries or destination table schemas.",
        "src": [["src/etl_framework/runs.py", "Replay a job's last `last` published runs whose labels include `labels`"]]
      },
      {
        "id": "integration",
        "level": "Integration tier",
        "role": "io",
        "runs_on": "`uv run pytest -m integration` on real SQL Server and Oracle containers",
        "proves": "Real driver reads, dialect binds, table description checks, single-transaction commits, rollbacks, and ledger overlap locks.",
        "misses": "Production network policies, external HTTP APIs, and scheduler/Kustomize deployment wiring.",
        "src": [
          ["pyproject.toml", "integration: needs a real SQL Server or Oracle"],
          ["AGENTS.md", "uv run pytest -m integration"]
        ]
      }
    ],
    "modules": [
      {
        "id": "mod_rows",
        "name": "rows / _arrow",
        "group": "pure",
        "role": "pure",
        "allowed": true,
        "note": "`Row`, `Precision`, `MaxLength`, `Zone`, ADR 0001 Arrow-backed pandas frames, and exact `conform`.",
        "src": [["pyproject.toml", "\"etl_framework._arrow\", \"etl_framework.rows\""]]
      },
      {
        "id": "mod_contract",
        "name": "meta / params / interval / errors",
        "group": "pure",
        "role": "pure",
        "allowed": true,
        "note": "Job metadata, strict `Params`, half-open UTC `Interval`, and pure failure classes (`NotReady`, `InvalidData`, `CheckFailed`).",
        "src": [["pyproject.toml", "\"etl_framework.interval\", \"etl_framework.errors\", \"etl_framework.meta\""]]
      },
      {
        "id": "mod_io_decl",
        "name": "inputs / outputs / job",
        "group": "pure",
        "role": "pure",
        "allowed": true,
        "note": "Declarative descriptors (`Query`, `File`, `Http`, `Table`, `FileSink`, `HttpSink`, `Changes`) that open nothing at import time.",
        "src": [["src/etl_framework/inputs.py", "A declaration opens nothing, so job code can import it."]]
      },
      {
        "id": "mod_checks",
        "name": "changes / destination / diff / ddl",
        "group": "pure",
        "role": "pure",
        "allowed": true,
        "note": "Pure planning, destination schema and value checks, run diffs, and `CREATE TABLE` generation.",
        "src": [["pyproject.toml", "\"etl_framework.changes\", \"etl_framework.destination\", \"etl_framework.diff\", \"etl_framework.ddl\""]]
      },
      {
        "id": "mod_runloop",
        "name": "runs / loader / publish / sinks",
        "group": "io",
        "role": "io",
        "allowed": false,
        "note": "Forbidden in job code. Executes database reads, HTTP calls, atomic file writes, and transactional commits.",
        "src": [["src/etl_framework/testing.py", "\"etl_framework.loader\", \"etl_framework.manifest\", \"etl_framework.new\", \"etl_framework.publish\", \"etl_framework.runs\""]]
      },
      {
        "id": "mod_storage",
        "name": "snapshots / storage / environments / alerts",
        "group": "io",
        "role": "io",
        "allowed": false,
        "note": "Forbidden in job code. Reads `environments.toml`, writes Parquet snapshots over `pyarrow.fs`, and sends Slack/SMTP alerts.",
        "src": [["src/etl_framework/testing.py", "\"etl_framework.settings\", \"etl_framework.sinks\", \"etl_framework.snapshots\", \"etl_framework.sources\", \"etl_framework.storage\""]]
      },
      {
        "id": "mod_surface",
        "name": "cli / api / manifest / new / sync / testing",
        "group": "io",
        "role": "io",
        "allowed": false,
        "note": "Forbidden in job code. Top-level `etl.run`, `etl.replay`, and `etl.export_manifest` lazy-load `api.py` via `__getattr__` so importing `etl_framework` never pulls I/O.",
        "src": [
          ["src/etl_framework/__init__.py", "if name in {\"run\", \"replay\", \"export_manifest\"}:"],
          ["src/etl_framework/testing.py", "graph.remove_import(importer=\"etl_framework\", imported=\"etl_framework.api\")"]
        ]
      },
      {
        "id": "mod_drivers",
        "name": "mssql_python / oracledb / httpx / requests / boto3 / azure / pyarrow.fs",
        "group": "ext",
        "role": "",
        "allowed": false,
        "note": "`mssql_python`, `oracledb`, and `httpx` are blocked in both `pyproject.toml` `lint-imports` and `testing.FORBIDDEN`. Additional drivers and cloud SDKs (`requests`, `urllib3`, `aiohttp`, `boto3`, `azure`, `pyarrow.fs`, `sqlalchemy`, `pyodbc`, and others) are blocked for job code in `testing.FORBIDDEN`.",
        "src": [
          ["pyproject.toml", "\"mssql_python\", \"oracledb\", \"httpx\","],
          ["src/etl_framework/testing.py", "\"mssql_python\", \"oracledb\", \"pyodbc\", \"pymssql\", \"cx_Oracle\", \"sqlalchemy\", \"psycopg\", \"psycopg2\", \"snowflake\", \"httpx\", \"requests\", \"urllib3\", \"aiohttp\", \"pyarrow.fs\", \"boto3\", \"azure\""]
        ]
      }
    ]
  }
};
