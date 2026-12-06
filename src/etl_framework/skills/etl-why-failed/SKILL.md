---
name: etl-why-failed
description: Find out why an etl-framework run failed, deferred, refused to publish, or published partly, from its run.json, exit code, and logs. Use when the user asks why a job failed, or what a run did.
---

# Why a run failed

1. Find the run: its id is in every log line (`run_id`) and every Slack/Email alert (`replay_cmd`). Its snapshot is
   `ETL_SNAPSHOT_ROOT/JOB/RUN_ID/`, or the repo's `snapshots/JOB/RUN_ID/` for a run from Python.
2. Read `run.json`. Check `exit_code`, `failure_kind`, and `status`:
   - `exit_code=2` (`not_ready`): upstream data had not landed yet (`empty='fail'` or `etl.NotReady`); Airflow 3
     defers/reschedules cleanly.
   - `exit_code=3` (`unavailable`): transient DB, HTTP, or network outage; Airflow 3 auto-retries when `retry_safe=True`.
   - `exit_code=4` (`invalid_data` / `check_failed`): bad upstream data, schema mismatch, destination drift, or job
     `check` returned reasons; nothing was published and Airflow does not retry.
   - `exit_code=1` (`error` / `partial`): unexpected code/config error, or partial publish across multiple sinks (run
     `etl resume JOB RUN_ID` to finish remaining sinks from the snapshot).
3. Each entry in `reasons` names its output and what failed. A transform error names the line of job code that raised.
4. To reproduce on a laptop, replay it: `uv run etl replay JOB RUN_ID`, or `replay(job, RUN_ID, env=".env.prod")`
   from `main.py`. A replay reads only the snapshot and writes nothing.
5. After a fix, replay again and compare; `uv run etl regress JOB --last 10` shows what the fix changes in recent
   published runs.
