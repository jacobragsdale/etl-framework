---
name: etl-port-job
description: Port an existing ETL script or job onto etl-framework, keeping its behaviour and proving it with a replay or a comparison of outputs. Use when the user wants to move a legacy job, script or notebook onto the framework.
---

# Port a job

Keep a `PORTING.md` in the job's folder as you go: what the old job read, wrote and checked, each decision, and each
difference you find.

1. Read the old job end to end. List every source it reads (SQL tables, HTTP endpoints, files, and exact filters), every
   sink it writes and how (SQL insert/delete-then-insert/merge/truncate, Parquet/CSV/Excel/JSON files, HTTP APIs),
   every check it makes, its owner/SLA/schedule, and every side effect.
2. Make the job with the `etl-new-job` skill's steps. Map each write to a sink and mode: SQL delete-then-insert by date
   is `Table(..., write=ReplaceWhere(interval=...))`, truncate-and-load is `Replace()`, merge is `Upsert()`,
   insert-if-missing is `InsertNew()`, custom combinations are `Manual()` with `Changes`, plain insert is `Append()`
   (ledger-guarded). Non-SQL outputs map to `FileSink` or `HttpSink` (set `idempotent=False` if the endpoint cannot
   safely deduplicate retries).
3. Move every query filter that depends on a parameter into the transform: queries bind only the interval.
4. Port the old job's checks into `check`: return reasons for data/domain failures (exit code `5`) and raise
   `etl.NotReady(...)` when an upstream Control-M or vendor feed has not landed yet (exit code `3`, reschedules cleanly).
5. Prove the port: run the old job and the new one (`uv run etl run NAME ... --data DIR` on the same inputs, or
   against QA) and compare the outputs row for row by key. Record every difference in `PORTING.md`, and resolve each
   with the user.
