# `etl-framework` → `job-framework`: First-Principles Review & Plan

Architectural review and implementation plan for renaming `etl-framework` to `job-framework`, migrating shared data/runtime plumbing onto **`fi-core`** (with `fi_core.data`) and **`fi-job-contract` v0.3.1**, and redesigning its developer ergonomics, API/HTTP support, production reliability, QA/replay workflow, and pitch documentation.

> [!NOTE]
> This is the plan for 0.2.0. In 0.3.0 the contract package (exit codes, termination status, the manifest, alert
> formatting) was folded into `fi-core`, and job-framework depends on `fi-core` alone; the rest of this page records the
> plan as it was.

---

## 1. Executive Summary & Guiding Principle

### Verdict
**Keep the ETL engine; share the shared foundation; fix everything around the outer layer.** The core ETL mechanics—framework-owned run loop, pure `transform` and `check`, exact ADR 0001 Arrow-backed pandas types, pre-load destination schema drift checks, single-transaction SQL publishing with a same-transaction ledger, `resume`, snapshots/replay/`regress`, `ContractTests`, and unified `fi-job-contract` exit codes `0..6`—are strong and battle-tested.

What breaks in a pitch to developers building everyday jobs (*"load some table and hit some APIs, do some transforms and some checks, write some outputs somewhere"*) is the outer layer, compounded by ~2,800 lines of plumbing duplicated with `trellis`:
1. **The first-run experience is heavy**: a 136-character command requiring `.env`, `--params`, `--data`, and `--interval 2026-11-05..2026-11-06` just to run a fixture, 14 scaffolded files, two competing config systems, copied `sync` skill files that break tests on upgrades, and no way to try `--publish` locally on Windows VDIs without Docker.
2. **The README and docs have live bugs**: the README's headline `Meta` snippet raises `ValidationError` on import (sets both `schedule` and `consumes`), tutorial/reference/docstring exit codes contradict each other (`3`/`4` vs `4`/`5`), and stale `etl://` URIs remain in examples.
3. **The HTTP/API story fails on real APIs**: `json.loads` without `parse_float=Decimal` crashes any `Http` input with a `Decimal` column; extra or missing optional JSON keys crash loads; there is no pagination, no `POST` body, no way to call an API using IDs from a SQL table; and `HttpSink` forces a rigid framework-invented JSON wrapper.
4. **20 concrete reliability & QA bugs/gaps** were found across error classification, termination status emission, `check()` ordering, `environments.toml` secret handling, `Append()` without an interval, `FileSink` drop-zone sidecars, and `regress`.

### Shared Platform Strategy (`fi-job-contract` + `fi-core`)
Rather than fixing and maintaining the same storage, logging, environment, MSSQL/Oracle driver, REST/file I/O, diff, manifest, and dataset loader twice (once here and once in `trellis`):
- **`fi-job-contract 0.3.1` (stdlib-only, `>=3.14`)** owns the wire contract plus `TerminationTracker`, `validate_cron`, `substitute_env_vars`, `resolve_snapshot_root`, and `JOB_FRAMEWORK_*` secret classification.
- **`fi-core 0.1.0` (`>=3.14`, with `fi_core.data`)** owns the unified data engine (`Row`, `Precision`/`MaxLength`/`Zone`/`UtcDatetime`, `Dataset`, `Provider`, `ShadowRoute`, `needs`/`.given(...)`, `Loader`, `Layer`/`Patches`, `Cache`), `storage.Root`, `logs`, `environments`, `drivers.{mssql,oracle}`, `http` (`RestSource` + `HttpPoster`), `files` (`.parquet`/`.csv`/`.json`/`.jsonl`/`.xlsx` + dev-only `ParquetTable`), `errors`, `meta`, `diff`, `manifest` helpers, and `testing` (`grimp` import check + doc checks).
- **`job-framework 0.2.0`** launches **directly on `fi-core[all]`** (including `fi_core.data` on day one—no intermediate `0.3.0` rewrite!), deleting ~2,800 LOC of duplicated plumbing and focusing strictly on batch ETL authoring, `Interval`/`as_of_date`, SQL change-planning + same-transaction DB ledger, `FileSink`/`HttpSink`, QA CLI, and pitch docs.
- **No SQLite, no `sync`:** Local `--fixture --publish` and real `ContractTests.check_idempotency` use `fi_core.files.ParquetTable` (`kind = "parquet-table"`, strictly refused in `prod`, exact Arrow/Decimal types—no third SQL dialect!). `sync.py` and `tests/test_agent_files.py` are deleted; generated repos carry a ~10-line static `AGENTS.md` pointing agents to `uv run job docs agent-guide` (always exact for the installed package), with optional auto-trigger skills kept once in `team-skills`.

### The Guiding Rule (Reconciling Simplicity and Production Safety)

> **Explicit where a wrong guess corrupts data or cannot be undone. Defaulted where a wrong guess is visible and cheap to fix.**
> *(Pitch version: "It never guesses about your data; it guesses about paths.")*

- **Always explicit:** output write mode (`Table` and `FileSink`), `HttpSink(idempotent=...)`, `Decimal` `Precision`, naive SQL `datetime` `Zone`, input `empty` behavior (`"not_ready"` | `"error"` | `"allow"`), key columns where required, and `Meta` (`owner`, `runbook`, `tier`).
- **Defaulted / inferred:** `Params` (optional if none), `--params` (auto-reads `params/default.json` or class defaults), `--fixture` (auto-reads `tests/fixture/` and `fixture.json`), local `./snapshots` for dry runs, `latest`/`prev` run IDs, `job replay RUN_ID` without repeating job name, and ignoring extra fields on external `Http`/`File` inputs.

### Standard Toolchain Baseline
- **Python:** `>=3.14`
- **`uv` / `uv_build`:** `uv >= 0.13.13`, `uv_build >= 0.13.13, < 0.14`
- **`ruff`:** `ruff == 0.17.6` (`required-version = ">=0.17.6"`)
- **`ty`:** `ty == 1.3.0` (verify `[tool.ty.*]` config against `1.3.0`)
- **`pytest` / `import-linter`:** `pytest >= 9.2.0`, `import-linter >= 2.17`

---

## 2. Rename Plan (`etl-framework` → `job-framework`)

No production jobs depend on `etl-framework` yet. Ship **one clean breaking release (`job-framework 0.2.0`)** with zero compatibility shims.

### 2.1 Surface-by-Surface Mapping

| Surface | Today (`etl-framework`) | Target (`job-framework`) | Notes |
|---|---|---|---|
| Repo & package name | `etl-framework` | `job-framework` | Pin explicitly to internal index (prevent dependency confusion). |
| Python import & alias | `etl_framework` (`as etl`) | `job_framework` (`as jf`) | Never alias `as job` (shadows `from jobs.x import job`). |
| Internal contract module | `etl_framework/job.py` | `job_framework/contract.py` | Matches `trellis`; drops `import job as jobs` aliasing. |
| CLI command | `etl` | `job` | `jobs` is a bash/zsh builtin; `jf` collides with JFrog CLI. Docs always write `uv run job ...` (avoids PowerShell `Get-Job` fallback outside venv). |
| Entry-point group | `etl_framework.jobs` | `job_framework.jobs` | |
| Env selection vars | `ETL_ENVIRONMENT(S)` / `FI_ENVIRONMENT(S)` | `FI_ENVIRONMENT`, `FI_ENVIRONMENTS` only | Platform-wide single selector via `fi-core`. |
| Framework env prefix | `ETL_*` | `JOB_FRAMEWORK_*` | `..._SNAPSHOT_ROOT`, `..._LOG_LEVEL`, `..._LOG_FORMAT`, `..._GIT_SHA`, `..._PACKAGE_INDEX`. Never `JOB_*` (avoids clash with the contract's `JOB_*` variables & K8s). |
| Legacy DB env vars | `ETL_DATABASES__*` | **Deleted** | Replaced by `environments.toml`. |
| Contract env vars | `JOB_STATUS_PATH`, `JOB_ATTEMPT`, `JOB_MAX_ATTEMPTS` | Unchanged | Owned by `fi-core` (`fi_core.status`). |
| Manifest & status `framework` | `"etl-framework"` | `"job-framework"` | The manifest's and status's `framework` is an open string; zero wire break. |
| Asset URI scheme | `fi://` (stale `etl://` in docs) | `fi://` everywhere | Scrub all stale `etl://` examples. |
| Base runtime error | `EtlError` | `RunError` (from `fi_core.errors`) | Avoids collision with `ContractError` / old `JobError`. |
| SQL ledger & temp tables | `etl.publishes`, `etl_version`, `#etl_stage`, `#etl_match` | `jobs.publishes` (example), `framework_version` column, `#job_stage`, `#job_match` | Rename-proof ledger column while no prod ledger exists. |
| File ledger | `.NAME.etl-ledger.json` | Reserved `_job_framework/ledger/...` (only for `Append()`) | Stop polluting drop zones. |
| Alert metadata & sender | `"etl_framework_alert"`, `"etl-alerts@localhost"` | `"job_framework_alert"`, `"job-alerts@localhost"` | |
| Docker user & ENTRYPOINT | user `etl`, `ENTRYPOINT ["tini", "--", "etl"]` | user `job`, `ENTRYPOINT ["tini", "--", "job"]` | |
| Agent files & `sync` | `sync.py`, `etl-*` skills copied into repos, `test_agent_files.py` | **Deleted** (`~10`-line static `AGENTS.md` → `uv run job docs agent-guide`; skills in `team-skills`) | Zero upgrade churn in downstream job repos. |

### 2.2 Safe Mechanical Rename Order & Guard
1. Commit or stash the uncommitted working tree and tag `v0.1.1` as the last `etl-framework` tag.
2. Rename in exact order (never blind `sed`): `git mv src/etl_framework src/job_framework` → `etl_framework` → `job_framework` → `etl-framework` → `job-framework` → `import job_framework as etl` → `as jf` → `\betl\.(?=[A-Z])` → `jf.` → CLI verbs `` `etl <verb>` `` → `` `job <verb>` `` → env vars → ledger/temp tables/comments by hand.
3. Add a unit test failing on any stray `etl` match outside an explicit allowlist (`docs/design.md`, which is historical).

### 2.3 Cross-Repo Touchpoints
- **`fi-job-contract` (`0.3.1`, stdlib-only):** add `TerminationTracker`, `validate_cron`, `substitute_env_vars`, `resolve_snapshot_root`, update `SAFE_NON_SECRET_VARS` (`JOB_FRAMEWORK_*`, `FI_*`), update docs, bump dev toolchain (`uv 0.13.13`, `ruff 0.17.6`, `ty 1.3.0`).
- **`fi-core` (`0.1.0`, new repo):** build unified `fi_core.data` + shared runtime/drivers/HTTP/files/`ParquetTable`/meta/logs/manifest/testing modules once.
- **`trellis` (`0.5.0`):** adopt `fi-core`, update `etl-framework` → `job-framework` references.
- **`platform`:** update `README.md`, `docs/architecture.md`, `docs/repos.md`, `docs/porting.md`, and refresh `docs/visual/` once shipped.
- **Home / index metadata:** update repo references and rename the GitHub repository (`etl-framework` → `job-framework`).

---

## 3. Developer Ergonomics, Concepts, Hooks & Interfaces

### 3.1 The Target Job (Before → After)

A real-world job: load positions from SQL, fetch paged prices from a vendor REST API, compute valuations, check missing prices, and write to SQL + CSV + risk API—all in **one clean Python file** backed by `fi_core.data`:

```python
"""Daily valuations: positions x vendor prices -> warehouse table, ops CSV, and risk API."""

from datetime import date
from decimal import Decimal
from typing import Annotated

import job_framework as jf

Money = Annotated[Decimal, jf.Precision(22, 2)]


class Position(jf.Row):
    as_of_date: date
    account_id: str
    security_id: str
    quantity: Annotated[Decimal, jf.Precision(18, 4)]


class Price(jf.Row):
    security_id: str
    price: Annotated[Decimal, jf.Precision(18, 6)]
    priced_at: jf.UtcDatetime


class Valuation(jf.Row):
    as_of_date: date
    account_id: Annotated[str, jf.MaxLength(20)]
    security_id: Annotated[str, jf.MaxLength(12)]
    market_value: Money


Meta = jf.Meta(owner=jf.Owner(team="Contoso Quant", primary="quant-oncall", slack="#contoso-jobs-alerts"), runbook="Risk and ops see yesterday's valuations.", sla="07:30", schedule="0 6 * * 1-5")


class Inputs(jf.Inputs):
    positions = jf.Query(Position, source="warehouse", sql="sql/positions.sql", empty="not_ready")
    prices = jf.Http(
        Price,
        source="pricing_api",
        path="/v1/prices",
        params={"date": "{as_of_date}"},
        records_path="data",
        fields={"security_id": "id", "price": "close"},
        paginate=jf.NextLink("meta.next"),
        empty="not_ready",
    )


class Outputs(jf.Outputs):
    valuations = jf.Table(Valuation, destination="warehouse", table="dbo.valuations", key=("as_of_date", "account_id", "security_id"), write=jf.ReplaceWhere(date="as_of_date"))
    report = jf.FileSink(Valuation, destination="ops_share", path="valuations/{as_of_date}.csv", write=jf.Replace())
    risk = jf.HttpSink(Valuation, destination="risk_api", path="/v1/valuations", body="records", idempotent=True)


def transform(inputs: Inputs) -> Outputs:
    df = inputs.positions.merge(inputs.prices, on="security_id", validate="many_to_one")
    df["market_value"] = (df["quantity"] * df["price"]).round(2)
    out = Valuation.of(df)
    return Outputs(valuations=out, report=out, risk=out)


def check(inputs: Inputs, outputs: Outputs) -> list[str]:
    unpriced = set(inputs.positions["security_id"]) - set(inputs.prices["security_id"])
    return [f"{len(unpriced)} held securities have no price: {sorted(unpriced)[:5]}"] if unpriced else []
```

**Calling an API with IDs from a SQL table (declarative via `fi_core.data` `needs` + `.given(...)`):**

```python
class Inputs(jf.Inputs):
    positions = jf.Query(Position, source="warehouse", sql="sql/positions.sql", empty="not_ready")
    prices = jf.Http(
        Price, source="pricing_api", path="/v1/prices", needs={"security_ids": list[str]}, batch_size=200, records_path="data", fields={"security_id": "id", "price": "close"}, empty="not_ready"
    ).given(security_ids=positions["security_id"])
```

**When an API doesn't fit declarative `Http`** (custom POST payload, OAuth refresh, multi-step handshake), use **`jf.Fetch`** (backed by `fi_core.data.FetchSpec` & `FetchContext`):

```python
# jobs/valuations/fetch.py — load-phase code; receives FetchContext, never imports httpx/drivers directly
def prices(ctx: jf.FetchContext) -> list[dict[str, object]]:
    api = ctx.http("pricing_api")  # base URL, auth, timeout, retry & rate limit from environments.toml
    ids = ctx.inputs.positions["security_id"].unique().tolist()
    return [row for batch in jf.batched(ids, 200) for row in api.post("/v1/prices", json={"as_of_date": str(ctx.as_of_date), "ids": batch})["data"]]


# jobs/valuations/job.py
class Inputs(jf.Inputs):
    positions = jf.Query(Position, source="warehouse", sql="sql/positions.sql", empty="not_ready")
    prices = jf.Fetch(Price, using=fetch.prices, after=("positions",), fields={"security_id": "id", "price": "close"}, empty="not_ready")
```

- `FetchContext` is instantiated only by `fi_core.data.Loader`—`transform` and `check` remain 100% pure, `grimp` import checks remain 100% unbroken, fetched rows pass `Row` conformance, save to `inputs/prices.parquet`, are replaced by `tests/fixture/prices.csv`, and replay offline identically.

**The daily CLI inner loop:**
```sh
uv run job run valuations --fixture                            # zero DB, zero .env, zero flags
uv run job run valuations --as-of 2026-11-05                   # live dry run
uv run job doctor valuations                                   # verify env, DBs, tables, ledger, APIs
uv run job runs valuations                                     # recent runs table
uv run job show latest                                         # inputs, outputs, reasons, publish status
uv run job replay latest --param include_closed_accounts=true  # offline replay + row-level sample diffs
uv run job diff prev latest --samples 5                        # compare any two snapshots
```

### 3.2 Concept-by-Concept Changes (Powered by `fi-core`)

| Concept | Owner | Concrete Improvements |
|---|---|---|
| **`Meta`, `Owner`, `Sla`, `Runbook`, `Schedule`** | `fi_core.meta` (re-exported by `jf`) | Required at load time (not just in tests); drop `JobMeta` and lowercase `meta`. Default `tier="standard"`, allow `runbook="impact text"` shorthand (`tier="critical"` still requires `Sla` + `Runbook.steps`), `sla="07:30"`, `email="a@contoso.com"` or sequence, 5-field cron validated by `fi_job_contract.meta.validate_cron`. |
| **`Params`** | `job-framework` | Optional—omit `Params` and `params/default.json` when a job has no parameters. `--params` optional on CLI (auto-discovers `params/default.json`, else `Params()`), plus `--param key=value`. Python API accepts `path \| dict \| Params \| None`. |
| **`transform` & `check`** | `job-framework` | Flexible arity: `transform(inputs)` when `Params` is omitted (or `transform(inputs, params)` when declared); same for `check(inputs, outputs)` / `check(inputs, outputs, params)`. Pass **conformed** outputs to `check()`; skip `check()` if output conformance already failed. |
| **Scope (`as_of_date` & `Interval`)** | `job-framework` + `fi_core.data` | Bind `%(as_of_date)s` / `:as_of_date` (as `date`) alongside `interval_start`/`interval_end`; format `{as_of_date}` in paths/URLs/bodies; expose `inputs.as_of_date`; support `as_of=` in `api.py`, `fixture.json`, and `testing.inputs`; add `ReplaceWhere(date=...)` alias. Multi-day/intraday runs fail cleanly if a query requests `as_of_date`. |
| **`Row`, `Precision`, `MaxLength`, `Zone`** | `fi_core.data` (re-exported by `jf`) | Unified Pydantic-backed `Row` with ADR 0001 Arrow/Decimal `conform` + `UtcDatetime`, `Row.of(df)`, and `jf.decimal(series, scale)`. |
| **`Inputs` (`Query`, `File`, `Http`, `Fetch`, `Dataset`)** | Thin `jf` factories over `fi_core.data.Dataset` | Unified `source=`, explicit `empty="not_ready" \| "error" \| "allow"`. Gains `needs`/`.given(...)`, `Provider`, `ShadowRoute`, `Cache`, `Layer`/`Patches`, and bounded concurrent dependency-wave loading from `fi_core.data.Loader` on day one! |
| **`Query`** | `jf` factory over `fi_core.data` | Supports `sql="sql/foo.sql"` AND inline SQL (`query="SELECT ..."`). Keeps `extra_columns="forbid"` default (opt-in `"ignore"` for shared views). |
| **`File`** | `jf` factory over `fi_core.files` | `.parquet`, `.csv`, `.json`, `.jsonl`, `.xlsx`; default `extra_columns="ignore"`. |
| **`Http`** | `jf` factory over `fi_core.http` | `json.loads(..., parse_float=Decimal)`, ignore undeclared JSON fields, missing optional fields → `None`, `fields={"col": "json.path"}`, `records_path`, `body=` for `POST`, declarative pagination (`NextLink`, `CursorPagination`, `PagePagination`, bounded by `max_pages`/`max_rows`), `on_404="error"\|"not_ready"\|"empty"`, `429`/`Retry-After`/`500`/`502`/`503`/`504` retries. |
| **`Fetch`** | `jf` factory over `fi_core.data` | Load-phase escape hatch `(ctx: FetchContext) -> DataFrame \| list[dict]` with `after=(...)` dependency ordering and `ctx.http(...)`. |
| **`Outputs` (`Table`, `FileSink`, `HttpSink`)** | `job-framework` over `fi_core.{drivers,files,http}` | Unified `destination=`. Always forbid extra columns on outputs. Publish non-SQL sinks in **declared order** (not alphabetical). |
| **`FileSink`** | `job-framework` over `fi_core.files` | Require `write=Replace() \| Append()`. Reject `Append()` on `.xlsx` at init time. Convert UTC → `column.zone` before stripping Excel tz. Never write sidecar dot-files beside deliverables: `Replace()` relies on `run.json`; `Append()` stores its guard in `_job_framework/ledger/JOB/OUTPUT.jsonl`. |
| **`HttpSink`** | `job-framework` over `fi_core.http.HttpPoster` | Require `idempotent=True\|False` (no default!). Support `body="records"`, `body="record"` (with `{col}` path templating), `body="envelope"`, or pure `format_body=` callable. Skip empty frames by default (`send_empty=False`). Reuse pooled `httpx.Client`. Refuse `resume` on partial non-idempotent sink unless `--force`. |
| **Config (`environments.toml`)** | `fi_core.environments` | Delete `ETL_DATABASES__*`. Scaffold a working `environments.toml` with a `dev` `parquet-table` destination (`kind = "parquet-table"`, refused in `prod`). `.env.example` shrinks to `FI_ENVIRONMENT=dev` + secret placeholders. |
| **Alerts (`alerts.py`)** | `job-framework` over `fi_job_contract.alerts` | Keep `Alert` payload + opt-in `SlackNotifier`; drop unused `AlertRoute`/`AlertPolicy`/`EmailNotifier` SMTP plumbing and `sla_risk` label hack (production alerts come from the orchestrator). |

---

## 4. Production Reliability, Exit Codes & QA Plan

### 4.1 Reliability & Bug Fixes (All 20 Verified Findings — Fixed Once in `fi-job-contract` / `fi-core` or `job-framework`)

| # | Area | Defect Found Today | Fixed In | Fix |
|---|---|---|---|---|
| 1 | Termination log | `read_params`, unexpected CLI/publish errors bypass `TerminationStatus` and final `run.json` | `fi-job-contract` (`TerminationTracker`) + `job-framework` | Monotonic tracker wraps entire run/resume lifecycle; always emits `phase="done"`, finalizes `run.json`, never downgrades `"unknown"` → `"none"`. |
| 2 | `check()` ordering | `job.check()` receives unconformed frames and runs after `SchemaError`, clobbering exit `5` → `1` | `job-framework` | Pass conformed outputs to `check()`; skip `check()` if output conformance already failed. |
| 3 | SQL read retries | Only `connect` maps to `Unavailable` (`4`); mid-query timeouts/deadlocks/drops exit `1` | `fi-core` (`drivers.{mssql,oracle}`) | Map transient MSSQL/Oracle driver errors during `fetch` to `Unavailable` (`4`) + bounded read retries with backoff. |
| 4 | `PublishRefusedError` | Inherits from `RuntimeError` → exits `1` instead of `5` | `job-framework` | Subclass `InvalidData` (`5`); store structured `exit_code`/`failure_kind` on `PublishRecord` (remove string matching `"Unavailable:"`). |
| 5 | Unscoped `Append` | `Append()` with `interval=None` skips overlap check → silent duplicate rows on rerun | `job-framework` | Guard unscoped `Append()` on `(job, output)` in ledger (refuse rerun unless `--again`). |
| 6 | HTTP `Decimal` | `json.loads` returns Python `float` → `conform` rejects JSON numbers for `Decimal` | `fi-core` (`http`) | `json.loads(content, parse_float=Decimal)`. |
| 7 | HTTP sparse/extra JSON | Crashes on omitted optional keys or undeclared API fields | `fi-core` (`http` + `data.row`) | Project declared `Row` columns; missing keys → `None`; nullability validates. |
| 8 | HTTP status codes | `500` and `401`/`403` both map to `InvalidData` (`5`) | `fi-core` (`http`) | `429/500/502/503/504` → `Unavailable` (`4`, with `Retry-After` backoff); `401/403` → `RunError` (`1`); configurable `on_404`. |
| 9 | `HttpSink` safety | Defaults `idempotent=True`; sends empty batch on 0 rows; new client per batch; `resume` double-sends non-idempotent | `fi-core` (`http.HttpPoster`) + `job-framework` | Require `idempotent=`; `send_empty=False` default; pooled `httpx.Client`; refuse non-idempotent partial `resume` unless `--force`. |
| 10 | `environments.py` write secrets | `suppress(LookupError)` silently strips `write` block when write secret is unset | `fi-job-contract` + `fi-core` (`environments`) | Defer `write` `${VAR}` resolution until writing; surface exact missing `${VAR}` clearly. |
| 11 | `environments.py` notifier | `nullcontext(open_adapter(...)).__enter__()` never enters custom notifier CM | `fi-core` (`environments`) | Enter on `ExitStack` (plus slimmed alerting in `job-framework`). |
| 12 | `FileSink` Excel & ledger | Excel strips tz from UTC instead of `column.zone`; `Append()` on `.xlsx` fails late; drop-zone dot-file ledger | `fi-core` (`files`) + `job-framework` | Convert UTC → `column.zone` before stripping; reject `Append()` on `.xlsx` at init; move ledger out of drop zone. |
| 13 | Publish order | Non-SQL sinks publish alphabetically | `job-framework` | Publish in declared `Outputs` order so least-reversible sink goes last. |
| 14 | `regress` bugs | Ignores `environments.toml` `snapshot_root`; crashes on `frames_saved=False`; exits `1` on diffs | `fi-job-contract` + `job-framework` | Use `resolve_snapshot_root`; skip `frames_saved=False` with count; exit `5` on diffs (`1` reserved for errors). |
| 15 | `manifest.py` | Hardcodes `--params jobs/{name}/params/default.json`; always requires `SNAPSHOT_ROOT` | `fi-core` (`manifest`) + `job-framework` | Omit `--params` when optional; emit `FI_*`; omit `JOB_FRAMEWORK_SNAPSHOT_ROOT` when `environments.toml` defines static `snapshot_root`. |
| 16 | `RunRecord.environment` | `run.json` doesn't record which environment (`dev`/`qa`/`prod`) ran | `job-framework` | Add `environment: str \| None = None` to `RunRecord`. |
| 17 | `ContractTests` idempotency | SQL branch only checks a `Meta` bool and does `del target` | `fi-core` (`files.ParquetTable`) + `job-framework` | Execute `plan_changes` + `ParquetTable` twice in `tmp_path` and compare resulting Arrow table state with exact `Decimal`/`Zone` fidelity. |
| 18 | `testing.frame` | Docstring promises partial rows but crashes on omitted non-nullable cols | `job-framework` | Add `frame(Row, *rows, defaults={...})`. |
| 19 | `loader.py` concurrency | `Http` and `File` inputs load sequentially before DB thread pool | `fi-core` (`data.loader`) | Load independent sources concurrently in bounded dependency waves. |
| 20 | Stale docs & broken README | README `Meta` raises `ValidationError`; tutorial/reference/http have wrong exit codes (`3`/`4` vs `4`/`5`) | `fi-core` (`testing`) + `job-framework` | Fix all docs, verify exit-code table against `fi_job_contract`, run executable doc-sample pytest suite. |

### 4.2 Complete QA, Replay & Local Dev Workflow

| Need | Command / Tool | Behavior |
|---|---|---|
| Fast local dev run | `uv run job run JOB --fixture` | Reads `tests/fixture/` + `fixture.json`, saves to `./snapshots`, TTY-readable output. |
| Local end-to-end publish (no Docker, no SQLite) | `uv run job run JOB --fixture --publish` | Publishes to local `ParquetTable` `dev` destination in `environments.toml` (refused in `prod`); proves `plan_changes`, ledger, rerun idempotency, and `resume` with exact Arrow/Decimal types. |
| Pre-flight deploy check | `uv run job doctor JOB` | Validates `environments.toml`, `${VAR}` resolution, DB connectivity, destination table schemas, ledger table, and HTTP reachability without loading data. |
| List recent runs (local or ADLS) | `uv run job runs [JOB] [--last N] [--status S] [--env E]` | Table (or `--json`) of `run_id`, `as_of_date`/`interval`, `environment`, `status`, `exit_code`, row counts. |
| Inspect a run | `uv run job show RUN_ID\|latest` | Inputs, planned changes, reasons, error, publish status, and exact `replay`/`resume` commands. |
| Reproduce / what-if on laptop | `uv run job replay RUN_ID\|latest [--param k=v] [--data DIR] [--patches DIR] [--samples 5] [--atol 1e-9]` | Replays offline from saved inputs via `fi_core.data.layers`; supports param overrides, input swaps, row patches, and sample diffs. |
| Diff any two runs (or port comparison) | `uv run job diff RUN_A RUN_B [--samples 5] [--atol 1e-9]` | Key-aligned row & column diffs via `fi_core.diff` with sample rows. |
| PR regression gate | `uv run job regress JOB --last 20 [--samples 3] [--atol 1e-9]` | Replays recent published runs, skips `frames_saved=False`, exits `5` on diffs (`1` on crash). |
| Publish prod inputs into QA tables | `FI_ENVIRONMENT=qa uv run job run JOB --from-run PROD_RUN_ID --publish` | Loads prod snapshot inputs via `SnapshotLayer`, runs branch code, publishes to QA destinations (strictly refused when `FI_ENVIRONMENT=prod`). |
| Contract tests (`ContractTests`) | `uv run pytest` | `check_meta`, `check_params`, `check_sql` (file exists + valid binds), `check_manifest`, `check_fixture`, real `ParquetTable` `check_idempotency`, `check_imports` (via `fi_core.testing`). |

---

## 5. Documentation, Pitchability & Onboarding

### 5.1 The 2-Minute Pitch & 5-Minute Live Demo
> **Pitch:** *"A job is one Python file. You declare what it reads and writes, and write a plain pandas function between them. `job-framework` handles everything else identically for every job: typed reads, destination schema checks before anything loads, checks before any write, transactional SQL publishing with a ledger, offline snapshots that replay on your laptop, and unified exit codes `0–6` so Airflow always knows whether to reschedule, retry, or page."*

**5-minute live demo (zero server, zero Docker, zero SQLite):**
1. `uv run job run prices --fixture` → concise human summary + `run_id`.
2. Break one fixture row → `check` stops the run with exit `5` and exact reason.
3. Change 1 line in `transform` → `uv run job replay latest --samples 5` → exact key/column diff.
4. `uv run job run prices --fixture --publish` (local `ParquetTable` `dev` store) → rerun it → zero duplicates, ledger row recorded, inspectable `.parquet` table on disk.

### 5.2 Documentation, Scaffold & Agent Guidance (Zero `sync` Boilerplate)
- **`README.md`:** One screen—the pitch paragraph, the tested 30-line job, the 4 core commands, value-prop table (*what you write vs what you get*), and doc links.
- **New 1-page "How a run works":** The 6-step loop with exit codes `0..6` beside each step that can stop it.
- **`tutorial.md`:** 15-minute hands-on walkthrough on local `ParquetTable` dev store: fixture run → break check → replay with `--param` → publish → rerun (idempotent) → inspect with `show`/`diff`.
- **`how-to.md`:** Real shapes devs build: (1) Daily SQL → SQL, (2) REST API → SQL (`Http` + `needs`/`.given(...)`, then `Fetch` escape hatch), (3) SQL → File/HTTP, (4) QA with `replay`/`diff`/`regress`/`--from-run`, (5) Reading type/conform errors with 1-line fixes (`Row.of`, `jf.decimal`, `UtcDatetime`).
- **`reference.md`:** Split into **Author Reference** and **Operations Reference**. Drop "ADR 0001" and "Architecture and Conformance" jargon from author docs.
- **`agent-guide.md` (`uv run job docs agent-guide`):** Concise 1-page rules + task lookup table served directly from the installed package.
- **Automated Doc Integrity:** Pytest suite uses `fi_core.testing` to execute fenced Python blocks and verify the exit-code table against `fi_job_contract.exit_codes`.
- **Lean Scaffold (`job new repo` / `job new job`):** Default minimal job is **one `job.py`** (~40 lines: 1 SQL query, 1 table, 1 check, 2-row fixture) + repo-root `environments.toml` with working `parquet-table` `dev` section + 5-line `.env.example` + **~10-line static `AGENTS.md`** pointing agents to `uv run job docs agent-guide` (no `sync.py`, no copied skills, no `test_agent_files.py`). Shared auto-trigger skills (`job-new`, `job-port`, `job-why-failed`, `job-add-api-input`) live once in `team-skills`.
- **Visual Guide (`docs/visual/`):** Update `facts.js` and interactive diagrams to match `job-framework` on `fi-core`.

---

## 6. Phased Implementation Plan

### Prerequisites (Shared Foundation — Built Once)
- **`fi-job-contract 0.3.1`:** `TerminationTracker`, `validate_cron`, `substitute_env_vars`, `resolve_snapshot_root`, `JOB_FRAMEWORK_*` secret rules, toolchain bump (`uv 0.13.13`, `ruff 0.17.6`, `ty 1.3.0`).
- **`fi-core 0.1.0`:** Unified `fi_core.data` (`Row`, `Dataset`, `Provider`, `ShadowRoute`, `needs`/`.given(...)`, `Loader`, `Layer`/`Patches`, `Cache`), `storage.Root`, `logs`, `environments`, `drivers.{mssql,oracle}`, `http` (`RestSource`, `HttpPoster`), `files` (`.parquet`/`.csv`/`.json`/`.jsonl`/`.xlsx` + `ParquetTable`), `errors`, `meta`, `diff`, `manifest`, `testing` (on Python `>=3.14`, `uv 0.13.13`, `ruff 0.17.6`, `ty 1.3.0`).

### Pre-Flight (in `etl-framework`)
- Review and commit/stash the uncommitted working tree, and tag `v0.1.1` as the final `etl-framework` release.

### Release `job-framework 0.2.0` (Pitch-Ready — 3 Sequential Milestones)

1. **Milestone 1 — Rename, `fi-core` Wiring & Toolchain Upgrade**
   - Mechanical rename (`etl-framework` → `job-framework`, `src/job_framework`, `contract.py`, CLI `job`, `JOB_FRAMEWORK_*` + `FI_ENVIRONMENT(S)`, `framework_version` ledger col, stray-`etl` test).
   - Upgrade toolchain to `uv >= 0.13.13`, `uv_build >= 0.13.13,<0.14`, `ruff == 0.17.6`, `ty == 1.3.0`, `pytest >= 9.2.0`, `import-linter >= 2.17`.
   - Depend on `fi-core[all] >= 0.1.0` and `fi-job-contract >= 0.3.1`; delete duplicated `storage.py`, `logs.py`, `meta.py`, `errors.py`, `diff.py`, `environments.py`, `sources/http.py`, `sync.py`, and raw MSSQL/Oracle connection plumbing; delete `ETL_DATABASES__*`; slim `alerts.py` to `Alert` + opt-in `SlackNotifier`.

2. **Milestone 2 — ETL Core Hardening & Ergonomics on `fi_core.data`**
   - Wire `Inputs` (`Query`, `File`, `Http`, `Fetch`, `Dataset`) onto `fi_core.data.Dataset` + `fi_core.data.Loader` (bringing `as_of_date` + `Interval`, `needs`/`.given(...)`, `Provider`, `ShadowRoute`, `Cache`, `Layer`/`Patches`, inline SQL, `empty="not_ready"|"error"|"allow"`, and concurrent wave loading in one pass).
   - Optional `Params` + flexible `transform`/`check` arity + `--params` optional + `--param k=v`; `check()` on conformed outputs & skip after `SchemaError`.
   - Harden SQL & sink publishing: `TerminationTracker` full lifecycle, `PublishRefusedError` → exit `5` + structured `PublishRecord`, unscoped `Append()` ledger guard, declared publish order, `FileSink` (required `write`, clean ledger outside drop zone, `.xlsx` fixes via `fi_core.files`), `HttpSink` (required `idempotent=`, `body=`, `send_empty=False`, non-idempotent `resume` guard via `fi_core.http.HttpPoster`), `ParquetTable` dev publishing (`kind = "parquet-table"`, refused in `prod`), `RunRecord.environment`, and `manifest.py` fixes via `fi_core.manifest`.

3. **Milestone 3 — QA CLI, Pitch Docs & Field Trial**
   - CLI & QA upgrades: `--fixture`, `--from-run` (refused in `prod`), `latest`/`prev` aliases, `RUN_ID` without repeating job name, TTY-aware output via `fi_core.logs`, `job runs`, `job show`, `job diff` (via `fi_core.diff`), `job doctor`, `replay` (`--samples`, `--atol`, `--data`, `--patches`), fixed `regress` (uses `resolve_snapshot_root`, skips `frames_saved=False`, exits `5` on diffs), `testing.frame(..., defaults=...)`, `check_sql`, `check_manifest`, real `ParquetTable` `check_idempotency`, and `fi_core.testing.check_imports`.
   - Rewrite README, 1-page run guide, `ParquetTable` publishing tutorial, real-world how-tos, split Author/Ops reference, `agent-guide`, visual guide, and lean minimal scaffold (~10-line static `AGENTS.md`, no `sync`, no `test_agent_files.py`); add executable doc-sample tests via `fi_core.testing`.
   - **Release gate:** Field trial where a fresh agent builds a non-trivial job (SQL + paged/per-ID API → SQL + File) from shipped docs alone on both Linux and Windows/VDI (`winbox`).

### Fast Follow (`0.3.0`)
- `tests/e2e/` QA scaffold (matching `trellis`).
- Adopt `fi-datasets` catalog once published.

### Explicitly Deferred (Wait Until a Real Repo Misses It)
- `job prune` snapshot retention CLI.
- Multi-schedule `Meta` parity (already supported in `fi_core.meta.Meta`; wire into `job manifest` if a job needs multiple schedules).
- OpenTelemetry spans (planned family-wide).
- Out-of-core / larger-than-memory transforms.
- Allowing SQL queries to bind declared params (`Query(..., binds=("desk",))`, with replay refusing changed bound values).

---

## 7. Open Decisions Before Implementing

1. **CLI binary name:** `job` (`uv run job run ...`, noting bare PowerShell `Get-Job` fallback outside a venv) vs `jf` (only if JFrog CLI is unused).
2. **`empty` parameter:** Keep `empty="not_ready" | "error" | "allow"` explicit on every input (recommended), or default to `"not_ready"`.
3. **In-job alerting:** Slim `alerts.py` to `Alert` payload + opt-in `SlackNotifier`, or keep full router/SMTP.
4. **Pre-rename working tree:** Commit uncommitted files as `v0.1.1` before Milestone 1.
