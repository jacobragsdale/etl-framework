# Platform architecture and Airflow 3 orchestration

`etl-framework` is the firm-wide Python Jobs Framework co-owned with Zach and Richard. It runs containerized batch jobs on Airflow 3 and AKS (Azure Kubernetes Service) alongside Richard's Kustomize deployments repo, connects upstream and downstream of `trellis` morning optimization runs, and converges with `trellis` on the shared `fi-data` and `fi-datasets` layer.

This document explains how `etl-framework` fits into the firm's scheduling, deployment, alerting, and data platform architecture, and records the design boundaries and open tradeoffs. For job-authoring syntax, see [Reference](../src/etl_framework/docs/reference.md); for core package design history, see [The etl-framework design](design.md) and [ADR 0001](adr/0001-pandas-with-arrow-backed-columns.md).

## Airflow 3 asset-driven orchestration and DAG factory blueprint

Every job repo exports a deterministic `jobs-manifest.json` via `etl manifest`, and one central Airflow 3 DAG factory (~150 lines) reads every repo's manifest to generate uniform `KubernetesPodOperator` DAGs. Job authors never write Airflow DAG Python, never hand-wire `Asset` triggers, and never copy-paste retry or Slack callbacks across repos.

### How `etl manifest` feeds the central Airflow 3 DAGs repo

Running `uv run etl manifest --environments fi_datasets:environments.toml --environment prod --image ACR_IMAGE --output jobs-manifest.json` inspects every registered `etl_framework.jobs` entry point without opening any database or network connection. Each job entry emits two sections:

- `airflow`: `consumes` and `produces` Asset URIs (with `produces` auto-derived from `Outputs` sinks such as `etl://warehouse/daily_positions`, `file://exports/daily.parquet`, or `http://downstream/ingest`, plus any explicit `Meta.produces`), optional fallback `schedule`, derived `retry_safe` and `retry_policy`, the structured `exit_codes` map, and `alerting` owner/channel metadata.
- `kubernetes`: exact container `command`, whether the job takes `--interval`, used `sources` and `destinations`, and exact `required_env_vars` and `required_secrets` extracted statically from `${VAR}` references in `environments.toml`.

In CI, each job repo publishes `jobs-manifest.json` (committed or synced into the central Airflow DAGs repo under `manifests/<repo>.json`) alongside its container image push.

### Central Airflow 3 DAG factory (~150 lines)

The blueprint below generates one Airflow 3 DAG per job from `manifests/*.json`, wiring `Asset` / `AssetAll` / `AssetOrTimeSchedule`, exit-code recovery (`2=NotReady` defer, `3=Unavailable` retry only when `retry_safe=True`, `4=InvalidData` fail fast), SLA warning callbacks, and structured alerting:

```python
"""Central Airflow 3 DAG factory for etl-framework jobs.

Reads deterministic `manifests/*.json` exported by `etl manifest` and registers one
KubernetesPodOperator DAG per job with Asset wiring, exit-code recovery, and SLA alerts.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from airflow.exceptions import AirflowFailException, AirflowRescheduleException
from airflow.models.dag import DAG
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import Asset, AssetAll
from airflow.timetables.assets import AssetOrTimeSchedule
from airflow.timetables.trigger import CronTriggerTimetable
from kubernetes.client import models as k8s

MANIFEST_DIR = Path(os.environ.get("ETL_MANIFEST_DIR", "/opt/airflow/dags/manifests"))
DEFAULT_NAMESPACE = os.environ.get("ETL_K8S_NAMESPACE", "etl-jobs")
NOT_READY_RESCHEDULE_S = 300  # 5 minutes between Control-M / upstream readiness checks


class EtlPodOperator(KubernetesPodOperator):
    """KubernetesPodOperator that maps etl-framework structured exit codes to Airflow 3 actions.

    Exit code contract:
      0 -> success (Airflow emits declared `outlets` Assets)
      2 -> NotReady (reschedule/defer cleanly without failing or paging)
      3 -> Unavailable (raise standard exception so Airflow retries if retry_safe=True)
      4 -> InvalidData / CheckFailed (AirflowFailException: fail immediately, never retry)
      1 -> Unexpected runtime/config error (AirflowFailException: fail immediately, never retry)
    """

    def __init__(self, *, retry_safe: bool, job_entry: dict[str, Any], **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.retry_safe = retry_safe
        self.job_entry = job_entry

    def execute(self, context: dict[str, Any]) -> Any:
        try:
            return super().execute(context)
        except Exception as error:
            code = _extract_exit_code(error)
            if code == 2:
                # Reschedule without consuming a retry slot or firing a failure alert.
                reschedule_at = datetime.now(ZoneInfo("UTC")) + timedelta(seconds=NOT_READY_RESCHEDULE_S)
                raise AirflowRescheduleException(reschedule_at) from error
            if code == 3 and self.retry_safe:
                # Transient outage on an idempotent job: let Airflow retry with exponential backoff.
                raise
            # Exit codes 4 (InvalidData/CheckFailed), 1 (runtime error), or 3 on non-retry_safe job:
            # fail fast without retrying.
            raise AirflowFailException(f"etl job failed permanently with exit_code={code}") from error


def _extract_exit_code(error: BaseException) -> int:
    # KubernetesPodOperator attaches the pod's container termination exit code on AirflowException.
    for attr in ("exit_code", "returncode"):
        if isinstance(val := getattr(error, attr, None), int):
            return val
    text = str(error)
    for code in (2, 3, 4, 1):
        if f"exit code {code}" in text.lower() or f"returncode {code}" in text.lower():
            return code
    return 1


def _build_schedule(airflow_cfg: dict[str, Any]) -> Any:
    consumes = [Asset(uri) for uri in airflow_cfg.get("consumes", [])]
    cron = airflow_cfg.get("schedule")
    if consumes and cron:
        return AssetOrTimeSchedule(timetable=CronTriggerTimetable(cron, timezone="America/New_York"), assets=AssetAll(*consumes))
    if consumes:
        return AssetAll(*consumes)
    return cron  # cron string or None (manual trigger only)


def _sla_warning_callback(job_entry: dict[str, Any]) -> Any:
    """Emit a structured sla_warning alert when a run approaches or passes Meta.sla.deadline."""

    def _callback(context: dict[str, Any]) -> None:
        meta = job_entry.get("meta") or {}
        sla = meta.get("sla")
        if not sla:
            return
        # Call the firm's shared webhook helper or run `etl` alert helper with event="sla_warning"
        # and the exact owner/runbook/blast_radius fields from job_entry["meta"].
        _post_sla_warning(job_entry, dag_run=context.get("dag_run"))

    return _callback


def _post_sla_warning(job_entry: dict[str, Any], *, dag_run: Any) -> None:
    # Implemented in the central Airflow repo using etl_framework.alerts.SlackNotifier / EmailNotifier.
    _ = (job_entry, dag_run)


def _build_env_from(job_name: str, k8s_cfg: dict[str, Any]) -> list[k8s.V1EnvFromSource]:
    """Reference Kustomize-managed ConfigMap and ExternalSecret for this job."""
    sources: list[k8s.V1EnvFromSource] = []
    if k8s_cfg.get("required_env_vars"):
        sources.append(k8s.V1EnvFromSource(config_map_ref=k8s.V1ConfigMapEnvSource(name=f"etl-{job_name}-config")))
    if k8s_cfg.get("required_secrets"):
        sources.append(k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name=f"etl-{job_name}-secrets")))
    return sources


def _make_dag(repo_name: str, entry: dict[str, Any]) -> DAG:
    job_name = entry["job"]
    airflow_cfg = entry["airflow"]
    k8s_cfg = entry["kubernetes"]
    meta = entry.get("meta") or {}
    retry_safe = bool(airflow_cfg["retry_safe"])
    retry_policy = airflow_cfg["retry_policy"]
    produces = [Asset(uri) for uri in airflow_cfg.get("produces", [])]

    dag_id = f"etl__{repo_name}__{job_name}"
    default_args = {
        "owner": (meta.get("owner") or {}).get("team", "unknown"),
        "retries": retry_policy["retries"] if retry_safe else 0,
        "retry_delay": timedelta(seconds=retry_policy["retry_delay_seconds"]),
        "retry_exponential_backoff": retry_policy["exponential_backoff"],
    }

    with DAG(
        dag_id=dag_id,
        schedule=_build_schedule(airflow_cfg),
        start_date=datetime(2026, 1, 1, tzinfo=ZoneInfo("America/New_York")),
        catchup=False,
        max_active_runs=1,
        default_args=default_args,
        tags=["etl-framework", repo_name, f"tier:{meta.get('tier', 'unset')}"],
    ) as dag:
        cmd = list(k8s_cfg["command"])
        if k8s_cfg.get("interval_arg"):
            cmd.extend([k8s_cfg["interval_arg"], "{{ data_interval_start.strftime('%Y-%m-%d') }}..{{ data_interval_end.strftime('%Y-%m-%d') }}"])

        EtlPodOperator(
            task_id=job_name,
            name=f"etl-{job_name}".replace("_", "-"),
            namespace=DEFAULT_NAMESPACE,
            image=k8s_cfg.get("image", f"acr.firm.internal/{repo_name}:latest"),
            arguments=cmd,
            env_from=_build_env_from(job_name, k8s_cfg),
            env_vars={"AIRFLOW_CTX_TRY_NUMBER": "{{ task_instance.try_number }}", "AIRFLOW_CTX_MAX_TRIES": "{{ task_instance.max_tries + 1 }}"},
            outlets=produces,
            retry_safe=retry_safe,
            job_entry=entry,
            on_failure_callback=_sla_warning_callback(entry),
            get_logs=True,
            is_delete_operator_pod=True,
        )
    return dag


for manifest_path in sorted(MANIFEST_DIR.glob("*.json")):
    payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    repo_stem = manifest_path.stem
    for job_entry in payload.get("jobs", []):
        dag = _make_dag(repo_stem, job_entry)
        globals()[dag.dag_id] = dag
```

Every behavior in the factory is driven strictly by `jobs-manifest.json`. Adding a job to a repo adds an Airflow 3 DAG automatically on the next manifest sync, with zero custom DAG code.

## Morning-chain synergy with `trellis`

Upstream `etl-framework` data preparation jobs, morning `trellis` portfolio optimization runs, and downstream CSC/reporting `etl-framework` jobs form a single Asset-driven morning chain in Airflow 3:

```text
  [Legacy Control-M / Vendor Feeds]
          |  (exit code 2 NotReady defers until landed)
          v
  +-------------------------------+     +-------------------------------+
  | etl-framework: prep_prices    |     | etl-framework: prep_holdings  |
  | produces:                     |     | produces:                     |
  |   etl://warehouse/prices      |     |   etl://warehouse/holdings    |
  +---------------+---------------+     +---------------+---------------+
                  |                                     |
                  +------------------+------------------+
                                     |  Airflow 3 AssetAll(...)
                                     v
                  +-------------------------------------+
                  | trellis: taxable_sma_morning        |
                  | consumes: prices, holdings          |
                  | produces:                           |
                  |   trellis://sma/morning_orders      |
                  +------------------+------------------+
                                     |  Airflow 3 Asset trigger
                  +------------------+------------------+
                  |                                     |
                  v                                     v
  +-------------------------------+     +-------------------------------+
  | etl-framework: csc_export     |     | etl-framework: desk_report    |
  | FileSink (Parquet/Excel/CSV)  |     | HttpSink (Idempotency-Key)    |
  | produces:                     |     | produces:                     |
  |   file://csc/daily_orders     |     |   http://reporting/morning    |
  +-------------------------------+     +-------------------------------+
```

Because `etl-framework` and `trellis` share Arrow-backed Pandas frames (ADR 0001), structured exit codes (`NotReady`, `Unavailable`, `InvalidData`), `environments.toml`, and Airflow 3 Asset URIs:

1. Upstream `etl-framework` jobs validate and atomically publish reference tables, prices, and positions before emitting their `etl://...` Assets.
2. `trellis` optimizers trigger immediately on `AssetAll(...)` instead of guessing fixed clock delays (for example waiting until 06:45 when prices landed at 06:12).
3. Downstream CSC and client reporting jobs consume `trellis://...` Assets and publish atomic `FileSink` (Parquet, CSV, JSON, Excel) or idempotent `HttpSink` outputs with full snapshots and replayability.

## Control-M bridge

Migrating hundreds of legacy Control-M jobs onto Airflow 3 happens incrementally over months, not in one cutover weekend. While an upstream feed still runs on Control-M, no Airflow Asset exists for it yet.

`etl-framework` bridges Control-M cleanly without custom Airflow sensors or false-alarm paging:

1. The downstream `etl-framework` job declares a cron `schedule` in `Meta` (for example `"0 6 * * 1-5"`) and either sets `empty="fail"` on the Control-M-fed input or writes an explicit readiness check in `check()` / `transform()` that raises `etl.NotReady("Control-M extract not complete for trade_date")`.
2. When the container runs before Control-M finishes, `etl run` saves a lightweight snapshot (`failure_kind="not_ready"`) and exits with code `2`.
3. `AlertRouter` suppresses `not_ready` alerts while deferring (unless `sla_risk=True` or `notify_not_ready_after_attempt` is crossed), so on-call engineers are not paged for normal vendor jitter.
4. `EtlPodOperator` catches exit code `2` and raises `AirflowRescheduleException`, freeing the worker slot and re-running after 5 minutes.
5. Once the upstream Control-M job migrates onto Airflow 3 and emits an Asset URI, the downstream job adds that URI to `Meta.consumes` and drops or relaxes its cron fallback — with zero changes to `transform()` or SQL.

## Boundary with Richard's Kustomize deployments repo

Separation of concerns between job repos, Richard's Kustomize deployments repo, and the central Airflow 3 DAGs repo prevents drift and eliminates duplicated schedules:

| Concern | Source of truth | Why |
|---|---|---|
| Job logic, rows, SQL, `Meta`, Assets, schedule | Job repo (`jobs/JOB/job.py`) | Lives next to the code and is verified by Architecture & Conformance tests. |
| Orchestration graph, DAGs, Assets, retries, SLA callbacks | Central Airflow 3 DAGs repo (generated from `jobs-manifest.json`) | Schedules and Asset dependencies belong strictly in Airflow 3, never hardcoded in Kustomize `CronJob`s. |
| K8s namespaces, RBAC, ServiceAccounts, ConfigMaps, ExternalSecrets, Pod resources, network policies | Richard's Kustomize deployments repo (`base/` + `overlays/dev|qa|prod/`) | Platform infrastructure, secret binding (Azure Key Vault / ExternalSecrets), and AKS resource limits stay centrally reviewed and audited. |

The `kubernetes` section of `jobs-manifest.json` acts as the machine-verifiable contract between job repos and Richard's Kustomize repo. Because `etl manifest` statically walks `environments.toml` for every source, destination, and alerting notifier a job touches, CI can diff `kubernetes.required_env_vars` and `kubernetes.required_secrets` against the Kustomize `ConfigMap` and `ExternalSecret` templates for `etl-<job>-config` and `etl-<job>-secrets`. Missing or stale keys fail CI before deployment instead of crashing pods at 06:00.

## Alerting and Cloud Agent triage architecture

Alerting lives inside `etl-framework` core (`etl_framework.alerts`), configured per environment in `environments.toml` under `[environments.<env>.alerting]`, rather than scattered across Airflow callbacks.

### Routing and noise suppression

- **Local dev and dry runs never page production:** `AlertPolicy.suppress_dry_run = True` ensures runs without `--publish` or runs with `--data` fixtures emit zero external alerts unless explicitly opted in.
- **Transient retries stay quiet:** When Airflow retries an `Unavailable` (exit code `3`) failure on a `retry_safe=True` job (`AIRFLOW_CTX_TRY_NUMBER < AIRFLOW_CTX_MAX_TRIES`), `AlertRouter` suppresses the intermediate failure and fires only if retries are exhausted. Non-`retry_safe` jobs alert immediately on exit code `3`.
- **Early Control-M deferrals stay quiet:** Exit code `2` (`NotReady`) is suppressed until `sla_risk=True` or `notify_not_ready_after_attempt` is reached.
- **Hard failures and check failures fire immediately:** Exit code `4` (`InvalidData` / `CheckFailed`), exit code `1` (unexpected error / partial publish), and `sla_warning` route immediately by `tier` (`critical`, `standard`, `best_effort`), owning `team`, and `event` to `SlackNotifier` and `EmailNotifier`.

### Structured payload for automated Cloud Agent triage

`SlackNotifier` sends both human-readable Block Kit blocks (severity, owner, tier, SLA, blast radius, failing checks, runbook impact and steps, copy-pasteable `etl replay` and `etl resume` commands) and a machine-readable `metadata` payload (`event_type: "etl_framework_alert"`, `event_payload: Alert.model_dump(mode="json")`).

When a Slack Cloud Agent subscribes to the alert channel, it reads `metadata.event_payload` directly without scraping markdown:

1. Reads `job`, `run_id`, `exit_code`, `reasons`, `error`, `runbook`, and `blast_radius`.
2. Runs `etl replay JOB RUN_ID` in a read-only sandbox against the production snapshot root to inspect the exact saved inputs and failing rows.
3. Posts a threaded triage summary in Slack naming the offending keys/columns, whether the failure is upstream data (`exit_code=4`) or a code bug (`exit_code=1`), and—if it is a code bug—opens a draft PR with a failing regression test and `etl regress` diff report.

## Convergence with `fi-data` and `fi-datasets` (Project One)

`trellis` already documents the two-package extraction plan in `trellis/docs/shared-datasets-design.md`:

- **`fi-data` (generic engine, zero finance):** `Row`, `Dataset`, `Provider`, `Loader`, `ShadowRoute`, `Sources`, `environments.toml`, `Root` (`pyarrow.fs`), Arrow schemas, and `NotReady`/`Unavailable`/`InvalidData`.
- **`fi-datasets` (firm catalog, owned by data and quant engineering):** canonical firm `Row` models, multi-provider `Dataset` definitions (`legacy`, `project_one`, `shadow` reconciliation), custom source adapters (Snowflake, Azure Data Lake, Project One APIs, future Arrow HTTP Gateway), and the packaged `fi_datasets:environments.toml`.

`etl-framework` is aligned with that convergence path today:

1. **Arrow-backed Pandas frames (ADR 0001):** Both frameworks use `pandas.DataFrame` with numpy `float64` for floats and `pd.ArrowDtype` for exact decimals, nullable integers, strings, booleans, dates, and UTC timestamps, plus `Row.arrow_schema()` for zero-copy PyArrow compatibility.
2. **Identical `environments.toml` and adapter protocol:** `[environments.<env>.sources.<name>]` with lazy `${VAR}` substitution and `kind = "package.module:ClassName"` (`ClassName.open(config)`) means a Snowflake, Data Lake, or Project One adapter written once in `fi-datasets` works in both `trellis` and `etl-framework`.
3. **Zero-code Project One cutover:** Once `etl-framework`'s `Inputs` can reference `fi-datasets` `Dataset` definitions alongside local `Query`/`File`/`Http` inputs, flipping a table from `legacy` to `shadow` to `project_one` happens in one `fi_datasets:environments.toml` release with shadow reconciliation reports saved alongside run snapshots.

### Open design question: `Interval` vs. `as_of_date` vs. no-date jobs

We deliberately leave the long-term date model undecided for now so existing `Interval` (and no-interval) jobs continue working cleanly without premature churn. Three shapes exist across the firm's workloads:

| Shape | How it works | Best fit | Tradeoffs |
|---|---|---|---|
| **Half-open `Interval` (`START..END`)** (current `etl-framework`) | Explicit UTC instant range `[start, end)`; dates parse as midnight UTC. Supports hourly, intraday, daily, and multi-day backfills uniformly, and drives `ReplaceWhere(interval=...)` and ledger overlap checks. | Intraday feeds, trade/event logs, multi-day backfills, audit tables. | Slightly verbose for pure end-of-day jobs (`--interval 2026-11-05..2026-11-06` instead of `--as-of 2026-11-05`); `trellis` and many `fi-datasets` queries take a single business date `as_of_date`. |
| **Business `as_of_date` (`date`)** (current `trellis` / `fi-datasets`) | Single business date passed as `:as_of_date`. Matches how fixed income pricing, holdings, and portfolio reporting think about EOD snapshots. | EOD holdings, valuations, optimizer runs, daily client reports. | Does not naturally represent sub-day windows or multi-day ranges without adding start/end parameters anyway. |
| **No-date / whole-dataset** (supported in both) | Neither interval nor `as_of_date`; runs over the full current dataset (for example `Replace()` or `Upsert()` reference masters). | Security master syncs, static lookup tables, reference mappings. | Cannot scope a `ReplaceWhere(interval=...)` delete or append overlap window. |

**Convergence options to evaluate with `fi-datasets`:**

- **Option 1 (Dual convenience, one core primitive):** Keep `Interval` as the core primitive in `etl-framework` and add `--as-of YYYY-MM-DD` as syntactic sugar on `etl run` that constructs the 1-day `Interval(date, date + 1d)` and exposes `inputs.as_of_date` (or `interval.start.date()`) when the interval is a single UTC day. `fi-datasets` adapters bind `:as_of_date` from single-day intervals and reject multi-day/sub-day intervals explicitly.
- **Option 2 (Typed run scope union):** Model a job's declared scope as `Scope = IntervalScope | AsOfDateScope | Unscoped`, enforced at contract read time so a job declares exactly which one it accepts.

Option 1 is lowest friction and preserves full backwards compatibility; we will decide after porting the first wave of `fi-datasets` jobs and CSC / Zach migrations.

## The Ricky test and lightweight adoption

A firm-wide framework fails if a quant or analyst with a 30-line script (or Zach migrating an R/C++ batch job, or CSC shipping a citizen-dev scheduled extract) faces 200 lines of enterprise boilerplate. "The Ricky Test" is our bar: a simple job must stay roughly 30 lines in one `job.py`, run on a fixture in under a second with zero database setup, and still get exact typing, snapshots, replay, alerting, and Airflow 3 manifest generation for free.

Here is a complete, production-ready `best_effort` job that passes every Architecture and Conformance test:

```python
from datetime import date
from decimal import Decimal
from typing import Annotated

import etl_framework as etl


class CurvePoint(etl.Row):
    as_of: date
    tenor: Annotated[str, etl.MaxLength(8)]
    rate: Annotated[Decimal, etl.Precision(10, 6)]


Meta = etl.Meta(
    owner=etl.Owner(team="Fixed Income Quant", primary="ricky", slack="#fi-quant-alerts"),
    tier="best_effort",
    runbook=etl.Runbook(impact="Intraday curve monitor uses yesterday's marks."),
    schedule="30 7 * * 1-5",
)


class Params(etl.Params):
    shift_bps: Decimal = Decimal(0)


class Inputs(etl.Inputs):
    raw_curve = etl.Http(CurvePoint, source="rates_api", path="/curves/{start:%Y-%m-%d}", empty="fail")


class Outputs(etl.Outputs):
    curve = etl.FileSink(CurvePoint, path="curves/usd_{start:%Y-%m-%d}.parquet", destination="quant_lake")


def transform(inputs: Inputs, params: Params) -> Outputs:
    df = inputs.raw_curve.copy()
    if params.shift_bps:
        df["rate"] = df["rate"] + params.shift_bps / Decimal(10_000)
    return Outputs(curve=df)
```

Notice what the author did not have to write: no HTTP retry loops, no Parquet atomic temp-file renames, no Arrow schema boilerplate, no Airflow DAG file, no Kustomize env-var spreadsheet, and no Slack webhook formatting. Yet the job gets Arrow-backed exact decimals, exit code `2` deferral if the rates API is late, exit code `3` automatic retry on transient HTTP 503s, atomic Parquet writes with a sidecar ledger, deterministic replay, and automatic registration in `jobs-manifest.json`.

For non-critical tiers (`standard` and `best_effort`), `Meta` requires only `owner` (team, primary, and Slack or email), `tier`, and a one-line `runbook.impact`. Strict SLA deadlines and step-by-step runbooks are enforced by Architecture tests only when `tier="critical"`, keeping adoption fast for small scripts while holding tier-1 morning jobs to production standards.
