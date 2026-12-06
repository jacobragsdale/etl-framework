# Platform architecture and Airflow 3 orchestration

`etl-framework` is the firm-wide Python Jobs Framework co-owned by the data platform and infrastructure teams. It runs containerized batch jobs on Airflow 3 and AKS (Azure Kubernetes Service) alongside the infrastructure team's Kustomize deployments repo, connects upstream and downstream of `trellis` morning optimization runs, and converges with `trellis` on the shared `fi-data` and `fi-datasets` layer.

This document explains how `etl-framework` fits into the firm's scheduling, deployment, alerting, and data platform architecture, and records the design boundaries and open tradeoffs. For job-authoring syntax, see [Reference](../src/etl_framework/docs/reference.md); for core package design history, see [The etl-framework design](design.md) and [ADR 0001](adr/0001-pandas-with-arrow-backed-columns.md).

## Airflow 3 asset-driven orchestration and DAG factory blueprint

Every job repo exports a deterministic `jobs-manifest.json` via `etl manifest`, and one central Airflow 3 DAG factory (~150 lines) reads every repo's manifest to generate uniform `KubernetesPodOperator` DAGs. Job authors never write Airflow DAG Python, never hand-wire `Asset` triggers, and never copy-paste retry or Slack callbacks across repos.

### How `etl manifest` / `trellis manifest` feeds the central Airflow 3.4+ DAGs repo

Running `uv run etl manifest --environments fi_datasets:environments.toml --environment prod --image ACR_IMAGE@sha256:... --output manifest.json` (or the identical `trellis manifest`) inspects every registered entry point without opening any database or network connection and emits a flat, orchestrator-agnostic `manifest.json` conforming to `fi-job-contract` (`schema_version = "2"`).

All Airflow-specific code stays strictly quarantined in the central Airflow DAGs repo (~200 lines); `fi-job-contract`, `etl-framework`, `trellis`, and job repos contain zero Airflow imports or `AIRFLOW_*` environment variables.

### Central Airflow 3.4+ DAG factory blueprint (`fi-job-contract` + AKS KPO)

Baseline: **Airflow >= 3.4.0** (pluggable `ExceptionRetryPolicy` + `RetryAction.RESCHEDULE`, `durable=True`, native Asset Partitions) and **`apache-airflow-providers-cncf-kubernetes >= 11.1.0`** (fixes vanished-pod re-entry handling).

- **Unified exit codes + phase-written `/dev/termination-log` (`JOB_STATUS_PATH`):** `0=ok`, `1=error`, `2=usage`, `3=not_ready` (reschedule), `4=unavailable` (retry), `5=invalid_data` (fail fast), `6=partial_publish` (fail fast + `recover_cmd`), `7=partial_rejected` (Trellis: succeed + warn). Soft actions (`3`, `4`, `7`) fire **only** when confirmed by a matching JSON `TerminationStatus` payload.
- **Pure pod failure classification:** `fi_job_contract.classify_pod` handles AKS bare-pod 404 vanishes, `DisruptionTarget`, `Evicted` without `DisruptionTarget` (ephemeral-storage fail fast), `OOMKilled`, `ImagePullBackOff`, and `SIGTERM` cleanly before checking exit codes.
- **Explicit daily business-date partitions:** Computed in `America/New_York` from `fi_job_contract.BusinessCalendar` (US bond-market holidays) and passed via `--as-of YYYY-MM-DD`, avoiding Airflow 3's zero-length cron `data_interval` and UTC date drift.
- **Container args without program name:** Dockerfiles keep `ENTRYPOINT ["tini", "--", "etl"]` (or `trellis`), so KPO passes `arguments=entry.args` (starting with `"run"`) and never overrides `cmds`.
- **Alerting & freshness safety net:** Production omits `[alerting]` from `environments.toml`; task-level `on_failure_callback` + a 5-minute Morning Freshness Watchdog DAG (using `fi_job_contract` formatters) + one external heartbeat handle every failure including OOMKills, evictions, missed upstream assets, and `trellis` runs.

```python
"""Central Airflow 3.4+ DAG factory for etl-framework and trellis repos.

Reads flat v2 `manifests/*.json` via `fi_job_contract.load_manifest` and isolates each repo manifest so a single
malformed file never disables other repos' DAGs.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from airflow.exceptions import AirflowException
from airflow.models.dag import DAG
from airflow.providers.cncf.kubernetes.exceptions import PodNotFoundException
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import Asset, AssetAll, ExceptionRetryPolicy, RetryAction, RetryRule
from fi_job_contract import BusinessCalendar, JobManifest, PodState, classify_pod, load_manifest

MANIFEST_DIR = Path(os.environ.get("JOB_MANIFEST_DIR", "/opt/airflow/dags/manifests"))
TEMPLATE_DIR = Path(os.environ.get("POD_TEMPLATE_DIR", "/opt/airflow/pod-templates"))
DEFAULT_NAMESPACE = os.environ.get("JOB_K8S_NAMESPACE", "fi-jobs")
CALENDAR = BusinessCalendar(timezone="America/New_York")


class JobNotReady(AirflowException): ...


class JobUnavailable(AirflowException): ...


class PodDisruptedSafe(AirflowException): ...


class JobFailed(AirflowException): ...


RETRY_POLICY = ExceptionRetryPolicy(
    rules=[
        RetryRule(JobNotReady, RetryAction.RESCHEDULE, retry_delay=timedelta(minutes=5), reschedule_timeout=timedelta(hours=4)),
        RetryRule([JobUnavailable, PodDisruptedSafe], RetryAction.RETRY, retry_delay=timedelta(minutes=2)),
        RetryRule(JobFailed, RetryAction.FAIL),
    ]
)


def _pod_state_from_v1(remote_pod: Any, container_name: str) -> PodState:
    status = getattr(remote_pod, "status", None)
    conditions = getattr(status, "conditions", None) or []
    disruption = any(c.type == "DisruptionTarget" and c.status == "True" for c in conditions)
    cs = next((s for s in (getattr(status, "container_statuses", None) or []) if s.name == container_name), None)
    waiting = getattr(getattr(cs, "state", None), "waiting", None)
    terminated = getattr(getattr(cs, "state", None), "terminated", None)
    return PodState(
        disruption_target=disruption,
        pod_reason=getattr(status, "reason", None),
        waiting_reason=getattr(waiting, "reason", None),
        terminated_reason=getattr(terminated, "reason", None),
        exit_code=getattr(terminated, "exit_code", None),
        termination_message=getattr(terminated, "message", None),
    )


class JobPodOperator(KubernetesPodOperator):
    def __init__(self, *, retry_safe: bool, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.retry_safe = retry_safe

    def trigger_reentry(self, context: dict[str, Any], event: dict[str, Any]) -> Any:
        try:
            return super().trigger_reentry(context, event)
        except PodNotFoundException as error:
            verdict = classify_pod(PodState(vanished=True), retry_safe=self.retry_safe)
            exc_cls = PodDisruptedSafe if verdict.action == "retry" else JobFailed
            raise exc_cls(verdict.reason) from error

    def cleanup(self, pod: Any, remote_pod: Any, xcom_result: Any = None, context: Any = None) -> None:
        verdict = classify_pod(_pod_state_from_v1(remote_pod, self.base_container_name), retry_safe=self.retry_safe)
        try:
            super().cleanup(pod=pod, remote_pod=remote_pod, xcom_result=xcom_result, context=context)
        except AirflowException as error:
            if verdict.action == "succeed_warn":
                return  # exit 7 (trellis partial_rejected): succeed + emit warning alert via callback
            if verdict.action == "reschedule":
                raise JobNotReady(verdict.reason) from error
            if verdict.action == "retry":
                exc_cls = JobUnavailable if verdict.category == "unavailable" else PodDisruptedSafe
                raise exc_cls(verdict.reason) from error
            raise JobFailed(verdict.reason) from error


def _make_dag(repo: str, job: JobManifest) -> DAG:
    produces = [Asset(name=ref.name, uri=ref.uri) for ref in job.produces]
    consumes = [Asset(name=item) if "://" not in item else Asset(uri=item) for item in job.consumes]
    schedule: Any = AssetAll(*consumes) if consumes else job.schedule
    dag_id = f"{job.framework.split('-')[0]}__{repo}__{job.name}"
    timeout_min = job.timeout_minutes or 30
    args = list(job.args)
    if job.date_arg == "--as-of":
        args.extend(["--as-of", "{{ params.as_of or macros.ds }}"])

    with DAG(
        dag_id=dag_id,
        schedule=schedule,
        start_date=datetime(2026, 1, 1, tzinfo=ZoneInfo("America/New_York")),
        catchup=False,
        max_active_runs=1,
        params={"as_of": None},
        default_args={"owner": job.meta.owner.team if job.meta else "unknown", "retries": 2, "retry_policy": RETRY_POLICY},
        tags=[job.framework, repo, f"tier:{job.meta.tier if job.meta else 'unset'}"],
    ) as dag:
        JobPodOperator(
            task_id=job.name,
            name=f"job-{job.name}".replace("_", "-"),
            namespace=DEFAULT_NAMESPACE,
            pod_template_file=str(TEMPLATE_DIR / f"{job.compute_profile}.yaml"),
            image=job.image or f"contoso.azurecr.io/{repo}@sha256:pinned-in-ci",
            arguments=args,
            active_deadline_seconds=timeout_min * 60,
            execution_timeout=timedelta(minutes=timeout_min + 5),
            startup_timeout_seconds=600,
            deferrable=True,
            durable=True,
            on_finish_action="delete_pod",
            outlets=produces,
            retry_safe=job.retry_safe,
            get_logs=True,
        )
    return dag


for manifest_path in sorted(MANIFEST_DIR.glob("*.json")):
    try:
        repo_manifest = load_manifest(manifest_path.read_bytes())
        for job_entry in repo_manifest.jobs:
            dag = _make_dag(repo_manifest.repo, job_entry)
            globals()[dag.dag_id] = dag
    except Exception:  # Isolate malformed manifests so one repo never wipes out other DAGs
        continue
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
2. When the container runs before Control-M finishes, `etl run` saves a lightweight snapshot (`failure_kind="not_ready"`), writes `phase="done", outcome="not_ready", exit_code=3` to `/dev/termination-log`, and exits with code `3`.
3. `JobPodOperator` classifies the pod via `fi_job_contract.classify_pod` and raises `JobNotReady`; Airflow 3.4's native `ExceptionRetryPolicy` (`RetryAction.RESCHEDULE`) reschedules cleanly every 5 minutes without paging.
4. The Morning Freshness Watchdog DAG emits `sla_warning` if the job hasn't published by `Meta.sla.deadline - warn_before_minutes`.
5. Once the upstream Control-M job migrates onto Airflow 3 and emits an Asset URI, the downstream job adds that URI to `Meta.consumes` and drops or relaxes its cron fallback — with zero changes to `transform()` or SQL.

## Boundary with the infrastructure team's Kustomize deployments repo

Separation of concerns between job repos, the infrastructure team's Kustomize deployments repo, and the central Airflow 3 DAGs repo prevents drift and eliminates duplicated schedules:

| Concern | Source of truth | Why |
|---|---|---|
| Job logic, rows, SQL, `Meta`, Assets, schedule | Job repo (`jobs/JOB/job.py`) | Lives next to the code and is verified by Architecture & Conformance tests. |
| Orchestration graph, DAGs, Assets, retries, SLA callbacks | Central Airflow 3 DAGs repo (generated from `jobs-manifest.json`) | Schedules and Asset dependencies belong strictly in Airflow 3, never hardcoded in Kustomize `CronJob`s. |
| K8s namespaces, RBAC, ServiceAccounts, ConfigMaps, ExternalSecrets, Pod resources, network policies | the infrastructure team's Kustomize deployments repo (`base/` + `overlays/dev|qa|prod/`) | Platform infrastructure, secret binding (Azure Key Vault / ExternalSecrets), and AKS resource limits stay centrally reviewed and audited. |

The `kubernetes` section of `jobs-manifest.json` acts as the machine-verifiable contract between job repos and the infrastructure team's Kustomize repo. Because `etl manifest` statically walks `environments.toml` for every source, destination, and alerting notifier a job touches, CI can diff `kubernetes.required_env_vars` and `kubernetes.required_secrets` against the Kustomize `ConfigMap` and `ExternalSecret` templates for `etl-<job>-config` and `etl-<job>-secrets`. Missing or stale keys fail CI before deployment instead of crashing pods at 06:00. The split uses `fi_job_contract.env_secrets` (v0.2), shared with `trellis`, and fails closed: any `${VAR}` not provably safe by name or key (for example `${ORACLE_DSN}`, `${ORACLE_PWD}`, or an unrecognised `${FOO}`) lands in `required_secrets`, so a mistake over-protects a value instead of leaking it into a ConfigMap. A deployment may point every framework at one file with `FI_ENVIRONMENTS` (and `FI_ENVIRONMENT`), which `etl-framework` honours ahead of `ETL_ENVIRONMENTS`; the shared reader refuses an unknown key in an `[environments.<env>]` section.

## Alerting and Cloud Agent triage architecture

Alerting lives inside `etl-framework` core (`etl_framework.alerts`), configured per environment in `environments.toml` under `[environments.<env>.alerting]`, rather than scattered across Airflow callbacks.

### Routing and noise suppression

- **Local dev and dry runs never page production:** `AlertPolicy.suppress_dry_run = True` ensures runs without `--publish` or runs with `--data` fixtures emit zero external alerts unless explicitly opted in.
- **Transient retries stay quiet:** When `Unavailable` (exit code `4`) is retried, orchestrator-boundary alerting stays quiet until retries are exhausted (and in-job alerting under Control-M / local runs honors `JOB_ATTEMPT < JOB_MAX_ATTEMPTS`).
- **Early Control-M deferrals stay quiet:** Exit code `3` (`NotReady`) reschedules quietly until the Morning Freshness Watchdog crosses `sla.deadline - warn_before_minutes`.
- **Hard failures, partial publishes, and check failures fire immediately:** Exit code `5` (`InvalidData` / `CheckFailed`), exit code `6` (`PartialPublish`), exit code `1` (unexpected error), `OOMKilled`, and `sla_warning` route immediately by `tier`, owning `team`, and `event`.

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

Option 1 is lowest friction and preserves full backwards compatibility; we will decide after porting the first wave of `fi-datasets` jobs and CSC / quant teams migrations.

## The thirty-line test and lightweight adoption

A firm-wide framework fails if a quant or analyst with a 30-line script (or a quant migrating an R/C++ batch job, or CSC shipping a citizen-dev scheduled extract) faces 200 lines of enterprise boilerplate. "The thirty-line test" is our bar: a simple job must stay roughly 30 lines in one `job.py`, run on a fixture in under a second with zero database setup, and still get exact typing, snapshots, replay, alerting, and Airflow 3 manifest generation for free.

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
    owner=etl.Owner(team="Fixed Income Quant", primary="fi-oncall", slack="#fi-quant-alerts"),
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

Notice what the author did not have to write: no HTTP retry loops, no Parquet atomic temp-file renames, no Arrow schema boilerplate, no Airflow DAG file, no Kustomize env-var spreadsheet, and no Slack webhook formatting. Yet the job gets Arrow-backed exact decimals, exit code `3` rescheduling if the rates API is late, exit code `4` automatic retry on transient HTTP 503s, atomic Parquet writes with a sidecar ledger, deterministic replay, and automatic registration in flat v2 `manifest.json`.

For non-critical tiers (`standard` and `best_effort`), `Meta` requires only `owner` (team, primary, and Slack or email), `tier`, and a one-line `runbook.impact`. Strict SLA deadlines and step-by-step runbooks are enforced by Architecture tests only when `tier="critical"`, keeping adoption fast for small scripts while holding tier-1 morning jobs to production standards.
