# Platform architecture and Airflow 3 orchestration

`job-framework` is the firm-wide Python Jobs Framework co-owned by the data platform and infrastructure teams. It runs containerized batch jobs on Airflow 3 and AKS (Azure Kubernetes Service) alongside the infrastructure team's Kustomize deployments repo, connects upstream and downstream of `trellis` morning optimization runs, and shares `fi-core` (`Row`, `Dataset`, `Loader`, `ShadowRoute`, `environments.toml`, `Root`, `Status`, `Manifest`, exit codes) with `trellis`.

This document explains how `job-framework` fits into the firm's scheduling, deployment, alerting, and data platform architecture, and records the design boundaries and open tradeoffs. For job-authoring syntax, see [Reference](../src/job_framework/docs/reference.md); for core package design history, see [The job-framework design](design.md) and [ADR 0001](adr/0001-pandas-with-arrow-backed-columns.md).

## Airflow 3 asset-driven orchestration and DAG factory blueprint

Every job repo exports a deterministic `manifest.json` via `job manifest`, and one central Airflow 3 DAG factory (~150 lines) reads every repo's manifest to generate uniform `KubernetesPodOperator` DAGs. Job authors never write Airflow DAG Python, never hand-wire `Asset` triggers, and never copy-paste retry or Slack callbacks across repos.

### How `job manifest` / `trellis manifest` feeds the central Airflow 3.4+ DAGs repo

Running `uv run job manifest --environments fi_datasets:environments.toml --environment prod --image ACR_IMAGE@sha256:... --output manifest.json` (or the identical `trellis manifest`) inspects every registered entry point without opening any database or network connection and emits a flat, orchestrator-agnostic `manifest.json` conforming to `fi_core.manifest.Manifest` (`schema_version = 3`). Every output derives a canonical `fi://` Asset URI (`fi://table/...`, `fi://file/...`, `fi://http/...`, `fi://trellis/...`), and every scheduled entry includes `--label run_kind=scheduled --label schedule=<name>` in its `args`.

All Airflow-specific code stays strictly quarantined in the central Airflow DAGs repo (~200 lines); `fi-core`, `job-framework`, `trellis`, and job repos contain zero Airflow imports or `AIRFLOW_*` environment variables.

### Central Airflow 3.4+ DAG factory blueprint (`fi-core` + AKS KPO)

Baseline: **Airflow >= 3.4.0** (pluggable `ExceptionRetryPolicy` + `RetryAction.RESCHEDULE`, `durable=True`, native Asset Partitions) and **`apache-airflow-providers-cncf-kubernetes >= 11.1.0`** (fixes vanished-pod re-entry handling).

- **Unified exit codes + phase-written `/dev/termination-log` (`JOB_STATUS_PATH`):** `0=ok`, `1=error`, `2=usage`, `3=not_ready` (reschedule), `4=unavailable` (retry), `5=invalid_data` (fail fast), `6=partial_publish` (fail fast + `recover_cmd`), `7=partial_rejected` (Trellis: succeed + warn). Soft actions (`3`, `4`, `7`) fire **only** when confirmed by a matching JSON `fi_core.status.Status` payload.
- **Pure pod failure classification:** the DAGs repo's `classify_pod` handles AKS bare-pod 404 vanishes, `DisruptionTarget`, `Evicted` without `DisruptionTarget` (ephemeral-storage fail fast), `OOMKilled`, `ImagePullBackOff`, and `SIGTERM` cleanly before checking exit codes.
- **Explicit daily business-date partitions:** Computed in `America/New_York` from the DAGs repo's `BusinessCalendar` (US bond-market holidays) and passed via `--as-of YYYY-MM-DD`, avoiding Airflow 3's zero-length cron `data_interval` and UTC date drift.
- **Container args without program name:** Dockerfiles keep `ENTRYPOINT ["tini", "--", "job"]` (or `trellis`), so KPO passes `arguments=entry.args` (starting with `"run"`) and never overrides `cmds`.
- **Alerting & freshness safety net:** Production may omit `[alerting]` from `environments.toml` when Airflow owns task-level `on_failure_callback` + a 5-minute Morning Freshness Watchdog DAG + one external heartbeat covering OOMKills, evictions, missed upstream assets, and `trellis` runs.

```python
"""Central Airflow 3.4+ DAG factory for job-framework and trellis repos.

Reads `manifests/*.json` via `fi_core.manifest.Manifest` and isolates each repo manifest so a single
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
from fi_core.manifest import JobManifest, Manifest
from pods import BusinessCalendar, PodState, classify_pod  # the DAGs repo's own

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
    consumes = [Asset(name=ref.name, uri=ref.uri) for ref in job.consumes]
    schedule: Any = AssetAll(*consumes) if consumes else job.schedule
    dag_id = f"{job.framework.split('-')[0]}__{repo}__{job.name}"
    timeout_min = job.timeout_minutes or 30
    tz = ZoneInfo(job.schedule_timezone or "America/New_York")
    args = list(job.args)
    if job.date_arg == "--as-of":
        args.extend(["--as-of", "{{ params.as_of or macros.ds }}"])

    with DAG(
        dag_id=dag_id,
        schedule=schedule,
        start_date=datetime(2026, 1, 1, tzinfo=tz),
        catchup=False,
        max_active_runs=1,
        params={"as_of": None},
        default_args={"owner": job.owner.team if job.owner else "unknown", "retries": 2, "retry_policy": RETRY_POLICY},
        tags=[job.framework, repo, f"tier:{job.tier}"],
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
        repo_manifest = Manifest.model_validate_json(manifest_path.read_bytes())
        for job_entry in repo_manifest.jobs:
            dag = _make_dag(repo_manifest.repo, job_entry)
            globals()[dag.dag_id] = dag
    except Exception:  # Isolate malformed manifests so one repo never wipes out other DAGs
        continue
```

Every behavior in the factory is driven strictly by `manifest.json`. Adding a job to a repo adds an Airflow 3 DAG automatically on the next manifest sync, with zero custom DAG code.

## Morning-chain synergy with `trellis`

Upstream `job-framework` data preparation jobs, morning `trellis` portfolio optimization runs, and downstream CSC/reporting `job-framework` jobs form a single Asset-driven morning chain in Airflow 3:

```text
  [Legacy Control-M / Vendor Feeds]
          |  (exit code 3 NotReady defers until landed)
          v
  +-------------------------------------+     +-------------------------------------+
  | job-framework: prep_prices          |     | job-framework: prep_holdings        |
  | produces:                           |     | produces:                           |
  |   fi://table/warehouse/prices       |     |   fi://table/warehouse/holdings     |
  +------------------+------------------+     +------------------+------------------+
                     |                                           |
                     +---------------------+---------------------+
                                           |  Airflow 3 AssetAll(...)
                                           v
                     +-------------------------------------------+
                     | trellis: taxable_sma_morning              |
                     | consumes: warehouse.prices,               |
                     |           warehouse.holdings              |
                     | produces:                                 |
                     |   fi://trellis/sma/morning_orders         |
                     +---------------------+---------------------+
                                           |  Airflow 3 Asset trigger
                     +---------------------+---------------------+
                     |                                           |
                     v                                           v
  +-------------------------------------+     +-------------------------------------+
  | job-framework: csc_export           |     | job-framework: desk_report          |
  | FileSink (Parquet/Excel/CSV)        |     | HttpSink (Idempotency-Key)          |
  | produces:                           |     | produces:                           |
  |   fi://file/csc/daily_orders        |     |   fi://http/reporting/morning       |
  +-------------------------------------+     +-------------------------------------+
```

Because `job-framework` and `trellis` share `fi-core` (Arrow-backed Pandas frames, structured exit codes, `environments.toml`, `fi://` Asset URIs, and `manifest.json` schema 3):

1. Upstream `job-framework` jobs validate and atomically publish reference tables, prices, and positions before emitting their `fi://table/...` Assets.
2. `trellis` optimizers trigger immediately on `AssetAll(...)` instead of guessing fixed clock delays (for example waiting until 06:45 when prices landed at 06:12).
3. Downstream CSC and client reporting jobs consume `fi://trellis/...` Assets and publish atomic `FileSink` (`fi://file/...`) or idempotent `HttpSink` (`fi://http/...`) outputs with full snapshots and replayability.

## Control-M bridge

Migrating hundreds of legacy Control-M jobs onto Airflow 3 happens incrementally over months, not in one cutover weekend. While an upstream feed still runs on Control-M, no Airflow Asset exists for it yet.

`job-framework` bridges Control-M cleanly without custom Airflow sensors or false-alarm paging:

1. The downstream `job-framework` job declares a cron `schedule` in `Meta` (for example `"0 6 * * 1-5"`) and either sets `empty="not_ready"` on the Control-M-fed input or writes an explicit readiness check in `check()` / `transform()` that raises `jf.NotReady("Control-M extract not complete for trade_date")`.
2. When the container runs before Control-M finishes, `job run` saves a lightweight snapshot (`failure_kind="not_ready"`, `frames_saved=false`), writes `phase="done", outcome="not_ready", exit_code=3` to `/dev/termination-log`, and exits with code `3`.
3. `JobPodOperator` classifies the pod via `classify_pod` and raises `JobNotReady`; Airflow 3.4's native `ExceptionRetryPolicy` (`RetryAction.RESCHEDULE`) reschedules cleanly every 5 minutes without paging.
4. The Morning Freshness Watchdog DAG emits `sla_warning` if the job hasn't published by `Meta.sla.deadline - warn_before_minutes`.
5. Once the upstream Control-M job migrates onto Airflow 3 and emits an Asset URI, the downstream job adds that URI to `Meta.consumes` and drops its cron schedule — with zero changes to `transform()` or SQL.

## Boundary with the infrastructure team's Kustomize deployments repo

Separation of concerns between job repos, the infrastructure team's Kustomize deployments repo, and the central Airflow 3 DAGs repo prevents drift and eliminates duplicated schedules:

| Concern | Source of truth | Why |
|---|---|---|
| Job logic, rows, SQL, `Meta`, Assets, schedule | Job repo (`jobs/JOB/job.py`) | Lives next to the code and is verified by Contract tests. |
| Orchestration graph, DAGs, Assets, retries, SLA callbacks | Central Airflow 3 DAGs repo (generated from `manifest.json`) | Schedules and Asset dependencies belong strictly in Airflow 3, never hardcoded in Kustomize `CronJob`s. |
| K8s namespaces, RBAC, ServiceAccounts, ConfigMaps, ExternalSecrets, Pod resources, network policies | the infrastructure team's Kustomize deployments repo (`base/` + `overlays/dev|qa|prod/`) | Platform infrastructure, secret binding (Azure Key Vault / ExternalSecrets), and AKS resource limits stay centrally reviewed and audited. |

Each `JobManifest` entry in `manifest.json` acts as the machine-verifiable contract between job repos and the infrastructure team's Kustomize repo. Because `job manifest` statically walks `environments.toml` for every active source (including shadow providers), destination, and alerting notifier a job touches (`fi_core.environments.variables(..., alerting=True)`), CI can diff `required_env_vars` and `required_secrets` against the Kustomize `ConfigMap` and `ExternalSecret` templates for `job-<job>-config` and `job-<job>-secrets`. Missing or stale keys fail CI before deployment instead of crashing pods at 06:00. Variable classification fails closed: any `${VAR}` not provably safe by name or key (for example `${ORACLE_DSN}`, `${ORACLE_PWD}`, `${SLACK_WEBHOOK_URL}`, or an unrecognised `${FOO}`) lands in `required_secrets`, so a mistake over-protects a value instead of leaking it into a ConfigMap. Both `trellis` and `job-framework` honour `FI_ENVIRONMENTS` and `FI_ENVIRONMENT`, falling back to a repo-local `environments.toml` or a registered bundled default via `fi_core.environments.discover_default_location()`.

## Alerting and Cloud Agent triage architecture

Opt-in in-job alerting lives inside `job-framework` (`job_framework.alerts`), configured per environment in `environments.toml` under `[environments.<env>.alerting]` (`slack_webhook_url = "${SLACK_WEBHOOK_URL}"`, optional `events`). HTTP posts run through `fi_core.http.open_client` (OS trust store and corporate proxy support).

### Routing and severity

- **Opt-in per environment:** When `[environments.<env>.alerting]` omits `slack_webhook_url`, no external alert is sent (suitable for local dev or AKS environments where Airflow handles alerting centrally).
- **Severity follows tier:** `tier="critical"` jobs failing checks (`exit_code=5`) or crashing (`exit_code=1`/`4`/`6`) receive `severity="critical"`; `NotReady` (`exit_code=3`) receives `severity="warning"`; successes receive `severity="info"`.
- **Both `job run` and `job resume` notify:** `job resume` sends an alert on completion or failure, and only runs that `job resume` can finish carry `recover_cmd`.

### Structured payload for automated Cloud Agent triage

`SlackNotifier` sends both human-readable Block Kit blocks (severity, owner, tier, SLA, blast radius, failing checks, runbook impact and steps, copy-pasteable `recover_cmd`, each section capped at Slack's 3,000-character limit) and a machine-readable `metadata` payload (`event_type: "fi_job_alert"`, `event_payload: Alert.model_dump(mode="json")`).

When a Slack Cloud Agent subscribes to the alert channel, it reads `metadata.event_payload` directly without scraping markdown:

1. Reads `job`, `run_id`, `partition`, `exit_code`, `reasons`, `error`, `meta.runbook`, and `blast_radius`.
2. Runs `job replay RUN_ID` in a read-only sandbox against the production snapshot root to inspect the exact saved inputs and failing rows.
3. Posts a threaded triage summary in Slack naming the offending keys/columns, whether the failure is upstream data (`exit_code=5`) or a code bug (`exit_code=1`), and—if it is a code bug—opens a draft PR with a failing regression test and `job regress` diff report.

## Convergence on `fi-core` and `fi-datasets` (Project One)

`job-framework` and `trellis` share the generic `fi-core` runtime engine, and both consume firm-wide dataset catalogs (`fi-datasets`) without changing job or model code:

- **`fi-core` (generic engine, zero finance):** `Row`, `Dataset`, `Provider`, `Loader`, `ShadowRoute`, `environments.toml`, `Root` (`pyarrow.fs`), Arrow schemas, `diff_frames` (`atol`/`rtol`), `params.apply_overrides`, `auth` (Entra + opt-in desktop Key Vault), `Status`, `Manifest`, and `NotReady`/`Unavailable`/`InvalidData`.
- **`fi-datasets` (firm catalog, owned by data and quant engineering):** canonical firm `Row` models, multi-provider `Dataset` definitions (`legacy`, `project_one`, `shadow` reconciliation), custom source adapters (Snowflake, Azure Data Lake, Project One APIs), and the packaged `fi_datasets:environments.toml` registered via `fi_core.environments`.

`job-framework` supports that convergence today:

1. **Arrow-backed Pandas frames (ADR 0001):** Both frameworks use `pandas.DataFrame` with numpy `float64` for floats, `str`/`int64`/`bool`/`datetime64` where exact, and `pd.ArrowDtype` for exact decimals, plus `arrow_schema(Row)` and `fi.key` Parquet metadata for zero-copy PyArrow compatibility.
2. **Identical `environments.toml` and adapter protocol:** `[environments.<env>.sources.<name>]` with lazy `${VAR}` substitution and `kind = "package.module:ClassName"` (`ClassName.open(config)`) means a Snowflake, Data Lake, or Project One adapter written once in `fi-datasets` works in both `trellis` and `job-framework`.
3. **Zero-code Project One cutover:** `Inputs` accepts `fi-datasets` `Dataset` definitions directly alongside `Query`/`File`/`Http`/`Fetch`; flipping a table from `legacy` to `shadow` to `project_one` happens in one `environments.toml` release with shadow reconciliation reports saved alongside run snapshots.

### Scope model (`Interval` + `--as-of` + unscoped)

`job-framework` uses `Interval` (half-open UTC `[start, end)`) as the single core primitive, with `--as-of YYYY-MM-DD` constructing the 1-day UTC interval `[day 00:00Z, day+1 00:00Z)` and exposing `as_of_date` alongside `interval_start` and `interval_end`:

| Shape | How it works | Best fit |
|---|---|---|
| **Daily (`--as-of YYYY-MM-DD`)** | 1-day UTC `Interval`; binds `as_of_date`, `interval_start`, `interval_end`. `manifest.json` infers `partitioning="daily"`, `date_arg="--as-of"`. | EOD holdings, prices, valuations, daily client reports. |
| **Multi-day / intraday (`--interval START..END`)** | Arbitrary UTC instant span; binds `interval_start` and `interval_end`. Any query/path naming `as_of_date` fails fast before loading. | Intraday feeds, trade/event logs, multi-day backfills. |
| **Unscoped (no `--as-of` or `--interval`)** | No interval binds; any query/path naming a scope bind fails fast before loading. `manifest.json` infers `partitioning="none"`. | Security master syncs, static reference tables. |

## The thirty-line test and lightweight adoption

A firm-wide framework fails if a quant or analyst with a 30-line script (or a quant migrating an R/C++ batch job, or CSC shipping a citizen-dev scheduled extract) faces 200 lines of enterprise boilerplate. "The thirty-line test" is our bar: a simple job must stay roughly 30 lines in one `job.py`, run on a fixture in under a second with zero database setup, and still get exact typing, snapshots, replay, alerting, and Airflow 3 manifest generation for free.

Here is a complete, production-ready `best_effort` job that passes every Contract test:

```python
from datetime import date
from decimal import Decimal
from typing import Annotated

import job_framework as jf


class CurvePoint(jf.Row):
    as_of: date
    tenor: Annotated[str, jf.MaxLength(8)]
    rate: Annotated[Decimal, jf.Precision(10, 6)]


Meta = jf.Meta(
    owner=jf.Owner(team="Fixed Income Quant", primary="fi-oncall", slack="#fi-quant-alerts"),
    tier="best_effort",
    runbook=jf.Runbook(impact="Intraday curve monitor uses yesterday's marks."),
    schedule="30 7 * * 1-5",
)


class Params(jf.Params):
    shift_bps: Decimal = Decimal(0)


class Inputs(jf.Inputs):
    raw_curve = jf.Http(CurvePoint, source="rates_api", path="/curves/{as_of_date}", empty="not_ready")


class Outputs(jf.Outputs):
    curve = jf.FileSink(CurvePoint, path="curves/usd_{as_of_date}.parquet", destination="quant_lake", write=jf.Replace())


def transform(inputs: Inputs, params: Params) -> Outputs:
    df = inputs.raw_curve.copy()
    if params.shift_bps:
        df["rate"] = df["rate"] + params.shift_bps / Decimal(10_000)
    return Outputs(curve=df)
```

Notice what the author did not have to write: no HTTP retry loops, no Parquet atomic temp-file renames, no Arrow schema boilerplate, no Airflow DAG file, no Kustomize env-var spreadsheet, and no Slack webhook formatting. Yet the job gets Arrow-backed exact decimals, exit code `3` rescheduling if the rates API is late, exit code `4` automatic retry on transient HTTP 503s, atomic Parquet writes, deterministic replay, and automatic registration in `manifest.json`.

For non-critical tiers (`standard` and `best_effort`), `Meta` requires only `owner` (team, primary, and Slack or email), `tier`, and a one-line `runbook.impact`. Strict SLA deadlines and step-by-step runbooks are enforced only when `tier="critical"`, keeping adoption fast for small scripts while holding tier-1 morning jobs to production standards.
