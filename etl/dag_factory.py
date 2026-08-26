"""Reusable DAG factory: one client manifest in, one DAG out.

Kept out of the ``dags/`` folder deliberately so it is importable and testable
without Airflow parsing anything -- the same reason the ETL engine is separate
from the DAG.

Parse-time cost is the constraint that shapes this module. A DAG file is
re-parsed on a timer, so ``build_dag`` reads **only the client manifest** (one
Variable) to decide the DAG's shape. Dataset documents, templates and functions
are read inside tasks, where the cost is per-run instead of every few seconds.
"""
from __future__ import annotations

import json
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

try:  # Airflow 3
    from airflow.sdk import DAG
except ImportError:  # Airflow 2
    from airflow import DAG

try:
    from airflow.sdk import Param
except ImportError:
    from airflow.models.param import Param

try:
    from airflow.sdk import TaskGroup
except ImportError:
    from airflow.utils.task_group import TaskGroup

try:
    from airflow.providers.standard.operators.python import (
        PythonOperator,
        ShortCircuitOperator,
    )
except ImportError:
    from airflow.operators.python import PythonOperator, ShortCircuitOperator

from airflow.utils.trigger_rule import TriggerRule

from config.client import ClientConfig
from utils.logging import get_logger

log = get_logger("dag_factory")

RECORD_RUN_TASK = "record_run"


# ---------------------------------------------------------------------------
# task callables -- all dataset/template/function reads happen in here
# ---------------------------------------------------------------------------
def _record_run(client: str, **context) -> Dict[str, Any]:
    from config.runtime import (
        RUNTIME_DEFAULTS_VARIABLE,
        RuntimeConfig,
        load_runtime_defaults,
        merge_runtime_config,
        select_datasets,
    )
    from config.store import get_store
    from utils.audit import record_runtime_config

    conf = dict(context["dag_run"].conf or {})
    run_id = context["run_id"]

    defaults = load_runtime_defaults()
    effective_conf = merge_runtime_config(defaults, conf)
    runtime = RuntimeConfig.from_conf(effective_conf)

    manifest = get_store().load_client(client)
    configured = [entry.dataset for entry in manifest.enabled_datasets()]
    selected = select_datasets(configured, runtime.datasets)

    if runtime.datasets.with_dependencies:
        dependencies = manifest.dependency_map()
        resolved, queue = set(), list(selected)
        excluded = set(runtime.datasets.exclude)
        while queue:
            name = queue.pop()
            if name in resolved:
                continue
            resolved.add(name)
            for parent in dependencies.get(name, []):
                if parent not in resolved and parent not in excluded:
                    queue.append(parent)
        selected = [name for name in configured if name in resolved]

    if defaults:
        log.info("Standing defaults from '%s': %s",
                 RUNTIME_DEFAULTS_VARIABLE, json.dumps(defaults, default=str))
    log.info("Client '%s' | configured=%s selected=%s skipped=%s",
             client, configured, selected,
             [d for d in configured if d not in selected])
    log.info("Execution waves: %s", manifest.execution_waves())

    record_runtime_config(
        run_id,
        {"client": client, "trigger": conf, "variable_defaults": defaults,
         "effective": effective_conf},
        note=f"client={client} selected={selected}",
    )
    return {"runtime": runtime.as_dict(), "selected": selected,
            "configured": configured, "client": client}


def _discover_configs(client: str, **context) -> List[Dict[str, str]]:
    from config.store import get_store

    store = get_store()
    refs = store.refs(client)
    log.info("Store: %s | %d document(s) for client '%s'",
             store.describe(), len(refs), client)
    for ref in refs:
        log.info("  %s  (%s)", ref, store.origin_of(ref))
    return [{"config_ref": ref} for ref in refs]


def _validate_config(config_ref: str, **context) -> str:
    from config.discovery import validate_config_ref

    config = validate_config_ref(config_ref)
    log.info("%s -> client=%s dataset=%s layer=%s v%s source=%s target=%s "
             "(%d transformation(s), %d mapping(s))",
             config_ref, config.metadata.client, config.metadata.dataset,
             config.metadata.layer, config.metadata.version, config.source.type,
             config.target.qualified_name, len(config.transformations),
             len(config.mappings))
    return config_ref


def _validate_manifest(client: str, **context) -> Dict[str, Any]:
    """Strict check of this client's manifest and its ordering graph."""
    from config.store import get_store

    store = get_store()
    manifest = store.load_client(client)
    waves = manifest.validate_graph()

    declared = {entry.dataset for entry in manifest.datasets}
    stored = {store.split_ref(ref)[1] for ref in store.refs(client)}
    missing = sorted(declared - stored)
    if missing:
        raise ValueError(
            f"Client '{client}' manifest lists dataset(s) {missing} with no stored "
            f"configuration (stored: {sorted(stored)})"
        )
    orphans = sorted(stored - declared)
    if orphans:
        log.warning("Client '%s' has stored config for %s, which the manifest does "
                    "not list -- they will not run", client, orphans)

    for index, wave in enumerate(waves, start=1):
        log.info("wave %d: %s", index, wave)
    return {"waves": waves, "dependencies": manifest.dependency_map()}


def _is_selected(dataset: str, dependencies: List[str], **context) -> bool:
    from etl.pipeline import SKIPPED

    ti = context["ti"]
    payload = ti.xcom_pull(task_ids=RECORD_RUN_TASK) or {}
    selected = payload.get("selected", [])

    if dataset not in selected:
        log.info("Dataset '%s' SKIPPED by runtime configuration (selected=%s)",
                 dataset, selected)
        return False

    for dependency in dependencies:
        outcome = ti.xcom_pull(task_ids=f"{dependency}.finalize") or {}
        status = outcome.get("status")
        if status == "FAILED":
            log.error("Dataset '%s' SKIPPED: dependency '%s' FAILED in this run",
                      dataset, dependency)
            return False
        if status == SKIPPED:
            log.warning("Dependency '%s' did not run; '%s' will use whatever %s "
                        "already holds", dependency, dataset, dependency)
    log.info("Dataset '%s' SELECTED (dependencies satisfied: %s)",
             dataset, dependencies or "none")
    return True


def _resolve_config(client: str, dataset: str, **context) -> Dict[str, Any]:
    from config.resolver import ConfigResolver
    from config.runtime import RuntimeConfig
    from utils.audit import AuditRecorder, utcnow

    payload = context["ti"].xcom_pull(task_ids=RECORD_RUN_TASK) or {}
    runtime = RuntimeConfig.model_validate(payload.get("runtime") or {})
    run_id = context["run_id"]

    effective = ConfigResolver(client=client).resolve(dataset, runtime)

    diff = effective.diff_summary()
    if diff:
        log.info("EFFECTIVE CONFIG != STORED CONFIG for '%s':", dataset)
        for line in diff:
            log.info("  %s", line)
    else:
        log.info("No runtime overrides for '%s'", dataset)

    AuditRecorder().record(
        run_id, dataset,
        client=client,
        config_version=effective.config_versions,
        runtime_configuration=effective.runtime_config,
        effective_configuration={
            layer: effective.layer(layer).model_dump(by_alias=True, mode="json")
            for layer in ("staging", "base") if effective.has_layer(layer)
        },
        applied_overrides=effective.applied_overrides,
        start_time=utcnow(),
        staging_status="RUNNING",
    )
    return effective.to_dict()


def _run_layer(client: str, dataset: str, layer: str, **context) -> Dict[str, Any]:
    from config.resolver import EffectiveConfig
    from etl.pipeline import SKIPPED, run_layer
    from utils.audit import AuditRecorder

    payload = context["ti"].xcom_pull(task_ids=f"{dataset}.resolve_config")
    if not payload:
        raise ValueError(f"No effective configuration available for '{dataset}'")

    effective = EffectiveConfig.from_dict(payload)
    if not effective.has_layer(layer):
        log.warning("Dataset '%s' has no %s configuration", dataset, layer)
        return {"dataset": dataset, "layer": layer, "status": SKIPPED}

    result = run_layer(effective, layer, context["run_id"], audit=AuditRecorder())
    return result.as_dict()


def _finalize_dataset(client: str, dataset: str, **context) -> Dict[str, Any]:
    from etl.pipeline import SKIPPED
    from utils.audit import AuditRecorder, utcnow

    ti = context["ti"]
    run_id = context["run_id"]
    audit = AuditRecorder()

    if not ti.xcom_pull(task_ids=f"{dataset}.resolve_config"):
        payload = ti.xcom_pull(task_ids=RECORD_RUN_TASK) or {}
        audit.record(run_id, dataset, client=client,
                     runtime_configuration=payload.get("runtime"),
                     staging_status=SKIPPED, base_status=SKIPPED,
                     start_time=utcnow(), end_time=utcnow(),
                     records_extracted=0, records_loaded=0)
        log.info("%s -> SKIPPED", dataset)
        return {"dataset": dataset, "status": SKIPPED,
                "staging": SKIPPED, "base": SKIPPED}

    statuses = {}
    for layer in ("staging", "base"):
        result = ti.xcom_pull(task_ids=f"{dataset}.{layer}_etl")
        statuses[layer] = (result or {}).get("status") or "FAILED"
    audit.record(run_id, dataset, end_time=utcnow())
    overall = "FAILED" if "FAILED" in statuses.values() else "SUCCESS"
    log.info("%s -> staging=%s base=%s (%s)",
             dataset, statuses["staging"], statuses["base"], overall)
    return {"dataset": dataset, "status": overall, **statuses}


def _finalize_run(client: str, **context) -> Dict[str, Any]:
    from etl.pipeline import cleanup_run
    from utils.audit import AuditRecorder

    run_id = context["run_id"]
    dropped = cleanup_run(run_id)
    rows = AuditRecorder().fetch(run_id)

    log.info("Run summary for client '%s' (%s)", client, run_id)
    log.info("%-20s %-26s %-9s %-9s %8s %8s", "DATASET", "SOURCE", "STAGING",
             "BASE", "EXTRACT", "LOAD")
    for row in rows:
        log.info("%-20s %-26s %-9s %-9s %8s %8s",
                 row["dataset"], (row["source"] or "-")[:26],
                 row["staging_status"] or "-", row["base_status"] or "-",
                 row["records_extracted"] if row["records_extracted"] is not None else "-",
                 row["records_loaded"] if row["records_loaded"] is not None else "-")
        if row["error"]:
            log.warning("  %s: %s", row["dataset"], row["error"])
    if dropped:
        log.info("Dropped run-scoped objects: %s", dropped)
    return {"client": client, "run_id": run_id, "datasets": len(rows),
            "dropped": dropped}


# ---------------------------------------------------------------------------
# the factory
# ---------------------------------------------------------------------------
def _execution_plan(manifest: ClientConfig) -> str:
    lines = ["", f"## {manifest.client} — execution plan", ""]
    for index, (seq, wave) in enumerate(manifest.seq_groups()):
        when = ("starts immediately" if index == 0
                else f"starts after wave {manifest.seq_groups()[index - 1][0]}")
        lines.append(f"**seq_id {seq}** — {when}"
                     + (", in parallel" if len(wave) > 1 else ""))
        for name in wave:
            parents = manifest.dependency_map().get(name) or []
            lines.append(f"- `{name}`"
                         + (f"  (depends_on: {', '.join(parents)})" if parents else ""))
        lines.append("")
    disabled = [e.dataset for e in manifest.datasets if not e.enabled]
    if disabled:
        lines.append(f"Disabled in the manifest: {', '.join(disabled)}")
    lines.append("Edit `etl_client__" + manifest.client + "` to change any of this.")
    return "\n".join(lines)


def build_dag(manifest: ClientConfig) -> DAG:
    """One client manifest -> one DAG. No dataset-specific logic anywhere."""
    settings = manifest.dag
    client = manifest.client

    default_args: Dict[str, Any] = {
        "owner": settings.owner,
        "retries": settings.retries,
        "retry_delay": timedelta(seconds=settings.retry_delay_seconds),
    }
    if manifest.notifications.emails and manifest.notifications.on_failure:
        default_args["email"] = manifest.notifications.emails
        default_args["email_on_failure"] = True
        default_args["email_on_retry"] = manifest.notifications.on_retry

    # Only pass optional knobs that are actually set: Airflow validates several of
    # them as ints, so handing over a None is an error rather than "use the default".
    optional: Dict[str, Any] = {}
    if settings.max_active_tasks is not None:
        optional["max_active_tasks"] = settings.max_active_tasks

    with DAG(
        dag_id=manifest.dag_id,
        description=(settings.description
                     or f"Config-driven ETL for client '{client}'"),
        start_date=datetime.strptime(settings.start_date, "%Y-%m-%d"),
        schedule=settings.schedule,
        catchup=settings.catchup,
        max_active_runs=settings.max_active_runs,
        default_args=default_args,
        **optional,
        params={
            "datasets": Param(
                {"include": [], "exclude": [], "with_dependencies": False},
                type="object"),
            "overrides": Param({}, type="object"),
        },
        tags=list({*settings.tags, "etl", client}),
        doc_md=f"Generated from the `{client}` manifest." + _execution_plan(manifest),
    ) as dag:

        record_run = PythonOperator(
            task_id=RECORD_RUN_TASK, python_callable=_record_run,
            op_kwargs={"client": client})
        discover = PythonOperator(
            task_id="discover_configs", python_callable=_discover_configs,
            op_kwargs={"client": client})
        validate = PythonOperator.partial(
            task_id="validate_config", python_callable=_validate_config
        ).expand(op_kwargs=discover.output)
        validate_manifest = PythonOperator(
            task_id="validate_manifest", python_callable=_validate_manifest,
            op_kwargs={"client": client},
            doc_md="Strict seq_id/depends_on check, and manifest vs stored configs.")

        record_run >> discover >> validate >> validate_manifest

        dependencies = manifest.dependency_map()
        seq_groups = manifest.seq_groups()
        # Groups are created in wave order because Airflow's Grid renders top-level
        # nodes with task_group.topological_sort(); execution comes from the edges.
        ordered = [name for _, wave in seq_groups for name in wave]
        groups: Dict[str, Dict[str, Any]] = {}

        for dataset in ordered:
            entry = manifest.dataset_ref(dataset)
            layers = entry.layers if entry else ["staging", "base"]
            with TaskGroup(group_id=dataset) as group:
                select = ShortCircuitOperator(
                    task_id="select", python_callable=_is_selected,
                    op_kwargs={"dataset": dataset,
                               "dependencies": dependencies.get(dataset, [])},
                    ignore_downstream_trigger_rules=False)
                resolve = PythonOperator(
                    task_id="resolve_config", python_callable=_resolve_config,
                    op_kwargs={"client": client, "dataset": dataset})
                previous = resolve
                for layer in ("staging", "base"):
                    if layer not in layers:
                        continue
                    task = PythonOperator(
                        task_id=f"{layer}_etl", python_callable=_run_layer,
                        op_kwargs={"client": client, "dataset": dataset,
                                   "layer": layer})
                    previous >> task
                    previous = task
                finalize = PythonOperator(
                    task_id="finalize", python_callable=_finalize_dataset,
                    op_kwargs={"client": client, "dataset": dataset},
                    trigger_rule=TriggerRule.ALL_DONE)
                select >> resolve
                previous >> finalize

            groups[dataset] = {"group": group, "select": select,
                               "finalize": finalize}
            # Wire the TaskGroup itself, not its inner tasks: the Grid orders
            # top-level nodes by group-level relationships only.
            validate_manifest >> group

        for (_, previous_wave), (_, current_wave) in zip(seq_groups, seq_groups[1:]):
            for child in current_wave:
                for parent in previous_wave:
                    groups[parent]["group"] >> groups[child]["group"]

        for dataset, parents in dependencies.items():
            for parent in parents:
                if parent in groups and dataset in groups:
                    groups[parent]["group"] >> groups[dataset]["group"]

        finalize_run = PythonOperator(
            task_id="finalize_run", python_callable=_finalize_run,
            op_kwargs={"client": client}, trigger_rule=TriggerRule.ALL_DONE)
        for tasks in groups.values():
            tasks["group"] >> finalize_run
        if not groups:
            validate_manifest >> finalize_run

    return dag


def build_placeholder_dag(client: str, error: str) -> DAG:
    """A visible, failing DAG for a client whose manifest cannot be built.

    One bad manifest then shows up as one broken DAG rather than an import error
    that takes every other client down with it.
    """
    def _fail(**_context):
        raise ValueError(
            f"Client '{client}' configuration is invalid, so no DAG could be "
            f"generated: {error}"
        )

    with DAG(
        dag_id=f"{client}_etl",
        description=f"BROKEN configuration for client '{client}'",
        start_date=datetime(2024, 1, 1),
        schedule=None,
        catchup=False,
        tags=["etl", client, "broken-config"],
        doc_md=f"**This client's configuration is invalid.**\n\n```\n{error}\n```",
    ) as dag:
        PythonOperator(task_id="invalid_configuration", python_callable=_fail)
    return dag
