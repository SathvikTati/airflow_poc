"""One generic, dataset-agnostic DAG.

There is no dataset-specific logic here: the task groups are built from whatever
``configs/`` contains at parse time, and every step reads the effective
configuration produced by the Config Resolver.

    record_run -> discover_configs -> validate_config (dynamic task mapping)
                                            |
             +------------------------------+------------------------------+
             |                              |                              |
      <dataset A group>              <dataset B group>              <dataset C group>
      select -> resolve_config -> staging_etl -> base_etl -> finalize
             |                              |                              |
             +------------------------------+------------------------------+
                                            |
                                      finalize_run  (drops run-scoped objects)

Adding ``configs/<group>/staging/<new>.yaml`` + ``.../base/<new>.yaml`` adds a
task group on the next DAG parse -- this file does not change.
"""
from __future__ import annotations

import json
import os
import sys
from datetime import datetime
from typing import Any, Dict, List

PROJECT_ROOT = os.environ.get("ETL_PROJECT_ROOT", "/opt/project")
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

# Airflow 3 moved these into airflow.sdk / the standard provider; the fallbacks
# keep the DAG importable on Airflow 2.x as well.
try:  # Airflow 3.x
    from airflow.sdk import DAG
except ImportError:  # Airflow 2.x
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

from config.discovery import (
    dependency_map,
    discover_datasets,
    execution_waves,
    expand_dependencies,
    seq_groups,
    validate_config_ref,
    validate_dependencies,
)
from config.resolver import ConfigResolver, EffectiveConfig
from config.store import get_store
from config.runtime import (
    RUNTIME_DEFAULTS_VARIABLE,
    RuntimeConfig,
    load_runtime_defaults,
    merge_runtime_config,
    select_datasets,
)
from etl.pipeline import SKIPPED, cleanup_run, run_layer
from utils.audit import AuditRecorder, record_runtime_config, utcnow
from utils.logging import get_logger

log = get_logger("dag")

DAG_ID = "generic_etl_dag"
RECORD_RUN_TASK = "record_run"


def _discovered_entries():
    """Parse-time discovery from the active config store (database by default).

    A broken store or config must not break DAG import -- the discover_configs /
    validate_config tasks report the real error.
    """
    try:
        return discover_datasets()
    except Exception as exc:  # pragma: no cover - surfaced by the validate task
        log.error("Dataset discovery failed at DAG parse time: %s", exc)
        return {}


ENTRIES = _discovered_entries()
DATASETS = sorted(ENTRIES)
# seq_id -> waves (barriers between them); depends_on -> precise edges within a wave.
SEQ_GROUPS = seq_groups(ENTRIES) if ENTRIES else []
DEPENDENCIES = dependency_map(ENTRIES) if ENTRIES else {}
# Task groups are *created* in wave order so Airflow's Grid -- which renders tasks
# in definition order -- lists datasets the way they actually run. Purely cosmetic:
# execution order comes from the edges wired below, never from this list.
ORDERED_DATASETS = [name for _, wave in SEQ_GROUPS for name in wave] or DATASETS


def _execution_plan() -> str:
    """The configured wave plan, rendered into the DAG docs shown in the UI."""
    if not ENTRIES:
        return "\n**No datasets discovered** -- see the discover_configs task log.\n"
    lines = ["", "## Execution plan (built from configuration)", ""]
    for index, (seq, wave) in enumerate(SEQ_GROUPS):
        when = "starts immediately" if index == 0 else \
            f"starts after wave {SEQ_GROUPS[index - 1][0]} finishes"
        lines.append(f"**seq_id {seq}** -- {when}"
                     + (", datasets run in parallel" if len(wave) > 1 else ""))
        for name in wave:
            parents = DEPENDENCIES.get(name) or []
            suffix = f"  (depends_on: {', '.join(parents)})" if parents else ""
            lines.append(f"- `{name}`{suffix}")
        lines.append("")
    lines.append("Change `metadata.seq_id` / `metadata.depends_on` in the config store "
                 "and this plan changes on the next DAG parse.")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# task callables
# ---------------------------------------------------------------------------
def record_run(**context) -> Dict[str, Any]:
    """Read the runtime JSON, apply the selection rules, record both."""
    dag_run = context["dag_run"]
    conf = dict(dag_run.conf or {})
    run_id = context["run_id"]

    # stored config  <  Airflow Variable (UI)  <  trigger JSON
    defaults = load_runtime_defaults()
    effective_conf = merge_runtime_config(defaults, conf)
    runtime = RuntimeConfig.from_conf(effective_conf)
    selected = select_datasets(DATASETS, runtime.datasets)
    if runtime.datasets.with_dependencies:
        selected = expand_dependencies(
            selected, ENTRIES, exclude=runtime.datasets.exclude
        )

    if defaults:
        log.info("Airflow Variable '%s' is contributing standing defaults:\n%s",
                 RUNTIME_DEFAULTS_VARIABLE, json.dumps(defaults, indent=2, default=str))
        log.info("Trigger JSON (as submitted):\n%s",
                 json.dumps(conf, indent=2, default=str))
        log.info("Effective runtime configuration (Variable + trigger):\n%s",
                 json.dumps(effective_conf, indent=2, default=str))
    else:
        log.info("Runtime configuration:\n%s", json.dumps(conf, indent=2, default=str))
    log.info("Configured datasets: %s", DATASETS)
    log.info("Execution waves    : %s", execution_waves(ENTRIES) if ENTRIES else [])
    log.info("Selected datasets  : %s", selected)
    log.info("Skipped datasets   : %s", [d for d in DATASETS if d not in selected])

    # Record what was submitted AND what actually applied -- a standing Variable
    # must never make a run unexplainable after the fact.
    record_runtime_config(
        run_id,
        {"trigger": conf, "variable_defaults": defaults, "effective": effective_conf},
        note=f"selected={selected}",
    )
    return {"runtime": runtime.as_dict(), "selected": selected, "configured": DATASETS,
            "variable_defaults": defaults}


def discover_configs(**context) -> List[Dict[str, str]]:
    """One mapped-task argument per configuration document in the active store."""
    store = get_store()
    refs = store.refs()
    log.info("Configuration store: %s", store.describe())
    log.info("Discovered %d configuration document(s):", len(refs))
    for ref in refs:
        log.info("  %s  (%s)", ref, store.origin_of(ref))
    return [{"config_ref": ref} for ref in refs]


def validate_config(config_ref: str, **context) -> str:
    """Pydantic-validate one configuration document (dynamic task mapping)."""
    config = validate_config_ref(config_ref)
    log.info(
        "%s -> dataset=%s layer=%s v%s source=%s target=%s "
        "(%d transformation(s), %d mapping(s))",
        config_ref, config.metadata.dataset, config.metadata.layer,
        config.metadata.version, config.source.type, config.target.qualified_name,
        len(config.transformations), len(config.mappings),
    )
    return config_ref


def check_dependencies(**context) -> Dict[str, Any]:
    """Strict validation of the ordering graph declared across all configs.

    Discovery itself is tolerant so a single bad `depends_on` cannot stop the DAG
    from being built; this task is where a broken graph fails the run.
    """
    entries = discover_datasets()
    waves = validate_dependencies(entries)
    dependencies = dependency_map(entries)
    for index, wave in enumerate(waves, start=1):
        log.info("wave %d: %s", index, wave)
    for dataset, parents in sorted(dependencies.items()):
        if parents:
            log.info("%s depends_on %s", dataset, parents)
    return {"waves": waves, "dependencies": dependencies,
            "seq_groups": [[seq, names] for seq, names in seq_groups(entries)]}


def is_selected(dataset: str, dependencies: List[str], **context) -> bool:
    """ShortCircuit gate.

    A dataset is skipped when the runtime configuration did not select it, or when
    one of its declared depends_on parents failed in this run -- loading a child
    whose foreign-key parent just failed would be worse than skipping it.
    """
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
            log.error("Dataset '%s' SKIPPED: its dependency '%s' FAILED in this run",
                      dataset, dependency)
            return False
        if status == SKIPPED:
            log.warning(
                "Dependency '%s' did not run; '%s' will use whatever %s already "
                "holds from an earlier run", dependency, dataset, dependency,
            )
    log.info("Dataset '%s' SELECTED (dependencies satisfied: %s)",
             dataset, dependencies or "none")
    return True


def resolve_config(dataset: str, **context) -> Dict[str, Any]:
    """Permanent YAML + runtime JSON -> effective configuration."""
    payload = context["ti"].xcom_pull(task_ids=RECORD_RUN_TASK) or {}
    runtime = RuntimeConfig.model_validate(payload.get("runtime") or {})
    run_id = context["run_id"]

    effective = ConfigResolver().resolve(dataset, runtime)

    diff = effective.diff_summary()
    if diff:
        log.info("EFFECTIVE CONFIG != PERMANENT CONFIG for '%s':", dataset)
        for line in diff:
            log.info("  %s", line)
    else:
        log.info("No runtime overrides for '%s'; effective config == permanent config",
                 dataset)

    AuditRecorder().record(
        run_id, dataset,
        group_name=effective.group,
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


def run_etl_layer(dataset: str, layer: str, **context) -> Dict[str, Any]:
    """Execute one layer from the effective configuration."""
    payload = context["ti"].xcom_pull(task_ids=f"{dataset}.resolve_config")
    if not payload:
        raise ValueError(f"No effective configuration available for '{dataset}'")

    effective = EffectiveConfig.from_dict(payload)
    if not effective.has_layer(layer):
        log.warning("Dataset '%s' has no %s configuration; nothing to do", dataset, layer)
        return {"dataset": dataset, "layer": layer, "status": SKIPPED}

    result = run_layer(effective, layer, context["run_id"], audit=AuditRecorder())
    return result.as_dict()


def finalize_dataset(dataset: str, **context) -> Dict[str, Any]:
    """Runs whatever happened upstream (ALL_DONE): closes the audit row."""
    ti = context["ti"]
    run_id = context["run_id"]
    audit = AuditRecorder()

    resolved = ti.xcom_pull(task_ids=f"{dataset}.resolve_config")
    if not resolved:
        # The dataset was excluded by the runtime configuration.
        payload = ti.xcom_pull(task_ids=RECORD_RUN_TASK) or {}
        audit.record(
            run_id, dataset,
            runtime_configuration=payload.get("runtime"),
            staging_status=SKIPPED, base_status=SKIPPED,
            start_time=utcnow(), end_time=utcnow(),
            records_extracted=0, records_loaded=0,
        )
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
    # `status` is what a dependent dataset's `select` gate reads.
    return {"dataset": dataset, "status": overall, **statuses}


def finalize_run(**context) -> Dict[str, Any]:
    """Drop run-scoped (persist=false) objects and print the audit summary."""
    run_id = context["run_id"]
    dropped = cleanup_run(run_id)

    rows = AuditRecorder().fetch(run_id)
    log.info("Run summary for %s", run_id)
    log.info("%-20s %-28s %-9s %-9s %8s %8s", "DATASET", "SOURCE", "STAGING", "BASE",
             "EXTRACT", "LOAD")
    for row in rows:
        log.info("%-20s %-28s %-9s %-9s %8s %8s",
                 row["dataset"], (row["source"] or "-")[:28],
                 row["staging_status"] or "-", row["base_status"] or "-",
                 row["records_extracted"] if row["records_extracted"] is not None else "-",
                 row["records_loaded"] if row["records_loaded"] is not None else "-")
        if row["error"]:
            log.warning("  %s: %s", row["dataset"], row["error"])
    if dropped:
        log.info("Dropped run-scoped objects: %s", dropped)
    return {"run_id": run_id, "datasets": len(rows), "dropped": dropped}


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------
with DAG(
    dag_id=DAG_ID,
    description="Config-driven, schema-aware ETL (S3 / SFTP / local -> staging -> base)",
    start_date=datetime(2024, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-platform", "retries": 0},
    params={
        # Pre-populates the "Trigger DAG w/ config" form in the Airflow UI.
        "datasets": Param(
            {"include": [], "exclude": [], "with_dependencies": False}, type="object"
        ),
        "overrides": Param({}, type="object"),
    },
    tags=["etl", "config-driven", "poc"],
    doc_md=__doc__ + _execution_plan(),
) as dag:

    record_run_task = PythonOperator(
        task_id=RECORD_RUN_TASK,
        python_callable=record_run,
        doc_md="Reads the trigger JSON, applies the dataset selection rules, records both.",
    )

    discover_task = PythonOperator(
        task_id="discover_configs",
        python_callable=discover_configs,
    )

    # Dynamic task mapping: one validation task instance per configuration file.
    validate_task = PythonOperator.partial(
        task_id="validate_config",
        python_callable=validate_config,
    ).expand(op_kwargs=discover_task.output)

    validate_dependencies_task = PythonOperator(
        task_id="validate_dependencies",
        python_callable=check_dependencies,
        doc_md="Strict seq_id / depends_on graph check: unknown parents, cycles, clashes.",
    )

    record_run_task >> discover_task >> validate_task >> validate_dependencies_task

    # dataset -> its gate/closing tasks, so waves and depends_on can be wired
    # between groups after they are all built.
    group_tasks: Dict[str, Dict[str, Any]] = {}

    for dataset_name in ORDERED_DATASETS:
        with TaskGroup(group_id=dataset_name) as dataset_group:
            select = ShortCircuitOperator(
                task_id="select",
                python_callable=is_selected,
                op_kwargs={
                    "dataset": dataset_name,
                    "dependencies": DEPENDENCIES.get(dataset_name, []),
                },
                # Skip only the direct downstream task so `finalize` (ALL_DONE)
                # still records the SKIPPED outcome.
                ignore_downstream_trigger_rules=False,
            )
            resolve = PythonOperator(
                task_id="resolve_config",
                python_callable=resolve_config,
                op_kwargs={"dataset": dataset_name},
            )
            staging = PythonOperator(
                task_id="staging_etl",
                python_callable=run_etl_layer,
                op_kwargs={"dataset": dataset_name, "layer": "staging"},
            )
            base = PythonOperator(
                task_id="base_etl",
                python_callable=run_etl_layer,
                op_kwargs={"dataset": dataset_name, "layer": "base"},
            )
            finalize = PythonOperator(
                task_id="finalize",
                python_callable=finalize_dataset,
                op_kwargs={"dataset": dataset_name},
                trigger_rule=TriggerRule.ALL_DONE,
            )
            select >> resolve >> staging >> base >> finalize

        group_tasks[dataset_name] = {"select": select, "finalize": finalize,
                                     "group": dataset_group}
        # Wire the TaskGroup itself, not its inner tasks. Each group has exactly
        # one root (select) and one leaf (finalize), so the task-level edges are
        # identical -- but Airflow's Grid orders top-level nodes with
        # task_group.topological_sort(), which only sees *group-level*
        # relationships. Wiring inner tasks leaves every group looking
        # dependency-free, and the UI then lists them before record_run.
        validate_dependencies_task >> dataset_group

    # Ordering comes entirely from configuration:
    #   metadata.seq_id     -> a barrier between consecutive waves
    #   metadata.depends_on -> a precise edge from the parent's finalize
    # Datasets with no ordering metadata share one wave and run fully in parallel.
    for (_, previous_wave), (_, current_wave) in zip(SEQ_GROUPS, SEQ_GROUPS[1:]):
        for child in current_wave:
            for parent in previous_wave:
                group_tasks[parent]["group"] >> group_tasks[child]["group"]

    for dataset_name, dependencies in DEPENDENCIES.items():
        for dependency in dependencies:
            if dependency in group_tasks:
                group_tasks[dependency]["group"] >> group_tasks[dataset_name]["group"]

    # Defined last so the Grid, which renders definition order, ends with it.
    finalize_run_task = PythonOperator(
        task_id="finalize_run",
        python_callable=finalize_run,
        trigger_rule=TriggerRule.ALL_DONE,
    )
    for tasks in group_tasks.values():
        tasks["group"] >> finalize_run_task
    if not group_tasks:
        validate_dependencies_task >> finalize_run_task
