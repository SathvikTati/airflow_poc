"""Standalone runner for the config-driven ETL framework.

The same engine Airflow drives, without Airflow -- useful for demos, for
inspecting effective configurations, and for running with no Airflow at all
(``--config-source files``).

    python main.py --list
    python main.py --client hr --conf '{}'
    python main.py --client hr --conf-file demo/05_add_transformation.json --resolve-only
    python main.py --client hr --conf '{"datasets": {"include": ["employees"]}}'
    python main.py --history employees
    python main.py --summary <run_id>
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional
from uuid import uuid4

from config.resolver import ConfigResolver
from config.runtime import (
    RuntimeConfig,
    load_runtime_defaults,
    merge_runtime_config,
    select_datasets,
)
from config.store import get_store
from etl.pipeline import SKIPPED, cleanup_run, run_dataset
from utils.audit import AuditRecorder, record_runtime_config, utcnow
from utils.logging import get_logger

log = get_logger("main")


def _load_conf(args: argparse.Namespace) -> Dict[str, Any]:
    if args.conf_file:
        return json.loads(Path(args.conf_file).read_text(encoding="utf-8"))
    if args.conf:
        return json.loads(args.conf)
    return {}


def _list_datasets() -> int:
    store = get_store()
    print(f"config store: {store.describe()}\n")
    clients = store.clients()
    if not clients:
        print("No client manifests found. Seed them: python scripts/import_configs.py")
        return 1

    for client in clients:
        try:
            manifest = store.load_client(client)
        except Exception as exc:
            print(f"=== {client} === INVALID MANIFEST: {exc}\n")
            continue
        print(f"=== {client} === dag={manifest.dag_id} "
              f"schedule={manifest.dag.schedule or 'manual'}")
        print(f"{'DATASET':<18} {'SEQ':>5} {'ON':<4} {'DEPENDS_ON':<18} "
              f"{'SOURCE':<8} TEMPLATE")
        entries = store.load(client)
        for ref in manifest.datasets:
            entry = entries.get(ref.dataset)
            staging = entry.staging.raw if entry and entry.staging else {}
            source = (staging.get("source") or {}).get("type", "-")
            template = (staging.get("metadata") or {}).get("template") or "-"
            print(f"{ref.dataset:<18} {ref.seq_id:>5} "
                  f"{'yes' if ref.enabled else 'no':<4} "
                  f"{','.join(ref.depends_on) or '-':<18} {source:<8} {template}")
        print(f"waves: {manifest.execution_waves()}\n")

    templates = store.template_versions()
    if templates:
        print("templates:", {name: versions for name, versions in templates.items()})
    return 0


def _print_effective(resolver: ConfigResolver, dataset: str,
                     runtime: RuntimeConfig) -> None:
    effective = resolver.resolve(dataset, runtime)
    print(f"\n=== {effective.client}/{dataset} ===")
    print(f"config_versions={effective.config_versions}")
    if effective.applied_overrides:
        print("applied:")
        for line in effective.applied_overrides:
            print(f"  - {line}")
    else:
        print("applied: nothing (effective config == stored config)")

    diff = effective.diff_summary()
    print("stored vs effective:" if diff else "stored vs effective: identical")
    for line in diff:
        print(f"  {line}")

    for layer in ("staging", "base"):
        if not effective.has_layer(layer):
            continue
        config = effective.layer(layer)
        print(f"\n[{layer}] target={config.target.qualified_name} "
              f"source={config.source.type}"
              + (f" template={config.metadata.template}"
                 if config.metadata.template else ""))
        for transformation in config.transformations:
            print(f"  transform {transformation.field}: {transformation.operations}")
        print(f"  columns: {[name for name, _ in config.effective_columns()]}")
        if effective.ephemeral_for(layer):
            print(f"  run-scoped (persist=false): {effective.ephemeral_for(layer)}")
        for change in effective.changes_for(layer):
            print(f"  persistent schema change: {change.describe()}")


def _history(dataset: str) -> int:
    """Change history from Airflow's own audit log."""
    from sqlalchemy import create_engine, text

    url = os.environ.get("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN")
    if not url:
        print("Set AIRFLOW__DATABASE__SQL_ALCHEMY_CONN to read the Airflow audit log")
        return 1
    with create_engine(url).begin() as conn:
        rows = conn.execute(text(
            "SELECT dttm, event, owner, length(extra) AS size FROM log "
            "WHERE event LIKE '%variable%' AND extra LIKE :like "
            "ORDER BY dttm DESC LIMIT 25"), {"like": f"%{dataset}%"}).fetchall()
    if not rows:
        print(f"No recorded Variable changes mentioning '{dataset}'")
        return 1
    print(f"{'WHEN':<20} {'EVENT':<20} {'WHO':<16} SIZE")
    for dttm, event, owner, size in rows:
        print(f"{dttm.strftime('%Y-%m-%d %H:%M:%S'):<20} {event:<20} "
              f"{(owner or '-'):<16} {size} bytes")
    print("\nFull values: Airflow UI -> Browse -> Audit Log")
    return 0


def _summary(run_id: str) -> int:
    rows = AuditRecorder().fetch(run_id)
    if not rows:
        print(f"No audit rows for run_id={run_id}")
        return 1
    print(f"{'DATASET':<20} {'SOURCE':<28} {'STAGING':<9} {'BASE':<9} "
          f"{'EXTRACT':>8} {'LOAD':>8}")
    for row in rows:
        print(f"{row['dataset']:<20} {(row['source'] or '-')[:28]:<28} "
              f"{row['staging_status'] or '-':<9} {row['base_status'] or '-':<9} "
              f"{str(row['records_extracted'] or 0):>8} "
              f"{str(row['records_loaded'] or 0):>8}")
        if row["error"]:
            print(f"  ! {row['error']}")
    return 0


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--list", action="store_true",
                        help="list clients, datasets and waves")
    parser.add_argument("--client", help="the client to run (required for a run)")
    parser.add_argument("--conf", help="runtime configuration as a JSON string")
    parser.add_argument("--conf-file", help="runtime configuration from a JSON file")
    parser.add_argument("--resolve-only", action="store_true",
                        help="print effective configs without running the ETL")
    parser.add_argument("--layer", choices=["staging", "base", "both"], default="both")
    parser.add_argument("--run-id", help="run id used for auditing")
    parser.add_argument("--summary", metavar="RUN_ID", help="print the audit summary")
    parser.add_argument("--history", metavar="DATASET",
                        help="print the change history for a dataset")
    parser.add_argument("--keep-ephemeral", action="store_true",
                        help="do not drop run-scoped (persist=false) objects")
    parser.add_argument("--config-source", choices=["variables", "files"], default=None,
                        help="override ETL_CONFIG_SOURCE for this invocation")
    args = parser.parse_args(argv)

    if args.config_source:
        os.environ["ETL_CONFIG_SOURCE"] = args.config_source
    if args.list:
        return _list_datasets()
    if args.summary:
        return _summary(args.summary)
    if args.history:
        return _history(args.history)

    store = get_store()
    if not args.client:
        parser.error(f"--client is required for a run (available: {store.clients()})")

    manifest = store.load_client(args.client)
    conf = _load_conf(args)
    defaults = load_runtime_defaults()
    if defaults:
        print(f"variable  : standing defaults -> {json.dumps(defaults)}")
        conf = merge_runtime_config(defaults, conf)
    runtime = RuntimeConfig.from_conf(conf)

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

    waves = manifest.execution_waves()
    print(f"client    : {args.client} (dag {manifest.dag_id})")
    print(f"configured: {configured}")
    print(f"selected  : {selected}")
    print(f"skipped   : {[d for d in configured if d not in selected]}")
    print(f"waves     : {[[d for d in wave if d in selected] for wave in waves]}")

    resolver = ConfigResolver(client=args.client)
    if args.resolve_only:
        for dataset in selected:
            _print_effective(resolver, dataset, runtime)
        return 0

    run_id = args.run_id or f"local-{uuid4().hex[:8]}"
    print(f"run_id    : {run_id}")
    audit = AuditRecorder()
    record_runtime_config(run_id, {"client": args.client, "trigger": conf},
                          note=f"main.py client={args.client} selected={selected}")

    layers = ["staging", "base"] if args.layer == "both" else [args.layer]
    failures: Dict[str, str] = {}

    for dataset in [d for d in configured if d not in selected]:
        audit.record(run_id, dataset, client=args.client, staging_status=SKIPPED,
                     base_status=SKIPPED, runtime_configuration=conf,
                     start_time=utcnow(), end_time=utcnow())

    for dataset in [d for wave in waves for d in wave if d in selected]:
        blocked = [p for p in manifest.dependency_map().get(dataset, [])
                   if p in failures]
        if blocked:
            print(f"  ! {dataset}: SKIPPED, dependency failed: {blocked}")
            audit.record(run_id, dataset, client=args.client, staging_status=SKIPPED,
                         base_status=SKIPPED,
                         error=f"skipped: dependency failed {blocked}",
                         start_time=utcnow(), end_time=utcnow())
            continue

        effective = resolver.resolve(dataset, runtime)
        audit.record(run_id, dataset, client=args.client,
                     config_version=effective.config_versions,
                     runtime_configuration=effective.runtime_config,
                     applied_overrides=effective.applied_overrides,
                     start_time=utcnow())
        try:
            run_dataset(effective, run_id, audit=audit, layers=layers)
        except Exception as exc:
            failures[dataset] = f"{type(exc).__name__}: {exc}"
            log.error("Dataset %s failed: %s", dataset, exc)

    if not args.keep_ephemeral:
        dropped = cleanup_run(run_id)
        if dropped:
            print(f"dropped run-scoped objects: {dropped}")

    print()
    _summary(run_id)
    if failures:
        print("\nFAILED:")
        for dataset, error in failures.items():
            print(f"  {dataset}: {error}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
