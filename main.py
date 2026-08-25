"""Standalone runner for the config-driven ETL framework.

The same engine Airflow drives, without Airflow -- useful for demos and for
inspecting effective configurations.

    python main.py --list
    python main.py --conf '{}'
    python main.py --conf '{"datasets": {"include": ["employees"], "exclude": []}}'
    python main.py --conf-file demo/05_add_transformation.json --resolve-only
    python main.py --summary <run_id>
    python main.py --history employees          # config version history (database store)
    python main.py --list --config-source files # read YAML instead of the database
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any, Dict, List
from uuid import uuid4

from config.discovery import (
    discover_datasets,
    execution_waves,
    expand_dependencies,
    validate_dependencies,
)
from config.resolver import ConfigResolver
from config.runtime import (
    RuntimeConfig,
    load_runtime_defaults,
    merge_runtime_config,
    select_datasets,
)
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


def _history(dataset: str) -> int:
    """Change history straight from Airflow's own audit log.

    Every Variable edit is recorded in the Airflow ``log`` table with the user,
    the timestamp and the full submitted value -- so there is no separate version
    table to keep in step.
    """
    from sqlalchemy import create_engine, text

    from config.store import CONFIG_PREFIX

    url = os.environ.get("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN")
    if not url:
        print("Set AIRFLOW__DATABASE__SQL_ALCHEMY_CONN to read the Airflow audit log")
        return 1
    engine = create_engine(url)
    like = f"%{CONFIG_PREFIX}{dataset}%"
    with engine.begin() as conn:
        rows = conn.execute(text(
            "SELECT dttm, event, owner, extra FROM log "
            "WHERE event LIKE '%variable%' AND extra LIKE :like "
            "ORDER BY dttm DESC LIMIT 25"
        ), {"like": like}).fetchall()
    if not rows:
        print(f"No recorded Variable changes for '{dataset}'")
        return 1
    print(f"{'WHEN':<20} {'EVENT':<22} {'WHO':<18} SIZE")
    for dttm, event, owner, extra in rows:
        print(f"{dttm.strftime('%Y-%m-%d %H:%M:%S'):<20} {event:<22} "
              f"{(owner or '-'):<18} {len(extra or '')} bytes")
    print("\nFull values are in the Airflow UI: Browse -> Audit Log")
    return 0


def _list_datasets() -> int:
    from config.store import get_store

    print(f"config store: {get_store().describe()}\n")
    entries = discover_datasets()
    print(f"{len(entries)} dataset(s) discovered from configuration:\n")
    print(f"{'DATASET':<20} {'GROUP':<8} {'SOURCE':<8} {'SEQ':>5}  "
          f"{'DEPENDS_ON':<22} VERSIONS")
    for name, entry in entries.items():
        staging = entry.staging.raw.get("source", {}).get("type", "?") if entry.staging else "?"
        print(f"{name:<20} {entry.group:<8} {staging:<8} {entry.seq_id:>5}  "
              f"{','.join(entry.depends_on) or '-':<22} {entry.config_versions()}")
    print(f"\nexecution waves: {validate_dependencies(entries)}")
    return 0


def _print_effective(resolver: ConfigResolver, dataset: str,
                     runtime: RuntimeConfig) -> None:
    effective = resolver.resolve(dataset, runtime)
    print(f"\n=== {dataset} ===")
    print(f"group={effective.group} config_versions={effective.config_versions}")
    if effective.applied_overrides:
        print("applied overrides:")
        for line in effective.applied_overrides:
            print(f"  - {line}")
    else:
        print("applied overrides: none (effective config == permanent config)")

    diff = effective.diff_summary()
    print("permanent vs effective:" if diff else "permanent vs effective: identical")
    for line in diff:
        print(f"  {line}")

    for layer in ("staging", "base"):
        if not effective.has_layer(layer):
            continue
        config = effective.layer(layer)
        print(f"\n[{layer}] target={config.target.qualified_name} "
              f"source={config.source.type}")
        for transformation in config.transformations:
            print(f"  transform {transformation.field}: {transformation.operations}")
        print(f"  columns: {[name for name, _ in config.effective_columns()]}")
        if effective.ephemeral_for(layer):
            print(f"  run-scoped columns (persist=false): {effective.ephemeral_for(layer)}")
        for change in effective.changes_for(layer):
            print(f"  persistent schema change: {change.describe()}")


def _summary(run_id: str) -> int:
    rows = AuditRecorder().fetch(run_id)
    if not rows:
        print(f"No audit rows for run_id={run_id}")
        return 1
    print(f"{'DATASET':<20} {'SOURCE':<30} {'STAGING':<9} {'BASE':<9} "
          f"{'EXTRACT':>8} {'LOAD':>8}")
    for row in rows:
        print(f"{row['dataset']:<20} {(row['source'] or '-')[:30]:<30} "
              f"{row['staging_status'] or '-':<9} {row['base_status'] or '-':<9} "
              f"{str(row['records_extracted'] or 0):>8} {str(row['records_loaded'] or 0):>8}")
        if row["error"]:
            print(f"  ! {row['error']}")
    return 0


def main(argv: List[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--list", action="store_true", help="list discovered datasets")
    parser.add_argument("--conf", help="runtime configuration as a JSON string")
    parser.add_argument("--conf-file", help="runtime configuration from a JSON file")
    parser.add_argument("--resolve-only", action="store_true",
                        help="build and print effective configs without running the ETL")
    parser.add_argument("--layer", choices=["staging", "base", "both"], default="both")
    parser.add_argument("--run-id", help="run id used for auditing (default: generated)")
    parser.add_argument("--summary", metavar="RUN_ID", help="print the audit summary")
    parser.add_argument("--keep-ephemeral", action="store_true",
                        help="do not drop run-scoped (persist=false) objects afterwards")
    parser.add_argument("--config-source", choices=["database", "files"], default=None,
                       help="override ETL_CONFIG_SOURCE for this invocation")
    parser.add_argument("--history", metavar="DATASET",
                       help="print the config version history for a dataset")
    args = parser.parse_args(argv)

    if args.config_source:
        os.environ["ETL_CONFIG_SOURCE"] = args.config_source
    if args.list:
        return _list_datasets()
    if args.summary:
        return _summary(args.summary)
    if args.history:
        return _history(args.history)

    conf = _load_conf(args)
    defaults = load_runtime_defaults()
    if defaults:
        print(f"variable  : standing defaults applied -> {json.dumps(defaults)}")
        conf = merge_runtime_config(defaults, conf)
    runtime = RuntimeConfig.from_conf(conf)
    resolver = ConfigResolver()
    selected = select_datasets(resolver.dataset_names, runtime.datasets)
    if runtime.datasets.with_dependencies:
        selected = expand_dependencies(
            selected, resolver.entries, exclude=runtime.datasets.exclude
        )
    skipped = [name for name in resolver.dataset_names if name not in selected]
    waves = validate_dependencies(resolver.entries)

    print(f"configured: {resolver.dataset_names}")
    print(f"selected  : {selected}")
    print(f"skipped   : {skipped}")
    print(f"waves     : {[[d for d in wave if d in selected] for wave in waves]}")

    if args.resolve_only:
        for dataset in selected:
            _print_effective(resolver, dataset, runtime)
        return 0

    run_id = args.run_id or f"local-{uuid4().hex[:8]}"
    print(f"run_id    : {run_id}")
    audit = AuditRecorder()
    record_runtime_config(run_id, conf, note=f"main.py selected={selected}")

    layers = ["staging", "base"] if args.layer == "both" else [args.layer]
    failures: Dict[str, str] = {}

    for dataset in skipped:
        audit.record(run_id, dataset, staging_status=SKIPPED, base_status=SKIPPED,
                     runtime_configuration=conf, start_time=utcnow(), end_time=utcnow())

    # Respect configured ordering: metadata.seq_id waves, then depends_on edges.
    ordered = [dataset for wave in waves for dataset in wave if dataset in selected]

    for dataset in ordered:
        blocked = [d for d in resolver.entries[dataset].depends_on if d in failures]
        if blocked:
            print(f"  ! {dataset}: SKIPPED, dependency failed: {blocked}")
            audit.record(run_id, dataset, staging_status=SKIPPED, base_status=SKIPPED,
                         error=f"skipped: dependency failed {blocked}",
                         start_time=utcnow(), end_time=utcnow())
            continue
        effective = resolver.resolve(dataset, runtime)
        audit.record(
            run_id, dataset,
            group_name=effective.group,
            config_version=effective.config_versions,
            runtime_configuration=effective.runtime_config,
            applied_overrides=effective.applied_overrides,
            start_time=utcnow(),
        )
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
