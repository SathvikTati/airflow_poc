"""Seed Airflow Variables from the YAML files.

Airflow Variables are the source of truth; these files are the seed and the
offline fallback. Idempotent -- anything already matching is skipped, so
re-running does not spam Airflow's audit log.

    python scripts/import_configs.py                  # clients, templates, configs, functions
    python scripts/import_configs.py --dry-run        # report, change nothing
    python scripts/import_configs.py --if-empty       # only seed a virgin store
    python scripts/import_configs.py --prune          # delete Variables with no file
    python scripts/import_configs.py --client hr      # one client only
"""
from __future__ import annotations

import argparse
import copy
import os
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, os.environ.get("ETL_PROJECT_ROOT", str(Path(__file__).resolve().parent.parent)))

from config.client import ClientConfig
from config.models import DatasetConfig
from config.store import (
    CONFIG_INDEX_VARIABLE,
    FileConfigStore,
    VariableConfigStore,
    dump_document,
    variable_key,
)
from config.templates import resolve_document
from transform.function_registry import (
    FunctionRegistry,
    function_variable_key,
    validate_function,
)
from utils.logging import get_logger
from utils.paths import configs_dir

log = get_logger("import-configs")

# Seeded so the sandbox has something to run on day one. These deliberately
# mirror built-ins, demonstrating that a Variable function shadows a built-in.
STARTER_FUNCTIONS = {
    "trim": "def trim(value):\n    return str(value).strip()\n",
    "normalize_id": (
        "def normalize_id(value):\n"
        "    text = str(value).strip().upper()\n"
        "    for separator in (' ', '-', '_', '/', '.'):\n"
        "        text = text.replace(separator, '')\n"
        "    return text\n"
    ),
}


def _same(candidate: Any, current: Any) -> bool:
    """Compare documents ignoring metadata.version."""
    def stripped(raw: Any) -> Any:
        if not isinstance(raw, dict):
            return raw
        copied = copy.deepcopy(raw)
        if isinstance(copied.get("metadata"), dict):
            copied["metadata"].pop("version", None)
        return copied

    return stripped(candidate) == stripped(current)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--if-empty", action="store_true",
                        help="only import when no config Variables exist yet")
    parser.add_argument("--prune", action="store_true",
                        help="delete config Variables that no longer have a YAML file")
    parser.add_argument("--client", help="only this client")
    parser.add_argument("--skip-functions", action="store_true")
    parser.add_argument("--configs-dir", default=None)
    args = parser.parse_args()

    root = Path(args.configs_dir) if args.configs_dir else configs_dir()
    files = FileConfigStore(root)
    store = VariableConfigStore()

    existing = set(store.refs())
    if args.if_empty and existing:
        log.info("Airflow already holds %d config Variable(s); nothing to do",
                 len(existing))
        return 0

    counts = {"client": 0, "template": 0, "config": 0, "function": 0,
              "unchanged": 0, "pruned": 0}

    # --- templates first: a config may resolve against one -----------------
    for name, versions in files.template_versions().items():
        for version in versions:
            document = files.load_template(name, version)
            try:
                current = store.load_template(name, version)
            except KeyError:
                current = None
            if current is not None and _same(document, current):
                counts["unchanged"] += 1
                log.info("unchanged  template %s v%s", name, version)
                continue
            if args.dry_run:
                log.info("would write template %s v%s", name, version)
            else:
                store.persist_template(name, version, document)
            counts["template"] += 1

    # --- client manifests --------------------------------------------------
    for client in files.clients():
        if args.client and client != args.client:
            continue
        manifest = files.load_client_raw(client)
        ClientConfig.model_validate(manifest)      # fail before writing
        current = store.load_client_raw(client)
        if current is not None and _same(manifest, current):
            counts["unchanged"] += 1
            log.info("unchanged  client   %s", client)
        elif args.dry_run:
            log.info("would write client   %s", client)
            counts["client"] += 1
        else:
            store.persist_client(manifest)
            counts["client"] += 1

    # --- dataset documents -------------------------------------------------
    seen = set()
    for ref in files.refs(args.client):
        from config.discovery import expand_env

        client, dataset, layer = files.split_ref(ref)
        raw = files.load_raw_ref(ref)

        # Validate the *resolved* document: a template-based config is only valid
        # once its template has been applied.
        resolved = resolve_document(raw, files, [])
        DatasetConfig.model_validate(expand_env(resolved))

        seen.add(ref)
        current = store.load_raw_ref(ref) if ref in existing else None
        if current is not None and _same(raw, current):
            counts["unchanged"] += 1
            log.info("unchanged  %s", variable_key(client, dataset, layer))
            continue

        action = "update" if current else "import"
        if args.dry_run:
            log.info("would %-6s %s", action, variable_key(client, dataset, layer))
        else:
            store._write(variable_key(client, dataset, layer), dump_document(raw))
            log.info("%-10s %s", action + "d", variable_key(client, dataset, layer))
        counts["config"] += 1

    if not args.dry_run:
        # The index is how a *task* lists configs: Airflow 3 blocks metadata-DB
        # access from task code, so this is not optional.
        store._write_index(CONFIG_INDEX_VARIABLE, "configs",
                           sorted(set(store.refs()) | seen))

    if args.prune:
        for ref in sorted(existing - seen):
            if args.client and files.split_ref(ref)[0] != args.client:
                continue
            if args.dry_run:
                log.info("would delete %s", ref)
            else:
                store.delete_ref(ref)
                log.info("deleted    %s (no YAML file)", ref)
            counts["pruned"] += 1

    # --- functions ---------------------------------------------------------
    if not args.skip_functions:
        registry = FunctionRegistry()
        for key, code in STARTER_FUNCTIONS.items():
            validate_function(key, code)
            if registry.get(key) is not None:
                counts["unchanged"] += 1
                log.info("unchanged  %s", function_variable_key(key))
                continue
            if args.dry_run:
                log.info("would write %s", function_variable_key(key))
            else:
                registry.save(key, code)
            counts["function"] += 1

        if not args.dry_run:
            # Always rewrite the index, not only when a function changed: it is
            # how a *task* lists functions, and a missing index silently falls
            # back to built-ins instead of failing.
            registry.write_index(registry.list_keys() or
                                 [function_variable_key(k) for k in STARTER_FUNCTIONS])

    log.info("done: %d client(s), %d template(s), %d config(s), %d function(s), "
             "%d unchanged, %d pruned%s",
             counts["client"], counts["template"], counts["config"],
             counts["function"], counts["unchanged"], counts["pruned"],
             " (dry run)" if args.dry_run else "")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
