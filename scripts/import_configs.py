"""Seed Airflow Variables from the YAML files.

Airflow Variables are the source of truth; these files are the seed and the
offline fallback. The importer is idempotent -- a document already matching the
Variable is skipped, so re-running it does not spam Airflow's audit log.

    python scripts/import_configs.py                  # configs + functions
    python scripts/import_configs.py --dry-run        # report, change nothing
    python scripts/import_configs.py --if-empty       # only seed a virgin store
    python scripts/import_configs.py --prune          # delete Variables with no file
    python scripts/import_configs.py --prune          # (indexes are always kept in step)
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

sys.path.insert(0, os.environ.get("ETL_PROJECT_ROOT", str(Path(__file__).resolve().parent.parent)))

import yaml

from config.discovery import list_config_files, load_yaml
from config.models import DatasetConfig
from config.store import (
    CONFIG_INDEX_VARIABLE,
    VariableConfigStore,
    variable_key,
)
from transform.function_registry import (
    FunctionRegistry,
    function_variable_key,
    validate_function,
)
from utils.logging import get_logger
from utils.paths import configs_dir, project_root

log = get_logger("import-configs")

# Seeded alongside the configs so the sandbox has something to run on day one.
# These deliberately mirror two built-ins, to show that a Variable-defined
# function shadows the built-in of the same name.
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


def _same(candidate: dict, current: dict) -> bool:
    """Compare documents ignoring metadata.version."""
    import copy

    def stripped(raw: dict) -> dict:
        copied = copy.deepcopy(raw or {})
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
    parser.add_argument("--skip-functions", action="store_true")
    parser.add_argument("--configs-dir", default=None)
    args = parser.parse_args()

    root = Path(args.configs_dir) if args.configs_dir else configs_dir()
    store = VariableConfigStore()

    existing = set(store.refs())
    if args.if_empty and existing:
        log.info("Airflow already holds %d config Variable(s); nothing to do",
                 len(existing))
        return 0

    seen, imported, updated, unchanged = set(), 0, 0, 0

    for path in list_config_files(root):
        # expand=False: keep ${ENV_VAR} verbatim so the Variable stays portable
        raw = load_yaml(path, expand=False)
        metadata = raw.get("metadata") or {}
        dataset, layer = metadata.get("dataset"), metadata.get("layer")
        if not dataset or not layer:
            raise ValueError(f"{path}: metadata.dataset and metadata.layer are required")

        # The directory is the group; carry it into the document, because a
        # Variable has no directory to infer it from.
        relative = path.relative_to(root)
        if len(relative.parts) > 1 and not metadata.get("group"):
            metadata["group"] = relative.parts[0]
            raw["metadata"] = metadata

        # Validate against the expanded form -- placeholders are not real paths.
        DatasetConfig.model_validate(load_yaml(path, expand=True))

        ref = f"{dataset}/{layer}"
        seen.add(ref)
        current = store.load_raw_ref(ref) if ref in existing else None

        if current is not None and _same(raw, current):
            unchanged += 1
            log.info("unchanged  %-34s", variable_key(dataset, layer))
            continue

        action = "update" if current else "import"
        if args.dry_run:
            log.info("would %-6s %-34s (%s)", action, variable_key(dataset, layer),
                     path.name)
        else:
            body = yaml.safe_dump(raw, sort_keys=False, allow_unicode=True, width=100)
            store._write(variable_key(dataset, layer), body)
            log.info("%-10s %-34s <- %s", action + "d", variable_key(dataset, layer),
                     path.name)
        imported += 1 if current is None else 0
        updated += 1 if current is not None else 0

    pruned = 0
    if args.prune:
        for ref in sorted(existing - seen):
            if args.dry_run:
                log.info("would delete %s", store.origin_of(ref))
            else:
                store.delete_ref(ref)
                log.info("deleted    %s (no YAML file)", store.origin_of(ref))
            pruned += 1

    functions = 0
    if not args.skip_functions:
        registry = FunctionRegistry()
        for key, code in STARTER_FUNCTIONS.items():
            validate_function(key, code)
            if registry.get(key) is not None:
                log.info("unchanged  %-34s (already defined)", function_variable_key(key))
                continue
            if args.dry_run:
                log.info("would import %s", function_variable_key(key))
            else:
                registry.save(key, code)
                log.info("imported   %-34s", function_variable_key(key))
            functions += 1

    if not args.dry_run:
        # The index is how a *task* lists configs -- Airflow 3 blocks metadata DB
        # access from task code, so this is not optional.
        store.write_index([variable_key(*ref.split("/")) for ref in sorted(seen)])
        if not args.skip_functions:
            FunctionRegistry().write_index(
                [function_variable_key(key) for key in sorted(STARTER_FUNCTIONS)]
            )

    log.info("done: %d imported, %d updated, %d unchanged, %d pruned, "
             "%d function(s)%s", imported, updated, unchanged, pruned, functions,
             " (dry run)" if args.dry_run else "")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
