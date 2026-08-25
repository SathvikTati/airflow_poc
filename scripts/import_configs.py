"""Seed the database config store from the YAML files.

The database is the source of truth; these files are the seed and the offline
fallback. This importer is idempotent -- a document whose content already matches
the active row is skipped, so re-running it does not churn versions.

    python scripts/import_configs.py                 # import/refresh everything
    python scripts/import_configs.py --dry-run       # report, change nothing
    python scripts/import_configs.py --if-empty      # only seed a virgin store
    python scripts/import_configs.py --prune         # deactivate rows with no file
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

sys.path.insert(0, os.environ.get("ETL_PROJECT_ROOT", str(Path(__file__).resolve().parent.parent)))

from config.discovery import list_config_files, load_yaml
from config.models import DatasetConfig
from config.store import DatabaseConfigStore
from utils.logging import get_logger
from utils.paths import configs_dir

log = get_logger("import-configs")


def _same_payload(candidate: dict, current: dict) -> bool:
    """Compare documents ignoring metadata.version."""
    import copy

    def stripped(raw: dict) -> dict:
        copied = copy.deepcopy(raw or {})
        copied.get("metadata", {}).pop("version", None)
        return copied

    return stripped(candidate) == stripped(current)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--if-empty", action="store_true",
                        help="only import when the store has no active rows")
    parser.add_argument("--prune", action="store_true",
                        help="deactivate active rows that no longer have a YAML file")
    parser.add_argument("--updated-by", default="import_configs")
    parser.add_argument("--configs-dir", default=None)
    args = parser.parse_args()

    root = Path(args.configs_dir) if args.configs_dir else configs_dir()
    store = DatabaseConfigStore()

    existing = set(store.refs())
    if args.if_empty and existing:
        log.info("Config store already holds %d active document(s); nothing to do",
                 len(existing))
        return 0

    seen, imported, updated, unchanged = set(), 0, 0, 0

    for path in list_config_files(root):
        # expand=False: keep ${ENV_VAR} verbatim so the stored document is portable
        raw = load_yaml(path, expand=False)
        metadata = raw.get("metadata") or {}
        dataset, layer = metadata.get("dataset"), metadata.get("layer")
        if not dataset or not layer:
            raise ValueError(f"{path}: metadata.dataset and metadata.layer are required")

        # Validate against the expanded form -- placeholders are not valid paths.
        DatasetConfig.model_validate(load_yaml(path, expand=True))

        ref = f"{dataset}/{layer}"
        seen.add(ref)
        # Compare against the stored (unexpanded) document, or every config using
        # ${ENV_VAR} would look changed on every import.
        current = store.load_raw_ref(ref) if ref in existing else None
        # The group comes from the directory, exactly as the file store derives it.
        relative = path.relative_to(root)
        group = relative.parts[0] if len(relative.parts) > 1 else "default"

        if current is not None and _same_payload(raw, current):
            unchanged += 1
            log.info("unchanged  %-28s v%s", ref, store.active_version(dataset, layer))
            continue

        if args.dry_run:
            log.info("would %-6s %-28s (%s)",
                     "update" if current else "import", ref, path.name)
            if current is None:
                imported += 1
            else:
                updated += 1
            continue

        version = store.persist(dataset, layer, raw,
                                [f"imported from {path.name}"],
                                updated_by=args.updated_by, group_name=group)
        if current is None:
            imported += 1
            log.info("imported   %-28s v%s", ref, version)
        else:
            updated += 1
            log.info("updated    %-28s v%s", ref, version)

    pruned = 0
    if args.prune:
        for ref in sorted(existing - seen):
            dataset, layer = store.split_ref(ref)
            if args.dry_run:
                log.info("would deactivate %s", ref)
            else:
                from sqlalchemy import text

                with store.engine.begin() as conn:
                    conn.execute(text(
                        "UPDATE config.dataset_config SET is_active = false "
                        "WHERE dataset = :dataset AND layer = :layer AND is_active"
                    ), {"dataset": dataset, "layer": layer})
                log.info("deactivated %s (no YAML file)", ref)
            pruned += 1

    log.info("done: %d imported, %d updated, %d unchanged, %d pruned%s",
             imported, updated, unchanged, pruned, " (dry run)" if args.dry_run else "")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
