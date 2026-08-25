"""Reset the POC to its pristine state so the demos can be replayed.

Undoes the side effects of the ``persist: true`` demos:
  * rolls the database back to the Alembic baseline and deletes the revisions
    the framework generated at runtime;
  * restores every configuration file to its earliest archived version and
    empties ``configs/_versions``;
  * optionally drops the loaded data.

    python scripts/reset_demos.py            # configs + migrations
    python scripts/reset_demos.py --drop-data # also truncate staging/base/audit
"""
from __future__ import annotations

import argparse
import os
import re
import shutil
import sys
from pathlib import Path

sys.path.insert(0, os.environ.get("ETL_PROJECT_ROOT", str(Path(__file__).resolve().parent.parent)))

import yaml

from config.discovery import list_config_files
from utils.logging import get_logger
from utils.paths import configs_dir, project_root

log = get_logger("reset")

# Checked-in migrations are named NNNN_<name>.py; revisions generated at runtime
# by a persist=true override are named <timestamp>_<rev>_<table>.py. Reset must
# downgrade to the newest *checked-in* revision -- hardcoding the first one would
# tear down later framework migrations (like the config store) too.
CHECKED_IN = re.compile(r"^\d{4}_[a-z0-9_]+$")


def _framework_revisions(versions_dir: Path):
    return sorted(
        path for path in versions_dir.glob("*.py")
        if CHECKED_IN.match(path.stem)
    )


def restore_configs() -> int:
    """Copy the earliest archived version of each config back over the live file."""
    versions_root = configs_dir() / "_versions"
    if not versions_root.exists():
        return 0

    # dataset/layer -> live config path
    live: dict = {}
    for path in list_config_files():
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        metadata = raw.get("metadata") or {}
        live[(metadata.get("dataset"), metadata.get("layer"))] = path

    restored = 0
    for dataset_dir in sorted(p for p in versions_root.iterdir() if p.is_dir()):
        for layer_dir in sorted(p for p in dataset_dir.iterdir() if p.is_dir()):
            archives = sorted(layer_dir.glob("v*.y*ml"),
                              key=lambda p: int(p.stem.lstrip("v")))
            if not archives:
                continue
            target = live.get((dataset_dir.name, layer_dir.name))
            if target is None:
                log.warning("No live config for %s/%s; skipping",
                            dataset_dir.name, layer_dir.name)
                continue
            shutil.copy2(archives[0], target)
            log.info("Restored %s from %s", target, archives[0].name)
            restored += 1

    for child in versions_root.iterdir():
        if child.name == ".gitkeep":
            continue
        shutil.rmtree(child) if child.is_dir() else child.unlink()
    return restored


def restore_config_store() -> int:
    """Roll the database store back to the version seeded from YAML.

    Versions created by runtime overrides are dropped, so a `persist: true` demo
    can be replayed. The seeded version is reactivated rather than re-imported,
    keeping the history honest about where each version came from.
    """
    from sqlalchemy import text

    from config.store import DatabaseConfigStore

    store = DatabaseConfigStore()
    try:
        refs = store.refs()
    except Exception as exc:
        log.warning("No database config store to reset (%s)", exc)
        return 0

    rolled_back = 0
    with store.engine.begin() as conn:
        pairs = conn.execute(text(
            "select distinct dataset, layer from config.dataset_config"
        )).fetchall()
        for dataset, layer in pairs:
            seeded = conn.execute(text(
                "select version from config.dataset_config "
                "where dataset = :d and layer = :l and updated_by = 'import_configs' "
                "order by version limit 1"
            ), {"d": dataset, "l": layer}).scalar()
            if seeded is None:
                log.warning("%s/%s was never seeded from YAML; leaving it alone",
                            dataset, layer)
                continue
            extra = conn.execute(text(
                "select count(*) from config.dataset_config "
                "where dataset = :d and layer = :l and version > :v"
            ), {"d": dataset, "l": layer, "v": seeded}).scalar() or 0
            if not extra:
                continue
            # Drop the override versions, then make the seed active again.
            conn.execute(text(
                "delete from config.dataset_config "
                "where dataset = :d and layer = :l and version > :v"
            ), {"d": dataset, "l": layer, "v": seeded})
            conn.execute(text(
                "update config.dataset_config set is_active = (version = :v) "
                "where dataset = :d and layer = :l"
            ), {"d": dataset, "l": layer, "v": seeded})
            log.info("Rolled %s/%s back to seeded v%s (dropped %d override version(s))",
                     dataset, layer, seeded, extra)
            rolled_back += 1
    return rolled_back


def reset_migrations() -> int:
    """Downgrade to the baseline and delete runtime-generated revisions."""
    from alembic import command

    from load.schema_manager import _alembic_config

    versions_dir = project_root() / "migrations" / "versions"
    framework = _framework_revisions(versions_dir)
    if not framework:
        log.warning("No checked-in migrations found; not touching the database")
        return 0
    target = framework[-1].stem          # newest checked-in revision
    generated = [
        path for path in sorted(versions_dir.glob("*.py"))
        if not CHECKED_IN.match(path.stem) and not path.stem.startswith("__")
    ]
    if not generated:
        log.info("No runtime-generated migrations to remove")
        return 0

    log.info("Downgrading to the newest checked-in revision: %s", target)
    try:
        command.downgrade(_alembic_config(), target)
    except Exception as exc:
        log.warning("Could not downgrade the database (%s); removing files anyway", exc)

    for path in generated:
        path.unlink()
        log.info("Deleted %s", path.name)
    shutil.rmtree(versions_dir / "__pycache__", ignore_errors=True)
    return len(generated)


def drop_data() -> None:
    from sqlalchemy import text

    from utils.db import etl_engine

    with etl_engine().begin() as conn:
        for schema in ("staging", "base", "ephemeral"):
            rows = conn.execute(
                text("SELECT table_name FROM information_schema.tables "
                     "WHERE table_schema = :schema"),
                {"schema": schema},
            ).fetchall()
            for (table,) in rows:
                conn.execute(text(f'DROP TABLE IF EXISTS "{schema}"."{table}" CASCADE'))
                log.info("Dropped %s.%s", schema, table)
        conn.execute(text("TRUNCATE audit.run_details"))
        conn.execute(text("TRUNCATE audit.run_config"))
        log.info("Truncated audit tables")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--drop-data", action="store_true",
                        help="also drop staging/base tables and clear the audit tables")
    parser.add_argument("--skip-db", action="store_true",
                        help="only touch files (use when Postgres is not running)")
    args = parser.parse_args()

    if not args.skip_db:
        # Roll the config store back first, while its table certainly exists.
        restore_config_store()
        reset_migrations()
        if args.drop_data:
            drop_data()
    else:
        log.info("Skipping database work (--skip-db)")

    restored = restore_configs()
    log.info("Reset complete (%d config file(s) restored)", restored)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
