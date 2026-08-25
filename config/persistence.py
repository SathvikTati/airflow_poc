"""Versioned persistence of configuration changes (``persist: true``).

    Config v1  +  runtime modification (persist=true)  ->  Config v2

The superseded file is archived byte-for-byte under ``configs/_versions/`` and the
live YAML is rewritten with ``metadata.version`` bumped. Temporary overrides
(``persist: false``) never touch these files -- that is the whole point of the
Config Resolver.

Note: Alembic is deliberately *not* used here. It owns database schema only;
configuration versioning is a separate concern (section 21).
"""
from __future__ import annotations

import json
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

from utils.logging import get_logger
from utils.paths import config_versions_dir

log = get_logger("config.persistence")

_YAML_KEY_ORDER = [
    "metadata",
    "source",
    "target",
    "data_extractor",
    "transformations",
    "mappings",
    "validations",
]


def _ordered(raw: Dict[str, Any]) -> Dict[str, Any]:
    ordered = {key: raw[key] for key in _YAML_KEY_ORDER if key in raw}
    ordered.update({k: v for k, v in raw.items() if k not in ordered})
    return ordered


def persist_config(path: Path, new_raw: Dict[str, Any], changes: List[str],
                   versions_root: Optional[Path] = None) -> int:
    """Archive the current file, write ``new_raw`` with a bumped version.

    ``versions_root`` defaults to ``configs/_versions``; the resolver passes the
    root it actually discovered from, so an alternate configs directory archives
    its own history.

    Returns the new version number.
    """
    path = Path(path)
    versions_root = Path(versions_root) if versions_root else config_versions_dir()
    versions_root.mkdir(parents=True, exist_ok=True)
    current = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    metadata = current.get("metadata", {})
    dataset = metadata.get("dataset", path.stem)
    layer = metadata.get("layer", "unknown")
    old_version = int(metadata.get("version", 1))
    new_version = old_version + 1

    archive_dir = versions_root / dataset / layer
    archive_dir.mkdir(parents=True, exist_ok=True)
    archive_path = archive_dir / f"v{old_version}{path.suffix}"
    shutil.copy2(path, archive_path)

    payload = dict(new_raw)
    payload.setdefault("metadata", {})
    payload["metadata"] = dict(payload["metadata"])
    payload["metadata"]["version"] = new_version

    header = (
        f"# Managed configuration -- version {new_version}\n"
        f"# Previous version archived at {archive_path}\n"
        f"# Persisted changes: {'; '.join(changes) or 'n/a'}\n"
    )
    body = yaml.safe_dump(_ordered(payload), sort_keys=False, default_flow_style=False,
                          allow_unicode=True, width=100)
    path.write_text(header + body, encoding="utf-8")

    entry = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "dataset": dataset,
        "layer": layer,
        "from_version": old_version,
        "to_version": new_version,
        "changes": changes,
        "archived": str(archive_path),
    }
    with open(archive_dir / "changelog.jsonl", "a", encoding="utf-8") as handle:
        handle.write(json.dumps(entry) + "\n")

    log.info("Persisted %s %s config v%s -> v%s (%s)",
             dataset, layer, old_version, new_version, "; ".join(changes))
    return new_version
