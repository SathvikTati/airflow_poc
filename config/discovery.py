"""Dataset discovery.

Documents are indexed by the ``metadata.client`` / ``metadata.dataset`` /
``metadata.layer`` values *inside* each document, never by where it is stored, so
the same document works from an Airflow Variable or from either YAML layout.

Execution ordering is **not** here: ``seq_id`` and ``depends_on`` belong to the
client manifest (``config/client.py``), which is what the DAG factory reads at
parse time. Dataset documents may carry them as hints for the importer, but the
manifest is authoritative -- one implementation, one source of truth.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

from config.models import DatasetConfig
from utils.logging import get_logger
from utils.paths import apply_env_defaults, configs_dir

log = get_logger("discovery")

_SKIP_DIR_NAMES = {"_versions", "__pycache__"}


def expand_env(value: Any) -> Any:
    """Expand ${ENV_VAR} in every string value of a config document.

    Applied on load, never on store, so one stored document works in every
    environment (``${ETL_S3_BUCKET}``, ``${ETL_LOCAL_IMPORT_DIR}``).
    """
    if isinstance(value, str):
        return os.path.expandvars(value)
    if isinstance(value, dict):
        return {k: expand_env(v) for k, v in value.items()}
    if isinstance(value, list):
        return [expand_env(v) for v in value]
    return value


def load_yaml(path: Path, expand: bool = True) -> Dict[str, Any]:
    """Load a config document.

    ``expand=False`` keeps ${ENV_VAR} placeholders verbatim -- what the importer
    needs, so a stored document stays portable across environments.
    """
    apply_env_defaults()
    with open(path, "r", encoding="utf-8") as handle:
        raw = yaml.safe_load(handle) or {}
    if not isinstance(raw, dict):
        raise ValueError(f"{path}: top-level YAML must be a mapping")
    return expand_env(raw) if expand else raw


def list_config_files(root: Optional[Path] = None) -> List[Path]:
    """Every dataset document on disk (client manifests and templates excluded)."""
    root = Path(root) if root else configs_dir()
    if not root.exists():
        raise FileNotFoundError(f"Configs directory not found: {root}")
    return [
        path for path in sorted(root.rglob("*.y*ml"))
        if not _SKIP_DIR_NAMES.intersection(path.relative_to(root).parts)
        and path.name != "client.yaml"
        and path.parent.name in ("staging", "base")
    ]


@dataclass
class ConfigFile:
    """One configuration document, from a file or from a Variable."""

    path: Optional[Path] = None
    raw: Dict[str, Any] = field(default_factory=dict)
    origin: str = ""

    def __post_init__(self) -> None:
        if not self.origin:
            self.origin = str(self.path) if self.path else "<memory>"

    @property
    def version(self) -> int:
        return int(self.raw.get("metadata", {}).get("version", 1))


@dataclass
class DatasetEntry:
    """All layers of one dataset belonging to one client."""

    dataset: str
    client: str
    layers: Dict[str, ConfigFile] = field(default_factory=dict)

    @property
    def staging(self) -> Optional[ConfigFile]:
        return self.layers.get("staging")

    @property
    def base(self) -> Optional[ConfigFile]:
        return self.layers.get("base")

    @property
    def ref(self) -> str:
        return f"{self.client}/{self.dataset}"

    def config_versions(self) -> Dict[str, int]:
        return {layer: cfg.version for layer, cfg in sorted(self.layers.items())}

    def hint(self, name: str, default: Any = None) -> Any:
        """An ordering hint on the document, used only to seed a manifest."""
        for layer in ("staging", "base"):
            config = self.layers.get(layer)
            if config is None:
                continue
            value = (config.raw.get("metadata") or {}).get(name)
            if value is not None:
                return value
        return default


def discover_datasets(root: Optional[Path] = None,
                      source: Optional[str] = None,
                      client: Optional[str] = None) -> Dict[str, DatasetEntry]:
    """Dataset entries from the active store.

    With ``client`` set, keys are dataset names (unique within a client). Without
    it, keys are ``<client>/<dataset>`` so two clients cannot collide.
    """
    from config.store import get_store

    store = get_store(root=root, source=source)
    entries = store.load(client)

    for key, entry in entries.items():
        if "staging" not in entry.layers:
            raise ValueError(f"Dataset '{key}' has no staging configuration")
        if "base" not in entry.layers:
            log.warning("Dataset '%s' has no base configuration; base step is skipped",
                        key)

    ordered = dict(sorted(entries.items()))
    log.info("Discovered %d dataset(s) from %s%s: %s",
             len(ordered), store.describe(),
             f" for client '{client}'" if client else "",
             ", ".join(ordered) or "-")
    return ordered


def validate_config_ref(ref: str, source: Optional[str] = None) -> DatasetConfig:
    """Validate one '<client>/<dataset>/<layer>' document from the active store."""
    from config.store import get_store

    return get_store(source=source).validate_ref(ref)


def validate_config_file(path: Path) -> DatasetConfig:
    """Load + validate a single file (used by the offline self-test)."""
    raw = load_yaml(Path(path))
    try:
        return DatasetConfig.model_validate(raw)
    except Exception as exc:
        raise ValueError(f"Invalid configuration {path}: {exc}") from exc


def config_source_name() -> str:
    from config.store import get_store

    return get_store().describe()
