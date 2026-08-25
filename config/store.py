"""Configuration stores.

The database is the source of truth for dataset configuration; YAML files are the
seed and the offline fallback. Both are hidden behind one interface so that
discovery, the resolver and the engine are unaware of where a config came from:

    ConfigStore
    ├── DatabaseConfigStore   (config.dataset_config -- ETL_CONFIG_SOURCE=database)
    └── FileConfigStore       (configs/**.yaml       -- ETL_CONFIG_SOURCE=files)

Which one is active is explicit: the ETL_CONFIG_SOURCE environment variable, or
passing a directory to discover_datasets()/ConfigResolver (which always means
files). Every entry point logs the store it used, because "which config was
live?" must never be a guess.
"""
from __future__ import annotations

import json
import os
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from config.models import DatasetConfig
from utils.logging import get_logger

log = get_logger("config.store")

DATABASE = "database"
FILES = "files"
LAYERS = ("staging", "base")


def configured_source() -> str:
    """Active store name. Database is the default -- it is the source of truth."""
    source = (os.environ.get("ETL_CONFIG_SOURCE") or DATABASE).strip().lower()
    if source not in (DATABASE, FILES):
        raise ValueError(
            f"ETL_CONFIG_SOURCE must be '{DATABASE}' or '{FILES}', got '{source}'"
        )
    return source


class ConfigStore(ABC):
    """Read and version dataset configuration documents."""

    name: str = ""

    @abstractmethod
    def load(self) -> Dict[str, "DatasetEntry"]:
        """All active documents, indexed by metadata.dataset."""

    @abstractmethod
    def refs(self) -> List[str]:
        """'<dataset>/<layer>' for every active document."""

    @abstractmethod
    def load_ref(self, ref: str) -> Dict[str, Any]:
        """One raw document by ref, with ${ENV_VAR} expanded."""

    @abstractmethod
    def persist(self, dataset: str, layer: str, payload: Dict[str, Any],
                changes: List[str], updated_by: str = "runtime-override",
                group_name: Optional[str] = None) -> int:
        """Store ``payload`` as the next version and return that version."""

    def describe(self) -> str:
        return self.name

    def validate_ref(self, ref: str) -> DatasetConfig:
        raw = self.load_ref(ref)
        try:
            return DatasetConfig.model_validate(raw)
        except Exception as exc:
            raise ValueError(f"Invalid configuration {self.origin_of(ref)}: {exc}") from exc

    def origin_of(self, ref: str) -> str:
        return f"{self.name}:{ref}"

    @staticmethod
    def split_ref(ref: str) -> tuple:
        parts = str(ref).split("/")
        if len(parts) != 2 or parts[1] not in LAYERS:
            raise ValueError(
                f"Config ref must be '<dataset>/<layer>', got '{ref}'"
            )
        return parts[0], parts[1]


class FileConfigStore(ConfigStore):
    """YAML on disk. Seeds the database and runs the framework without one."""

    name = FILES

    def __init__(self, root: Optional[Path] = None) -> None:
        from utils.paths import configs_dir

        self.root = Path(root) if root else configs_dir()

    def load(self) -> Dict[str, "DatasetEntry"]:
        from config.discovery import ConfigFile, DatasetEntry, list_config_files, load_yaml

        entries: Dict[str, DatasetEntry] = {}
        for path in list_config_files(self.root):
            raw = load_yaml(path)
            metadata = raw.get("metadata") or {}
            dataset, layer = metadata.get("dataset"), metadata.get("layer")
            if not dataset or not layer:
                raise ValueError(
                    f"{path}: metadata.dataset and metadata.layer are required "
                    "(dataset identity must not be inferred from file names)"
                )
            relative = path.relative_to(self.root)
            group = relative.parts[0] if len(relative.parts) > 1 else "default"
            entry = entries.setdefault(dataset,
                                       DatasetEntry(dataset=dataset, group=group))
            if layer in entry.layers:
                raise ValueError(
                    f"Duplicate {layer} config for dataset '{dataset}': "
                    f"{entry.layers[layer].origin} and {path}"
                )
            entry.layers[layer] = ConfigFile(path=path, raw=raw, origin=str(path))
        return entries

    def refs(self) -> List[str]:
        return sorted(
            f"{dataset}/{layer}"
            for dataset, entry in self.load().items()
            for layer in entry.layers
        )

    def load_ref(self, ref: str) -> Dict[str, Any]:
        dataset, layer = self.split_ref(ref)
        entry = self.load().get(dataset)
        if entry is None or layer not in entry.layers:
            raise KeyError(f"No {layer} config for dataset '{dataset}' in {self.root}")
        return entry.layers[layer].raw

    def persist(self, dataset: str, layer: str, payload: Dict[str, Any],
                changes: List[str], updated_by: str = "runtime-override",
                group_name: Optional[str] = None) -> int:
        from config.persistence import persist_config

        # group_name is ignored: for files the directory decides the group.
        path = self._path_for(dataset, layer)
        return persist_config(path, payload, changes,
                             versions_root=self.root / "_versions")

    def _path_for(self, dataset: str, layer: str) -> Path:
        entry = self.load().get(dataset)
        if entry is None or layer not in entry.layers:
            raise KeyError(f"No {layer} config for dataset '{dataset}'")
        path = entry.layers[layer].path
        if path is None:
            raise ValueError(f"Config {dataset}/{layer} has no file to write")
        return path

    def origin_of(self, ref: str) -> str:
        dataset, layer = self.split_ref(ref)
        try:
            return str(self._path_for(dataset, layer))
        except Exception:
            return f"files:{ref}"

    def describe(self) -> str:
        return f"files:{self.root}"


class DatabaseConfigStore(ConfigStore):
    """config.dataset_config -- the source of truth."""

    name = DATABASE

    def __init__(self, engine=None) -> None:
        self._engine_override = engine

    @property
    def engine(self):
        if self._engine_override is not None:
            return self._engine_override
        from utils.db import etl_engine

        return etl_engine()

    def load(self) -> Dict[str, "DatasetEntry"]:
        from sqlalchemy import text

        from config.discovery import ConfigFile, DatasetEntry, expand_env

        entries: Dict[str, DatasetEntry] = {}
        with self.engine.begin() as conn:
            rows = conn.execute(text(
                "SELECT dataset, layer, version, group_name, payload "
                "FROM config.dataset_config WHERE is_active ORDER BY dataset, layer"
            )).fetchall()

        for row in rows:
            dataset, layer, version, group, payload = row
            raw = expand_env(_as_dict(payload))
            # The stored document is authoritative; keep version in sync with the row.
            raw.setdefault("metadata", {})["version"] = version
            entry = entries.setdefault(
                dataset, DatasetEntry(dataset=dataset, group=group or "default")
            )
            entry.layers[layer] = ConfigFile(
                path=None, raw=raw, origin=f"db://{dataset}/{layer}/v{version}"
            )
        if not entries:
            log.warning(
                "config.dataset_config holds no active rows -- seed it with "
                "`python scripts/import_configs.py`"
            )
        return entries

    def refs(self) -> List[str]:
        from sqlalchemy import text

        with self.engine.begin() as conn:
            rows = conn.execute(text(
                "SELECT dataset, layer FROM config.dataset_config "
                "WHERE is_active ORDER BY dataset, layer"
            )).fetchall()
        return [f"{dataset}/{layer}" for dataset, layer in rows]

    def load_ref(self, ref: str) -> Dict[str, Any]:
        from sqlalchemy import text

        from config.discovery import expand_env

        dataset, layer = self.split_ref(ref)
        with self.engine.begin() as conn:
            row = conn.execute(text(
                "SELECT version, payload FROM config.dataset_config "
                "WHERE dataset = :dataset AND layer = :layer AND is_active"
            ), {"dataset": dataset, "layer": layer}).fetchone()
        if row is None:
            raise KeyError(f"No active {layer} config for dataset '{dataset}'")
        version, payload = row
        raw = expand_env(_as_dict(payload))
        raw.setdefault("metadata", {})["version"] = version
        return raw

    def active_version(self, dataset: str, layer: str) -> Optional[int]:
        from sqlalchemy import text

        with self.engine.begin() as conn:
            return conn.execute(text(
                "SELECT version FROM config.dataset_config "
                "WHERE dataset = :dataset AND layer = :layer AND is_active"
            ), {"dataset": dataset, "layer": layer}).scalar()

    def load_raw_ref(self, ref: str) -> Optional[Dict[str, Any]]:
        """The stored document verbatim -- ${ENV_VAR} NOT expanded.

        The importer compares against this; comparing against the expanded form
        would make every document containing a placeholder look changed on every
        run.
        """
        from sqlalchemy import text

        dataset, layer = self.split_ref(ref)
        with self.engine.begin() as conn:
            row = conn.execute(text(
                "SELECT payload FROM config.dataset_config "
                "WHERE dataset = :dataset AND layer = :layer AND is_active"
            ), {"dataset": dataset, "layer": layer}).fetchone()
        return _as_dict(row[0]) if row else None

    def persist(self, dataset: str, layer: str, payload: Dict[str, Any],
                changes: List[str], updated_by: str = "runtime-override",
                group_name: Optional[str] = None) -> int:
        """Insert the next version and flip the active pointer, atomically."""
        from sqlalchemy import text

        document = dict(payload)
        metadata = dict(document.get("metadata") or {})

        with self.engine.begin() as conn:
            current = conn.execute(text(
                "SELECT COALESCE(MAX(version), 0) FROM config.dataset_config "
                "WHERE dataset = :dataset AND layer = :layer"
            ), {"dataset": dataset, "layer": layer}).scalar() or 0
            new_version = int(current) + 1
            # Keep the group across versions unless the caller states one.
            inherited_group = conn.execute(text(
                "SELECT group_name FROM config.dataset_config "
                "WHERE dataset = :dataset AND layer = :layer "
                "ORDER BY version DESC LIMIT 1"
            ), {"dataset": dataset, "layer": layer}).scalar()
            metadata["version"] = new_version
            document["metadata"] = metadata

            conn.execute(text(
                "UPDATE config.dataset_config SET is_active = false "
                "WHERE dataset = :dataset AND layer = :layer AND is_active"
            ), {"dataset": dataset, "layer": layer})
            conn.execute(text(
                "INSERT INTO config.dataset_config "
                "(dataset, layer, version, group_name, payload, is_active, "
                " updated_by, updated_at, note) "
                "VALUES (:dataset, :layer, :version, :group_name, "
                "CAST(:payload AS jsonb), true, :updated_by, :updated_at, :note)"
            ), {
                "dataset": dataset,
                "layer": layer,
                "version": new_version,
                "group_name": group_name or inherited_group or "default",
                "payload": json.dumps(document, default=str),
                "updated_by": updated_by,
                "updated_at": datetime.now(timezone.utc),
                "note": "; ".join(changes) or None,
            })

        log.info("Persisted %s/%s config v%s -> v%s in the database (%s)",
                 dataset, layer, current, new_version, "; ".join(changes) or "n/a")
        return new_version

    def history(self, dataset: str, layer: Optional[str] = None) -> List[Dict[str, Any]]:
        from sqlalchemy import text

        sql = (
            "SELECT dataset, layer, version, is_active, updated_by, updated_at, note "
            "FROM config.dataset_config WHERE dataset = :dataset "
        )
        params: Dict[str, Any] = {"dataset": dataset}
        if layer:
            sql += "AND layer = :layer "
            params["layer"] = layer
        sql += "ORDER BY layer, version"
        with self.engine.begin() as conn:
            return [dict(row._mapping) for row in conn.execute(text(sql), params)]

    def describe(self) -> str:
        return "database:config.dataset_config"


def _as_dict(payload: Any) -> Dict[str, Any]:
    """psycopg2 returns jsonb as a dict; tolerate a text column too."""
    if isinstance(payload, dict):
        return payload
    return json.loads(payload)


def get_store(root: Optional[Path] = None, source: Optional[str] = None) -> ConfigStore:
    """Resolve the active store.

    Passing ``root`` always means files -- an explicit directory is an explicit
    request. Otherwise ``source`` or ETL_CONFIG_SOURCE decides.
    """
    if root is not None:
        return FileConfigStore(root)
    chosen = (source or configured_source()).strip().lower()
    if chosen == FILES:
        return FileConfigStore()
    return DatabaseConfigStore()
