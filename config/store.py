"""Configuration stores.

Configuration lives in **Airflow Variables** -- Admin -> Variables is the edit
surface, and the Airflow metadata database is the only place it is stored:

    etl_config__<dataset>__<staging|base>   =  the config document (YAML or JSON)

Both stores are hidden behind one interface so discovery, the resolver and the
engine are unaware of where a config came from:

    ConfigStore
    ├── VariableConfigStore   (Airflow Variables -- ETL_CONFIG_SOURCE=variables)
    └── FileConfigStore       (configs/**.yaml   -- ETL_CONFIG_SOURCE=files)

Which one is active is explicit: the ETL_CONFIG_SOURCE environment variable, or
passing a directory to discover_datasets()/ConfigResolver (which always means
files). Every entry point logs the store it used, because "which config was
live?" must never be a guess.

History and attribution come from Airflow's own audit log: every Variable edit is
recorded in the ``log`` table with the user, the timestamp and the full submitted
value. There is deliberately no second version table.
"""
from __future__ import annotations

import os
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

from config.models import DatasetConfig
from utils.logging import get_logger

log = get_logger("config.store")

VARIABLES = "variables"
FILES = "files"
LAYERS = ("staging", "base")

# Airflow Variable key prefix for config documents.
CONFIG_PREFIX = os.environ.get("ETL_CONFIG_VARIABLE_PREFIX", "etl_config__")
# Optional fallback index for deployments where listing Variables is not possible.
CONFIG_INDEX_VARIABLE = "etl_config_index"


def configured_source() -> str:
    """Active store name. Airflow Variables are the default -- the source of truth."""
    source = (os.environ.get("ETL_CONFIG_SOURCE") or VARIABLES).strip().lower()
    if source not in (VARIABLES, FILES):
        raise ValueError(
            f"ETL_CONFIG_SOURCE must be '{VARIABLES}' or '{FILES}', got '{source}'"
        )
    return source


def variable_key(dataset: str, layer: str) -> str:
    return f"{CONFIG_PREFIX}{dataset}__{layer}"


def parse_variable_key(key: str) -> Optional[tuple]:
    """'etl_config__employees__staging' -> ('employees', 'staging')."""
    if not key.startswith(CONFIG_PREFIX):
        return None
    remainder = key[len(CONFIG_PREFIX):]
    if "__" not in remainder:
        return None
    dataset, layer = remainder.rsplit("__", 1)
    if layer not in LAYERS or not dataset:
        return None
    return dataset, layer


def parse_document(key: str, raw: Any) -> Dict[str, Any]:
    """Parse a Variable value. YAML is a superset of JSON, so both work."""
    if isinstance(raw, dict):
        return raw
    try:
        parsed = yaml.safe_load(raw)
    except yaml.YAMLError as exc:
        raise ValueError(f"Variable '{key}' is not valid YAML/JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ValueError(f"Variable '{key}' must hold a mapping, got {type(parsed).__name__}")
    return parsed


class ConfigStore(ABC):
    """Read and write dataset configuration documents."""

    name: str = ""

    @abstractmethod
    def load(self) -> Dict[str, "DatasetEntry"]:
        """All documents, indexed by metadata.dataset."""

    @abstractmethod
    def refs(self) -> List[str]:
        """'<dataset>/<layer>' for every stored document."""

    @abstractmethod
    def load_ref(self, ref: str) -> Dict[str, Any]:
        """One document by ref, with ${ENV_VAR} expanded."""

    @abstractmethod
    def persist(self, dataset: str, layer: str, payload: Dict[str, Any],
                changes: List[str], updated_by: str = "runtime-override",
                group_name: Optional[str] = None) -> int:
        """Store ``payload`` and return its metadata.version."""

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
            raise ValueError(f"Config ref must be '<dataset>/<layer>', got '{ref}'")
        return parts[0], parts[1]


class FileConfigStore(ConfigStore):
    """YAML on disk. Seeds the Variables and runs the framework without Airflow."""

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
            group = metadata.get("group") or (
                relative.parts[0] if len(relative.parts) > 1 else "default")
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

    def load_raw_ref(self, ref: str) -> Optional[Dict[str, Any]]:
        """Unexpanded document -- what the importer compares against."""
        from config.discovery import load_yaml

        dataset, layer = self.split_ref(ref)
        entry = self.load().get(dataset)
        if entry is None or layer not in entry.layers:
            return None
        path = entry.layers[layer].path
        return load_yaml(path, expand=False) if path else entry.layers[layer].raw

    def persist(self, dataset: str, layer: str, payload: Dict[str, Any],
                changes: List[str], updated_by: str = "runtime-override",
                group_name: Optional[str] = None) -> int:
        from config.persistence import persist_config

        entry = self.load().get(dataset)
        if entry is None or layer not in entry.layers:
            raise KeyError(f"No {layer} config for dataset '{dataset}'")
        path = entry.layers[layer].path
        if path is None:
            raise ValueError(f"Config {dataset}/{layer} has no file to write")
        return persist_config(path, payload, changes,
                              versions_root=self.root / "_versions")

    def origin_of(self, ref: str) -> str:
        dataset, layer = self.split_ref(ref)
        entry = self.load().get(dataset)
        if entry and layer in entry.layers:
            return entry.layers[layer].origin
        return f"files:{ref}"

    def describe(self) -> str:
        return f"files:{self.root}"


class VariableConfigStore(ConfigStore):
    """Airflow Variables -- the source of truth, edited in Admin -> Variables."""

    name = VARIABLES

    # -- variable access ---------------------------------------------------
    @staticmethod
    def _read(key: str) -> Any:
        from config.runtime import _read_variable

        return _read_variable(key)

    @staticmethod
    def _write(key: str, value: str) -> None:
        """Set a Variable, preferring the task-context SDK over the metastore."""
        errors = []
        try:
            from airflow.sdk import Variable

            Variable.set(key=key, value=value)
            return
        except Exception as exc:
            errors.append(f"airflow.sdk: {type(exc).__name__}: {exc}")
        try:
            from airflow.models import Variable as ModelVariable

            ModelVariable.set(key=key, value=value)
            return
        except Exception as exc:
            errors.append(f"airflow.models: {type(exc).__name__}: {exc}")
        raise RuntimeError(f"Could not write Airflow Variable '{key}': {'; '.join(errors)}")

    @staticmethod
    def _delete(key: str) -> bool:
        try:
            from airflow.models import Variable as ModelVariable

            return bool(ModelVariable.delete(key))
        except Exception as exc:
            log.warning("Could not delete Variable '%s': %s", key, exc)
            return False

    def _scan_metastore(self) -> Optional[List[str]]:
        """Keys straight from the metadata DB, or None where that is not allowed.

        Available at DAG-parse time and from the CLI. **Not** available inside a
        task: Airflow 3 deliberately keeps task code away from the metadata
        database, which is why the index below exists.
        """
        try:
            from airflow.models import Variable as ModelVariable
            from airflow.settings import Session

            session = Session()
            try:
                rows = session.query(ModelVariable.key).all()
            finally:
                session.close()
            return sorted(key for (key,) in rows if key.startswith(CONFIG_PREFIX))
        except Exception as exc:
            log.debug("Cannot list Variables from the metastore: %s", exc)
            return None

    def _read_index(self) -> List[str]:
        """Keys from the index Variable -- readable from anywhere, including tasks."""
        raw = self._read(CONFIG_INDEX_VARIABLE)
        if not raw:
            return []
        parsed = raw if isinstance(raw, (dict, list)) else yaml.safe_load(raw)
        if isinstance(parsed, dict):
            parsed = parsed.get("configs") or []
        keys = []
        for ref in parsed or []:
            text = str(ref)
            if text.startswith(CONFIG_PREFIX):
                keys.append(text)
            elif "/" in text:
                keys.append(variable_key(*text.split("/", 1)))
        return sorted(set(keys))

    def write_index(self, keys: List[str]) -> None:
        refs = sorted(
            f"{parsed[0]}/{parsed[1]}"
            for parsed in (parse_variable_key(key) for key in keys) if parsed
        )
        self._write(CONFIG_INDEX_VARIABLE,
                    yaml.safe_dump({"configs": refs}, sort_keys=False))
        log.info("Updated '%s' with %d config ref(s)", CONFIG_INDEX_VARIABLE, len(refs))

    def list_keys(self) -> List[str]:
        """Every config Variable key.

        The index Variable is the portable source (a task can read it); a
        metastore scan is authoritative where it is permitted. When the scan
        works and disagrees with the index, the index is rewritten -- so a config
        created straight in Admin -> Variables is picked up automatically on the
        next DAG parse, with no extra step for whoever added it.
        """
        scanned = self._scan_metastore()
        indexed = self._read_index()
        if scanned is None:
            if not indexed:
                log.warning(
                    "Cannot list Variables here and '%s' is empty, so no datasets "
                    "were discovered. Run scripts/import_configs.py to rebuild it.",
                    CONFIG_INDEX_VARIABLE)
            return indexed
        if sorted(scanned) != sorted(indexed):
            log.info("Config index is stale (%d indexed vs %d present); refreshing",
                     len(indexed), len(scanned))
            try:
                self.write_index(scanned)
            except Exception as exc:
                log.warning("Could not refresh '%s': %s", CONFIG_INDEX_VARIABLE, exc)
        return scanned

    # -- ConfigStore -------------------------------------------------------
    def refs(self) -> List[str]:
        found = []
        for key in self.list_keys():
            parsed = parse_variable_key(key)
            if parsed is None:
                log.warning("Ignoring Variable '%s': expected "
                            "%s<dataset>__<staging|base>", key, CONFIG_PREFIX)
                continue
            found.append(f"{parsed[0]}/{parsed[1]}")
        return sorted(found)

    def load_raw_ref(self, ref: str) -> Optional[Dict[str, Any]]:
        dataset, layer = self.split_ref(ref)
        key = variable_key(dataset, layer)
        raw = self._read(key)
        if raw in (None, ""):
            return None
        return parse_document(key, raw)

    def load_ref(self, ref: str) -> Dict[str, Any]:
        from config.discovery import expand_env

        document = self.load_raw_ref(ref)
        if document is None:
            dataset, layer = self.split_ref(ref)
            raise KeyError(
                f"No Variable '{variable_key(dataset, layer)}' -- create it in "
                "Admin -> Variables, or seed it with scripts/import_configs.py"
            )
        return expand_env(document)

    def load(self) -> Dict[str, "DatasetEntry"]:
        from config.discovery import ConfigFile, DatasetEntry, expand_env

        entries: Dict[str, DatasetEntry] = {}
        for ref in self.refs():
            dataset, layer = self.split_ref(ref)
            document = self.load_raw_ref(ref)
            if document is None:
                continue
            raw = expand_env(document)
            metadata = raw.get("metadata") or {}
            # Identity still comes from inside the document, never from the key.
            if metadata.get("dataset") != dataset or metadata.get("layer") != layer:
                raise ValueError(
                    f"Variable '{variable_key(dataset, layer)}' declares "
                    f"dataset={metadata.get('dataset')!r} layer={metadata.get('layer')!r}, "
                    f"which does not match its key. Rename the Variable or fix metadata."
                )
            entry = entries.setdefault(
                dataset,
                DatasetEntry(dataset=dataset, group=metadata.get("group") or "default"),
            )
            entry.layers[layer] = ConfigFile(
                path=None, raw=raw,
                origin=f"variable://{variable_key(dataset, layer)}",
            )
        if not entries:
            log.warning(
                "No '%s*' Variables found -- seed them with "
                "`python scripts/import_configs.py`", CONFIG_PREFIX)
        return entries

    def persist(self, dataset: str, layer: str, payload: Dict[str, Any],
                changes: List[str], updated_by: str = "runtime-override",
                group_name: Optional[str] = None) -> int:
        """Write the document back to its Variable, bumping metadata.version.

        Airflow records the edit in its audit log (who, when, full value), so this
        is the whole history mechanism -- there is no separate version table.
        """
        import copy

        document = copy.deepcopy(payload)
        metadata = dict(document.get("metadata") or {})
        version = int(metadata.get("version", 1)) + 1
        metadata["version"] = version
        if group_name:
            metadata.setdefault("group", group_name)
        document["metadata"] = metadata

        key = variable_key(dataset, layer)
        body = yaml.safe_dump(document, sort_keys=False, allow_unicode=True, width=100)
        self._write(key, body)
        if key not in self._read_index():
            try:
                self.write_index(sorted(set(self._read_index()) | {key}))
            except Exception as exc:
                log.warning("Could not add '%s' to the config index: %s", key, exc)
        log.info("Wrote Variable '%s' as v%s by %s (%s)",
                 key, version, updated_by, "; ".join(changes) or "n/a")
        return version

    def delete_ref(self, ref: str) -> bool:
        dataset, layer = self.split_ref(ref)
        return self._delete(variable_key(dataset, layer))

    def origin_of(self, ref: str) -> str:
        dataset, layer = self.split_ref(ref)
        return f"variable://{variable_key(dataset, layer)}"

    def describe(self) -> str:
        return f"airflow-variables:{CONFIG_PREFIX}*"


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
    return VariableConfigStore()
