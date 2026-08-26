"""Configuration stores.

Configuration lives in **Airflow Variables** -- Admin -> Variables is the edit
surface, and the Airflow metadata database is the only place it is stored:

    etl_client__<client>                              the DAG manifest
    etl_config__<client>__<dataset>__<staging|base>   a dataset document
    etl_template__<name>__v<N>                        a versioned template
    etl_function__[<client>__]<key>                   transformation source
    etl_*_index                                       listing, readable in a task

Identity is **(client, dataset, layer)**: two clients may both have an
``employees`` dataset, and they must not collide.

Both stores are hidden behind one interface so discovery, the resolver and the
engine are unaware of where a config came from:

    ConfigStore
    ├── VariableConfigStore   (Airflow Variables -- ETL_CONFIG_SOURCE=variables)
    └── FileConfigStore       (configs/**.yaml   -- ETL_CONFIG_SOURCE=files)

History and attribution come from Airflow's own audit log: every Variable edit is
recorded in the ``log`` table with the user, the timestamp and the full submitted
value. There is deliberately no second version table.
"""
from __future__ import annotations

import os
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import yaml

from config.client import (
    CLIENT_INDEX_VARIABLE,
    CLIENT_PREFIX,
    ClientConfig,
    client_variable_key,
    parse_client_key,
)
from config.models import DatasetConfig
from utils.logging import get_logger

log = get_logger("config.store")

VARIABLES = "variables"
FILES = "files"
LAYERS = ("staging", "base")

CONFIG_PREFIX = os.environ.get("ETL_CONFIG_VARIABLE_PREFIX", "etl_config__")
CONFIG_INDEX_VARIABLE = "etl_config_index"
TEMPLATE_PREFIX = os.environ.get("ETL_TEMPLATE_VARIABLE_PREFIX", "etl_template__")
TEMPLATE_INDEX_VARIABLE = "etl_template_index"

CLIENT_FILE = "client.yaml"
TEMPLATE_DIR = ("_shared", "templates")


def configured_source() -> str:
    """Active store name. Airflow Variables are the default -- the source of truth."""
    source = (os.environ.get("ETL_CONFIG_SOURCE") or VARIABLES).strip().lower()
    if source not in (VARIABLES, FILES):
        raise ValueError(
            f"ETL_CONFIG_SOURCE must be '{VARIABLES}' or '{FILES}', got '{source}'"
        )
    return source


# ---------------------------------------------------------------------------
# key helpers
# ---------------------------------------------------------------------------
def variable_key(client: str, dataset: str, layer: str) -> str:
    return f"{CONFIG_PREFIX}{client}__{dataset}__{layer}"


def parse_variable_key(key: str) -> Optional[Tuple[str, str, str]]:
    """'etl_config__hr__employees__staging' -> ('hr', 'employees', 'staging')."""
    if not key.startswith(CONFIG_PREFIX):
        return None
    parts = key[len(CONFIG_PREFIX):].split("__")
    if len(parts) < 3 or parts[-1] not in LAYERS:
        return None
    client, dataset, layer = parts[0], "__".join(parts[1:-1]), parts[-1]
    return (client, dataset, layer) if client and dataset else None


def template_variable_key(name: str, version: int) -> str:
    return f"{TEMPLATE_PREFIX}{name}__v{version}"


def parse_template_key(key: str) -> Optional[Tuple[str, int]]:
    """'etl_template__employee_like__v3' -> ('employee_like', 3)."""
    if not key.startswith(TEMPLATE_PREFIX):
        return None
    name, _, version = key[len(TEMPLATE_PREFIX):].rpartition("__v")
    if not name or not version.isdigit():
        return None
    return name, int(version)


def parse_document(key: str, raw: Any) -> Dict[str, Any]:
    """Parse a Variable value. YAML is a superset of JSON, so both work."""
    if isinstance(raw, dict):
        return raw
    try:
        parsed = yaml.safe_load(raw)
    except yaml.YAMLError as exc:
        raise ValueError(f"Variable '{key}' is not valid YAML/JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ValueError(
            f"Variable '{key}' must hold a mapping, got {type(parsed).__name__}"
        )
    return parsed


def dump_document(document: Dict[str, Any]) -> str:
    return yaml.safe_dump(document, sort_keys=False, allow_unicode=True, width=100)


# ---------------------------------------------------------------------------
# interface
# ---------------------------------------------------------------------------
class ConfigStore(ABC):
    """Read and write client manifests, dataset documents and templates."""

    name: str = ""

    # -- clients ----------------------------------------------------------
    @abstractmethod
    def clients(self) -> List[str]:
        """Every client that has a manifest."""

    @abstractmethod
    def load_client_raw(self, client: str) -> Optional[Dict[str, Any]]:
        """The manifest document, or None."""

    def load_client(self, client: str) -> ClientConfig:
        raw = self.load_client_raw(client)
        if raw is None:
            raise KeyError(f"No manifest for client '{client}'")
        try:
            return ClientConfig.model_validate(raw)
        except Exception as exc:
            raise ValueError(f"Invalid manifest for client '{client}': {exc}") from exc

    # -- dataset documents -------------------------------------------------
    @abstractmethod
    def refs(self, client: Optional[str] = None) -> List[str]:
        """'<client>/<dataset>/<layer>' for every stored document."""

    @abstractmethod
    def load_raw_ref(self, ref: str) -> Optional[Dict[str, Any]]:
        """The authored document, ${ENV_VAR} NOT expanded."""

    @abstractmethod
    def persist(self, client: str, dataset: str, layer: str,
                payload: Dict[str, Any], changes: List[str],
                updated_by: str = "runtime-override") -> int:
        """Store ``payload`` and return its metadata.version."""

    # -- templates ---------------------------------------------------------
    @abstractmethod
    def template_versions(self) -> Dict[str, List[int]]:
        """name -> sorted versions."""

    @abstractmethod
    def load_template(self, name: str, version: Optional[int] = None) -> Dict[str, Any]:
        """A template document; the newest version when ``version`` is None."""

    # -- shared ------------------------------------------------------------
    def load_ref(self, ref: str) -> Dict[str, Any]:
        from config.discovery import expand_env

        document = self.load_raw_ref(ref)
        if document is None:
            raise KeyError(f"No configuration for '{ref}'")
        return expand_env(document)

    def load(self, client: Optional[str] = None) -> Dict[str, "DatasetEntry"]:
        """Dataset entries, keyed by dataset name when a client is given."""
        from config.discovery import ConfigFile, DatasetEntry

        entries: Dict[str, DatasetEntry] = {}
        for ref in self.refs(client):
            ref_client, dataset, layer = self.split_ref(ref)
            # Resolved, so every consumer sees a complete document. Resolution is
            # idempotent: a resolved document no longer declares `extends`.
            raw = self.resolved_ref(ref)
            metadata = raw.get("metadata") or {}
            if (metadata.get("client") != ref_client
                    or metadata.get("dataset") != dataset
                    or metadata.get("layer") != layer):
                raise ValueError(
                    f"{self.origin_of(ref)} declares client="
                    f"{metadata.get('client')!r} dataset={metadata.get('dataset')!r} "
                    f"layer={metadata.get('layer')!r}, which does not match its "
                    "location. Identity must come from the document."
                )
            key = dataset if client else f"{ref_client}/{dataset}"
            entry = entries.setdefault(
                key, DatasetEntry(dataset=dataset, client=ref_client)
            )
            entry.layers[layer] = ConfigFile(
                path=None, raw=raw, origin=self.origin_of(ref)
            )
        return entries

    def resolved_ref(self, ref: str) -> Dict[str, Any]:
        """The document with any template applied -- what the engine executes.

        A template-based document is incomplete on its own, so everything that
        validates or inspects a config must go through here rather than reading
        the authored form.
        """
        from config.templates import resolve_document

        return resolve_document(self.load_ref(ref), self, [])

    def validate_ref(self, ref: str) -> DatasetConfig:
        try:
            return DatasetConfig.model_validate(self.resolved_ref(ref))
        except Exception as exc:
            raise ValueError(
                f"Invalid configuration {self.origin_of(ref)}: {exc}") from exc

    def describe(self) -> str:
        return self.name

    def origin_of(self, ref: str) -> str:
        return f"{self.name}:{ref}"

    @staticmethod
    def split_ref(ref: str) -> Tuple[str, str, str]:
        parts = str(ref).split("/")
        if len(parts) != 3 or parts[2] not in LAYERS:
            raise ValueError(
                f"Config ref must be '<client>/<dataset>/<layer>', got '{ref}'"
            )
        return parts[0], parts[1], parts[2]


# ---------------------------------------------------------------------------
# files
# ---------------------------------------------------------------------------
class FileConfigStore(ConfigStore):
    """YAML on disk: the seed for the Variables, and the offline fallback.

        configs/<client>/client.yaml
        configs/<client>/<layer>/<dataset>.yaml
        configs/_shared/templates/<name>.yaml
    """

    name = FILES

    def __init__(self, root: Optional[Path] = None) -> None:
        from utils.paths import configs_dir

        self.root = Path(root) if root else configs_dir()

    # -- clients ----------------------------------------------------------
    def clients(self) -> List[str]:
        return sorted(
            path.parent.name
            for path in self.root.glob(f"*/{CLIENT_FILE}")
            if not path.parent.name.startswith("_")
        )

    def load_client_raw(self, client: str) -> Optional[Dict[str, Any]]:
        from config.discovery import load_yaml

        path = self.root / client / CLIENT_FILE
        return load_yaml(path, expand=False) if path.exists() else None

    # -- dataset documents ------------------------------------------------
    def _dataset_paths(self, client: Optional[str] = None) -> List[Path]:
        return sorted(
            path for path in self.root.glob(f"{client or '*'}/*/*.y*ml")
            if path.parent.name in LAYERS
            and not path.relative_to(self.root).parts[0].startswith("_")
        )

    def refs(self, client: Optional[str] = None) -> List[str]:
        """Refs come from the *location* -- the directory is the client.

        Metadata must then agree with it (checked in ConfigStore.load), so a
        document cannot quietly claim to belong to another client.
        """
        from config.discovery import load_yaml

        found = []
        for path in self._dataset_paths(client):
            directory_client = path.relative_to(self.root).parts[0]
            metadata = load_yaml(path, expand=False).get("metadata") or {}
            found.append(f"{directory_client}/{metadata.get('dataset', path.stem)}/"
                         f"{path.parent.name}")
        return sorted(set(found))

    def _path_for(self, ref: str) -> Optional[Path]:
        from config.discovery import load_yaml

        client, dataset, layer = self.split_ref(ref)
        direct = self.root / client / layer / f"{dataset}.yaml"
        if direct.exists():
            return direct
        for path in self._dataset_paths(client):
            metadata = load_yaml(path, expand=False).get("metadata") or {}
            if metadata.get("dataset") == dataset and path.parent.name == layer:
                return path
        return None

    def load_raw_ref(self, ref: str) -> Optional[Dict[str, Any]]:
        from config.discovery import load_yaml

        path = self._path_for(ref)
        return load_yaml(path, expand=False) if path else None

    def persist(self, client: str, dataset: str, layer: str,
                payload: Dict[str, Any], changes: List[str],
                updated_by: str = "runtime-override") -> int:
        from config.persistence import persist_config

        path = self._path_for(f"{client}/{dataset}/{layer}")
        if path is None:
            raise KeyError(f"No file for {client}/{dataset}/{layer}")
        return persist_config(path, payload, changes,
                              versions_root=self.root / "_versions")

    # -- templates ---------------------------------------------------------
    def _template_dir(self) -> Path:
        return self.root.joinpath(*TEMPLATE_DIR)

    def template_versions(self) -> Dict[str, List[int]]:
        from config.discovery import load_yaml

        versions: Dict[str, List[int]] = {}
        directory = self._template_dir()
        if not directory.exists():
            return versions
        for path in sorted(directory.glob("*.y*ml")):
            raw = load_yaml(path, expand=False)
            version = int((raw.get("template") or {}).get("version", 1))
            versions.setdefault(path.stem, []).append(version)
        return {name: sorted(v) for name, v in versions.items()}

    def load_template(self, name: str, version: Optional[int] = None) -> Dict[str, Any]:
        from config.discovery import load_yaml

        for suffix in (".yaml", ".yml"):
            path = self._template_dir() / f"{name}{suffix}"
            if path.exists():
                raw = load_yaml(path, expand=False)
                actual = int((raw.get("template") or {}).get("version", 1))
                if version is not None and version != actual:
                    raise KeyError(
                        f"Template '{name}' on disk is v{actual}, not v{version}. "
                        "File mode keeps a single version per template."
                    )
                return raw
        raise KeyError(f"No template '{name}' in {self._template_dir()}")

    def origin_of(self, ref: str) -> str:
        path = self._path_for(ref)
        return str(path) if path else f"files:{ref}"

    def describe(self) -> str:
        return f"files:{self.root}"


# ---------------------------------------------------------------------------
# Airflow Variables
# ---------------------------------------------------------------------------
class VariableConfigStore(ConfigStore):
    """Airflow Variables -- the source of truth, edited in Admin -> Variables."""

    name = VARIABLES

    # -- raw variable access ----------------------------------------------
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
        raise RuntimeError(
            f"Could not write Airflow Variable '{key}': {'; '.join(errors)}"
        )

    @staticmethod
    def _delete(key: str) -> bool:
        try:
            from airflow.models import Variable as ModelVariable

            return bool(ModelVariable.delete(key))
        except Exception as exc:
            log.warning("Could not delete Variable '%s': %s", key, exc)
            return False

    @staticmethod
    def _scan(prefix: str) -> Optional[List[str]]:
        """Keys from the metadata DB, or None where that is not permitted.

        Available at DAG-parse time and from the CLI. **Not** inside a task:
        Airflow 3 keeps task code away from the metadata database, which is why
        the index Variables exist.
        """
        try:
            from airflow.models import Variable as ModelVariable
            from airflow.settings import Session

            session = Session()
            try:
                rows = session.query(ModelVariable.key).all()
            finally:
                session.close()
            return sorted(key for (key,) in rows if key.startswith(prefix))
        except Exception as exc:
            log.debug("Cannot list Variables from the metastore: %s", exc)
            return None

    def _read_index(self, variable: str) -> List[str]:
        """Entries recorded in an index Variable (a single-key mapping of a list)."""
        raw = self._read(variable)
        if not raw:
            return []
        parsed = raw if isinstance(raw, (dict, list)) else yaml.safe_load(raw)
        if isinstance(parsed, dict):
            values: List[Any] = []
            for item in parsed.values():
                if isinstance(item, list):
                    values.extend(item)
            parsed = values
        return sorted({str(item) for item in (parsed or [])})

    def _write_index(self, variable: str, label: str, values: List[str]) -> None:
        self._write(variable,
                    yaml.safe_dump({label: sorted(set(values))}, sort_keys=False))
        log.info("Updated '%s' with %d entr(ies)", variable, len(set(values)))

    def _listing(self, prefix: str, index_variable: str, label: str,
                 to_key, to_value) -> List[str]:
        """Index-first listing that self-heals whenever a scan is possible."""
        scanned = self._scan(prefix)
        indexed = sorted({to_key(entry) for entry in self._read_index(index_variable)})
        if scanned is None:
            if not indexed:
                log.warning(
                    "Cannot list '%s*' here and '%s' is empty. Run "
                    "scripts/import_configs.py to rebuild it.", prefix, index_variable)
            return indexed
        if sorted(scanned) != indexed:
            log.info("Index '%s' is stale (%d vs %d present); refreshing",
                     index_variable, len(indexed), len(scanned))
            try:
                self._write_index(index_variable, label,
                                  [to_value(key) for key in scanned])
            except Exception as exc:
                log.warning("Could not refresh '%s': %s", index_variable, exc)
        return scanned

    # -- clients ----------------------------------------------------------
    def clients(self) -> List[str]:
        keys = self._listing(
            CLIENT_PREFIX, CLIENT_INDEX_VARIABLE, "clients",
            to_key=lambda v: v if v.startswith(CLIENT_PREFIX) else client_variable_key(v),
            to_value=lambda k: parse_client_key(k) or k,
        )
        return sorted({parse_client_key(key) or key for key in keys})

    def load_client_raw(self, client: str) -> Optional[Dict[str, Any]]:
        key = client_variable_key(client)
        raw = self._read(key)
        return parse_document(key, raw) if raw not in (None, "") else None

    def persist_client(self, config: Dict[str, Any],
                       updated_by: str = "import") -> None:
        client = config["client"]
        self._write(client_variable_key(client), dump_document(config))
        self._write_index(CLIENT_INDEX_VARIABLE, "clients",
                          sorted(set(self.clients()) | {client}))
        log.info("Wrote manifest for client '%s' by %s", client, updated_by)

    # -- dataset documents ------------------------------------------------
    def refs(self, client: Optional[str] = None) -> List[str]:
        keys = self._listing(
            CONFIG_PREFIX, CONFIG_INDEX_VARIABLE, "configs",
            to_key=lambda v: v if v.startswith(CONFIG_PREFIX)
            else variable_key(*v.split("/")),
            to_value=lambda k: "/".join(parse_variable_key(k) or (k,)),
        )
        found = []
        for key in keys:
            parsed = parse_variable_key(key)
            if parsed is None:
                log.warning("Ignoring Variable '%s': expected "
                            "%s<client>__<dataset>__<layer>", key, CONFIG_PREFIX)
                continue
            if client and parsed[0] != client:
                continue
            found.append("/".join(parsed))
        return sorted(found)

    def load_raw_ref(self, ref: str) -> Optional[Dict[str, Any]]:
        key = variable_key(*self.split_ref(ref))
        raw = self._read(key)
        return parse_document(key, raw) if raw not in (None, "") else None

    def persist(self, client: str, dataset: str, layer: str,
                payload: Dict[str, Any], changes: List[str],
                updated_by: str = "runtime-override") -> int:
        """Write the document back, bumping metadata.version.

        Airflow records the edit in its audit log (who, when, full value), so this
        is the whole history mechanism -- there is no separate version table.
        """
        import copy

        document = copy.deepcopy(payload)
        metadata = dict(document.get("metadata") or {})
        version = int(metadata.get("version", 1)) + 1
        metadata["version"] = version
        document["metadata"] = metadata

        key = variable_key(client, dataset, layer)
        self._write(key, dump_document(document))
        ref = f"{client}/{dataset}/{layer}"
        if ref not in self._read_index(CONFIG_INDEX_VARIABLE):
            try:
                self._write_index(CONFIG_INDEX_VARIABLE, "configs",
                                  sorted(set(self.refs()) | {ref}))
            except Exception as exc:
                log.warning("Could not index '%s': %s", key, exc)
        log.info("Wrote Variable '%s' as v%s by %s (%s)",
                 key, version, updated_by, "; ".join(changes) or "n/a")
        return version

    def delete_ref(self, ref: str) -> bool:
        return self._delete(variable_key(*self.split_ref(ref)))

    # -- templates ---------------------------------------------------------
    def template_versions(self) -> Dict[str, List[int]]:
        keys = self._listing(
            TEMPLATE_PREFIX, TEMPLATE_INDEX_VARIABLE, "templates",
            to_key=lambda v: v if v.startswith(TEMPLATE_PREFIX)
            else f"{TEMPLATE_PREFIX}{v}",
            to_value=lambda k: k[len(TEMPLATE_PREFIX):],
        )
        versions: Dict[str, List[int]] = {}
        for key in keys:
            parsed = parse_template_key(key)
            if parsed:
                versions.setdefault(parsed[0], []).append(parsed[1])
        return {name: sorted(v) for name, v in versions.items()}

    def load_template(self, name: str, version: Optional[int] = None) -> Dict[str, Any]:
        if version is None:
            available = self.template_versions().get(name)
            if not available:
                raise KeyError(
                    f"No template '{name}'. Known: {sorted(self.template_versions())}"
                )
            version = available[-1]
        key = template_variable_key(name, version)
        raw = self._read(key)
        if raw in (None, ""):
            raise KeyError(
                f"No template '{name}' v{version} (Variable '{key}' is not set)"
            )
        return parse_document(key, raw)

    def persist_template(self, name: str, version: int,
                         document: Dict[str, Any]) -> None:
        self._write(template_variable_key(name, version), dump_document(document))
        known = self.template_versions()
        known.setdefault(name, [])
        if version not in known[name]:
            known[name].append(version)
        self._write_index(
            TEMPLATE_INDEX_VARIABLE, "templates",
            [f"{n}__v{v}" for n, versions in known.items() for v in sorted(versions)],
        )
        log.info("Wrote template '%s' v%s", name, version)

    def origin_of(self, ref: str) -> str:
        return f"variable://{variable_key(*self.split_ref(ref))}"

    def describe(self) -> str:
        return f"airflow-variables:{CONFIG_PREFIX}*"


def get_store(root: Optional[Path] = None,
              source: Optional[str] = None) -> ConfigStore:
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
