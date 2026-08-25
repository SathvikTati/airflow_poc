"""Dynamic configuration discovery.

Every ``*.yaml`` under the configs directory is loaded and indexed by the
``metadata.dataset`` / ``metadata.layer`` values *inside the file* -- not by its
path. That satisfies design constraint 3 (datasets are discovered from
configuration) and makes both documented layouts work:

    configs/<group>/staging/<dataset>.yaml     (POC layout, section 29)
    configs/<dataset>/staging.yaml             (section 5)

Dropping a new pair of files in either shape makes the dataset available to the
generic DAG with no code change.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import yaml

from config.models import DatasetConfig
from utils.logging import get_logger
from utils.paths import apply_env_defaults, configs_dir

log = get_logger("discovery")

_SKIP_DIR_NAMES = {"_versions", "__pycache__"}

# Datasets that do not declare metadata.seq_id share this wave. It is also the
# value the shipped configs use for their independent datasets, so a newly added
# config with no ordering metadata joins that wave and runs in parallel with them
# rather than being serialised after everything else.
DEFAULT_SEQ_ID = 100


def expand_env(value: Any) -> Any:
    """Expand ${ENV_VAR} in every string value of a config document.

    Applied on load, never on store, so the same document works in every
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
    needs, so a document stored in the database stays portable across
    environments.
    """
    apply_env_defaults()
    with open(path, "r", encoding="utf-8") as handle:
        raw = yaml.safe_load(handle) or {}
    if not isinstance(raw, dict):
        raise ValueError(f"{path}: top-level YAML must be a mapping")
    return expand_env(raw) if expand else raw


def list_config_files(root: Optional[Path] = None) -> List[Path]:
    root = Path(root) if root else configs_dir()
    if not root.exists():
        raise FileNotFoundError(f"Configs directory not found: {root}")
    files = [
        path
        for path in sorted(root.rglob("*.y*ml"))
        if not _SKIP_DIR_NAMES.intersection(path.relative_to(root).parts)
    ]
    return files


def validate_config_ref(ref: str, source: Optional[str] = None) -> DatasetConfig:
    """Validate one '<dataset>/<layer>' document from the active store."""
    from config.store import get_store

    return get_store(source=source).validate_ref(ref)


def validate_config_file(path: Path) -> DatasetConfig:
    """Load + Pydantic-validate a single config file (used by the DAG's mapped task)."""
    raw = load_yaml(Path(path))
    try:
        return DatasetConfig.model_validate(raw)
    except Exception as exc:
        raise ValueError(f"Invalid configuration {path}: {exc}") from exc


@dataclass
class ConfigFile:
    """One configuration document, from a file or from the database."""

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
    """All layers belonging to one logical dataset."""

    dataset: str
    group: str
    layers: Dict[str, ConfigFile] = field(default_factory=dict)

    @property
    def staging(self) -> Optional[ConfigFile]:
        return self.layers.get("staging")

    @property
    def base(self) -> Optional[ConfigFile]:
        return self.layers.get("base")

    def config_versions(self) -> Dict[str, int]:
        return {layer: cfg.version for layer, cfg in sorted(self.layers.items())}

    @property
    def seq_id(self) -> int:
        """Execution wave. Declared in either layer; both must agree."""
        declared = {
            cfg.raw.get("metadata", {}).get("seq_id")
            for cfg in self.layers.values()
        } - {None}
        if len(declared) > 1:
            raise ValueError(
                f"Dataset '{self.dataset}' declares conflicting metadata.seq_id "
                f"values {sorted(declared)}; keep them consistent across layers"
            )
        return int(next(iter(declared))) if declared else DEFAULT_SEQ_ID

    @property
    def depends_on(self) -> List[str]:
        """Union of the prerequisites declared by this dataset's layers."""
        ordered: List[str] = []
        for layer in ("staging", "base"):
            config = self.layers.get(layer)
            if config is None:
                continue
            for name in config.raw.get("metadata", {}).get("depends_on") or []:
                if name not in ordered:
                    ordered.append(name)
        return ordered


def discover_datasets(root: Optional[Path] = None,
                      source: Optional[str] = None) -> Dict[str, DatasetEntry]:
    """Map dataset name -> DatasetEntry from the active configuration store.

    Passing ``root`` reads YAML from that directory; otherwise the store is
    chosen by ETL_CONFIG_SOURCE (database by default).
    """
    from config.store import get_store

    store = get_store(root=root, source=source)
    entries = store.load()

    for dataset, entry in entries.items():
        if "staging" not in entry.layers:
            raise ValueError(f"Dataset '{dataset}' has no staging configuration")
        if "base" not in entry.layers:
            log.warning("Dataset '%s' has no base configuration; base step will be skipped",
                        dataset)

    ordered = dict(sorted(entries.items()))
    # Non-strict: log a broken dependency graph but still return every dataset, so
    # one bad depends_on cannot stop the whole DAG from being built.
    execution_waves(ordered)
    log.info("Discovered %d dataset(s) from %s: %s",
             len(ordered), store.describe(), ", ".join(ordered) or "-")
    return ordered


def config_source_name() -> str:
    """Human-readable name of the active configuration store."""
    from config.store import get_store

    return get_store().describe()


def dataset_names(root: Optional[Path] = None) -> List[str]:
    """Cheap parse-time listing used by the DAG to build its task groups."""
    return sorted(discover_datasets(root).keys())


def execution_waves(entries: Dict[str, DatasetEntry],
                    strict: bool = False) -> List[List[str]]:
    """Order datasets into waves that respect seq_id and depends_on.

    Wave semantics: everything in wave *i* finishes before wave *i+1* starts, and
    datasets inside one wave are independent, so they run in parallel. Datasets
    that declare neither seq_id nor depends_on all land in a single wave.

    ``strict=True`` raises on a broken graph -- an unknown dependency, a cycle, or
    a dependency sitting in a later seq_id wave. ``strict=False`` (the default,
    used at DAG parse time) logs the problem and drops the offending edge, so one
    bad depends_on cannot stop every other dataset from being scheduled. The DAG's
    validate_dependencies task runs the strict check and fails the run instead.
    """
    def problem(message: str) -> None:
        if strict:
            raise ValueError(message)
        log.error("%s -- ignoring this dependency", message)

    known = set(entries)
    edges: Dict[str, List[str]] = {}
    for name, entry in entries.items():
        usable = []
        for dependency in entry.depends_on:
            if dependency not in known:
                problem(
                    f"Dataset '{name}' depends_on unknown dataset '{dependency}' "
                    f"(discovered: {sorted(known)})"
                )
                continue
            if entries[dependency].seq_id > entry.seq_id:
                problem(
                    f"Dataset '{name}' (seq_id={entry.seq_id}) depends_on "
                    f"'{dependency}' (seq_id={entries[dependency].seq_id}), which "
                    "would run later; lower the dependency's seq_id"
                )
                continue
            usable.append(dependency)
        edges[name] = usable

    remaining = dict(entries)
    done: set = set()
    waves: List[List[str]] = []

    while remaining:
        # the lowest seq_id still pending -- a higher wave may not start early
        current_seq = min(entry.seq_id for entry in remaining.values())
        in_wave = [name for name, entry in remaining.items()
                   if entry.seq_id == current_seq]
        ready = sorted(
            name for name in in_wave
            if all(dependency in done for dependency in edges[name])
        )
        if not ready:
            blocked = {
                name: [d for d in edges[name] if d not in done] for name in in_wave
            }
            problem(f"Circular or unsatisfiable depends_on among datasets: {blocked}")
            # Non-strict: break the cycle so the remaining datasets still schedule.
            ready = sorted(in_wave)
            for name in ready:
                edges[name] = []
        waves.append(ready)
        done.update(ready)
        for name in ready:
            remaining.pop(name)

    log.info("Execution waves: %s", waves)
    return waves


def seq_groups(entries: Dict[str, DatasetEntry]) -> List[Tuple[int, List[str]]]:
    """[(seq_id, [datasets])] ascending -- the coarse barriers between waves.

    Used by the DAG to order *waves*, while depends_on adds precise edges inside a
    wave. Datasets sharing a seq_id have no barrier between them.
    """
    grouped: Dict[int, List[str]] = {}
    for name, entry in entries.items():
        grouped.setdefault(entry.seq_id, []).append(name)
    return [(seq, sorted(names)) for seq, names in sorted(grouped.items())]


def dependency_map(entries: Dict[str, DatasetEntry]) -> Dict[str, List[str]]:
    """dataset -> explicit prerequisites (foreign-key parents)."""
    return {name: entry.depends_on for name, entry in entries.items()}


def expand_dependencies(selected: List[str], entries: Dict[str, DatasetEntry],
                        exclude: Optional[List[str]] = None) -> List[str]:
    """Pull the transitive depends_on parents of ``selected`` into the run.

    Opt-in (``datasets.with_dependencies``). Excluded datasets are never pulled
    back in -- exclude still wins.
    """
    excluded = set(exclude or [])
    resolved: set = set()
    queue = list(selected)
    while queue:
        name = queue.pop()
        if name in resolved or name not in entries:
            continue
        resolved.add(name)
        for dependency in entries[name].depends_on:
            if dependency not in resolved and dependency not in excluded:
                queue.append(dependency)
            elif dependency in excluded:
                log.warning(
                    "Dataset '%s' depends_on '%s', which is excluded; running "
                    "without it", name, dependency,
                )
    added = sorted(resolved - set(selected))
    if added:
        log.info("Dependency expansion added: %s", added)
    return [name for name in entries if name in resolved]


def validate_dependencies(entries: Dict[str, DatasetEntry]) -> List[List[str]]:
    """Strict graph check -- raises on unknown dependencies, cycles and clashes."""
    return execution_waves(entries, strict=True)
