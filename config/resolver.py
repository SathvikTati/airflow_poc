"""The Config Resolver.

    Staging YAML + Base YAML + Runtime JSON  ->  Effective Configuration

The ETL engine only ever executes an ``EffectiveConfig``. Overrides marked
``persist: false`` (the default) live and die with a single run; overrides marked
``persist: true`` are written back as a new config version (transformations /
mappings) and, for schema changes, recorded so the loader can raise an Alembic
migration.
"""
from __future__ import annotations

import copy
from pathlib import Path
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field

from config.discovery import ConfigFile, DatasetEntry, discover_datasets
from config.models import DatasetConfig
from config.runtime import LayerOverride, RuntimeConfig, SchemaOverride, TransformationOverride
from config.store import ConfigStore, get_store
from config.templates import resolve_document
from utils.logging import get_logger

log = get_logger("resolver")


class SchemaChange(BaseModel):
    """A schema modification that must be applied to the physical database."""

    model_config = ConfigDict(extra="forbid")

    layer: str
    op: str  # add_column | drop_column | rename_column
    column: str
    dtype: Optional[str] = None
    new_name: Optional[str] = None

    def describe(self) -> str:
        if self.op == "add_column":
            return f"add {self.column} {self.dtype}"
        if self.op == "rename_column":
            return f"rename {self.column} -> {self.new_name}"
        return f"drop {self.column}"


class EffectiveConfig(BaseModel):
    """What the engine executes. Fully JSON-serialisable for Airflow XCom."""

    model_config = ConfigDict(extra="forbid")

    dataset: str
    client: str
    staging: DatasetConfig
    base: Optional[DatasetConfig] = None
    runtime_config: Dict[str, Any] = Field(default_factory=dict)
    applied_overrides: List[str] = Field(default_factory=list)
    # layer -> {column: dtype} that exist for this run only
    ephemeral_columns: Dict[str, Dict[str, str]] = Field(default_factory=dict)
    persistent_changes: List[SchemaChange] = Field(default_factory=list)
    config_versions: Dict[str, int] = Field(default_factory=dict)
    permanent_snapshot: Dict[str, Any] = Field(default_factory=dict)

    def layer(self, name: str) -> DatasetConfig:
        config = self.staging if name == "staging" else self.base
        if config is None:
            raise KeyError(f"Dataset '{self.dataset}' has no '{name}' configuration")
        return config

    def has_layer(self, name: str) -> bool:
        return name == "staging" or self.base is not None

    def ephemeral_for(self, layer: str) -> Dict[str, str]:
        return dict(self.ephemeral_columns.get(layer, {}))

    def changes_for(self, layer: str) -> List[SchemaChange]:
        return [change for change in self.persistent_changes if change.layer == layer]

    def to_dict(self) -> Dict[str, Any]:
        return self.model_dump(by_alias=True, mode="json")

    @classmethod
    def from_dict(cls, payload: Dict[str, Any]) -> "EffectiveConfig":
        return cls.model_validate(payload)

    def diff_summary(self) -> List[str]:
        """Human-readable, field-level proof that effective != permanent config."""
        lines: List[str] = []
        for layer in ("staging", "base"):
            if not self.has_layer(layer):
                continue
            permanent = self.permanent_snapshot.get(layer, {})
            effective = self.layer(layer).model_dump(by_alias=True, mode="json")

            lines.extend(_diff_keyed(
                f"{layer}.transformations", permanent.get("transformations") or [],
                effective.get("transformations") or [], key="field", value="operations",
            ))
            lines.extend(_diff_keyed(
                f"{layer}.mappings", permanent.get("mappings") or [],
                effective.get("mappings") or [], key="target_field",
            ))
            before = (permanent.get("data_extractor") or {})
            after = (effective.get("data_extractor") or {})
            for field_name in sorted(set(before) | set(after)):
                if before.get(field_name) != after.get(field_name):
                    lines.append(
                        f"{layer}.data_extractor.{field_name}: "
                        f"PERMANENT={before.get(field_name)!r} EFFECTIVE={after.get(field_name)!r}"
                    )
        return lines


class ConfigResolver:
    """Builds effective configurations from permanent YAML + runtime JSON."""

    def __init__(self, entries: Optional[Dict[str, DatasetEntry]] = None,
                 configs_root=None, store: Optional[ConfigStore] = None,
                 source: Optional[str] = None, client: Optional[str] = None) -> None:
        # An explicit directory means files; otherwise ETL_CONFIG_SOURCE decides
        # (Airflow Variables by default -- they are the source of truth).
        self.store = store or get_store(
            root=Path(configs_root) if configs_root else None, source=source
        )
        self.client = client
        self.entries = (
            entries if entries is not None else self.store.load(client)
        )

    @property
    def dataset_names(self) -> List[str]:
        return sorted(self.entries)

    def resolve(self, dataset: str, runtime: RuntimeConfig) -> EffectiveConfig:
        if dataset not in self.entries:
            raise KeyError(
                f"Unknown dataset '{dataset}'. Discovered: {self.dataset_names}"
            )
        entry = self.entries[dataset]
        dataset_override = runtime.override_for(dataset)

        trace: List[str] = []
        ephemeral: Dict[str, Dict[str, str]] = {}
        persistent: List[SchemaChange] = []
        resolved: Dict[str, DatasetConfig] = {}
        snapshot: Dict[str, Any] = {}
        versions: Dict[str, int] = {}

        for layer, config_file in entry.layers.items():
            # Templates first: the resolved document is what "permanent" means, so
            # the diff below shows runtime overrides rather than template noise.
            template_trace: List[str] = []
            permanent_raw = resolve_document(
                copy.deepcopy(config_file.raw), self.store, template_trace
            )
            if template_trace:
                trace.extend(f"{dataset}/{layer}: {line}" for line in template_trace)
            config_file = ConfigFile(path=config_file.path, raw=permanent_raw,
                                     origin=config_file.origin)
            snapshot[layer] = DatasetConfig.model_validate(permanent_raw).model_dump(
                by_alias=True, mode="json"
            )
            override = dataset_override.for_layer(layer)
            version = config_file.version

            if not override.is_empty():
                effective_raw = copy.deepcopy(config_file.raw)
                outcome = _apply_layer_override(
                    effective_raw, override, dataset=dataset, layer=layer, trace=trace
                )
                ephemeral_layer = {k: v for k, v in outcome["ephemeral"].items()}
                if ephemeral_layer:
                    ephemeral[layer] = ephemeral_layer
                persistent.extend(
                    SchemaChange(layer=layer, **change) for change in outcome["persistent"]
                )

                persistable = _persistable_subset(override)
                if persistable is not None:
                    persist_raw = copy.deepcopy(config_file.raw)
                    persist_trace: List[str] = []
                    _apply_layer_override(
                        persist_raw, persistable, dataset=dataset, layer=layer,
                        trace=persist_trace,
                    )
                    # Validate before writing -- never persist a broken config.
                    DatasetConfig.model_validate(persist_raw)
                    if _same_document(persist_raw, config_file.raw):
                        # The persistent part of the override is already in the
                        # config (a re-trigger, or an Airflow task retry). Writing
                        # again would bump the version with identical content.
                        trace.append(
                            f"{layer}: persist=true had no effect, config already at "
                            f"v{version} ({'; '.join(persist_trace)})"
                        )
                    else:
                        version = self.store.persist(
                            entry.client, dataset, layer, persist_raw, persist_trace,
                        )
                        effective_raw.setdefault("metadata", {})["version"] = version
                        config_file.raw = persist_raw
                        trace.append(
                            f"{layer}: persisted config -> v{version} "
                            f"({'; '.join(persist_trace)})"
                        )
            else:
                effective_raw = copy.deepcopy(config_file.raw)

            try:
                resolved[layer] = DatasetConfig.model_validate(effective_raw)
            except Exception as exc:
                raise ValueError(
                    f"Effective configuration for {dataset}/{layer} is invalid: {exc}"
                ) from exc
            versions[layer] = version

        effective = EffectiveConfig(
            dataset=dataset,
            client=entry.client,
            staging=resolved["staging"],
            base=resolved.get("base"),
            runtime_config=runtime.as_dict(),
            applied_overrides=trace,
            ephemeral_columns=ephemeral,
            persistent_changes=persistent,
            config_versions=versions,
            permanent_snapshot=snapshot,
        )
        if trace:
            log.info("Effective config for %s built with %d override(s):", dataset, len(trace))
            for line in trace:
                log.info("  - %s", line)
        else:
            log.info("Effective config for %s == permanent config (no runtime overrides)",
                     dataset)
        return effective


def _same_document(candidate: Dict[str, Any], current: Dict[str, Any]) -> bool:
    """Compare two config documents ignoring metadata.version."""
    def stripped(raw: Dict[str, Any]) -> Dict[str, Any]:
        copied = copy.deepcopy(raw)
        copied.get("metadata", {}).pop("version", None)
        return copied

    return stripped(candidate) == stripped(current)


def _persistable_subset(override: LayerOverride) -> Optional[LayerOverride]:
    """The part of an override flagged persist=true (written back to YAML)."""
    transformations = {
        field_name: ov for field_name, ov in override.transformations.items() if ov.persist
    }
    schema = override.schema_ if (override.schema_ and override.schema_.persist) else None
    if not transformations and schema is None:
        return None
    return LayerOverride(transformations=transformations, schema=schema)


def _apply_layer_override(raw: Dict[str, Any], override: LayerOverride, *,
                          dataset: str, layer: str,
                          trace: List[str]) -> Dict[str, Any]:
    """Mutate ``raw`` in place. Returns ephemeral columns + persistent DB changes."""
    prefix = f"{dataset}/{layer}"

    if override.source:
        raw.setdefault("source", {}).update(override.source)
        trace.append(f"{prefix}: source overridden with {override.source}")
    if override.target:
        raw.setdefault("target", {}).update(override.target)
        trace.append(f"{prefix}: target overridden with {override.target}")
    if override.query is not None:
        raw.setdefault("data_extractor", {})["query"] = override.query
        trace.append(f"{prefix}: data_extractor.query replaced at runtime")
    if override.mappings is not None:
        raw["mappings"] = copy.deepcopy(override.mappings)
        trace.append(f"{prefix}: mappings replaced at runtime")

    for field_name, transformation_override in override.transformations.items():
        _apply_transformation_override(raw, field_name, transformation_override,
                                       prefix=prefix, trace=trace)

    ephemeral: Dict[str, str] = {}
    persistent: List[Dict[str, Any]] = []
    if override.schema_ is not None:
        _apply_schema_override(raw, override.schema_, prefix=prefix, trace=trace,
                               ephemeral=ephemeral, persistent=persistent)
    return {"ephemeral": ephemeral, "persistent": persistent}


def _apply_transformation_override(raw: Dict[str, Any], field_name: str,
                                   override: TransformationOverride, *,
                                   prefix: str, trace: List[str]) -> None:
    transformations: List[Dict[str, Any]] = raw.setdefault("transformations", []) or []
    raw["transformations"] = transformations
    entry = next((t for t in transformations if t.get("field") == field_name), None)
    before = list(entry.get("operations", [])) if entry else []

    if override.set_ is not None:
        after = list(override.set_)
        action = "set"
    else:
        after = list(before)
        action_parts = []
        if override.remove:
            removed = [op for op in after if op in set(override.remove)]
            missing = [op for op in override.remove if op not in before]
            after = [op for op in after if op not in set(override.remove)]
            action_parts.append(f"remove{removed or '[]'}")
            if missing:
                trace.append(
                    f"{prefix}: transformations[{field_name}] remove{missing} had no effect "
                    "(operations not present)"
                )
        for operation in override.add:
            if operation in after:
                trace.append(
                    f"{prefix}: transformations[{field_name}] add['{operation}'] skipped "
                    "(already present)"
                )
                continue
            after.append(operation)
        if override.add:
            action_parts.append(f"add{override.add}")
        action = "+".join(action_parts) or "noop"

    if entry is None:
        if after:
            transformations.append({"field": field_name, "operations": after})
    elif after:
        entry["operations"] = after
    else:
        transformations.remove(entry)

    trace.append(
        f"{prefix}: transformations[{field_name}] {action} {before} -> {after} "
        f"(persist={override.persist})"
    )


def _apply_schema_override(raw: Dict[str, Any], override: SchemaOverride, *,
                           prefix: str, trace: List[str],
                           ephemeral: Dict[str, str],
                           persistent: List[Dict[str, Any]]) -> None:
    mappings: List[Dict[str, Any]] = raw.setdefault("mappings", []) or []
    raw["mappings"] = mappings
    extractor: Dict[str, Any] = raw.setdefault("data_extractor", {})

    for column, dtype in override.add.items():
        if any(m.get("target_field") == column for m in mappings):
            trace.append(f"{prefix}: schema add '{column}' skipped (already mapped)")
            continue
        mappings.append({
            "source_field": column,
            "target_field": column,
            "mapping_type": "direct",
            "source_dtype": dtype,
            "target_dtype": dtype,
        })
        flat_columns = extractor.get("flat_file_columns")
        if isinstance(flat_columns, list) and column not in flat_columns:
            flat_columns.append(column)
        if override.persist:
            persistent.append({"op": "add_column", "column": column, "dtype": dtype})
        else:
            ephemeral[column] = dtype
        trace.append(
            f"{prefix}: schema add column {column} {dtype} (persist={override.persist})"
        )

    for column in override.remove:
        matched = [m for m in mappings if m.get("target_field") == column]
        if not matched:
            trace.append(f"{prefix}: schema remove '{column}' skipped (not mapped)")
            continue
        for mapping in matched:
            mappings.remove(mapping)
            source_fields = mapping.get("source_field")
            source_fields = ([source_fields] if isinstance(source_fields, str)
                             else list(source_fields or []))
            flat_columns = extractor.get("flat_file_columns")
            if isinstance(flat_columns, list):
                still_used = {
                    field_name
                    for m in mappings
                    for field_name in _source_fields(m.get("source_field"))
                }
                for field_name in source_fields:
                    if field_name in flat_columns and field_name not in still_used:
                        flat_columns.remove(field_name)
        if override.persist:
            persistent.append({"op": "drop_column", "column": column})
        trace.append(
            f"{prefix}: schema remove column {column} (persist={override.persist})"
        )

    for old_name, new_name in override.rename.items():
        matched = [m for m in mappings if m.get("target_field") == old_name]
        if not matched:
            trace.append(f"{prefix}: schema rename '{old_name}' skipped (not mapped)")
            continue
        for mapping in matched:
            mapping["target_field"] = new_name
            if override.persist:
                persistent.append({
                    "op": "rename_column", "column": old_name, "new_name": new_name,
                })
            else:
                ephemeral[new_name] = mapping.get("target_dtype") or "varchar"
        trace.append(
            f"{prefix}: schema rename column {old_name} -> {new_name} "
            f"(persist={override.persist})"
        )


def _diff_keyed(label: str, before: List[Dict[str, Any]], after: List[Dict[str, Any]],
                key: str, value: Optional[str] = None) -> List[str]:
    """Diff two lists of dicts by a key field, reporting only what changed."""
    before_index = {item.get(key): item for item in before}
    after_index = {item.get(key): item for item in after}
    lines: List[str] = []
    for name in list(before_index) + [n for n in after_index if n not in before_index]:
        old, new = before_index.get(name), after_index.get(name)
        if old == new:
            continue
        if value is not None:
            old_value = old.get(value) if old else None
            new_value = new.get(value) if new else None
        else:
            old_value, new_value = old, new
        lines.append(f"{label}[{name}]: PERMANENT={old_value} EFFECTIVE={new_value}")
    return lines


def _source_fields(value: Any) -> List[str]:
    if value is None:
        return []
    if isinstance(value, str):
        return [value]
    return list(value)
