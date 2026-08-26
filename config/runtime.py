"""Runtime configuration supplied as JSON through the Airflow trigger UI.

Shape::

    {
      "datasets": {"include": [], "exclude": []},
      "overrides": {
        "<dataset>": {
          "transformations": {"<field>": {"add"|"remove"|"set": [...], "persist": false}},
          "schema": {"add": {"col": "varchar"}, "remove": [...], "rename": {...},
                     "persist": false},
          "source": {...}, "target": {...}, "query": "...",
          "staging": { ...same keys, layer scoped... },
          "base":    { ...same keys, layer scoped... }
        }
      }
    }

Un-nested override keys apply to the **staging** layer; use the explicit
``staging``/``base`` blocks to target a specific layer.

The *same document* can also be stored in an Airflow Variable
(``etl_runtime_defaults``), editable from the UI at Admin -> Variables. It acts as
a standing default underneath the trigger JSON:

    stored config  <  Airflow Variable  <  trigger JSON

so a dataset can be paused, or a transformation added, from the UI without a
deploy -- and without touching the versioned config store.
"""
from __future__ import annotations

import json
import os
from typing import Any, Dict, List, Optional

from pydantic import Field, model_validator

from config.models import StrictModel
from utils.logging import get_logger

log = get_logger("runtime")

LAYER_KEYS = ("staging", "base")

# Airflow Variables holding standing runtime defaults (Admin -> Variables).
# Either one whole document...
RUNTIME_DEFAULTS_VARIABLE = os.environ.get(
    "ETL_RUNTIME_DEFAULTS_VAR", "etl_runtime_defaults"
)
# ...or the two halves separately, which is often nicer to edit in the UI.
DATASETS_VARIABLE = "etl_datasets"
OVERRIDES_VARIABLE = "etl_overrides"


class DatasetSelection(StrictModel):
    include: List[str] = Field(default_factory=list)
    exclude: List[str] = Field(default_factory=list)
    # Opt-in extension: also run the depends_on parents of whatever was selected
    # (an excluded dataset is still never pulled back in). Off by default so the
    # four documented selection rules are unaffected.
    with_dependencies: bool = False


class TransformationOverride(StrictModel):
    """add appends, remove filters, set replaces. set is exclusive."""

    add: List[str] = Field(default_factory=list)
    remove: List[str] = Field(default_factory=list)
    set_: Optional[List[str]] = Field(default=None, alias="set")
    persist: bool = False

    @model_validator(mode="after")
    def _exclusive(self) -> "TransformationOverride":
        if self.set_ is not None and (self.add or self.remove):
            raise ValueError(
                "ambiguous transformation override: 'set' cannot be combined with "
                "'add' or 'remove' for the same field"
            )
        if self.set_ is None and not self.add and not self.remove:
            raise ValueError(
                "transformation override must specify one of 'set', 'add' or 'remove'"
            )
        return self


class SchemaOverride(StrictModel):
    add: Dict[str, str] = Field(default_factory=dict)
    remove: List[str] = Field(default_factory=list)
    rename: Dict[str, str] = Field(default_factory=dict)
    persist: bool = False

    @model_validator(mode="after")
    def _non_empty(self) -> "SchemaOverride":
        if not (self.add or self.remove or self.rename):
            raise ValueError("schema override must specify add, remove or rename")
        return self


class LayerOverride(StrictModel):
    """Overrides that apply to a single (dataset, layer) pair."""

    transformations: Dict[str, TransformationOverride] = Field(default_factory=dict)
    schema_: Optional[SchemaOverride] = Field(default=None, alias="schema")
    source: Dict[str, Any] = Field(default_factory=dict)
    target: Dict[str, Any] = Field(default_factory=dict)
    query: Optional[str] = None
    mappings: Optional[List[Dict[str, Any]]] = None

    def is_empty(self) -> bool:
        return not (
            self.transformations
            or self.schema_
            or self.source
            or self.target
            or self.query
            or self.mappings
        )


class DatasetOverride(StrictModel):
    """Per-dataset overrides, split by layer."""

    layers: Dict[str, LayerOverride] = Field(default_factory=dict)

    @classmethod
    def from_raw(cls, raw: Dict[str, Any], dataset: str) -> "DatasetOverride":
        if not isinstance(raw, dict):
            raise ValueError(f"overrides['{dataset}'] must be an object")
        nested = {k: v for k, v in raw.items() if k in LAYER_KEYS}
        flat = {k: v for k, v in raw.items() if k not in LAYER_KEYS}

        layers: Dict[str, LayerOverride] = {}
        if flat:
            # Un-scoped overrides default to the staging layer.
            layers["staging"] = LayerOverride.model_validate(flat)
        for layer, payload in nested.items():
            existing = layers.get(layer)
            candidate = LayerOverride.model_validate(payload or {})
            if existing is not None:
                merged = existing.model_dump(by_alias=True, exclude_none=True)
                merged.update(candidate.model_dump(by_alias=True, exclude_none=True))
                candidate = LayerOverride.model_validate(merged)
            layers[layer] = candidate
        return cls(layers={k: v for k, v in layers.items() if not v.is_empty()})

    def for_layer(self, layer: str) -> LayerOverride:
        return self.layers.get(layer, LayerOverride())


class RuntimeConfig(StrictModel):
    datasets: DatasetSelection = Field(default_factory=DatasetSelection)
    overrides: Dict[str, Any] = Field(default_factory=dict)

    @classmethod
    def from_conf(cls, conf: Optional[Dict[str, Any]]) -> "RuntimeConfig":
        """Build from an Airflow ``dag_run.conf`` (``{}`` / None means 'run everything')."""
        return cls.model_validate(conf or {})

    def override_for(self, dataset: str) -> DatasetOverride:
        raw = self.overrides.get(dataset)
        if not raw:
            return DatasetOverride()
        return DatasetOverride.from_raw(raw, dataset)

    def as_dict(self) -> Dict[str, Any]:
        return self.model_dump(by_alias=True, mode="json")


def select_datasets(all_datasets: List[str], selection: DatasetSelection) -> List[str]:
    """Dataset selection rules (section 14).

    include empty + exclude empty -> everything
    include non-empty            -> only those
    exclude                      -> always subtracted last (exclude wins)
    """
    known = set(all_datasets)

    for name in list(selection.include) + list(selection.exclude):
        if name not in known:
            log.warning("Runtime config references unknown dataset '%s' (ignored)", name)

    candidates = list(selection.include) if selection.include else list(all_datasets)
    excluded = set(selection.exclude)
    selected = [name for name in candidates if name in known and name not in excluded]

    # preserve a deterministic order and drop duplicates from include lists
    ordered = [name for name in all_datasets if name in set(selected)]
    log.info(
        "Dataset selection: include=%s exclude=%s -> %s",
        selection.include or "[]", selection.exclude or "[]", ordered,
    )
    return ordered


# ---------------------------------------------------------------------------
# Airflow Variable layer (UI-editable standing defaults)
# ---------------------------------------------------------------------------
def _variable_lookups():
    """Ways to read an Airflow Variable, most appropriate first.

    Airflow 3 renamed the keyword (``default=``, not ``default_var=``) and moved
    Variable to airflow.sdk, where it resolves through the task execution API --
    which only exists *inside* a running task. airflow.models.Variable still reads
    the metastore directly, which is what the CLI needs. Try both.
    """
    lookups = []
    try:
        from airflow.sdk import Variable as SdkVariable

        lookups.append(
            (lambda key: SdkVariable.get(key, default=None), "airflow.sdk.Variable")
        )
    except ImportError:
        pass
    try:
        from airflow.models import Variable as ModelVariable

        lookups.append(
            (lambda key: ModelVariable.get(key, default_var=None),
             "airflow.models.Variable")
        )
    except ImportError:
        pass
    return lookups


def _read_variable(name: str) -> Any:
    """Read one Variable, falling back to the same name upper-cased as an env var.

    Returns None when unset. A lookup that *breaks* (rather than being absent) is
    logged as a warning -- a standing default that silently stops applying is the
    worst failure mode this layer could have.
    """
    failures = []
    answered = False        # a lookup returned without raising -> "absent" is real
    for lookup, label in _variable_lookups():
        try:
            value = lookup(name)
        except Exception as exc:
            failures.append(f"{label}: {type(exc).__name__}: {exc}")
            continue
        answered = True
        if value not in (None, ""):
            log.debug("Read Airflow Variable '%s' via %s", name, label)
            return value

    env_value = os.environ.get(name.upper())
    if env_value:
        return env_value
    # Only a genuine lookup failure is worth a warning. If any backend answered
    # cleanly, the Variable simply does not exist -- a normal, quiet outcome.
    if failures and not answered:
        log.warning("Could not read Airflow Variable '%s' from any source (%s)",
                    name, "; ".join(failures))
    return None


def _parse_json_variable(name: str, raw: Any) -> Any:
    if isinstance(raw, (dict, list)):
        return raw
    try:
        return json.loads(raw)
    except ValueError as exc:
        raise ValueError(
            f"Airflow Variable '{name}' is not valid JSON: {exc}"
        ) from exc


def load_runtime_defaults() -> Dict[str, Any]:
    """Standing runtime defaults from Airflow Variables, or {} when unset.

    Two accepted shapes, whichever is easier to edit in the UI:

      * ``etl_runtime_defaults`` -- the whole document, same schema as the
        trigger JSON. Takes precedence when present.
      * ``etl_datasets`` and/or ``etl_overrides`` -- just the halves.

    A malformed value raises rather than being ignored.
    """
    payload: Dict[str, Any] = {}

    whole = _read_variable(RUNTIME_DEFAULTS_VARIABLE)
    if whole:
        parsed = _parse_json_variable(RUNTIME_DEFAULTS_VARIABLE, whole)
        if not isinstance(parsed, dict):
            raise ValueError(
                f"Airflow Variable '{RUNTIME_DEFAULTS_VARIABLE}' must hold a JSON object"
            )
        payload = parsed
    else:
        datasets = _read_variable(DATASETS_VARIABLE)
        overrides = _read_variable(OVERRIDES_VARIABLE)
        if datasets:
            payload["datasets"] = _parse_json_variable(DATASETS_VARIABLE, datasets)
        if overrides:
            payload["overrides"] = _parse_json_variable(OVERRIDES_VARIABLE, overrides)

    if not payload:
        return {}

    # Validate here so a bad Variable fails the first task, not the fifth.
    RuntimeConfig.model_validate(payload)
    log.info("Runtime defaults in effect: %s", json.dumps(payload, default=str))
    return payload


def merge_runtime_config(defaults: Dict[str, Any],
                         trigger: Dict[str, Any]) -> Dict[str, Any]:
    """Fold the Variable defaults under the trigger JSON.

    * ``datasets``: the trigger wins only if it actually selects something --
      the UI form always sends an empty include/exclude, which means "no opinion".
    * ``overrides``: merged per dataset; a dataset named in the trigger replaces
      the Variable's entry for that dataset outright (predictable beats clever).
    """
    defaults = defaults or {}
    trigger = trigger or {}
    if not defaults:
        return dict(trigger)

    merged: Dict[str, Any] = dict(trigger)

    trigger_selection = trigger.get("datasets") or {}
    if not (trigger_selection.get("include") or trigger_selection.get("exclude")):
        default_selection = defaults.get("datasets")
        if default_selection:
            merged["datasets"] = default_selection

    default_overrides = defaults.get("overrides") or {}
    if default_overrides:
        combined = dict(default_overrides)
        combined.update(trigger.get("overrides") or {})
        merged["overrides"] = combined
    return merged
