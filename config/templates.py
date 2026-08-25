"""Configuration templates: reuse without copy-paste.

A dataset document may extend a template:

    extends: employee_like@3          # pinned -- template edits do not reach here
    with:                             # template parameters
      table: contractors
    override:                         # keyed edits, never a blind deep merge
      transformations:
        department_id: { set: [trim, uppercase] }
      mappings:
        add:    [{ source_field: contract_end, target_field: contract_end }]
        remove: [manager_id]

Three constraints keep this readable:

1. **Single inheritance, one level.** A template may not extend a template.
2. **Lists merge by key, never by position** -- ``transformations`` by ``field``,
   ``mappings`` by ``target_field`` -- the same vocabulary the runtime JSON uses.
3. **Resolution happens only here**, feeding the Config Resolver, which emits one
   effective config plus a field-level diff. "What do I actually get?" stays
   answerable from a single output.

Pinning: ``name@3`` is pinned, ``name@latest`` follows, a bare ``name`` resolves to
the newest and logs that it should be pinned. Auto-inheritance is not the default
because editing one template would otherwise silently change every pipeline built
from it.
"""
from __future__ import annotations

import copy
import re
from typing import Any, Dict, List, Optional, Tuple

from utils.logging import get_logger

log = get_logger("config.templates")

LATEST = "latest"
_PLACEHOLDER = re.compile(r"\{\{\s*([A-Za-z_][A-Za-z0-9_]*)\s*\}\}")
# Sections an instance may declare itself, replacing the template's version.
_SECTIONS = ("source", "target", "data_extractor", "transformations",
             "mappings", "validations")


def parse_template_ref(reference: str) -> Tuple[str, Optional[int], bool]:
    """'employee_like@3' -> ('employee_like', 3, False); '@latest' -> (name, None, True)."""
    text = str(reference).strip()
    if "@" not in text:
        return text, None, False
    name, _, version = text.rpartition("@")
    if not name:
        raise ValueError(f"Malformed template reference '{reference}'")
    if version == LATEST:
        return name, None, True
    if not version.isdigit():
        raise ValueError(
            f"Template reference '{reference}' must be 'name@<version>' or 'name@latest'"
        )
    return name, int(version), False


def substitute(value: Any, params: Dict[str, Any], used: set) -> Any:
    """Replace {{ param }} placeholders throughout a document."""
    if isinstance(value, str):
        def replace(match):
            name = match.group(1)
            if name not in params:
                raise ValueError(
                    f"Template placeholder '{{{{ {name} }}}}' has no value in `with:` "
                    f"(supplied: {sorted(params)})"
                )
            used.add(name)
            return str(params[name])

        # A lone placeholder keeps the parameter's type (int stays int)
        whole = _PLACEHOLDER.fullmatch(value.strip())
        if whole:
            name = whole.group(1)
            if name not in params:
                raise ValueError(
                    f"Template placeholder '{{{{ {name} }}}}' has no value in `with:` "
                    f"(supplied: {sorted(params)})"
                )
            used.add(name)
            return params[name]
        return _PLACEHOLDER.sub(replace, value)
    if isinstance(value, dict):
        return {k: substitute(v, params, used) for k, v in value.items()}
    if isinstance(value, list):
        return [substitute(v, params, used) for v in value]
    return value


def _merge_keyed(existing: List[Dict[str, Any]], override: Dict[str, Any],
                 key: str, label: str, trace: List[str]) -> List[Dict[str, Any]]:
    """Apply add/remove/set to a list of dicts, keyed rather than positional."""
    allowed = {"add", "remove", "set"}
    unknown = set(override) - allowed
    if unknown:
        raise ValueError(f"{label} override supports {sorted(allowed)}, got {sorted(unknown)}")

    if "set" in override:
        if len(override) > 1:
            raise ValueError(
                f"{label} override: 'set' cannot be combined with add/remove"
            )
        trace.append(f"{label}: set to {len(override['set'])} entr(ies)")
        return copy.deepcopy(override["set"])

    result = copy.deepcopy(existing)
    for name in override.get("remove", []) or []:
        before = len(result)
        result = [item for item in result if item.get(key) != name]
        trace.append(f"{label}: remove {name}"
                     + ("" if len(result) < before else " (not present)"))
    for item in override.get("add", []) or []:
        name = item.get(key)
        replaced = False
        for index, existing_item in enumerate(result):
            if existing_item.get(key) == name:
                result[index] = copy.deepcopy(item)
                replaced = True
                break
        if not replaced:
            result.append(copy.deepcopy(item))
        trace.append(f"{label}: {'replace' if replaced else 'add'} {name}")
    return result


def apply_override(document: Dict[str, Any], override: Dict[str, Any],
                   trace: List[str]) -> None:
    """Apply a keyed override block in place."""
    if not override:
        return

    for field_name, operations in (override.get("transformations") or {}).items():
        transformations = document.setdefault("transformations", []) or []
        document["transformations"] = transformations
        entry = next((t for t in transformations if t.get("field") == field_name), None)
        before = list(entry.get("operations", [])) if entry else []
        after = list(before)
        if "set" in operations:
            after = list(operations["set"])
        else:
            for name in operations.get("remove", []) or []:
                after = [op for op in after if op != name]
            for name in operations.get("add", []) or []:
                if name not in after:
                    after.append(name)
        if entry is None and after:
            transformations.append({"field": field_name, "operations": after})
        elif entry is not None and after:
            entry["operations"] = after
        elif entry is not None:
            transformations.remove(entry)
        trace.append(f"transformations[{field_name}]: {before} -> {after}")

    if override.get("mappings"):
        document["mappings"] = _merge_keyed(
            document.get("mappings") or [], override["mappings"],
            key="target_field", label="mappings", trace=trace)

    for section in ("source", "target", "data_extractor", "metadata"):
        patch = override.get(section)
        if patch:
            document.setdefault(section, {}).update(copy.deepcopy(patch))
            trace.append(f"{section}: {sorted(patch)} overridden")

    if override.get("validations") is not None:
        document["validations"] = copy.deepcopy(override["validations"])
        trace.append("validations: replaced")


def resolve_document(authored: Dict[str, Any], store,
                     trace: Optional[List[str]] = None) -> Dict[str, Any]:
    """Expand ``extends``/``with``/``override`` into a standalone document.

    The result never still claims to extend anything, so what the engine executes
    is always a complete, self-describing config.
    """
    trace = trace if trace is not None else []
    reference = authored.get("extends")
    if not reference:
        return copy.deepcopy(authored)

    name, version, follows_latest = parse_template_ref(reference)
    template = store.load_template(name, version)
    header = template.get("template") or {}
    actual_version = int(header.get("version", version or 1))

    if version is None and not follows_latest:
        log.warning(
            "Dataset extends '%s' without a version, resolved to v%s. Pin it "
            "('%s@%s') so a template edit cannot change this workflow silently.",
            name, actual_version, name, actual_version)
    if follows_latest:
        log.info("Dataset follows '%s@latest', currently v%s -- a template edit "
                 "WILL change this workflow", name, actual_version)

    if header.get("extends") or template.get("extends"):
        raise ValueError(
            f"Template '{name}' itself extends another template. Inheritance is "
            "single-level by design; flatten it instead."
        )

    body = {k: v for k, v in template.items() if k != "template"}

    declared = list(header.get("params") or [])
    supplied = dict(authored.get("with") or {})
    unknown = sorted(set(supplied) - set(declared)) if declared else []
    if unknown:
        raise ValueError(
            f"Template '{name}' does not declare parameter(s) {unknown} "
            f"(declares: {sorted(declared)})"
        )
    used: set = set()
    body = substitute(body, supplied, used)
    missing = sorted(set(declared) - used - set(supplied))
    if missing:
        log.info("Template '%s' declares unused parameter(s) %s", name, missing)

    document = copy.deepcopy(body)
    # The instance always owns its identity, and may replace whole sections.
    document["metadata"] = {
        **(body.get("metadata") or {}),
        **(authored.get("metadata") or {}),
    }
    for section in _SECTIONS:
        if section in authored:
            document[section] = copy.deepcopy(authored[section])
            trace.append(f"{section}: declared by the dataset, replacing the template's")

    apply_override(document, authored.get("override") or {}, trace)

    document.pop("extends", None)
    document.pop("with", None)
    document.pop("override", None)
    document.setdefault("metadata", {})["template"] = f"{name}@{actual_version}"
    trace.insert(0, f"extends {name}@{actual_version}"
                    + (" (follows latest)" if follows_latest else " (pinned)"))
    log.info("Resolved template %s@%s for %s/%s", name, actual_version,
             document["metadata"].get("client"), document["metadata"].get("dataset"))
    return document


def template_usage(store) -> Dict[str, List[str]]:
    """template@version -> the dataset refs using it. Powers the UI's impact view."""
    usage: Dict[str, List[str]] = {}
    for ref in store.refs():
        document = store.load_raw_ref(ref) or {}
        reference = document.get("extends")
        if not reference:
            continue
        name, version, follows = parse_template_ref(reference)
        label = f"{name}@{LATEST if follows else (version or '?')}"
        usage.setdefault(label, []).append(ref)
    return {label: sorted(refs) for label, refs in sorted(usage.items())}
