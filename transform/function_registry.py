"""Registry of user-authored Python transformations, stored in Airflow Variables.

    etl_function__trim  =  def trim(value):
                               return value.strip()

Created and edited in Admin -> Variables, exactly like the configs. ETL
configuration references the key only, so a new transformation is added through
the UI without touching the engine, and Airflow's audit log records who changed
the source and when.

The source is **never executed in the Airflow process** -- see transform/sandbox.py.
"""
from __future__ import annotations

import ast
import os
from dataclasses import dataclass
from typing import Dict, List, Optional

from utils.logging import get_logger

log = get_logger("transform.functions")

FUNCTION_PREFIX = os.environ.get("ETL_FUNCTION_VARIABLE_PREFIX", "etl_function__")
FUNCTION_INDEX_VARIABLE = "etl_function_index"
MAX_CODE_BYTES = 20_000


@dataclass
class TransformFunction:
    key: str
    code: str
    origin: str = ""
    scope: str = "global"   # "global" or a client name


def function_variable_key(key: str) -> str:
    return f"{FUNCTION_PREFIX}{key}"


def parse_function_key(variable_key: str) -> Optional[str]:
    if not variable_key.startswith(FUNCTION_PREFIX):
        return None
    key = variable_key[len(FUNCTION_PREFIX):]
    return key or None


def split_scoped_key(name: str, clients: List[str]) -> tuple:
    """('hr__trim', ['hr']) -> ('hr', 'trim'); otherwise ('global', name)."""
    for client in clients:
        if name.startswith(f"{client}__"):
            return client, name[len(client) + 2:]
    return "global", name


def validate_function(key: str, code: str) -> None:
    """Reject a function that cannot possibly work, before it is used.

    This is a usability check, not a security boundary -- isolation is the
    sandbox's job. It only ensures the source parses and defines a callable named
    after the key, so a mistake surfaces with a clear message.
    """
    if not key or not key.replace("_", "").isalnum():
        raise ValueError(f"Function key '{key}' must be alphanumeric with underscores")
    if len(code.encode("utf-8")) > MAX_CODE_BYTES:
        raise ValueError(f"Function '{key}' exceeds {MAX_CODE_BYTES} bytes")
    try:
        tree = ast.parse(code)
    except SyntaxError as exc:
        raise ValueError(f"Function '{key}' has a syntax error: {exc}") from exc

    defined = {
        node.name for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    if key not in defined:
        raise ValueError(
            f"Variable '{function_variable_key(key)}' must define a function called "
            f"'{key}' (found: {sorted(defined) or 'none'})"
        )


class FunctionRegistry:
    """Reads and writes etl_function__* Airflow Variables."""

    def available(self) -> bool:
        try:
            self.list_keys()
            return True
        except Exception as exc:
            log.debug("Function registry unavailable: %s", exc)
            return False

    def list_keys(self) -> List[str]:
        """Function Variable keys, index-first so it also works inside a task."""
        from config.store import VariableConfigStore

        indexed = []
        raw = VariableConfigStore._read(FUNCTION_INDEX_VARIABLE)
        if raw:
            import yaml

            parsed = raw if isinstance(raw, (dict, list)) else yaml.safe_load(raw)
            if isinstance(parsed, dict):
                parsed = parsed.get("functions") or []
            indexed = sorted(
                str(k) if str(k).startswith(FUNCTION_PREFIX)
                else function_variable_key(str(k))
                for k in parsed or []
            )

        scanned = None
        try:
            from airflow.models import Variable as ModelVariable
            from airflow.settings import Session

            session = Session()
            try:
                rows = session.query(ModelVariable.key).all()
            finally:
                session.close()
            scanned = sorted(k for (k,) in rows if k.startswith(FUNCTION_PREFIX))
        except Exception as exc:
            log.debug("Cannot list function Variables from the metastore: %s", exc)

        if scanned is None:
            return indexed
        if sorted(scanned) != sorted(indexed):
            self.write_index(scanned)
        return scanned

    def write_index(self, keys: List[str]) -> None:
        import yaml

        from config.store import VariableConfigStore

        names = sorted(
            parse_function_key(key) or key for key in keys
        )
        VariableConfigStore._write(
            FUNCTION_INDEX_VARIABLE,
            yaml.safe_dump({"functions": names}, sort_keys=False),
        )
        log.info("Updated '%s' with %d function(s)", FUNCTION_INDEX_VARIABLE, len(names))

    def all(self, client: Optional[str] = None) -> Dict[str, TransformFunction]:
        """Functions visible to ``client``: client-specific override global.

        Naming: ``etl_function__trim`` is global, ``etl_function__hr__trim`` is
        HR's override. A global function key therefore may not itself contain
        ``__`` -- that separator is reserved for the client segment.
        """
        from config.store import VariableConfigStore

        globals_: Dict[str, TransformFunction] = {}
        overrides: Dict[str, TransformFunction] = {}

        for variable_key in self.list_keys():
            name = parse_function_key(variable_key)
            if not name:
                continue
            code = VariableConfigStore._read(variable_key)
            if code in (None, ""):
                continue
            entry = TransformFunction(key=name, code=str(code),
                                      origin=f"variable://{variable_key}")
            if client and name.startswith(f"{client}__"):
                key = name[len(client) + 2:]
                entry.key = key
                entry.scope = client
                overrides[key] = entry
            elif "__" not in name:
                globals_[name] = entry

        if overrides:
            log.info("Client '%s' overrides function(s): %s",
                     client, sorted(overrides))
        return {**globals_, **overrides}

    def get(self, key: str, client: Optional[str] = None) -> Optional[TransformFunction]:
        from config.store import VariableConfigStore

        if client:
            scoped = VariableConfigStore._read(
                function_variable_key(f"{client}__{key}"))
            if scoped not in (None, ""):
                return TransformFunction(
                    key=key, code=str(scoped), scope=client,
                    origin=f"variable://{function_variable_key(f'{client}__{key}')}")
        code = VariableConfigStore._read(function_variable_key(key))
        if code in (None, ""):
            return None
        return TransformFunction(key=key, code=str(code),
                                 origin=f"variable://{function_variable_key(key)}")

    def save(self, key: str, code: str) -> None:
        from config.store import VariableConfigStore

        validate_function(key, code)
        VariableConfigStore._write(function_variable_key(key), code)
        log.info("Stored transformation function '%s' in Variable '%s'",
                 key, function_variable_key(key))
        current = set(self.list_keys()) | {function_variable_key(key)}
        self.write_index(sorted(current))

    def delete(self, key: str) -> bool:
        from config.store import VariableConfigStore

        return VariableConfigStore._delete(function_variable_key(key))
