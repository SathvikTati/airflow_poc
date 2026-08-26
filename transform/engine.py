"""Ordered transformation engine.

A field carries a *list* of operations and they run in the declared order:

    employee_id -> trim -> normalize_id -> uppercase

Each operation name is resolved against two sources:

    1. the database function registry (user-authored, editable in the UI)
    2. the built-in registry in transform/registry.py

A registry function wins, so `trim` defined through the UI shadows the built-in
`trim` -- that is the point of making it configurable. Which source served each
operation is logged, because "why did this column change?" must be answerable.

Built-ins run in-process as vectorised pandas operations. Registry functions run
in an isolated container (transform/sandbox.py); consecutive registry operations
are batched into a single container run, preserving order.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

from config.models import Transformation
from transform.registry import available_operations, get_operation, has_operation
from utils.logging import get_logger

log = get_logger("transform.engine")

BUILTIN = "builtin"
REGISTRY = "registry"


class TransformationEngine:
    def __init__(self, functions: Optional[Dict[str, str]] = None,
                 sandbox: Any = None, use_registry: bool = True,
                 client: Optional[str] = None) -> None:
        """``functions`` maps key -> python source; loaded lazily when omitted.

        ``client`` enables per-client function overrides: resolution is
        client function -> global function -> built-in.
        """
        self._functions = functions
        self._sandbox = sandbox
        self._use_registry = use_registry
        self._client = client

    # -- resolution --------------------------------------------------------
    @property
    def functions(self) -> Dict[str, str]:
        if self._functions is None:
            self._functions = self._load_functions()
        return self._functions

    def _load_functions(self) -> Dict[str, str]:
        if not self._use_registry:
            return {}
        try:
            from transform.function_registry import FunctionRegistry

            functions = {
                key: fn.code
                for key, fn in FunctionRegistry().all(client=self._client).items()
            }
            if functions:
                log.info("Function registry offers %d user-defined operation(s): %s",
                         len(functions), sorted(functions))
            return functions
        except Exception as exc:
            # A missing registry must not silently fall back to built-ins for an
            # operation the user redefined -- but it must not break a run that
            # only uses built-ins either. Warn and let resolution decide.
            log.warning("Could not read the function registry (%s); "
                        "only built-in operations are available", exc)
            return {}

    @property
    def sandbox(self):
        if self._sandbox is None:
            from transform.sandbox import DockerSandbox

            self._sandbox = DockerSandbox()
        return self._sandbox

    def resolve(self, operation: str) -> str:
        """Where an operation comes from: REGISTRY (user code) or BUILTIN."""
        if operation in self.functions:
            return REGISTRY
        if has_operation(operation):
            return BUILTIN
        raise KeyError(
            f"Unknown transformation '{operation}'. Built-in operations: "
            f"{available_operations()}. Registry functions: {sorted(self.functions)}. "
            "Add it through the UI, or fix the operation name in the config."
        )

    def plan(self, operations: List[str]) -> List[Tuple[str, List[str]]]:
        """Group the chain into consecutive same-source segments, in order."""
        segments: List[Tuple[str, List[str]]] = []
        for operation in operations:
            source = self.resolve(operation)
            if segments and segments[-1][0] == source == REGISTRY:
                segments[-1][1].append(operation)
            else:
                segments.append((source, [operation]))
        return segments

    # -- execution ---------------------------------------------------------
    def apply(self, frame: pd.DataFrame,
              transformations: List[Transformation]) -> pd.DataFrame:
        if not transformations:
            log.info("No transformations configured")
            return frame

        result = frame.copy()
        for transformation in transformations:
            field = transformation.field
            if field not in result.columns:
                raise KeyError(
                    f"Transformation target '{field}' is not in the extracted data. "
                    f"Available columns: {list(result.columns)}"
                )

            series = result[field]
            before = _sample(series)
            for source, operations in self.plan(transformation.operations):
                if source == BUILTIN:
                    series = self._apply_builtin(series, operations[0], field)
                else:
                    series = self._apply_registry(series, operations, field)
            result[field] = series
            log.info("%s: %s | %s -> %s",
                     field,
                     " -> ".join(f"{op}[{self.resolve(op)}]"
                                 for op in transformation.operations),
                     before, _sample(series))
        return result

    def _apply_builtin(self, series: pd.Series, operation: str,
                       field: str) -> pd.Series:
        try:
            return get_operation(operation)(series)
        except Exception as exc:
            raise ValueError(
                f"Transformation '{operation}' failed on field '{field}': {exc}"
            ) from exc

    def _apply_registry(self, series: pd.Series, operations: List[str],
                        field: str) -> pd.Series:
        """Run user-authored code out-of-process, then rebuild the column."""
        values = [None if pd.isna(value) else value for value in series.tolist()]
        transformed = self.sandbox.run_chain(operations, self.functions, values)
        if len(transformed) != len(values):
            raise ValueError(
                f"Sandbox returned {len(transformed)} value(s) for field '{field}', "
                f"expected {len(values)}"
            )
        return pd.Series(transformed, index=series.index, dtype=object)


def _sample(series: pd.Series, size: int = 3) -> list:
    return [None if pd.isna(v) else v for v in series.head(size).tolist()]
