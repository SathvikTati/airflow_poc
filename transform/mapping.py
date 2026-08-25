"""Generic mapping engine: source fields -> target columns.

Supported mapping types: ``direct``, ``concat``, ``default``, ``coalesce``.
The mapping list also *defines the target schema* -- every target_field becomes a
column, and target_dtype drives both the cast and the DDL.
"""
from __future__ import annotations

import json
from typing import Any, List

import pandas as pd

from config.models import Mapping
from utils.logging import get_logger

log = get_logger("transform.mapping")

_TEXT = {"varchar", "string", "text", "char"}
_INT = {"int", "integer", "bigint", "smallint"}
_FLOAT = {"numeric", "decimal", "float", "double"}
_BOOL = {"bool", "boolean"}
_TRUTHY = {"1", "true", "t", "yes", "y"}
_FALSY = {"0", "false", "f", "no", "n"}


class MappingEngine:
    def apply(self, frame: pd.DataFrame, mappings: List[Mapping]) -> pd.DataFrame:
        columns = {}
        for mapping in mappings:
            series = self._resolve(frame, mapping)
            columns[mapping.target_field] = _cast(
                series, mapping.target_dtype, mapping.target_field
            )
            log.info("%s(%s) -> %s [%s]",
                     mapping.mapping_type, mapping.source_field or "-",
                     mapping.target_field, mapping.target_dtype)

        result = pd.DataFrame(columns, index=frame.index)
        return result.reset_index(drop=True)

    def _resolve(self, frame: pd.DataFrame, mapping: Mapping) -> pd.Series:
        handler = getattr(self, f"_map_{mapping.mapping_type}")
        return handler(frame, mapping)

    # -- mapping types -----------------------------------------------------
    def _map_direct(self, frame: pd.DataFrame, mapping: Mapping) -> pd.Series:
        return self._column(frame, mapping.source_field, mapping.target_field)

    def _map_concat(self, frame: pd.DataFrame, mapping: Mapping) -> pd.Series:
        parts = [
            self._column(frame, field, mapping.target_field).astype("string").str.strip()
            for field in mapping.source_fields
        ]
        stacked = pd.concat(parts, axis=1)
        return stacked.apply(
            lambda row: mapping.separator.join(
                [value for value in row.tolist() if not pd.isna(value) and value != ""]
            )
            or None,
            axis=1,
        )

    def _map_coalesce(self, frame: pd.DataFrame, mapping: Mapping) -> pd.Series:
        parts = [
            self._column(frame, field, mapping.target_field)
            for field in mapping.source_fields
        ]
        result = parts[0]
        for part in parts[1:]:
            result = result.combine_first(part)
        return result

    def _map_default(self, frame: pd.DataFrame, mapping: Mapping) -> pd.Series:
        return pd.Series([mapping.default_value] * len(frame), index=frame.index)

    # -- helpers -----------------------------------------------------------
    @staticmethod
    def _column(frame: pd.DataFrame, name: str, target: str) -> pd.Series:
        if name in frame.columns:
            return frame[name]
        log.warning(
            "Source field '%s' (target '%s') is not present in the data; mapping to NULL. "
            "Available: %s", name, target, list(frame.columns),
        )
        return pd.Series([None] * len(frame), index=frame.index, dtype="object")


def _cast(series: pd.Series, dtype: Any, column: str) -> pd.Series:
    """Cast to Python-native values (psycopg2-safe) for the target dtype."""
    kind = (dtype or "varchar").strip().lower()

    if kind in _TEXT:
        text = series.astype("string")
        return _nullable(text.map(lambda v: None if pd.isna(v) else str(v)))
    if kind in _INT:
        numeric = pd.to_numeric(series, errors="coerce")
        return _nullable(numeric.map(lambda v: None if pd.isna(v) else int(round(float(v)))))
    if kind in _FLOAT:
        numeric = pd.to_numeric(series, errors="coerce")
        return _nullable(numeric.map(lambda v: None if pd.isna(v) else float(v)))
    if kind in _BOOL:
        return _nullable(series.map(_to_bool))
    if kind == "date":
        stamps = pd.to_datetime(series, errors="coerce")
        return _nullable(stamps.map(lambda v: None if pd.isna(v) else v.date()))
    if kind in ("timestamp", "datetime"):
        stamps = pd.to_datetime(series, errors="coerce")
        return _nullable(stamps.map(lambda v: None if pd.isna(v) else v.to_pydatetime()))
    if kind in ("json", "jsonb"):
        return _nullable(series.map(
            lambda v: None if pd.isna(v) else (v if isinstance(v, str) else json.dumps(v))
        ))
    raise ValueError(f"Column '{column}': unsupported target_dtype '{dtype}'")


def _nullable(series: pd.Series) -> pd.Series:
    """Object dtype holding real ``None``s.

    pandas re-infers a numeric dtype after ``map`` and turns None back into NaN,
    which psycopg2 would send as the float 'NaN' instead of NULL.
    """
    as_object = series.astype(object)
    return as_object.where(pd.notna(series), None)


def _to_bool(value: Any) -> Any:
    if pd.isna(value):
        return None
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in _TRUTHY:
        return True
    if text in _FALSY:
        return False
    return None
