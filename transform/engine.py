"""Ordered transformation engine.

A field carries a *list* of operations and they run in the declared order:

    employee_id -> trim -> normalize_id -> uppercase
"""
from __future__ import annotations

from typing import List

import pandas as pd

from config.models import Transformation
from transform.registry import available_operations, get_operation
from utils.logging import get_logger

log = get_logger("transform.engine")


class TransformationEngine:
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
            for operation_name in transformation.operations:
                operation = get_operation(operation_name)
                try:
                    series = operation(series)
                except Exception as exc:
                    raise ValueError(
                        f"Transformation '{operation_name}' failed on field "
                        f"'{field}': {exc}"
                    ) from exc
            result[field] = series
            log.info("%s: %s | %s -> %s",
                     field, " -> ".join(transformation.operations), before, _sample(series))
        log.debug("Registry offers: %s", available_operations())
        return result


def _sample(series: pd.Series, size: int = 3) -> list:
    return [None if pd.isna(v) else v for v in series.head(size).tolist()]
