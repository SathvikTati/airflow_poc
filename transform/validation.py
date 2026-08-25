"""Config-driven data validation.

    validations:
      on_error: fail          # fail | warn | drop_rows
      rules:
        - field: employee_id
          rules:
            - not_null
            - unique
        - field: salary
          rules:
            - type: range
              min: 0
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple

import pandas as pd

from config.models import Validations
from utils.logging import get_logger

log = get_logger("transform.validation")


class ValidationError(Exception):
    """Raised when validation fails and ``on_error: fail``."""


class Validator:
    def validate(self, frame: pd.DataFrame,
                 validations: Optional[Validations]) -> Tuple[pd.DataFrame, List[str]]:
        if validations is None or not validations.rules:
            log.info("No validations configured")
            return frame, []

        issues: List[str] = []
        failing = pd.Series(False, index=frame.index)

        for rule_set in validations.rules:
            field = rule_set.field
            if field not in frame.columns:
                issues.append(f"{field}: column not present in the mapped data")
                continue
            for rule in rule_set.rules:
                name, params = _parse_rule(rule)
                mask = _evaluate(frame[field], name, params, field)
                count = int(mask.sum())
                if count:
                    sample = frame.loc[mask, field].head(3).tolist()
                    issues.append(
                        f"{field}: {count} row(s) failed '{name}' {params or ''}".strip()
                        + f" e.g. {sample}"
                    )
                    failing |= mask

        if not issues:
            log.info("Validation passed (%d rule set(s))", len(validations.rules))
            return frame, []

        for issue in issues:
            log.warning("Validation issue -- %s", issue)

        if validations.on_error == "fail":
            raise ValidationError(
                f"{len(issues)} validation issue(s): " + " | ".join(issues)
            )
        if validations.on_error == "drop_rows":
            kept = frame[~failing]
            log.warning("Dropping %d invalid row(s)", int(failing.sum()))
            return kept.reset_index(drop=True), issues
        return frame, issues


def _parse_rule(rule: Any) -> Tuple[str, Dict[str, Any]]:
    if isinstance(rule, str):
        return rule, {}
    if isinstance(rule, dict):
        params = dict(rule)
        name = params.pop("type", None)
        if not name:
            raise ValueError(f"Validation rule {rule} must define 'type'")
        return name, params
    raise ValueError(f"Unsupported validation rule: {rule!r}")


def _evaluate(series: pd.Series, name: str, params: Dict[str, Any],
              field: str) -> pd.Series:
    """Returns a boolean mask of *failing* rows."""
    if name == "not_null":
        return series.isna()
    if name == "unique":
        return series.duplicated(keep="first") & series.notna()
    if name == "regex":
        pattern = params.get("pattern")
        if not pattern:
            raise ValueError(f"{field}: regex rule needs a 'pattern'")
        text = series.astype("string")
        return text.notna() & ~text.str.fullmatch(pattern).fillna(False)
    if name == "max_length":
        limit = int(params["value"] if "value" in params else params["max"])
        text = series.astype("string")
        return text.notna() & (text.str.len() > limit)
    if name == "in_set":
        allowed = set(params.get("values") or [])
        return series.notna() & ~series.isin(allowed)
    if name == "range":
        numeric = pd.to_numeric(series, errors="coerce")
        mask = pd.Series(False, index=series.index)
        if params.get("min") is not None:
            mask |= numeric.notna() & (numeric < float(params["min"]))
        if params.get("max") is not None:
            mask |= numeric.notna() & (numeric > float(params["max"]))
        mask |= series.notna() & numeric.isna()  # non-numeric values
        return mask
    raise ValueError(
        f"{field}: unknown validation rule '{name}'. Supported: not_null, unique, "
        "regex, max_length, in_set, range"
    )
