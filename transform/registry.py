"""Transformation registry.

Each operation is a pure ``Series -> Series`` function registered under the name
used in YAML. Adding an operation to the framework means adding a function here;
using it means naming it in configuration.
"""
from __future__ import annotations

import re
from typing import Callable, Dict, List

import pandas as pd

from utils.logging import get_logger

log = get_logger("transform.registry")

Operation = Callable[[pd.Series], pd.Series]

_REGISTRY: Dict[str, Operation] = {}


def register(name: str) -> Callable[[Operation], Operation]:
    def decorator(func: Operation) -> Operation:
        if name in _REGISTRY:
            raise ValueError(f"Transformation '{name}' is already registered")
        _REGISTRY[name] = func
        return func

    return decorator


def get_operation(name: str) -> Operation:
    try:
        return _REGISTRY[name]
    except KeyError:
        raise KeyError(
            f"Unknown transformation '{name}'. Registered operations: "
            f"{available_operations()}"
        ) from None


def available_operations() -> List[str]:
    return sorted(_REGISTRY)


def has_operation(name: str) -> bool:
    return name in _REGISTRY


def _as_text(series: pd.Series) -> pd.Series:
    return series.astype("string")


# --------------------------------------------------------------------------
# String hygiene
# --------------------------------------------------------------------------
@register("trim")
def trim(series: pd.Series) -> pd.Series:
    return _as_text(series).str.strip()


@register("uppercase")
def uppercase(series: pd.Series) -> pd.Series:
    return _as_text(series).str.upper()


@register("lowercase")
def lowercase(series: pd.Series) -> pd.Series:
    return _as_text(series).str.lower()


@register("title_case")
def title_case(series: pd.Series) -> pd.Series:
    return _as_text(series).str.title()


@register("collapse_spaces")
def collapse_spaces(series: pd.Series) -> pd.Series:
    return _as_text(series).str.replace(r"\s+", " ", regex=True).str.strip()


@register("strip_non_alnum")
def strip_non_alnum(series: pd.Series) -> pd.Series:
    return _as_text(series).str.replace(r"[^A-Za-z0-9]", "", regex=True)


@register("null_if_blank")
def null_if_blank(series: pd.Series) -> pd.Series:
    text = _as_text(series).str.strip()
    return text.mask(text.eq(""), pd.NA)


# --------------------------------------------------------------------------
# Identifier handling
# --------------------------------------------------------------------------
@register("normalize_id")
def normalize_id(series: pd.Series) -> pd.Series:
    """Strip separators/whitespace and upper-case: ' emp-001 ' -> 'EMP001'."""
    return (
        _as_text(series)
        .str.strip()
        .str.replace(r"[\s\-_/.]", "", regex=True)
        .str.upper()
    )


@register("refactor_account_id")
def refactor_account_id(series: pd.Series) -> pd.Series:
    """Rebuild any account id as ``ACC-<8 digits>``: 'acct 4711' -> 'ACC-00004711'."""
    digits = _as_text(series).str.replace(r"\D", "", regex=True)
    return digits.map(
        lambda value: pd.NA if pd.isna(value) or value == "" else f"ACC-{value.zfill(8)}"
    )


@register("zero_pad_5")
def zero_pad_5(series: pd.Series) -> pd.Series:
    return _as_text(series).str.strip().str.zfill(5)


@register("validate_id")
def validate_id(series: pd.Series) -> pd.Series:
    """Guard operation: raises when an id is blank or non-alphanumeric."""
    text = _as_text(series)
    blank = text.isna() | text.str.strip().eq("")
    malformed = ~blank & ~text.str.fullmatch(r"[A-Za-z0-9\-_.]+").fillna(False)
    offending = text[blank | malformed]
    if len(offending):
        raise ValueError(
            f"validate_id failed for {len(offending)} value(s): "
            f"{offending.head(5).tolist()}"
        )
    return series


# --------------------------------------------------------------------------
# Typing helpers
# --------------------------------------------------------------------------
@register("to_numeric")
def to_numeric(series: pd.Series) -> pd.Series:
    return pd.to_numeric(series, errors="coerce")


@register("to_date")
def to_date(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, errors="coerce")


@register("round_2")
def round_2(series: pd.Series) -> pd.Series:
    return pd.to_numeric(series, errors="coerce").round(2)
