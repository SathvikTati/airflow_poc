"""Source-independent Excel reader.

    S3   -> file -+
    SFTP -> file -+-> ExcelReader -> pandas.DataFrame
    Local-> file -+

The reader knows nothing about where the file came from, which is what lets all
three connectors produce the same internal representation.
"""
from __future__ import annotations

from pathlib import Path
from typing import List, Optional, Union

import pandas as pd

from utils.logging import get_logger

log = get_logger("extract.excel")


class ExcelReader:
    def __init__(self, sheet_name: Union[str, int] = 0, header_row: int = 0,
                 columns: Optional[List[str]] = None, strict: bool = True) -> None:
        self.sheet_name = sheet_name
        self.header_row = header_row
        self.columns = list(columns) if columns else None
        self.strict = strict

    def read(self, path: Path) -> pd.DataFrame:
        path = Path(path)
        log.info("Reading Excel %s (sheet=%r, header_row=%s)",
                 path.name, self.sheet_name, self.header_row)

        frame = self._read_sheet(path)
        frame.columns = [str(column).strip() for column in frame.columns]
        frame = frame.dropna(how="all")

        if self.columns:
            frame = self._select_columns(frame, path)

        log.info("Excel produced %d row(s), columns=%s", len(frame), list(frame.columns))
        return frame.reset_index(drop=True)

    def _read_sheet(self, path: Path) -> pd.DataFrame:
        try:
            return pd.read_excel(path, sheet_name=self.sheet_name,
                                 header=self.header_row, dtype=object)
        except ValueError as exc:
            # A named sheet that does not exist is a configuration error -- say so.
            available = pd.ExcelFile(path).sheet_names
            raise ValueError(
                f"{path.name}: cannot read sheet {self.sheet_name!r} ({exc}). "
                f"Available sheets: {available}"
            ) from exc

    def _select_columns(self, frame: pd.DataFrame, path: Path) -> pd.DataFrame:
        # Tolerate case/whitespace differences between the file and the config.
        lookup = {str(column).strip().lower(): column for column in frame.columns}
        selected, missing = [], []
        renames = {}
        for declared in self.columns:
            actual = lookup.get(declared.strip().lower())
            if actual is None:
                missing.append(declared)
                continue
            selected.append(actual)
            if actual != declared:
                renames[actual] = declared

        if missing:
            message = (
                f"{path.name}: declared column(s) {missing} not present in the file. "
                f"Available: {list(frame.columns)}"
            )
            if self.strict:
                raise KeyError(message)
            log.warning("%s -- filling with nulls", message)

        result = frame[selected].rename(columns=renames)
        for column in missing:
            result[column] = None
        return result[[c for c in self.columns]]
