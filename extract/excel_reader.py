"""Source-independent Excel reader.

S3   -> file -+
SFTP -> file -+-> ExcelReader -> pandas.DataFrame
Local-> file -+

The reader knows nothing about where the file came from.
It is responsible only for reading an Excel workbook and producing
a normalized pandas.DataFrame.
"""

from __future__ import annotations

from pathlib import Path
from typing import List, Optional, Union

import pandas as pd

from utils.logging import get_logger

log = get_logger("extract.excel")


class ExcelReader:
    def __init__(
        self,
        sheet_name: Union[str, int] = 0,
        header_row: Optional[int] = None,
        columns: Optional[List[str]] = None,
        strict: bool = True,
        header_search_rows: int = 50,
    ) -> None:
        self.sheet_name = sheet_name
        self.header_row = header_row
        self.columns = list(columns) if columns is not None else None
        self.strict = strict
        self.header_search_rows = header_search_rows

    def read(self, path: Path) -> pd.DataFrame:
        path = Path(path)

        self._validate_file(path)

        log.info(
            "Reading Excel %s (sheet=%r, header_row=%s)",
            path.name,
            self.sheet_name,
            self.header_row,
        )

        workbook = pd.ExcelFile(path)

        self._validate_sheet(workbook, path)

        if self.header_row is None:
            frame = self._read_with_auto_header(workbook, path)
        else:
            frame = self._read_with_explicit_header(workbook)

        frame = self._normalize_headers(frame)
        frame = frame.dropna(how="all")

        if self.columns:
            frame = self._select_columns(frame, path)

        log.info(
            "Excel produced %d row(s), columns=%s",
            len(frame),
            list(frame.columns),
        )

        return frame.reset_index(drop=True)

    def _validate_file(self, path: Path) -> None:
        if not path.exists():
            raise FileNotFoundError(f"Excel file not found: {path}")

        if not path.is_file():
            raise ValueError(f"Excel path is not a file: {path}")

    def _validate_sheet(self, workbook: pd.ExcelFile, path: Path) -> None:
        if isinstance(self.sheet_name, int):
            if self.sheet_name < 0 or self.sheet_name >= len(workbook.sheet_names):
                raise ValueError(
                    f"{path.name}: sheet index {self.sheet_name} is out of range. "
                    f"Available sheets: {workbook.sheet_names}"
                )
            return

        if self.sheet_name not in workbook.sheet_names:
            raise ValueError(
                f"{path.name}: sheet {self.sheet_name!r} does not exist. "
                f"Available sheets: {workbook.sheet_names}"
            )

    def _read_with_explicit_header(
        self,
        workbook: pd.ExcelFile,
    ) -> pd.DataFrame:
        return pd.read_excel(
            workbook,
            sheet_name=self.sheet_name,
            header=self.header_row,
            dtype=object,
        )

    def _read_with_auto_header(
        self,
        workbook: pd.ExcelFile,
        path: Path,
    ) -> pd.DataFrame:
        # Without configured columns there is no reliable way to discover
        # which row is the header. Preserve the normal Excel behavior and
        # treat the first row as the header.
        if not self.columns:
            log.info(
                "No columns configured; using first row as Excel header"
            )

            return pd.read_excel(
                workbook,
                sheet_name=self.sheet_name,
                header=0,
                dtype=object,
            )

        raw = pd.read_excel(
            workbook,
            sheet_name=self.sheet_name,
            header=None,
            dtype=object,
        )

        header_index = self._find_header_row(raw, path)

        log.info(
            "Automatically detected Excel header row %d for %s",
            header_index + 1,
            path.name,
        )

        header = raw.iloc[header_index].tolist()

        frame = raw.iloc[header_index + 1 :].copy()
        frame.columns = header

        return frame

    def _find_header_row(
        self,
        raw: pd.DataFrame,
        path: Path,
    ) -> int:
        required = {
            self._normalize_column_name(column)
            for column in self.columns or []
        }

        if not required:
            raise ValueError(
                f"{path.name}: cannot automatically detect the header row "
                "because no columns were configured."
            )

        search_limit = min(self.header_search_rows, len(raw))

        for row_index in range(search_limit):
            row = raw.iloc[row_index]

            normalized_values = {
                self._normalize_column_name(value)
                for value in row
                if not self._is_empty(value)
            }

            if required.issubset(normalized_values):
                return row_index

        raise ValueError(
            f"{path.name}: could not automatically detect the Excel header row. "
            f"Required columns {list(self.columns or [])} were not found together "
            f"in the first {search_limit} row(s)."
        )

    def _normalize_headers(self, frame: pd.DataFrame) -> pd.DataFrame:
        frame = frame.copy()

        headers = []
        used = set()

        for index, column in enumerate(frame.columns):
            if self._is_empty(column):
                # Give blank Excel columns a unique internal name.
                normalized = f"__unnamed_column_{index}"
            else:
                normalized = str(column).strip()

            headers.append(normalized)
            used.add(self._normalize_column_name(normalized))

        duplicates = self._find_duplicate_headers(headers)

        if duplicates:
            raise ValueError(
                "Excel contains duplicate column(s) after normalization: "
                f"{duplicates}. Available columns: {headers}"
            )

        frame.columns = headers

        return frame


    def _find_duplicate_headers(self, headers: List[str]) -> List[str]:
        seen = set()
        duplicates = set()

        for header in headers:
            normalized = self._normalize_column_name(header)

            if normalized in seen:
                duplicates.add(header)
            else:
                seen.add(normalized)

        return sorted(duplicates)

    def _select_columns(
        self,
        frame: pd.DataFrame,
        path: Path,
    ) -> pd.DataFrame:
        # Map normalized column name -> actual Excel column name.
        lookup = {
            self._normalize_column_name(column): column
            for column in frame.columns
        }

        selected = []
        missing = []
        renames = {}

        for declared in self.columns or []:
            normalized_declared = self._normalize_column_name(declared)
            actual = lookup.get(normalized_declared)

            if actual is None:
                missing.append(declared)
                continue

            selected.append(actual)

            if actual != declared:
                renames[actual] = declared

        if missing:
            message = (
                f"{path.name}: declared column(s) {missing} "
                f"not present in the file. "
                f"Available: {list(frame.columns)}"
            )

            if self.strict:
                raise KeyError(message)

            log.warning("%s -- filling with nulls", message)

        result = frame[selected].rename(columns=renames)

        for column in missing:
            result[column] = None

        return result[list(self.columns or [])]

    @staticmethod
    def _normalize_column_name(value: object) -> str:
        if value is None:
            return ""

        return " ".join(str(value).strip().lower().split())

    @staticmethod
    def _is_empty(value: object) -> bool:
        if value is None:
            return True

        try:
            return bool(pd.isna(value))
        except (TypeError, ValueError):
            return False