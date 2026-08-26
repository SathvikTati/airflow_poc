"""Generic extraction step.

Config in, DataFrame out.

The connector is responsible for obtaining the source.
ExcelReader is responsible for interpreting the Excel file.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

import pandas as pd

from config.models import DatasetConfig
from connectors import create_connector
from connectors.base import FILE
from extract.excel_reader import ExcelReader
from utils.logging import get_logger

log = get_logger("extract")


@dataclass
class ExtractionResult:
    dataframe: pd.DataFrame
    source_uri: str
    source_description: str

    @property
    def row_count(self) -> int:
        return len(self.dataframe)


def extract(
    config: DatasetConfig,
    work_dir: Optional[str] = None,
) -> ExtractionResult:
    extractor = config.data_extractor

    connector = create_connector(
        config.source,
        query=extractor.query,
        work_dir=work_dir,
    )

    with connector:
        result = connector.fetch()
        description = connector.describe()
    log.info(
            "DEBUG Excel config: sheet=%r, header_row=%r, columns=%r",
            config.source.sheet_name,
            config.source.header_row,
            extractor.flat_file_columns,
        )
    if result.kind == FILE:
        log.info(
            "DEBUG Excel config: sheet=%r, header_row=%r, columns=%r",
            config.source.sheet_name,
            config.source.header_row,
            extractor.flat_file_columns,
        )
        reader = ExcelReader(
            sheet_name=config.source.sheet_name,
            header_row=config.source.header_row,
            columns=extractor.flat_file_columns,
            strict=extractor.strict_columns,
        )

        frame = reader.read(result.path)

    else:
        frame = result.dataframe

        if extractor.flat_file_columns:
            missing = [
                column
                for column in extractor.flat_file_columns
                if column not in frame.columns
            ]

            if missing:
                raise KeyError(
                    f"Query result is missing declared column(s) {missing}. "
                    f"Available: {list(frame.columns)}"
                )

            frame = frame[extractor.flat_file_columns]

    log.info(
        "Extracted %d row(s) from %s",
        len(frame),
        description,
    )

    return ExtractionResult(
        dataframe=frame,
        source_uri=result.uri,
        source_description=description,
    )