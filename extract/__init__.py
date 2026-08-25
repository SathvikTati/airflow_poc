"""Extraction: source-independent Excel reading and the generic extractor."""

from extract.excel_reader import ExcelReader
from extract.extractor import ExtractionResult, extract

__all__ = ["ExcelReader", "ExtractionResult", "extract"]
