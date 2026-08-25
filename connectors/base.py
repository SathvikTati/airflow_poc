"""Common source-connector interface.

Every connector exposes ``connect() / fetch() / close()`` and returns the same
``FetchResult`` shape, so callers cannot tell an S3 source from an SFTP one.
File-based connectors are responsible *only* for retrieving the file -- parsing
is the Excel reader's job (section 10).
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

from config.models import SourceConfig
from utils.connections import ResolvedConnection, get_connection
from utils.logging import get_logger
from utils.paths import work_dir as default_work_dir

log = get_logger("connectors")

FILE = "file"
DATAFRAME = "dataframe"


@dataclass
class FetchResult:
    """Uniform internal representation handed back by every connector."""

    kind: str            # FILE or DATAFRAME
    uri: str             # loggable source location (no credentials)
    path: Optional[Path] = None
    dataframe: Optional[Any] = None

    def __post_init__(self) -> None:
        if self.kind == FILE and self.path is None:
            raise ValueError("FetchResult of kind 'file' requires a path")
        if self.kind == DATAFRAME and self.dataframe is None:
            raise ValueError("FetchResult of kind 'dataframe' requires a dataframe")


class SourceConnector(ABC):
    """Base class for all source connectors."""

    type_name: str = ""

    def __init__(self, source: SourceConfig, query: Optional[str] = None,
                 work_dir: Optional[Path] = None) -> None:
        self.source = source
        self.query = query
        self.work_dir = Path(work_dir) if work_dir else default_work_dir()
        self._connection: Optional[ResolvedConnection] = None
        self._connected = False

    @property
    def connection(self) -> ResolvedConnection:
        """Credentials resolved lazily from the secret store."""
        if self._connection is None:
            self._connection = get_connection(self.source.connection.connection_id)
        return self._connection

    @abstractmethod
    def connect(self) -> None:
        """Establish whatever session the transport needs."""

    @abstractmethod
    def fetch(self) -> FetchResult:
        """Retrieve the payload described by the source configuration."""

    def close(self) -> None:
        """Release transport resources. Safe to call more than once."""
        self._connected = False

    def describe(self) -> str:
        """Short source description recorded in the audit table."""
        return f"{self.type_name}:{self.source.path or self.source.table}"

    def _local_target(self, name: str) -> Path:
        self.work_dir.mkdir(parents=True, exist_ok=True)
        return self.work_dir / name

    def __enter__(self) -> "SourceConnector":
        self.connect()
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()
