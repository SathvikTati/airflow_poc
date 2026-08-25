"""Local filesystem connector."""
from __future__ import annotations

from pathlib import Path

from connectors.base import FILE, FetchResult, SourceConnector
from connectors.factory import ConnectorFactory
from utils.logging import get_logger

log = get_logger("connectors.local")


@ConnectorFactory.register("local")
class LocalFileConnector(SourceConnector):
    """Reads a file straight off a mounted filesystem."""

    def connect(self) -> None:
        # A local path needs no session; validate reachability here so failures
        # surface at connect() time like the remote connectors.
        path = Path(self.source.path)
        if not path.exists():
            raise FileNotFoundError(f"Local source file not found: {path}")
        if not path.is_file():
            raise IsADirectoryError(f"Local source path is not a file: {path}")
        self._connected = True
        log.info("Local source ready: %s", path)

    def fetch(self) -> FetchResult:
        if not self._connected:
            self.connect()
        path = Path(self.source.path)
        log.info("Fetched local file %s (%d bytes)", path, path.stat().st_size)
        return FetchResult(kind=FILE, uri=f"file://{path}", path=path)

    def describe(self) -> str:
        return f"local:{self.source.path}"
