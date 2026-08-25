"""PostgreSQL source connector -- the base layer's source.

The query is always supplied by configuration (``data_extractor.query``); this
connector never contains dataset-specific SQL.
"""
from __future__ import annotations

from connectors.base import DATAFRAME, FetchResult, SourceConnector
from connectors.factory import ConnectorFactory
from utils.db import get_engine
from utils.logging import get_logger

log = get_logger("connectors.postgres")


@ConnectorFactory.register("postgresql")
class PostgresConnector(SourceConnector):
    """Runs a configured SQL statement and returns a DataFrame."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._engine = None
        self._conn = None

    def connect(self) -> None:
        self._engine = get_engine(self.source.connection.connection_id)
        self._conn = self._engine.connect()
        self._connected = True
        log.info("Connected to %s", self.connection.describe())

    def fetch(self) -> FetchResult:
        import pandas as pd

        if not self._connected:
            self.connect()
        sql = self.query or (
            f"SELECT * FROM {self.source.db_schema}.{self.source.table}"
        )
        log.info("Executing configured query:\n%s", sql.strip())
        frame = pd.read_sql(sql, self._conn)
        log.info("Query returned %d row(s), %d column(s)", len(frame), len(frame.columns))
        return FetchResult(
            kind=DATAFRAME,
            uri=f"postgresql://{self.source.db_schema}.{self.source.table}",
            dataframe=frame,
        )

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception as exc:
                log.debug("Error closing Postgres connection: %s", exc)
        self._conn = None
        super().close()

    def describe(self) -> str:
        return f"postgresql:{self.source.db_schema}.{self.source.table}"
