"""Source connectors.

    SourceConnector
    ├── S3Connector          (source.type: s3)
    ├── SFTPConnector        (source.type: sftp)
    ├── LocalFileConnector   (source.type: local)
    └── PostgresConnector    (source.type: postgresql -- used by the base layer)

Importing this package registers every connector with the factory, so the ETL
engine never branches on the source type.
"""

from connectors.base import FetchResult, SourceConnector
from connectors.factory import ConnectorFactory, create_connector
from connectors.local import LocalFileConnector
from connectors.postgres import PostgresConnector
from connectors.s3 import S3Connector
from connectors.sftp import SFTPConnector

__all__ = [
    "ConnectorFactory",
    "FetchResult",
    "LocalFileConnector",
    "PostgresConnector",
    "S3Connector",
    "SFTPConnector",
    "SourceConnector",
    "create_connector",
]
