"""AWS S3 connector.

Credentials and (for the POC) the MinIO endpoint come from the Airflow
Connection named by ``source.connection.connection_id`` -- never from YAML.
"""
from __future__ import annotations

from connectors.base import FILE, FetchResult, SourceConnector
from connectors.factory import ConnectorFactory
from utils.logging import get_logger

log = get_logger("connectors.s3")


@ConnectorFactory.register("s3")
class S3Connector(SourceConnector):
    """Downloads ``s3://<bucket>/<path>`` into the local work directory."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._client = None

    def connect(self) -> None:
        import boto3

        conn = self.connection
        extra = conn.extra or {}
        session = boto3.session.Session(
            aws_access_key_id=conn.login or extra.get("aws_access_key_id"),
            aws_secret_access_key=conn.password or extra.get("aws_secret_access_key"),
            aws_session_token=extra.get("aws_session_token"),
            region_name=extra.get("region_name", "us-east-1"),
        )
        # endpoint_url lets the same connector talk to MinIO in the POC and to
        # real S3 in production.
        self._client = session.client("s3", endpoint_url=extra.get("endpoint_url"))
        self._connected = True
        log.info("Connected to S3 (%s) as %s",
                 extra.get("endpoint_url") or "aws", conn.login or "default-credentials")

    def fetch(self) -> FetchResult:
        if not self._connected:
            self.connect()
        bucket = self.source.bucket
        key = self.source.path.lstrip("/")
        target = self._local_target(f"s3__{bucket}__{key.replace('/', '_')}")

        log.info("Downloading s3://%s/%s -> %s", bucket, key, target)
        self._client.download_file(bucket, key, str(target))
        log.info("Downloaded %d bytes", target.stat().st_size)
        return FetchResult(kind=FILE, uri=f"s3://{bucket}/{key}", path=target)

    def close(self) -> None:
        self._client = None
        super().close()

    def describe(self) -> str:
        return f"s3://{self.source.bucket}/{(self.source.path or '').lstrip('/')}"
