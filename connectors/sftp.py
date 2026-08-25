"""SFTP connector (paramiko)."""
from __future__ import annotations

from connectors.base import FILE, FetchResult, SourceConnector
from connectors.factory import ConnectorFactory
from utils.logging import get_logger

log = get_logger("connectors.sftp")


@ConnectorFactory.register("sftp")
class SFTPConnector(SourceConnector):
    """Downloads a remote file over SFTP into the local work directory."""

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._transport = None
        self._sftp = None

    def connect(self) -> None:
        import paramiko

        conn = self.connection
        host = conn.host
        port = conn.effective_port or 22
        self._transport = paramiko.Transport((host, port))

        key_file = (conn.extra or {}).get("key_file") or (conn.extra or {}).get("private_key_file")
        if key_file:
            pkey = paramiko.RSAKey.from_private_key_file(key_file)
            self._transport.connect(username=conn.login, pkey=pkey)
        else:
            self._transport.connect(username=conn.login, password=conn.password)

        self._sftp = paramiko.SFTPClient.from_transport(self._transport)
        self._connected = True
        log.info("Connected to sftp://%s@%s:%s", conn.login, host, port)

    def fetch(self) -> FetchResult:
        if not self._connected:
            self.connect()
        remote_path = self.source.path
        target = self._local_target(f"sftp__{remote_path.strip('/').replace('/', '_')}")

        log.info("Downloading sftp:%s -> %s", remote_path, target)
        self._sftp.get(remote_path, str(target))
        log.info("Downloaded %d bytes", target.stat().st_size)
        return FetchResult(
            kind=FILE,
            uri=f"sftp://{self.connection.host}{remote_path}",
            path=target,
        )

    def close(self) -> None:
        for resource in (self._sftp, self._transport):
            try:
                if resource is not None:
                    resource.close()
            except Exception as exc:  # closing must never mask a pipeline error
                log.debug("Error closing SFTP resource: %s", exc)
        self._sftp = None
        self._transport = None
        super().close()

    def describe(self) -> str:
        return f"sftp:{self.source.path}"
