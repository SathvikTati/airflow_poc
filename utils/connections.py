"""Connection / secret resolution.

Configuration YAML only ever names a ``connection_id``. The actual credentials
come from an Airflow Connection when running under Airflow, or from an
``AIRFLOW_CONN_<ID>`` URI when the framework runs standalone (main.py). No
secret is ever read from a config file.
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from typing import Any, Dict, Optional
from urllib.parse import parse_qsl, quote_plus, unquote, urlsplit

from utils.logging import get_logger

log = get_logger("connections")

_DEFAULT_PORTS = {"postgres": 5432, "postgresql": 5432, "sftp": 22, "ssh": 22}


@dataclass
class ResolvedConnection:
    conn_id: str
    conn_type: str
    host: Optional[str] = None
    port: Optional[int] = None
    login: Optional[str] = None
    password: Optional[str] = None
    database: Optional[str] = None
    extra: Dict[str, Any] = field(default_factory=dict)

    @property
    def effective_port(self) -> Optional[int]:
        return self.port or _DEFAULT_PORTS.get(self.conn_type)

    def sqlalchemy_url(self, database: Optional[str] = None) -> str:
        db = database or self.database or "postgres"
        user = quote_plus(self.login or "")
        pwd = quote_plus(self.password or "")
        credentials = f"{user}:{pwd}@" if user else ""
        return (
            f"postgresql+psycopg2://{credentials}"
            f"{self.host or 'localhost'}:{self.effective_port or 5432}/{db}"
        )

    def describe(self) -> str:
        """Loggable form -- never includes the password."""
        return f"{self.conn_id}({self.conn_type}://{self.login or '-'}@{self.host}:{self.effective_port})"


def _from_airflow(conn_id: str) -> Optional[ResolvedConnection]:
    try:
        from airflow.hooks.base import BaseHook  # type: ignore
    except Exception:
        return None
    try:
        conn = BaseHook.get_connection(conn_id)
    except Exception as exc:  # not defined in Airflow -- fall back to env URI
        log.debug("Airflow connection %s unavailable (%s)", conn_id, exc)
        return None
    extra: Dict[str, Any] = {}
    if conn.extra:
        try:
            extra = json.loads(conn.extra)
        except (TypeError, ValueError):
            extra = {}
    return ResolvedConnection(
        conn_id=conn_id,
        conn_type=(conn.conn_type or "").lower(),
        host=conn.host,
        port=conn.port,
        login=conn.login,
        password=conn.password,
        database=conn.schema,
        extra=extra,
    )


def _from_env_uri(conn_id: str) -> Optional[ResolvedConnection]:
    uri = os.environ.get(f"AIRFLOW_CONN_{conn_id.upper()}")
    if not uri:
        return None
    parts = urlsplit(uri)
    extra: Dict[str, Any] = {}
    for key, value in parse_qsl(parts.query):
        if key == "__extra__":
            try:
                extra.update(json.loads(value))
                continue
            except (TypeError, ValueError):
                pass
        extra[key] = value
    return ResolvedConnection(
        conn_id=conn_id,
        conn_type=(parts.scheme or "").lower(),
        host=parts.hostname,
        port=parts.port,
        login=unquote(parts.username) if parts.username else None,
        password=unquote(parts.password) if parts.password else None,
        database=(parts.path or "").lstrip("/") or None,
        extra=extra,
    )


def get_connection(conn_id: str) -> ResolvedConnection:
    """Resolve ``connection_id`` -> credentials (Airflow first, env URI second)."""
    resolved = _from_airflow(conn_id) or _from_env_uri(conn_id)
    if resolved is None:
        raise KeyError(
            f"Connection '{conn_id}' is not defined. Create an Airflow Connection "
            f"with that id, or export AIRFLOW_CONN_{conn_id.upper()}=<uri>."
        )
    log.debug("Resolved connection %s", resolved.describe())
    return resolved
