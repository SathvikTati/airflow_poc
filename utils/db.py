"""SQLAlchemy engine helpers plus the logical-dtype -> Postgres type mapping."""
from __future__ import annotations

import os
import re
from typing import Dict, Optional

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

from utils.connections import get_connection
from utils.logging import get_logger

log = get_logger("db")

_ENGINES: Dict[str, Engine] = {}

# Logical dtypes used in the YAML mappings -> Postgres column types.
SQL_TYPES = {
    "varchar": "varchar",
    "string": "varchar",
    "text": "text",
    "char": "varchar",
    "int": "integer",
    "integer": "integer",
    "bigint": "bigint",
    "smallint": "smallint",
    "numeric": "numeric",
    "decimal": "numeric",
    "float": "double precision",
    "double": "double precision",
    "bool": "boolean",
    "boolean": "boolean",
    "date": "date",
    "timestamp": "timestamp",
    "datetime": "timestamp",
    "json": "jsonb",
    "jsonb": "jsonb",
}

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def sql_type(dtype: Optional[str]) -> str:
    key = (dtype or "varchar").strip().lower()
    if key not in SQL_TYPES:
        raise ValueError(
            f"Unsupported dtype '{dtype}'. Supported: {sorted(set(SQL_TYPES))}"
        )
    return SQL_TYPES[key]


def quote_ident(name: str) -> str:
    """Validate + quote an identifier coming from configuration."""
    if not _IDENT_RE.match(name or ""):
        raise ValueError(
            f"Invalid SQL identifier '{name}'. Use letters, digits and underscores."
        )
    return f'"{name}"'


def get_engine(conn_id: str = "postgres", database: Optional[str] = None) -> Engine:
    cache_key = f"{conn_id}:{database or ''}"
    if cache_key not in _ENGINES:
        conn = get_connection(conn_id)
        url = conn.sqlalchemy_url(database)
        log.debug("Creating engine for %s", conn.describe())
        _ENGINES[cache_key] = create_engine(url, pool_pre_ping=True)
    return _ENGINES[cache_key]


def etl_engine() -> Engine:
    """Engine for the framework's own tables (audit, Alembic version table)."""
    url = os.environ.get("ETL_DB_URL")
    if url:
        if url not in _ENGINES:
            _ENGINES[url] = create_engine(url, pool_pre_ping=True)
        return _ENGINES[url]
    return get_engine("postgres")
