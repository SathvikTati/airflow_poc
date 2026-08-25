"""Run auditing.

One row per (run_id, dataset) in ``audit.run_details``, holding the runtime JSON
that produced the run, the effective configuration, per-layer status and counts.
The table itself is created by the Alembic baseline migration.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from sqlalchemy import text

from utils.db import etl_engine
from utils.logging import get_logger

log = get_logger("audit")

# Columns stored as jsonb -- values are json.dumps'd and cast in SQL.
_JSON_COLUMNS = {
    "config_version",
    "runtime_configuration",
    "effective_configuration",
    "applied_overrides",
    "ephemeral_objects",
    "metrics",
}

_ALLOWED_COLUMNS = _JSON_COLUMNS | {
    "client",
    "group_name",
    "source",
    "staging_status",
    "base_status",
    "start_time",
    "end_time",
    "records_extracted",
    "records_loaded",
    "error",
}


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


# Columns merged rather than replaced on conflict, so the staging metrics survive
# the base layer's audit write.
_MERGE_COLUMNS = {"metrics"}


def _bind(column: str) -> str:
    return f"CAST(:{column} AS jsonb)" if column in _JSON_COLUMNS else f":{column}"


def _update_expression(column: str) -> str:
    if column in _MERGE_COLUMNS:
        return (
            f"{column} = COALESCE(audit.run_details.{column}, '{{}}'::jsonb) "
            f"|| {_bind(column)}"
        )
    return f"{column} = {_bind(column)}"


def _value(column: str, value: Any) -> Any:
    if column in _JSON_COLUMNS:
        return json.dumps(value, default=str) if value is not None else None
    return value


class AuditRecorder:
    """Upsert-based audit writer. Never raises into the pipeline."""

    def __init__(self, engine=None) -> None:
        self._engine = engine or etl_engine()

    def record(self, run_id: str, dataset: str, **fields: Any) -> None:
        payload = {k: v for k, v in fields.items() if k in _ALLOWED_COLUMNS}
        unknown = set(fields) - _ALLOWED_COLUMNS
        if unknown:
            raise ValueError(f"Unknown audit columns: {sorted(unknown)}")
        if not payload:
            return

        columns = ["run_id", "dataset", *payload.keys()]
        placeholders = [":run_id", ":dataset", *(_bind(c) for c in payload)]
        updates = ", ".join(_update_expression(c) for c in payload)
        sql = text(
            f"INSERT INTO audit.run_details ({', '.join(columns)}) "
            f"VALUES ({', '.join(placeholders)}) "
            f"ON CONFLICT (run_id, dataset) DO UPDATE SET {updates}"
        )
        params: Dict[str, Any] = {"run_id": run_id, "dataset": dataset}
        params.update({c: _value(c, v) for c, v in payload.items()})

        try:
            with self._engine.begin() as conn:
                conn.execute(sql, params)
        except Exception as exc:  # auditing must not break the ETL run
            log.warning("Could not write audit row for %s/%s: %s", run_id, dataset, exc)

    def fetch(self, run_id: str) -> list:
        with self._engine.begin() as conn:
            rows = conn.execute(
                text(
                    "SELECT dataset, source, staging_status, base_status, "
                    "records_extracted, records_loaded, error "
                    "FROM audit.run_details WHERE run_id = :run_id ORDER BY dataset"
                ),
                {"run_id": run_id},
            )
            return [dict(row._mapping) for row in rows]


def record_runtime_config(run_id: str, runtime_config: Dict[str, Any],
                          note: Optional[str] = None) -> None:
    """Store the raw trigger JSON once per run (design constraint 20)."""
    engine = etl_engine()
    try:
        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO audit.run_config (run_id, runtime_configuration, note, created_at) "
                    "VALUES (:run_id, CAST(:cfg AS jsonb), :note, :created_at) "
                    "ON CONFLICT (run_id) DO UPDATE SET "
                    "runtime_configuration = CAST(:cfg AS jsonb), note = :note"
                ),
                {
                    "run_id": run_id,
                    "cfg": json.dumps(runtime_config, default=str),
                    "note": note,
                    "created_at": utcnow(),
                },
            )
    except Exception as exc:
        log.warning("Could not record runtime config for %s: %s", run_id, exc)
