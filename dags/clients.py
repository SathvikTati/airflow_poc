"""Emits one Airflow DAG per client, generated from that client's manifest.

This file never changes when a client is added: it lists client manifests and
hands each to the factory. A manifest that cannot be built becomes a visible
broken DAG for that client alone, so one bad configuration does not take the
others down with it.

Parse cost is one Variable read per client. Dataset documents, templates and
functions are read inside tasks -- see etl/dag_factory.py.

Note: Airflow only treats a file as a DAG file when its contents mention
"airflow" (airflow.utils.file.might_contain_dag_via_default_heuristic). The DAG
import below is what satisfies that heuristic, so do not remove it -- without it
this file is silently skipped and no DAGs appear at all.
"""
from __future__ import annotations

import os
import sys
from typing import Dict

PROJECT_ROOT = os.environ.get("ETL_PROJECT_ROOT", "/opt/project")
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

try:  # Airflow 3
    from airflow.sdk import DAG
except ImportError:  # Airflow 2
    from airflow import DAG

from etl.dag_factory import build_dag, build_placeholder_dag
from utils.logging import get_logger

log = get_logger("dags.clients")

built: Dict[str, DAG] = {}


def _clients():
    from config.store import get_store

    try:
        return get_store().clients()
    except Exception as exc:
        log.error("Cannot list clients: %s", exc)
        return []


for _client in _clients():
    try:
        from config.store import get_store

        _manifest = get_store().load_client(_client)
        built[_manifest.dag_id] = build_dag(_manifest)
        log.info("Built DAG '%s' for client '%s'", _manifest.dag_id, _client)
    except Exception as _exc:  # one bad client must not break the others
        log.error("Client '%s' manifest is invalid: %s", _client, _exc)
        built[f"{_client}_etl"] = build_placeholder_dag(_client, str(_exc))

# Airflow discovers DAGs in module globals.
globals().update(built)
