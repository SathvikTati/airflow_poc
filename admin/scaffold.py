"""Starter documents for new clients, datasets and templates.

Everything created through the UI starts from one of these, so a new object is
valid the moment it exists rather than after someone remembers every required
field. Each scaffold deliberately validates as-is.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional


def client_manifest(client: str, schedule: Optional[str] = None) -> Dict[str, Any]:
    """A manifest with no datasets yet -- valid, and runs nothing."""
    return {
        "client": client,
        "description": f"ETL workflow for client '{client}'",
        "dag": {
            "dag_id": f"{client}_etl",
            "schedule": schedule or None,
            "catchup": False,
            "max_active_runs": 1,
            "tags": [client],
            "retries": 0,
        },
        "notifications": {"emails": [], "on_failure": True},
        "datasets": [],
    }


def _table(client: str, dataset: str) -> str:
    """Client-scoped table name.

    Config identity is (client, dataset), but *target tables* are global: two
    clients with a dataset of the same name would otherwise write each other's
    rows. Prefixing with the client keeps them apart by default.
    """
    return f"{client}_{dataset}"


def staging_document(client: str, dataset: str) -> Dict[str, Any]:
    """A minimal local-file staging config: edit the path and columns."""
    return {
        "metadata": {
            "name": dataset,
            "client": client,
            "dataset": dataset,
            "layer": "staging",
            "version": 1,
            "source_system": "LOCAL_FILESYSTEM",
            "description": f"Staging load for {dataset}",
        },
        "source": {
            "type": "local",
            "connection": {"connection_id": "postgres"},
            "path": "${ETL_LOCAL_IMPORT_DIR}/" + f"{dataset}.xlsx",
            "file_type": "xlsx",
            "sheet_name": dataset,
        },
        "target": {
            "type": "postgresql",
            "connection": {"connection_id": "postgres"},
            "schema": "staging",
            "table": f"{_table(client, dataset)}_stg",
            "load_strategy": "truncate",
        },
        "data_extractor": {"flat_file_columns": [f"{dataset}_id"]},
        "transformations": [{"field": f"{dataset}_id", "operations": ["trim"]}],
        "mappings": [
            {"source_field": f"{dataset}_id", "target_field": f"{dataset}_id",
             "mapping_type": "direct", "source_dtype": "varchar",
             "target_dtype": "varchar"},
            {"source_field": None, "target_field": "created_by",
             "mapping_type": "default", "default_value": "etl_connector",
             "target_dtype": "varchar"},
        ],
        "validations": {
            "on_error": "fail",
            "rules": [{"field": f"{dataset}_id", "rules": ["not_null", "unique"]}],
        },
    }


def base_document(client: str, dataset: str) -> Dict[str, Any]:
    """A minimal base config reading the matching staging table."""
    return {
        "metadata": {
            "name": dataset,
            "client": client,
            "dataset": dataset,
            "layer": "base",
            "version": 1,
            "source_system": "PostgreSQL",
            "description": f"Curated {dataset}",
        },
        "source": {
            "type": "postgresql",
            "connection": {"connection_id": "postgres"},
            "schema": "staging",
            "table": f"{_table(client, dataset)}_stg",
        },
        "target": {
            "type": "postgresql",
            "connection": {"connection_id": "postgres"},
            "schema": "base",
            "table": _table(client, dataset),
            "load_strategy": "truncate",
        },
        "data_extractor": {
            "query": f"SELECT {dataset}_id\n"
                     f"FROM staging.{_table(client, dataset)}_stg\n"},
        "mappings": [
            {"source_field": f"{dataset}_id", "target_field": f"{dataset}_id",
             "mapping_type": "direct", "target_dtype": "varchar"},
            {"source_field": None, "target_field": "record_source",
             "mapping_type": "default",
             "default_value": f"staging.{_table(client, dataset)}_stg",
             "target_dtype": "varchar"},
        ],
    }


def from_template(client: str, dataset: str, layer: str, template: str,
                  version: int, params: List[str]) -> Dict[str, Any]:
    """An instance that extends a template, pinned, with the params stubbed out."""
    return {
        "extends": f"{template}@{version}",
        "with": {name: f"CHANGE_ME_{name}" for name in params},
        "metadata": {
            "name": dataset,
            "client": client,
            "dataset": dataset,
            "layer": layer,
            "version": 1,
        },
        "override": {},
    }


def template_document(name: str) -> Dict[str, Any]:
    """A template skeleton with one parameter, so the shape is obvious."""
    return {
        "template": {
            "name": name,
            "version": 1,
            "description": f"Reusable {name} configuration",
            "params": ["table"],
        },
        "metadata": {
            "source_system": "LOCAL_FILESYSTEM",
            "description": f"Built from the {name} template",
        },
        "source": {
            "type": "local",
            "connection": {"connection_id": "postgres"},
            "path": "${ETL_LOCAL_IMPORT_DIR}/{{ table }}.xlsx",
            "file_type": "xlsx",
            "sheet_name": "{{ table }}",
        },
        "target": {
            "type": "postgresql",
            "connection": {"connection_id": "postgres"},
            "schema": "staging",
            "table": "{{ table }}",
            "load_strategy": "truncate",
        },
        "data_extractor": {"flat_file_columns": ["id"]},
        "transformations": [{"field": "id", "operations": ["trim"]}],
        "mappings": [
            {"source_field": "id", "target_field": "id", "mapping_type": "direct",
             "source_dtype": "varchar", "target_dtype": "varchar"},
        ],
    }
