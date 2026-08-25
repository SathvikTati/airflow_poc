"""Filesystem locations used by the framework.

Everything is derived from ETL_PROJECT_ROOT so the same code works inside the
Airflow container (/opt/project) and on a laptop (the repo checkout).
"""
from __future__ import annotations

import os
from pathlib import Path


def project_root() -> Path:
    env = os.environ.get("ETL_PROJECT_ROOT")
    if env:
        return Path(env).resolve()
    return Path(__file__).resolve().parent.parent


def configs_dir() -> Path:
    env = os.environ.get("ETL_CONFIGS_DIR")
    return Path(env).resolve() if env else project_root() / "configs"


def config_versions_dir() -> Path:
    """Where superseded config versions are archived (see config.persistence)."""
    path = configs_dir() / "_versions"
    path.mkdir(parents=True, exist_ok=True)
    return path


def work_dir() -> Path:
    """Scratch space where source connectors materialise remote files."""
    env = os.environ.get("ETL_WORK_DIR")
    path = Path(env) if env else project_root() / "data" / "work"
    path.mkdir(parents=True, exist_ok=True)
    return path


def logs_dir() -> Path:
    path = project_root() / "logs"
    try:
        path.mkdir(parents=True, exist_ok=True)
    except OSError:  # read-only mount -- logging falls back to stdout
        pass
    return path


def apply_env_defaults() -> None:
    """Sensible defaults so configs using ${VAR} resolve outside Docker too."""
    os.environ.setdefault("ETL_LOCAL_IMPORT_DIR", str(project_root() / "data" / "local"))
    os.environ.setdefault("ETL_S3_BUCKET", "etl-imports")
