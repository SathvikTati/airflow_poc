"""Airflow REST API client.

Every write goes through here rather than the ORM, for one reason: Airflow only
records an edit in its audit log when it arrives through the API. Writing
directly to the metadata database would leave changes unattributed.

Authentication is the user's own Airflow credentials, exchanged for a token. The
UI therefore has no user store, and roles are enforced by Airflow -- a viewer's
write comes back as 403 and is surfaced as-is.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any, Dict, List, Optional

import requests

from utils.logging import get_logger

log = get_logger("admin.api")

BASE_URL = os.environ.get("ETL_AIRFLOW_API_URL", "http://airflow:8080")
TIMEOUT = float(os.environ.get("ETL_AIRFLOW_API_TIMEOUT", "20"))


class AirflowError(RuntimeError):
    def __init__(self, status: int, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.message = message

    @property
    def is_forbidden(self) -> bool:
        return self.status == 403


@dataclass
class Session:
    username: str
    token: str

    @property
    def headers(self) -> Dict[str, str]:
        return {"Authorization": f"Bearer {self.token}",
                "Content-Type": "application/json"}


def login(username: str, password: str) -> Optional[Session]:
    """Exchange Airflow credentials for a token, or None when they are wrong."""
    try:
        response = requests.post(
            f"{BASE_URL}/auth/token", timeout=TIMEOUT,
            json={"username": username, "password": password})
    except requests.RequestException as exc:
        raise AirflowError(503, f"Cannot reach Airflow at {BASE_URL}: {exc}") from exc
    if response.status_code >= 400:
        return None
    token = response.json().get("access_token")
    return Session(username=username, token=token) if token else None


def _request(session: Session, method: str, path: str,
             **kwargs) -> Any:
    try:
        response = requests.request(method, f"{BASE_URL}{path}",
                                    headers=session.headers, timeout=TIMEOUT,
                                    **kwargs)
    except requests.RequestException as exc:
        raise AirflowError(503, f"Airflow API unreachable: {exc}") from exc
    if response.status_code == 403:
        raise AirflowError(403, f"'{session.username}' is not allowed to do that "
                                "(Airflow returned 403 -- viewer role?)")
    if response.status_code >= 400:
        detail = ""
        try:
            detail = response.json().get("detail") or response.text[:300]
        except ValueError:
            detail = response.text[:300]
        raise AirflowError(response.status_code, f"Airflow API {response.status_code}: {detail}")
    if not response.content:
        return None
    return response.json()


# -- variables --------------------------------------------------------------
def set_variable(session: Session, key: str, value: str,
                 description: Optional[str] = None) -> None:
    """Create or update a Variable through the API, so the edit is audited."""
    payload = {"key": key, "value": value}
    if description is not None:
        payload["description"] = description
    try:
        _request(session, "PATCH", f"/api/v2/variables/{key}", json=payload)
    except AirflowError as exc:
        if exc.status == 404:
            _request(session, "POST", "/api/v2/variables", json=payload)
        else:
            raise


def delete_variable(session: Session, key: str) -> None:
    _request(session, "DELETE", f"/api/v2/variables/{key}")


# -- runs -------------------------------------------------------------------
def dag_runs(session: Session, dag_id: str, limit: int = 20) -> List[Dict[str, Any]]:
    payload = _request(
        session, "GET", f"/api/v2/dags/{dag_id}/dagRuns",
        params={"limit": limit, "order_by": "-run_after"}) or {}
    return payload.get("dag_runs", [])


def dag_details(session: Session, dag_id: str) -> Dict[str, Any]:
    return _request(session, "GET", f"/api/v2/dags/{dag_id}") or {}


def trigger_dag(session: Session, dag_id: str, conf: Dict[str, Any]) -> Dict[str, Any]:
    return _request(session, "POST", f"/api/v2/dags/{dag_id}/dagRuns",
                    json={"conf": conf, "logical_date": None}) or {}


def task_instances(session: Session, dag_id: str, run_id: str) -> List[Dict[str, Any]]:
    payload = _request(
        session, "GET",
        f"/api/v2/dags/{dag_id}/dagRuns/{run_id}/taskInstances") or {}
    return payload.get("task_instances", [])
