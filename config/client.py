"""Client-level configuration: the manifest a DAG is built from.

One document per client, stored as ``etl_client__<client>``. It holds everything
the DAG factory needs at **parse time** — DAG settings, which datasets are
enabled, and their order — and nothing else. Dataset documents hold pipeline
concerns (source, transformations, mappings, target) and are read inside tasks.

That split is the whole point: a DAG file is re-parsed on a timer, so a parse must
cost one Variable read per client rather than one per dataset.

A dataset document may never set a DAG-level property; a manifest may never set a
pipeline property. Without that rule two files eventually disagree about the
schedule and there is no obvious winner.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional

from pydantic import Field, field_validator, model_validator

from config.models import StrictModel

CLIENT_PREFIX = "etl_client__"
CLIENT_INDEX_VARIABLE = "etl_client_index"
DEFAULT_SEQ_ID = 100


def client_variable_key(client: str) -> str:
    return f"{CLIENT_PREFIX}{client}"


def parse_client_key(key: str) -> Optional[str]:
    if not key.startswith(CLIENT_PREFIX):
        return None
    return key[len(CLIENT_PREFIX):] or None


class DagSettings(StrictModel):
    """Airflow-level knobs, all optional with sane defaults."""

    dag_id: Optional[str] = None          # defaults to <client>_etl
    schedule: Optional[str] = None        # None = manual only
    catchup: bool = False
    max_active_runs: int = 1
    max_active_tasks: Optional[int] = None
    tags: List[str] = Field(default_factory=list)
    description: Optional[str] = None
    start_date: str = "2024-01-01"
    retries: int = 0
    retry_delay_seconds: int = 300
    owner: str = "data-platform"

    @field_validator("start_date")
    @classmethod
    def _start_date(cls, value: str) -> str:
        from datetime import datetime

        try:
            datetime.strptime(value, "%Y-%m-%d")
        except ValueError as exc:
            raise ValueError("dag.start_date must be YYYY-MM-DD") from exc
        return value


class Notifications(StrictModel):
    """Where failures go. Emails need an SMTP connection configured in Airflow."""

    emails: List[str] = Field(default_factory=list)
    on_failure: bool = True
    on_retry: bool = False


class DatasetRef(StrictModel):
    """One dataset's place in this client's workflow."""

    dataset: str
    enabled: bool = True
    seq_id: int = DEFAULT_SEQ_ID
    depends_on: List[str] = Field(default_factory=list)
    layers: List[str] = Field(default_factory=lambda: ["staging", "base"])

    @field_validator("layers")
    @classmethod
    def _layers(cls, value: List[str]) -> List[str]:
        for layer in value:
            if layer not in ("staging", "base"):
                raise ValueError(f"layers must be staging/base, got '{layer}'")
        return value

    @model_validator(mode="after")
    def _no_self_dependency(self) -> "DatasetRef":
        if self.dataset in self.depends_on:
            raise ValueError(f"dataset '{self.dataset}' depends_on itself")
        return self


class ClientConfig(StrictModel):
    """The manifest. Everything the factory needs to build one client's DAG."""

    client: str
    dag: DagSettings = Field(default_factory=DagSettings)
    notifications: Notifications = Field(default_factory=Notifications)
    datasets: List[DatasetRef] = Field(default_factory=list)
    description: Optional[str] = None

    @field_validator("client")
    @classmethod
    def _client(cls, value: str) -> str:
        if not value or not value.replace("_", "").replace("-", "").isalnum():
            raise ValueError(f"client '{value}' must be alphanumeric")
        return value

    @model_validator(mode="after")
    def _consistency(self) -> "ClientConfig":
        names = [entry.dataset for entry in self.datasets]
        duplicates = {name for name in names if names.count(name) > 1}
        if duplicates:
            raise ValueError(f"duplicate dataset entries: {sorted(duplicates)}")

        known = set(names)
        for entry in self.datasets:
            unknown = [d for d in entry.depends_on if d not in known]
            if unknown:
                raise ValueError(
                    f"dataset '{entry.dataset}' depends_on {unknown}, which this "
                    f"client does not define (has: {sorted(known)})"
                )
        return self

    # -- derived ----------------------------------------------------------
    @property
    def dag_id(self) -> str:
        return self.dag.dag_id or f"{self.client}_etl"

    def enabled_datasets(self) -> List[DatasetRef]:
        return [entry for entry in self.datasets if entry.enabled]

    def dataset_ref(self, dataset: str) -> Optional[DatasetRef]:
        for entry in self.datasets:
            if entry.dataset == dataset:
                return entry
        return None

    def seq_groups(self) -> List[tuple]:
        """[(seq_id, [datasets])] ascending — the barriers between waves."""
        grouped: Dict[int, List[str]] = {}
        for entry in self.enabled_datasets():
            grouped.setdefault(entry.seq_id, []).append(entry.dataset)
        return [(seq, sorted(names)) for seq, names in sorted(grouped.items())]

    def dependency_map(self) -> Dict[str, List[str]]:
        enabled = {entry.dataset for entry in self.enabled_datasets()}
        return {
            entry.dataset: [d for d in entry.depends_on if d in enabled]
            for entry in self.enabled_datasets()
        }

    def execution_waves(self, strict: bool = False) -> List[List[str]]:
        """Order datasets into waves respecting seq_id then depends_on."""
        entries = {e.dataset: e for e in self.enabled_datasets()}
        edges = self.dependency_map()

        def problem(message: str) -> None:
            if strict:
                raise ValueError(message)

        for name, parents in edges.items():
            for parent in parents:
                if entries[parent].seq_id > entries[name].seq_id:
                    problem(
                        f"'{name}' (seq_id={entries[name].seq_id}) depends_on "
                        f"'{parent}' (seq_id={entries[parent].seq_id}), which would "
                        "run later; lower the dependency's seq_id"
                    )
                    edges[name] = [p for p in edges[name] if p != parent]

        remaining = dict(entries)
        done: set = set()
        waves: List[List[str]] = []
        while remaining:
            current = min(entry.seq_id for entry in remaining.values())
            in_wave = [n for n, e in remaining.items() if e.seq_id == current]
            ready = sorted(n for n in in_wave
                           if all(p in done for p in edges.get(n, [])))
            if not ready:
                problem(
                    "circular or unsatisfiable depends_on among "
                    f"{ {n: [p for p in edges.get(n, []) if p not in done] for n in in_wave} }"
                )
                ready = sorted(in_wave)
                for name in ready:
                    edges[name] = []
            waves.append(ready)
            done.update(ready)
            for name in ready:
                remaining.pop(name)
        return waves

    def validate_graph(self) -> List[List[str]]:
        """Strict ordering check — raises on a broken graph."""
        return self.execution_waves(strict=True)
