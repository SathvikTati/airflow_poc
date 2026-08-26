"""Layer execution.

    extraction -> transformations -> mappings -> validation -> PostgreSQL

Exactly the same code path runs the staging layer (Excel from S3/SFTP/local) and
the base layer (configured SQL over the staging tables). Nothing here is aware
of any particular dataset.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from config.resolver import EffectiveConfig
from extract import extract
from load.postgres_loader import PostgresLoader
from load.schema_manager import SchemaManager
from transform import MappingEngine, TransformationEngine, Validator
from utils.audit import AuditRecorder, utcnow
from utils.db import get_engine
from utils.logging import get_logger

log = get_logger("pipeline")

SUCCESS = "SUCCESS"
FAILED = "FAILED"
SKIPPED = "SKIPPED"


@dataclass
class LayerResult:
    dataset: str
    layer: str
    status: str
    source: str = ""
    target: str = ""
    records_extracted: int = 0
    records_loaded: int = 0
    ephemeral_table: Optional[str] = None
    migrations: List[str] = field(default_factory=list)
    alembic_revision: Optional[str] = None
    validation_issues: List[str] = field(default_factory=list)
    error: Optional[str] = None

    def as_dict(self) -> Dict[str, Any]:
        return {
            "dataset": self.dataset,
            "layer": self.layer,
            "status": self.status,
            "source": self.source,
            "target": self.target,
            "records_extracted": self.records_extracted,
            "records_loaded": self.records_loaded,
            "ephemeral_table": self.ephemeral_table,
            "migrations": self.migrations,
            "alembic_revision": self.alembic_revision,
            "validation_issues": self.validation_issues,
            "error": self.error,
        }


def run_layer(effective: EffectiveConfig, layer: str, run_id: str,
              audit: Optional[AuditRecorder] = None) -> LayerResult:
    """Run one layer of one dataset from its effective configuration."""
    config = effective.layer(layer)
    dataset = effective.dataset
    ephemeral_columns = effective.ephemeral_for(layer)
    persistent_changes = [
        change.model_dump(exclude={"layer"}, exclude_none=True)
        for change in effective.changes_for(layer)
    ]

    log.info("=" * 78)
    log.info("%s/%s / %s -- config v%s%s -> %s",
             effective.client, dataset, layer,
             effective.config_versions.get(layer),
             f" (template {config.metadata.template})" if config.metadata.template else "",
             config.target.qualified_name)
    if ephemeral_columns:
        log.info("Run-scoped (persist=false) columns: %s", ephemeral_columns)
    if persistent_changes:
        log.info("Persistent (persist=true) schema changes: %s", persistent_changes)

    result = LayerResult(dataset=dataset, layer=layer, status=FAILED,
                         target=config.target.qualified_name)
    try:
        extraction = extract(config)
        result.source = extraction.source_description
        result.records_extracted = extraction.row_count

        transformed = TransformationEngine(client=effective.client).apply(
            extraction.dataframe, config.transformations
        )
        mapped = MappingEngine().apply(transformed, config.mappings)
        validated, issues = Validator().validate(mapped, config.validations)
        result.validation_issues = issues

        load_result = PostgresLoader(run_id).load(
            config, validated,
            ephemeral_columns=ephemeral_columns,
            persistent_changes=persistent_changes,
        )
        result.records_loaded = load_result.records_loaded
        result.ephemeral_table = load_result.ephemeral_table
        result.migrations = load_result.migrations
        result.alembic_revision = load_result.alembic_revision
        result.status = SUCCESS
        log.info("%s / %s -> %s (%d extracted, %d loaded)",
                 dataset, layer, SUCCESS, result.records_extracted, result.records_loaded)
    except Exception as exc:
        result.error = f"{type(exc).__name__}: {exc}"
        log.exception("%s / %s failed", dataset, layer)
        raise
    finally:
        if audit is not None:
            _write_audit(audit, effective, layer, run_id, result)
    return result


def _write_audit(audit: AuditRecorder, effective: EffectiveConfig, layer: str,
                 run_id: str, result: LayerResult) -> None:
    fields: Dict[str, Any] = {
        f"{layer}_status": result.status,
        "metrics": {layer: result.as_dict()},
        "end_time": utcnow(),
    }
    if layer == "staging":
        fields["source"] = result.source
        fields["records_extracted"] = result.records_extracted
        fields["records_loaded"] = result.records_loaded
    if result.ephemeral_table:
        fields["ephemeral_objects"] = [result.ephemeral_table]
    if result.error:
        fields["error"] = f"[{layer}] {result.error}"
    audit.record(run_id, effective.dataset, **fields)


def run_dataset(effective: EffectiveConfig, run_id: str,
                audit: Optional[AuditRecorder] = None,
                layers: Optional[List[str]] = None) -> Dict[str, LayerResult]:
    """staging -> base for a single dataset (used by main.py and tests)."""
    layers = layers or ["staging", "base"]
    results: Dict[str, LayerResult] = {}
    for layer in layers:
        if not effective.has_layer(layer):
            log.info("%s has no %s layer; skipping", effective.dataset, layer)
            continue
        results[layer] = run_layer(effective, layer, run_id, audit=audit)
    return results


def cleanup_run(run_id: str, conn_id: str = "postgres") -> List[str]:
    """Drop every run-scoped object created for ``persist: false`` schema changes."""
    manager = SchemaManager(get_engine(conn_id))
    return manager.drop_ephemeral_for_run(run_id)
