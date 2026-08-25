"""PostgreSQL loader.

Given the effective configuration, the loader:
  1. creates the target table when it does not exist (columns come from the
     mappings, so a brand new dataset needs no DDL script);
  2. routes ``persist: true`` schema changes through Alembic;
  3. keeps ``persist: false`` schema changes out of the permanent table and
     materialises them in a run-scoped ephemeral table instead;
  4. writes the rows (truncate/append per configuration).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Sequence, Tuple

import pandas as pd

from config.models import DatasetConfig
from load.schema_manager import SchemaManager
from utils.db import get_engine
from utils.logging import get_logger

log = get_logger("load.postgres")


@dataclass
class LoadResult:
    table: str
    records_loaded: int
    created_table: bool = False
    columns_loaded: List[str] = field(default_factory=list)
    ephemeral_table: Optional[str] = None
    ephemeral_columns: Dict[str, str] = field(default_factory=dict)
    migrations: List[str] = field(default_factory=list)
    alembic_revision: Optional[str] = None


class PostgresLoader:
    def __init__(self, run_id: str) -> None:
        self.run_id = run_id

    def load(self, config: DatasetConfig, frame: pd.DataFrame,
             ephemeral_columns: Optional[Dict[str, str]] = None,
             persistent_changes: Optional[Sequence[Dict[str, str]]] = None) -> LoadResult:
        target = config.target
        engine = get_engine(target.connection.connection_id)
        schema_manager = SchemaManager(engine)
        ephemeral_columns = dict(ephemeral_columns or {})
        persistent_changes = list(persistent_changes or [])

        effective_columns = config.effective_columns()
        permanent_columns = [
            (name, dtype) for name, dtype in effective_columns
            if name not in ephemeral_columns
        ]

        schema_manager.ensure_schema(target.db_schema)
        created = False
        if not schema_manager.table_exists(target.db_schema, target.table):
            schema_manager.create_table(target.db_schema, target.table, permanent_columns)
            created = True

        result = LoadResult(
            table=target.qualified_name,
            records_loaded=0,
            created_table=created,
            ephemeral_columns=ephemeral_columns,
        )

        # 1. explicit persist=true changes from the runtime JSON
        if persistent_changes:
            change_result = schema_manager.apply_persistent_changes(
                target.db_schema, target.table, persistent_changes,
                context=f"{config.metadata.dataset}/{config.metadata.layer}",
            )
            result.migrations.extend(change_result.applied)
            result.alembic_revision = change_result.revision

        # 2. columns declared permanently in YAML but not yet in the database
        #    (a permanent config change is a permanent schema change).
        drift = self._drift(schema_manager, target.db_schema, target.table, permanent_columns)
        if drift:
            change_result = schema_manager.apply_persistent_changes(
                target.db_schema, target.table, drift,
                context=f"{config.metadata.dataset}/{config.metadata.layer} config drift",
            )
            result.migrations.extend(change_result.applied)
            result.alembic_revision = change_result.revision or result.alembic_revision

        # 3. write the permanent table
        physical = set(schema_manager.physical_columns(target.db_schema, target.table))
        load_columns = [name for name, _ in permanent_columns if name in physical]
        skipped = [name for name, _ in permanent_columns if name not in physical]
        if skipped:
            log.warning("Columns %s are not present in %s and will not be loaded",
                        skipped, target.qualified_name)

        if target.load_strategy == "truncate":
            schema_manager.truncate(target.db_schema, target.table)
            log.info("Truncated %s before load", target.qualified_name)

        payload = _prepare(frame, load_columns)
        self._insert(engine, target.db_schema, target.table, payload)
        result.records_loaded = len(payload)
        result.columns_loaded = load_columns
        log.info("Loaded %d row(s) into %s (%d column(s))",
                 len(payload), target.qualified_name, len(load_columns))

        # 4. temporary schema changes live only in the ephemeral table
        if ephemeral_columns:
            ephemeral_table = schema_manager.create_ephemeral_table(
                f"{target.db_schema}_{target.table}", effective_columns, self.run_id
            )
            eph_schema, eph_name = ephemeral_table.split(".", 1)
            full_payload = _prepare(frame, [name for name, _ in effective_columns])
            self._insert(engine, eph_schema, eph_name, full_payload)
            result.ephemeral_table = ephemeral_table
            log.info(
                "Temporary schema change(s) %s materialised in %s for this run only; "
                "%s is unchanged",
                sorted(ephemeral_columns), ephemeral_table, target.qualified_name,
            )
        return result

    @staticmethod
    def _drift(schema_manager: SchemaManager, schema: str, table: str,
               permanent_columns: Sequence[Tuple[str, str]]) -> List[Dict[str, str]]:
        physical = set(schema_manager.physical_columns(schema, table))
        if not physical:
            return []
        return [
            {"op": "add_column", "column": name, "dtype": dtype}
            for name, dtype in permanent_columns
            if name not in physical
        ]

    @staticmethod
    def _insert(engine, schema: str, table: str, frame: pd.DataFrame) -> None:
        if frame.empty:
            log.warning("Nothing to insert into %s.%s", schema, table)
            return
        frame.to_sql(table, engine, schema=schema, if_exists="append", index=False,
                     method="multi", chunksize=500)


def _prepare(frame: pd.DataFrame, columns: Sequence[str]) -> pd.DataFrame:
    missing = [column for column in columns if column not in frame.columns]
    if missing:
        raise KeyError(
            f"Mapped data is missing column(s) {missing}; available: {list(frame.columns)}"
        )
    payload = frame[list(columns)].copy()
    # psycopg2 wants None, not NaN/NaT/pd.NA
    return payload.astype(object).where(pd.notnull(payload), None)
