"""Baseline: ETL schemas and audit tables.

Dataset tables themselves are created from configuration by the loader (that is
what makes a new dataset a config-only change); Alembic owns this baseline and
every *subsequent persistent change* to those tables.

Revision ID: 0001_baseline
Revises: None
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "0001_baseline"
down_revision = None
branch_labels = None
depends_on = None

SCHEMAS = ("staging", "base", "audit", "ephemeral")


def upgrade():
    for schema in SCHEMAS:
        op.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')

    op.create_table(
        "run_details",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("run_id", sa.String(250), nullable=False),
        sa.Column("dataset", sa.String(250), nullable=False),
        sa.Column("group_name", sa.String(250)),
        sa.Column("config_version", postgresql.JSONB),
        sa.Column("runtime_configuration", postgresql.JSONB),
        sa.Column("effective_configuration", postgresql.JSONB),
        sa.Column("applied_overrides", postgresql.JSONB),
        sa.Column("source", sa.String(500)),
        sa.Column("staging_status", sa.String(30)),
        sa.Column("base_status", sa.String(30)),
        sa.Column("start_time", sa.DateTime(timezone=True)),
        sa.Column("end_time", sa.DateTime(timezone=True)),
        sa.Column("records_extracted", sa.Integer),
        sa.Column("records_loaded", sa.Integer),
        sa.Column("ephemeral_objects", postgresql.JSONB),
        sa.Column("metrics", postgresql.JSONB),
        sa.Column("error", sa.Text),
        sa.UniqueConstraint("run_id", "dataset", name="uq_run_details_run_dataset"),
        schema="audit",
    )
    op.create_index("ix_run_details_run_id", "run_details", ["run_id"], schema="audit")

    # The raw trigger JSON, recorded once per run (design constraint 20).
    op.create_table(
        "run_config",
        sa.Column("run_id", sa.String(250), primary_key=True),
        sa.Column("runtime_configuration", postgresql.JSONB),
        sa.Column("note", sa.Text),
        sa.Column("created_at", sa.DateTime(timezone=True)),
        schema="audit",
    )


def downgrade():
    op.drop_table("run_config", schema="audit")
    op.drop_index("ix_run_details_run_id", table_name="run_details", schema="audit")
    op.drop_table("run_details", schema="audit")
    for schema in reversed(SCHEMAS):
        op.execute(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
