"""Database-backed configuration store.

The database is the source of truth for dataset configuration. Each row is one
version of one (dataset, layer) document; exactly one row per pair is active,
enforced by a partial unique index rather than by convention.

YAML files remain the seed (scripts/import_configs.py) and the offline fallback.

Revision ID: 0002_config_store
Revises: 0001_baseline
"""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "0002_config_store"
down_revision = "0001_baseline"
branch_labels = None
depends_on = None


def upgrade():
    op.execute('CREATE SCHEMA IF NOT EXISTS "config"')

    op.create_table(
        "dataset_config",
        sa.Column("id", sa.BigInteger, primary_key=True, autoincrement=True),
        sa.Column("dataset", sa.String(250), nullable=False),
        sa.Column("layer", sa.String(20), nullable=False),
        sa.Column("version", sa.Integer, nullable=False),
        sa.Column("group_name", sa.String(250)),
        # The document exactly as authored -- ${ENV_VAR} placeholders are kept
        # verbatim and expanded per environment at load time.
        sa.Column("payload", postgresql.JSONB, nullable=False),
        sa.Column("is_active", sa.Boolean, nullable=False, server_default=sa.text("true")),
        sa.Column("updated_by", sa.String(250)),
        sa.Column("updated_at", sa.DateTime(timezone=True)),
        sa.Column("note", sa.Text),
        sa.UniqueConstraint("dataset", "layer", "version",
                            name="uq_dataset_config_version"),
        sa.CheckConstraint("layer in ('staging','base')", name="ck_dataset_config_layer"),
        schema="config",
    )

    # Exactly one active version per (dataset, layer) -- enforced, not assumed.
    op.execute(
        'CREATE UNIQUE INDEX uq_dataset_config_active '
        'ON "config".dataset_config (dataset, layer) WHERE is_active'
    )
    op.create_index("ix_dataset_config_dataset", "dataset_config", ["dataset"],
                    schema="config")


def downgrade():
    op.drop_index("ix_dataset_config_dataset", table_name="dataset_config", schema="config")
    op.execute('DROP INDEX IF EXISTS "config".uq_dataset_config_active')
    op.drop_table("dataset_config", schema="config")
    op.execute('DROP SCHEMA IF EXISTS "config" CASCADE')
