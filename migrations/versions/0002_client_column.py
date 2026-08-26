"""Client scoping for audit rows.

Identity is (client, dataset): two clients may both have an "employees" dataset,
so an audit row must say which client's run it belongs to.

Revision ID: 0002_client_column
Revises: 0001_baseline
"""
from alembic import op
import sqlalchemy as sa

revision = "0002_client_column"
down_revision = "0001_baseline"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("run_details", sa.Column("client", sa.String(250)), schema="audit")
    op.create_index("ix_run_details_client", "run_details", ["client"], schema="audit")
    # group_name was the directory-derived label; client supersedes it.
    op.execute("UPDATE audit.run_details SET client = group_name WHERE client IS NULL")


def downgrade():
    op.drop_index("ix_run_details_client", table_name="run_details", schema="audit")
    op.drop_column("run_details", "client", schema="audit")
