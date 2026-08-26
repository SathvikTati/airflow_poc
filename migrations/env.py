"""Alembic environment.

Alembic owns *database schema* only (design constraint 17). The URL comes from
ETL_DB_URL or from the ``postgres`` Airflow Connection -- never from alembic.ini,
so no credential is committed.

ETL uses its own Alembic version table so it does not conflict with Airflow's
Alembic migration history.
"""
from __future__ import annotations

import os
import sys
from logging.config import fileConfig

from alembic import context
from sqlalchemy import engine_from_config, pool

sys.path.insert(0, os.environ.get("ETL_PROJECT_ROOT", os.getcwd()))

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)


def _database_url() -> str:
    url = os.environ.get("ETL_DB_URL")
    if url:
        return url

    from utils.connections import get_connection

    return get_connection("postgres").sqlalchemy_url()


config.set_main_option("sqlalchemy.url", _database_url())

# The framework generates explicit revisions; there is no declarative metadata.
target_metadata = None

# IMPORTANT:
# Airflow has its own Alembic migration table called `alembic_version`.
# ETL must use a separate table so the two migration histories never collide.
ETL_VERSION_TABLE = "etl_alembic_version"


def run_migrations_offline() -> None:
    context.configure(
        url=config.get_main_option("sqlalchemy.url"),
        target_metadata=target_metadata,
        literal_binds=True,
        include_schemas=True,
        version_table=ETL_VERSION_TABLE,
        dialect_opts={"paramstyle": "named"},
    )

    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    connectable = engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )

    with connectable.connect() as connection:
        context.configure(
            connection=connection,
            target_metadata=target_metadata,
            include_schemas=True,
            version_table=ETL_VERSION_TABLE,
        )

        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()