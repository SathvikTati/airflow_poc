-- Runs once on first Postgres start. Creates the ETL database/role; the
-- staging / base / audit / ephemeral schemas are created by the Alembic baseline.
CREATE ROLE etl WITH LOGIN PASSWORD 'etl';
CREATE DATABASE etl OWNER etl;
GRANT ALL PRIVILEGES ON DATABASE etl TO etl;
