#!/usr/bin/env bash
# Bootstraps the POC container: Airflow metadata DB, the ETL baseline migration
# (Alembic), then Airflow itself.
#
# `airflow standalone` on Airflow 3 starts the api-server, scheduler,
# dag-processor and triggerer in one process group -- right-sized for a POC.
set -euo pipefail

echo "[entrypoint] airflow db migrate"
airflow db migrate

echo "[entrypoint] alembic upgrade head (ETL staging/base/audit schemas)"
cd /opt/project && alembic upgrade head

# Seed Airflow Connections into the metastore so they are editable in the UI
# (Admin -> Connections). `connections get` first: never clobber a UI edit.
bootstrap_connection() {
  local conn_id="$1" uri="$2"
  if [ -z "$uri" ]; then return 0; fi
  if airflow connections get "$conn_id" >/dev/null 2>&1; then
    echo "[entrypoint] connection '$conn_id' already exists -- leaving it alone"
    return 0
  fi
  # `get` also fails when a row exists but cannot be decrypted (the Fernet key
  # changed). Drop it and recreate, and never let this stop the container booting.
  airflow connections delete "$conn_id" >/dev/null 2>&1 || true
  if airflow connections add "$conn_id" --conn-uri "$uri" >/dev/null 2>&1; then
    echo "[entrypoint] connection '$conn_id' created (editable in the UI)"
  else
    echo "[entrypoint] WARNING: could not create connection '$conn_id'"
  fi
  return 0
}

echo "[entrypoint] bootstrapping Airflow Connections"
bootstrap_connection postgres        "${ETL_BOOTSTRAP_CONN_POSTGRES:-}"
bootstrap_connection sftp_employees  "${ETL_BOOTSTRAP_CONN_SFTP_EMPLOYEES:-}"
bootstrap_connection aws_imports     "${ETL_BOOTSTRAP_CONN_AWS_IMPORTS:-}"

# SimpleAuthManager reads its password file as {"user": "password"} and only
# generates a password for users missing from it, so seeding it makes ours stick.
echo "[entrypoint] seeding Airflow UI passwords"
python - <<'PYEOF'
import json, os
from airflow.api_fastapi.auth.managers.simple.simple_auth_manager import SimpleAuthManager

path = SimpleAuthManager.get_generated_password_file()
try:
    existing = json.load(open(path)) if os.path.exists(path) else {}
except ValueError:
    existing = {}

wanted = {}
for entry in (os.environ.get("AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS") or "").split(","):
    if ":" not in entry:
        continue
    username = entry.split(":", 1)[0].strip()
    password = os.environ.get(f"ETL_UI_PASSWORD_{username.upper()}")
    if password:
        wanted[username] = password

if wanted:
    existing.update(wanted)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as handle:
        json.dump(existing, handle)
    print(f"[entrypoint] seeded {len(wanted)} UI password(s) into {path}")
PYEOF

echo "[entrypoint] seeding config Variables from YAML if none exist"
python /opt/project/scripts/import_configs.py --if-empty

echo "[entrypoint] airflow version: $(airflow version)"
echo "[entrypoint] starting airflow standalone"
exec airflow standalone
