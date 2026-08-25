"""Generate the three sample Excel files and publish them to their sources.

    customer_address.xlsx -> S3 (MinIO bucket)
    employees.xlsx        -> data/sftp  (mounted as /imports in the SFTP server)
    departments.xlsx      -> data/local (mounted filesystem)

The data is deliberately messy (padding, mixed case, separators in ids) so the
configured transformations have something visible to do. ``location`` exists in
employees.xlsx but is not extracted by the permanent config -- demos 8 and 9 add
it through the runtime JSON.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

sys.path.insert(0, os.environ.get("ETL_PROJECT_ROOT", str(Path(__file__).resolve().parent.parent)))

import pandas as pd

from utils.logging import get_logger
from utils.paths import apply_env_defaults, project_root

log = get_logger("seed")

EMPLOYEES = [
    # employee_id, first_name, last_name, department_id, location, hire_date, salary
    (" emp-001 ", " john", "SMITH ", "dept_10", "Bengaluru", "2019-04-01", 82000),
    ("emp_002", "priya ", "sharma", " dept-10", "Pune", "2020-07-15", 91000),
    (" EMP-003", "MICHAEL", " o'neill", "dept 20", "London", "2018-01-09", 105000),
    ("emp-004 ", "sara", "khan ", "dept_20", "London", "2021-11-02", 78000),
    ("emp_005", " david", "chen", " dept-30", "Singapore", "2022-03-21", 67000),
    ("EMP 006", "ananya", " iyer ", "dept_30", "Bengaluru", "2023-06-12", 59000),
    ("emp-007", "thomas ", "mueller", "dept-40", "Berlin", "2017-09-30", 118000),
    (" emp_008 ", "grace", "adeyemi", " dept 40 ", "Lagos", "2024-02-05", 64000),
]

DEPARTMENTS = [
    # department_id, department_name, cost_center, manager_id
    ("dept_10", " data   platform ", "cc-1001", "emp-003"),
    (" dept-20", "customer OPERATIONS", "cc-1002", "emp-004"),
    ("dept 30", "finance ", "cc-1003", "emp-005"),
    ("dept-40", " people  and culture", "cc-1004", "emp-007"),
]

CUSTOMER_ADDRESS = [
    # customer_id, account_id, first_name, last_name, address_line1, address_line2,
    # city, state, postal_code, country
    (" cust-1001 ", "acct 4711", "olivia", "BENNETT ", "12 Market St", "Suite 300",
     "san francisco", "ca", "94105", "us"),
    ("cust_1002", "ACCT-88123", " liam", "torres", "455 Pine Ave", None,
     "AUSTIN", " tx", "7301", "US"),
    ("CUST 1003", "acct/561", "emma ", " walsh", "9 Rue Royale", "Apt 4B",
     "montreal", "qc", "H2Y1A1", "ca"),
    ("cust-1004", "5309", "noah", "patel ", "88 King's Road", None,
     "london", "ldn", "SW1A 1AA", "gb"),
    (" cust_1005", "acct-70012", "ava", "nguyen", "220 Lakeview Dr", "Building C",
     "seattle", "wa", "98109", "us"),
    ("cust-1006", "acct 3", "ethan ", "brooks", "77 Yonge St", None,
     "toronto", "on", "M5E1J9", "CA"),
]


def _frame(rows, columns) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=columns)


def _write(frame: pd.DataFrame, path: Path, sheet_name: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with pd.ExcelWriter(path, engine="openpyxl") as writer:
        frame.to_excel(writer, sheet_name=sheet_name, index=False)
    log.info("Wrote %s (%d rows, sheet '%s')", path, len(frame), sheet_name)
    return path


def upload_to_s3(path: Path, key: str) -> None:
    """Uses the same connection_id the ETL config uses -- no hardcoded secrets."""
    import boto3
    from botocore.exceptions import ClientError

    from utils.connections import get_connection

    conn = get_connection("aws_imports")
    extra = conn.extra or {}
    bucket = os.environ.get("ETL_S3_BUCKET", "etl-imports")
    client = boto3.session.Session(
        aws_access_key_id=conn.login,
        aws_secret_access_key=conn.password,
        region_name=extra.get("region_name", "us-east-1"),
    ).client("s3", endpoint_url=extra.get("endpoint_url"))

    try:
        client.head_bucket(Bucket=bucket)
    except ClientError:
        log.info("Creating bucket %s", bucket)
        client.create_bucket(Bucket=bucket)

    client.upload_file(str(path), bucket, key)
    log.info("Uploaded s3://%s/%s", bucket, key)


def main() -> int:
    apply_env_defaults()
    root = project_root()
    local_dir = Path(os.environ["ETL_LOCAL_IMPORT_DIR"])

    employees = _frame(EMPLOYEES, ["employee_id", "first_name", "last_name",
                                   "department_id", "location", "hire_date", "salary"])
    departments = _frame(DEPARTMENTS, ["department_id", "department_name",
                                       "cost_center", "manager_id"])
    customers = _frame(CUSTOMER_ADDRESS, ["customer_id", "account_id", "first_name",
                                          "last_name", "address_line1", "address_line2",
                                          "city", "state", "postal_code", "country"])

    # local filesystem source
    _write(departments, local_dir / "departments.xlsx", "departments")
    # SFTP source (this directory is the SFTP server's /imports)
    _write(employees, root / "data" / "sftp" / "employees.xlsx", "employees")
    # S3 source
    s3_file = _write(customers, root / "data" / "s3" / "customer_address.xlsx",
                     "customer_address")

    try:
        upload_to_s3(s3_file, "imports/customer_address.xlsx")
    except Exception as exc:
        log.error("Could not upload to S3/MinIO: %s", exc)
        log.error("Start MinIO first: docker compose up -d minio")
        return 1

    log.info("Seeding complete.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
