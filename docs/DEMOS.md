# Demo runbook

Every scenario from the brief, with the exact command and what to look at. The trigger
JSON for each lives in `demo/`.

## Setup

```bash
export AIRFLOW_UID=$(id -u)
docker compose build
docker compose up -d postgres minio sftp
docker compose run --rm seed
docker compose up -d airflow
docker compose exec airflow airflow dags unpause generic_etl_dag
```

Two shell aliases used below:

```bash
trigger() {   # trigger(<demo-file>, <run-id>)
  docker compose exec airflow bash -lc \
    "airflow dags trigger generic_etl_dag -c \"\$(cat /opt/project/demo/$1)\" -r $2"
}
psql() { docker compose exec -T postgres psql -U etl -d etl "$@"; }
```

Reset between demos that use `persist: true`:

```bash
docker compose exec airflow bash -lc "cd /opt/project && python scripts/reset_demos.py --drop-data"
```

---

## Demo 1 — run everything

```bash
trigger 01_run_everything.json demo1
psql -c "select dataset, source, staging_status, base_status, records_extracted, records_loaded
         from audit.run_details where run_id='demo1' order by dataset"
```

Expected — all three datasets SUCCESS, each through a different transport:

```
     dataset      |                     source                     | staging | base    | ext | load
------------------+------------------------------------------------+---------+---------+-----+-----
 customer_address | s3://etl-imports/imports/customer_address.xlsx  | SUCCESS | SUCCESS |   6 |    6
 departments      | local:/opt/project/data/local/departments.xlsx  | SUCCESS | SUCCESS |   4 |    4
 employees        | sftp:/imports/employees.xlsx                    | SUCCESS | SUCCESS |   8 |    8
```

Then look at what the configured transformations and mappings did:

```bash
psql -c "select * from base.employees order by 1 limit 4"
psql -c "select customer_id, customer_name, street_address, postal_code, account_id
         from base.customer_address order by 1 limit 4"
```

`EMP001` (normalize_id), `John Smith` (concat of two title-cased fields), `07301`
(zero_pad_5), `ACC-00004711` (refactor_account_id), `12 Market St, Suite 300` (concat with
`", "` separator).

## Demos 2–4 — dataset selection

```bash
trigger 02_include.json demo2              # include: [employees]
trigger 03_exclude.json demo3              # exclude: [employees]
trigger 04_include_and_exclude.json demo4  # include: [employees, departments], exclude: [employees]
```

Check which task groups ran vs skipped:

```bash
docker compose exec -T postgres psql -U airflow -d airflow -c \
  "select task_id, state from task_instance
   where run_id='demo4' and task_id not like 'validate%' order by task_id"
```

| Demo | employees | departments | customer_address |
|---|---|---|---|
| 2 | SUCCESS | SKIPPED | SKIPPED |
| 3 | SKIPPED | SUCCESS | SUCCESS |
| 4 | SKIPPED | SUCCESS | SKIPPED |

Demo 4 is the important one: `employees` appears in **both** `include` and `exclude`, and
exclude wins. Verified output for demo4:

```
 customer_address.resolve_config | skipped     departments.resolve_config | success
 customer_address.staging_etl    | skipped     departments.staging_etl    | success
 customer_address.base_etl       | skipped     departments.base_etl       | success
 customer_address.finalize       | success     employees.staging_etl      | skipped
```

`select` and `finalize` still succeed for skipped datasets — the ShortCircuit gate skips the
work, and `finalize` (trigger rule `all_done`) records `SKIPPED` in the audit table.

## Demo 5 — add a transformation for one run

Permanent config: `employee_id: [trim, uppercase]`.

```bash
docker compose exec airflow bash -lc \
  "cd /opt/project && python main.py --conf-file demo/05_add_transformation.json --resolve-only"
```

```
applied overrides:
  - employees/staging: transformations[employee_id] add['normalize_id'] ['trim', 'uppercase'] -> ['trim', 'uppercase', 'normalize_id'] (persist=False)
permanent vs effective:
  staging.transformations[employee_id]: PERMANENT=['trim', 'uppercase'] EFFECTIVE=['trim', 'uppercase', 'normalize_id']
```

Then run it and confirm the YAML never changed:

```bash
trigger 05_add_transformation.json demo5
grep -A4 "field: employee_id" configs/hr/staging/employees.yaml   # still trim, uppercase
psql -c "select employee_id from staging.employees_stg order by 1 limit 3"  # EMP001, EMP002...
psql -c "select applied_overrides, config_version from audit.run_details where run_id='demo5' and dataset='employees'"
```

Effective config ≠ permanent config, and `metadata.version` is still `1`.

## Demo 6 — remove a transformation

Permanent config: `department_id: [trim, uppercase, normalize_id]`.

```bash
trigger 06_remove_transformation.json demo6
psql -c "select distinct department_id from staging.employees_stg order by 1"
```

With `normalize_id` removed the separators survive: `DEPT-10`, `DEPT_10`, `DEPT 20` …
instead of `DEPT10`, `DEPT20`. The YAML still lists all three operations.

## Demo 7 — replace the pipeline

```bash
trigger 07_replace_transformation.json demo7
```

`set: [normalize_id, validate_id]` replaces `[trim, uppercase]` entirely:

```
staging.transformations[employee_id]: PERMANENT=['trim', 'uppercase'] EFFECTIVE=['normalize_id', 'validate_id']
```

`validate_id` is a guard operation — it raises if any id is blank or non-alphanumeric, so
this also shows a transformation failing the task loudly when data is bad.

Combining `set` with `add`/`remove` for the same field is rejected:

```bash
docker compose exec airflow bash -lc "cd /opt/project && python main.py --conf \
  '{\"overrides\":{\"employees\":{\"transformations\":{\"employee_id\":{\"set\":[\"trim\"],\"add\":[\"uppercase\"]}}}}}'"
# ValidationError: ambiguous transformation override: 'set' cannot be combined with 'add' or 'remove'
```

## Demo 8 — temporary schema change (`persist: false`)

`location` exists in `employees.xlsx` but is not in the permanent config.

```bash
trigger 08_temporary_schema_change.json demo8
psql -c "select dataset, ephemeral_objects, applied_overrides from audit.run_details where run_id='demo8' and dataset='employees'"
psql -c "select column_name from information_schema.columns
         where table_schema='staging' and table_name='employees_stg' order by ordinal_position"
psql -c "select count(*) from information_schema.tables where table_schema='ephemeral'"
```

Verified result:

```
 ephemeral_objects                          | applied_overrides
--------------------------------------------+---------------------------------------------------------------------------
 ["ephemeral.staging_employees_stg__demo8"] | ["employees/staging: schema add column location varchar (persist=False)"]

staging.employees_stg columns: employee_id, employee_name, department_id, hire_date, salary, created_by   (6 — no location)
ephemeral tables remaining after the run: 0
```

The column was real *during* the run — to see the data, run it with cleanup disabled:

```bash
docker compose exec airflow bash -lc \
  "cd /opt/project && python main.py --conf-file demo/08_temporary_schema_change.json --run-id demo8b --keep-ephemeral"
psql -c "select employee_id, location from ephemeral.staging_employees_stg__demo8b order by 1 limit 3"
```

```
 employee_id | location
-------------+-----------
 EMP-001     | Bengaluru
 EMP_002     | Pune
 EMP-003     | London
```

The permanent table is unchanged, and the config file is unchanged (`version: 1`).

## Demo 9 — persistent schema change (`persist: true`)

```bash
trigger 09_persistent_schema_change.json demo9
```

Then look at all four consequences:

```bash
docker compose exec airflow bash -lc "cd /opt/project && python -c \
  \"from config.store import VariableConfigStore as V; \
    print(V().load_raw_ref('employees/staging')['metadata'])\""   # version: 2
ls migrations/versions/                         # 0001_baseline.py + generated revision
psql -c "select column_name, data_type from information_schema.columns
         where table_schema='staging' and table_name='employees_stg' order by ordinal_position"
psql -c "select version_num from alembic_version"
psql -c "select employee_id, location from staging.employees_stg order by 1 limit 3"
```

Verified output:

```
[store]       Wrote Variable 'etl_config__employees__staging' as v2 (schema add column location varchar (persist=True))
[schema]      Wrote Alembic revision migrations/versions/20260824111142_9101f9fe099a_employees_stg.py
[alembic]     Running upgrade 0001_baseline -> 9101f9fe099a, employees/staging: staging.employees_stg (add location varchar)

  column_name  |     data_type
---------------+-------------------
 ...           |
 location      | character varying     ← now permanent

 employee_id | location
-------------+-----------
 EMP-001     | Bengaluru
```

Note the difference from Demo 8: the Variable is now **v2** (the previous value is in
Airflow's audit log under Browse → Audit Log), and the database change is in an Alembic
revision that can be downgraded.

Roll it all back:

```bash
docker compose exec airflow bash -lc "cd /opt/project && python scripts/reset_demos.py"
```

## Demo 10 — combined (bonus)

`demo/10_combined_overrides.json` exercises several mechanisms at once: exclude one
dataset, `set` a transformation pipeline, add a temporary column, override the base-layer
query, and override a second dataset in the same trigger.

```bash
trigger 10_combined_overrides.json demo10
psql -c "select dataset, staging_status, base_status, applied_overrides from audit.run_details where run_id='demo10'"
```

## Demo 11 — dependency ordering and a foreign-key join

The shipped configs declare the FK relationship
`employees.department_id → departments.department_id`:

```yaml
# configs/hr/staging/employees.yaml
metadata:
  seq_id: 200
  depends_on:
    - departments
```

See the resulting plan, then the edges Airflow built from it:

```bash
docker compose exec airflow bash -lc "cd /opt/project && python main.py --list"
docker compose exec airflow airflow dags show generic_etl_dag | grep "employees.select"
```

```
DATASET              GROUP    SOURCE     SEQ  DEPENDS_ON             VERSIONS
customer_address     crm      s3         100  -                      {'base': 1, 'staging': 1}
departments          hr       local      100  -                      {'base': 1, 'staging': 1}
employees            hr       sftp       200  departments            {'base': 1, 'staging': 1}

execution waves: [['customer_address', 'departments'], ['employees']]

"customer_address.finalize" -> "employees.select"
"departments.finalize"     -> "employees.select"
```

Run it and check the timings — wave 100 in parallel, wave 200 after:

```bash
trigger 01_run_everything.json ordered1
docker compose exec -T postgres psql -U airflow -d airflow -c \
  "select task_id, to_char(start_date,'HH24:MI:SS') started, to_char(end_date,'HH24:MI:SS') ended
   from task_instance where run_id='ordered1' and task_id like '%staging_etl' order by start_date"
```

```
 customer_address.staging_etl | 16:44:14 | 16:44:15     <- wave 100, parallel
 departments.staging_etl      | 16:44:15 | 16:44:16     <- wave 100, parallel
 employees.staging_etl        | 16:44:22 | 16:44:23     <- wave 200, after both
```

Now make the dependency load-bearing. `demo/11_dependency_join.json` selects only
`employees`, asks for its parents with `with_dependencies`, and overrides the base query to
join `base.departments`:

```bash
docker compose exec airflow bash -lc \
  "cd /opt/project && python main.py --conf-file demo/11_dependency_join.json --run-id dep12 --keep-ephemeral"
psql -c "select employee_id, employee_name, department_id, department_name
         from ephemeral.base_employees__dep12 order by 1 limit 5"
```

```
selected  : ['departments', 'employees']      <- departments pulled in by with_dependencies
waves     : [['departments'], ['employees']]

 employee_id |  employee_name  | department_id |   department_name
-------------+-----------------+---------------+---------------------
 EMP001      | John Smith      | DEPT10        | Data Platform
 EMP003      | Michael O'Neill | DEPT20        | Customer Operations
```

`department_name` could only be resolved because `departments` loaded first.

Break the graph on purpose to see the two-level handling:

```bash
# point depends_on at something that does not exist
docker compose exec airflow bash -lc \
  "cd /opt/project && python -c \"
import yaml,pathlib
p=pathlib.Path('configs/hr/staging/employees.yaml'); r=yaml.safe_load(p.read_text())
r['metadata']['depends_on']=['does_not_exist']; p.write_text(yaml.safe_dump(r,sort_keys=False))\""
```

The DAG still parses and every other dataset still schedules (discovery logs the bad edge
and drops it), but the `validate_dependencies` task fails the run with:

```
ValueError: Dataset 'employees' depends_on unknown dataset 'does_not_exist'
            (discovered: ['customer_address', 'departments', 'employees'])
```

Restore it with `python scripts/reset_demos.py` or `git checkout configs/`.

## Demo 12 — add a dataset without touching code

```bash
mkdir -p configs/finance/{staging,base}
sed -e 's/departments/invoices/g' configs/hr/staging/departments.yaml > configs/finance/staging/invoices.yaml
sed -e 's/departments/invoices/g' configs/hr/base/departments.yaml    > configs/finance/base/invoices.yaml
# point the staging source at any xlsx you have, then:
docker compose exec airflow bash -lc "cd /opt/project && python main.py --list"
sleep 20 && docker compose exec airflow airflow tasks list generic_etl_dag | grep invoices
```

The DAG file is not edited; `invoices.*` task groups appear on the next parse.

## Offline verification

No containers needed:

```bash
python scripts/selftest.py     # 26 checks over config, override, transform and mapping logic
```
