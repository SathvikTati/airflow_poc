# Demo script

Follow this top to bottom and you will have shown every feature. Each part is
self-contained — skip around if you only need one.

Times assume the stack is already up. A full DAG run takes 60–90s.

---

## 0. Setup

### 0.1 First time only

```bash
cd /Users/sathvik.tati/Desktop/connector
export AIRFLOW_UID=$(id -u)

docker pull python:3.12-alpine          # the sandbox image for user functions
docker compose build
docker compose up -d postgres minio sftp
docker compose run --rm seed            # generate the 3 Excel files, publish to S3/SFTP/local
docker compose up -d airflow            # migrate + seed Variables + start Airflow
docker compose up -d config-ui
```

### 0.2 Every session

```bash
cd /Users/sathvik.tati/Desktop/connector
export AIRFLOW_UID=$(id -u)
docker compose up -d
docker compose ps                        # all five services should be up
```

### 0.3 Shell helpers (paste once per terminal)

```bash
etl()   { docker compose exec -T airflow bash -lc "cd /opt/project && $*"; }
psql()  { docker compose exec -T postgres psql -U etl -d etl "$@"; }
apsql() { docker compose exec -T postgres psql -U airflow -d airflow "$@"; }
quiet() { grep -vE '^\[|debug|INFO |WARNING '; }     # strips log noise from CLI output
```

### 0.4 Two tabs to have open

Both are served by the **same container on the same port** — the config UI is an
Airflow plugin, mounted onto Airflow's own API server:

| | |
|---|---|
| **Airflow** | <http://localhost:8080> — DAGs, runs, task logs, Variables, Connections, Audit Log |
| **Config UI** | <http://localhost:8080/config> — client tree, editors, dashboards |

Sign in to both with:

| user | role | password |
|---|---|---|
| `sathvik` | admin | `pass123` |
| `bhagat` | admin | `pass123` |
| `jishnu` | **viewer** | `pass123` |

### 0.5 Reset to a known state

Run this before a demo, or any time a part below leaves things dirty:

```bash
etl "python scripts/reset_demos.py"      # re-seed Variables, undo runtime migrations
etl "python scripts/import_configs.py"   # re-seed clients, templates, configs, functions
```

Add `--drop-data` to `reset_demos.py` to also drop the staging/base tables and clear
the audit tables.

---

## Part 1 — The shape of it (2 min)

### 1.1 Everything is configuration

```bash
etl "python main.py --list" | quiet
```

```
config store: airflow-variables:etl_config__*

=== crm === dag=crm_etl schedule=@daily
DATASET              SEQ ON   DEPENDS_ON         SOURCE   TEMPLATE
customer_address     100 yes  -                  s3       -
waves: [['customer_address']]

=== hr === dag=hr_etl schedule=@hourly
DATASET              SEQ ON   DEPENDS_ON         SOURCE   TEMPLATE
contractors          100 yes  -                  sftp     excel_staging@1
departments          100 yes  -                  local    -
employees            200 yes  departments        sftp     -
waves: [['contractors', 'departments'], ['employees']]

templates: {'excel_staging': [1]}
```

**Say:** two clients, two DAGs, **different schedules** — that is why they cannot share one
DAG. Three transports (s3, sftp, local). One dataset built from a template. Ordering
declared, not coded.

### 1.2 The DAGs are generated, not written

```bash
docker compose exec airflow airflow dags list
ls dags/                                  # one file, and it never changes per client
```

**Say:** `dags/clients.py` lists client manifests and hands each to
`etl/dag_factory.py`. Adding a client adds a DAG; this file is untouched.

### 1.3 The UI

Open <http://localhost:8080/config>. Point at the sidebar:

```
▾ hr                @hourly
  ▾ staging              3
      contractors.yaml  [excel_staging@1]
      departments.yaml
      employees.yaml
    ＋ add dataset
  ▸ base                 3
▸ crm                 @daily
```

Collapsible tree, the template pin shown as a badge, `＋` to add. Click a file → editor.

---

## Part 2 — A run end to end (3 min)

### 2.1 Run both clients

```bash
docker compose exec airflow airflow dags unpause hr_etl
docker compose exec airflow airflow dags unpause crm_etl
docker compose exec airflow airflow dags trigger hr_etl  -c '{}' -r demo_hr
docker compose exec airflow airflow dags trigger crm_etl -c '{}' -r demo_crm
```

Watch the Grid in Airflow. Wait ~90s, then:

```bash
psql -c "select client, dataset, staging_status, base_status, records_extracted, records_loaded
         from audit.run_details where run_id in ('demo_hr','demo_crm') order by client, dataset"
```

```
 client |     dataset      | staging | base    | extracted | loaded
--------+------------------+---------+---------+-----------+--------
 crm    | customer_address | SUCCESS | SUCCESS |         6 |      6
 hr     | contractors      | SUCCESS | SUCCESS |         8 |      8
 hr     | departments      | SUCCESS | SUCCESS |         4 |      4
 hr     | employees        | SUCCESS | SUCCESS |         8 |      8
```

### 2.2 Three transports, one code path

```bash
psql -c "select dataset, source from audit.run_details where run_id='demo_hr' or run_id='demo_crm'"
```

`s3://…`, `sftp:/imports/…`, `local:/opt/project/data/local/…` — all reached the same Excel
reader and produced the same DataFrame. The engine never branches on source type; the
connector factory does it from `source.type`.

### 2.3 What the transformations did

```bash
psql -c "select * from base.employees order by 1 limit 4"
psql -c "select customer_id, customer_name, street_address, postal_code, account_id
         from base.customer_address order by 1 limit 4"
```

Point at: `EMP001` (normalize_id), `John Smith` (**concat** of two title-cased fields),
`07301` (zero_pad_5), `ACC-00004711` (refactor_account_id), `12 Market St, Suite 300`
(concat with a `", "` separator), `created_by = etl_connector` (**default** mapping).

---

## Part 3 — Ordering is configuration (3 min)

### 3.1 The plan comes from the manifest

```bash
docker compose exec airflow airflow variables get etl_client__hr | quiet
```

Point at `seq_id` and `depends_on`. Then the generated graph:

```bash
docker compose exec airflow airflow dags show hr_etl | grep "employees.select"
```

```
"contractors.finalize" -> "employees.upstream_join_id"
"departments.finalize" -> "employees.upstream_join_id"
```

### 3.2 Prove it at runtime

```bash
apsql -c "select task_id, to_char(start_date,'HH24:MI:SS') started,
                 to_char(end_date,'HH24:MI:SS') ended
          from task_instance where run_id='demo_hr' and task_id like '%.finalize'
             or (run_id='demo_hr' and task_id='employees.select')
          order by start_date"
```

```
 departments.finalize   10:26:06 -> 10:26:07
 contractors.finalize   10:26:08 -> 10:26:08
 employees.select       10:26:09 -> 10:26:09     ← only after BOTH wave-100 datasets
```

**Say:** `seq_id` gives the barrier between waves; `depends_on` gives the precise
foreign-key edge. Datasets in one wave run in parallel.

### 3.3 Reorder without touching code

In the UI: **hr → Manifest**, change `employees.seq_id` to `100`, Save. Then:

```bash
etl "python main.py --list" | quiet | grep -A5 "=== hr"
```

One wave now. Set it back to `200` and save.

---

## Part 4 — Dataset selection (2 min)

All four rules, on `hr_etl`. Trigger each from the Airflow UI (**Trigger DAG w/ config**)
or the CLI:

| # | trigger JSON | expected |
|---|---|---|
| 1 | `{}` | all three run |
| 2 | `{"datasets":{"include":["employees"],"exclude":[]}}` | only employees |
| 3 | `{"datasets":{"include":[],"exclude":["employees"]}}` | contractors + departments |
| 4 | `{"datasets":{"include":["employees","departments"],"exclude":["employees"]}}` | **only departments — exclude wins** |

```bash
docker compose exec airflow airflow dags trigger hr_etl -r sel4 \
  -c '{"datasets":{"include":["employees","departments"],"exclude":["employees"]}}'
sleep 90
apsql -c "select task_id, state from task_instance
          where run_id='sel4' and task_id like '%.select' order by task_id"
```

Non-selected datasets show **SKIPPED**, and their `finalize` still records the outcome.

### 4.1 Pull in dependencies automatically

```bash
docker compose exec airflow airflow dags trigger hr_etl -r deps \
  -c '{"datasets":{"include":["employees"],"exclude":[],"with_dependencies":true}}'
```

`departments` joins the run because `employees` depends on it. `exclude` still wins over
this expansion.

---

## Part 5 — Runtime overrides (4 min)

Nothing here changes stored configuration.

### 5.1 See the effective config before running anything

```bash
etl "python main.py --client hr --conf-file demo/05_add_transformation.json --resolve-only" | quiet
```

```
applied:
  - employees/staging: transformations[employee_id] add['normalize_id']
    ['trim','uppercase'] -> ['trim','uppercase','normalize_id']
stored vs effective:
  staging.transformations[employee_id]: PERMANENT=['trim','uppercase']
                                        EFFECTIVE=['trim','uppercase','normalize_id']
```

### 5.2 add / remove / set

| file | override | effect |
|---|---|---|
| `demo/05_add_transformation.json` | `add: [normalize_id]` | appended |
| `demo/06_remove_transformation.json` | `remove: [normalize_id]` | dropped |
| `demo/07_replace_transformation.json` | `set: [normalize_id, validate_id]` | whole list replaced |

```bash
docker compose exec airflow airflow dags trigger hr_etl -r ovr5 \
  -c "$(cat demo/05_add_transformation.json)"
sleep 90
psql -c "select employee_id from staging.employees_stg order by 1 limit 3"   # EMP001, EMP002…
docker compose exec airflow airflow variables get etl_config__hr__employees__staging \
  | grep -A4 "field: employee_id"                                            # still trim, uppercase
```

**Say:** effective config ≠ stored config, and the stored config never moved.

### 5.3 Ambiguity is refused

```bash
etl "python main.py --client hr --conf '{\"overrides\":{\"employees\":{\"transformations\":{\"employee_id\":{\"set\":[\"trim\"],\"add\":[\"uppercase\"]}}}}}'" 2>&1 | grep -i ambiguous
```

> `ambiguous transformation override: 'set' cannot be combined with 'add' or 'remove'`

---

## Part 6 — Schema changes, temporary and permanent (4 min)

`location` exists in `employees.xlsx` but is **not** in the stored config.

### 6.1 Temporary (`persist: false`)

```bash
etl "python main.py --client hr --conf-file demo/08_temporary_schema_change.json \
     --run-id tmp8 --keep-ephemeral" | quiet | tail -6

psql -c "select employee_id, location from ephemeral.staging_employees_stg__tmp8 limit 3"
psql -c "select column_name from information_schema.columns
         where table_schema='staging' and table_name='employees_stg'"
```

The column is **real during the run** (in the run-scoped `ephemeral` table) and the
permanent table is untouched — 6 columns, no `location`. In a DAG run, `finalize_run`
drops the ephemeral object automatically.

### 6.2 Permanent (`persist: true`)

```bash
etl "python main.py --client hr --conf-file demo/09_persistent_schema_change.json --run-id perm9" \
  | quiet | grep -E "Wrote Variable|Alembic|Running upgrade"

docker compose exec airflow airflow variables get etl_config__hr__employees__staging \
  | grep -E "version:|location"
ls migrations/versions/
psql -c "select column_name, data_type from information_schema.columns
         where table_schema='staging' and table_name='employees_stg' and column_name='location'"
```

Four consequences: the Variable becomes **v2**, an **Alembic revision** is generated *and
applied*, `location` is physically in the table, and the previous value is in Airflow's
**Browse → Audit Log**.

### 6.3 Re-running does not churn versions

```bash
etl "python main.py --client hr --conf-file demo/09_persistent_schema_change.json --run-id perm9b" \
  | quiet | grep -i "no effect"
```

> `persist=true had no effect, config already at v2`

### 6.4 Roll it back

```bash
etl "python scripts/reset_demos.py"
```

Config back to v1, generated migration deleted, column dropped, checked-in migrations kept.

---

## Part 7 — Templates (4 min)

### 7.1 A dataset built from a template

Open **hr → staging → contractors.yaml** in the UI. 30 lines: `extends`, `with`, `override`.
Scroll to **Resolved document** — the complete config the engine runs.

```bash
etl "python main.py --client hr --conf '{\"datasets\":{\"include\":[\"contractors\"]}}' --resolve-only" | quiet
```

Point at `template=excel_staging@1`, the substituted `table`, and that `columns` came
through as a **real list**, not a string.

### 7.2 Overrides merge by key, not position

In `contractors.yaml`:

```yaml
override:
  transformations:
    employee_id: { set: [trim, uppercase, normalize_id] }
  mappings:
    add: [ {target_field: contractor_name, …} ]
```

**Say:** config sections are lists, and merging lists by index means inserting one entry
shifts everything after it. Keyed merge has one obvious answer — and it is the same
`add`/`remove`/`set` vocabulary as the runtime JSON.

### 7.3 Pinning, and impact before you change anything

Open **Templates → excel_staging@1**:

> **1 workflow(s) are pinned to this version: hr/contractors/staging.** Editing it changes
> them; publishing a new version leaves them untouched.

Click **Save as v2** → `hr/contractors` still runs **v1**. Confirm:

```bash
etl "python main.py --list" | quiet | grep contractors     # still excel_staging@1
```

**Say:** pinned by default, because editing one template must not silently change every
pipeline built from it. `name@latest` opts into following.

### 7.4 Create a template from the UI

Sidebar **Templates → ＋** → name it `csv_staging` → Create. You land in the editor with a
skeleton that declares `params: [table]` and uses `{{ table }}`.

Then **hr → staging → ＋ add dataset**, pick `csv_staging@1` under *Start from* — the new
document is created with the parameters stubbed as `CHANGE_ME_table`.

---

## Part 8 — UI-defined Python functions, sandboxed (4 min)

### 8.1 A function in a Variable shadows a built-in

Open **Functions → trim**. This is `etl_function__trim`, and it overrides the built-in
`trim`. Prove which one ran:

```bash
docker compose exec airflow bash -lc \
  "find /opt/airflow/logs -path '*demo_hr*staging_etl*' -name '*.log' \
   -exec grep -ho 'employee_id: [a-z_]*\[[a-z]*\]' {} \; | head -2"
```

```
employee_id: trim[registry] -> uppercase[builtin]
```

### 8.2 Test one in the sandbox from the UI

On the **trim** page, type `   Hello   ` under *Try it* → **Run**:

```
input:  '   Hello   '
output: 'Hello'
```

That is the same isolated container the DAG uses.

### 8.3 The isolation is real

```bash
etl "python - <<'EOF'
from transform.sandbox import DockerSandbox, SandboxError
sb = DockerSandbox()
probes = {
 'net':  'def net(v):\n    import socket\n    socket.create_connection((\"1.1.1.1\",80),timeout=5)\n    return 1\n',
 'wr':   'def wr(v):\n    open(\"/etc/evil\",\"w\").write(\"x\")\n    return 1\n',
 'read': 'def read(v):\n    return open(\"/opt/project/docker-compose.yml\").read()\n',
 'spin': 'def spin(v):\n    while True: pass\n',
 'bomb': 'def bomb(v):\n    return len(bytearray(2_000_000_000))\n',
}
for k, c in probes.items():
    try:
        sb.run_chain([k], {k: c}, ['x']); print(k, 'NOT BLOCKED')
    except SandboxError as e:
        print(f'{k:5} blocked:', str(e)[-90:])
EOF"
```

```
net   blocked: … [Errno 101] Network unreachable
wr    blocked: … [Errno 30] Read-only file system
read  blocked: … [Errno 2] No such file or directory
spin  blocked: … exceeded 30s and was killed
bomb  blocked: … exit=137            (OOM-killed)
```

**Say:** `--network none`, read-only rootfs, capped memory/CPU/PIDs, `cap-drop ALL`,
uid 65534, wall-clock timeout. And if Docker is unreachable the run **fails** — user code
is never executed in the Airflow process as a fallback.

### 8.4 Add one from the UI

**Functions → New function**: key `shout`, body:

```python
def shout(value):
    return str(value).upper() + "!"
```

Create → **Run** with `hello` → `HELLO!`. Then reference it from any config's
`transformations` by name. A wrong name is refused at save:

```python
def other(value):   # key is `shout`
    return value
```
> `Variable 'etl_function__shout' must define a function called 'shout'`

---

## Part 9 — The UI as the edit surface (4 min)

### 9.1 Edit a config, see the next run change

**crm → staging → customer_address.yaml** → change the `city` transformation to
`[trim, uppercase]` → **Save**. Then:

```bash
docker compose exec airflow airflow dags trigger crm_etl -c '{}' -r ui_edit
sleep 90
psql -c "select customer_id, city from base.customer_address order by 1 limit 3"
```

`San Francisco` → `SAN FRANCISCO`, with no deploy and no file change. Put it back afterwards
(or `etl "python scripts/import_configs.py"`).

### 9.2 Validation happens before storage

Paste a bad dtype into any config and Save:

```yaml
    target_dtype: NOT_A_TYPE
```

> `target_dtype='NOT_A_TYPE' is not a supported dtype …`

Nothing is written. Airflow's own Variables screen cannot do this — that is the reason
this UI exists.

### 9.3 Add a client and a dataset

Sidebar **Clients → ＋** → `acme`, schedule `@daily` → Create. Within ~15s:

```bash
docker compose exec airflow airflow dags list | grep acme      # acme_etl exists
```

Then **acme → staging → ＋ add dataset** → `orders` → Create. It writes the document *and*
adds it to the manifest, so it joins the DAG on the next parse.

### 9.4 Delete a dataset — and the guards

**orders → Delete…**. The confirm page states the consequence:

> This is the only layer, so `orders` is removed from the `acme` manifest too.

Now try the guarded cases:

```bash
# staging cannot go alone -- it would leave a dataset discovery rejects
open http://localhost:8080/config/config/hr/employees/staging/delete
```
> **Staging cannot be deleted on its own** … will delete **both layers**

```bash
# something depends on it
curl -s -u sathvik:pass123 -X POST -o /dev/null -w '%{redirect_url}\n' \
  http://localhost:8080/config/config/hr/departments/staging/delete
```
> `['employees'] depend on 'departments'. Remove that dependency from the manifest first.`

**Say:** the manifest is updated *before* the documents are removed. A manifest naming a
missing config fails the whole client's run; a config the manifest does not name is only a
warning.

---

## Part 10 — Auth, roles and audit (3 min)

### 10.1 Airflow's own auth, no second user store

```bash
for u in sathvik jishnu; do
  echo "$u -> $(curl -s -o /dev/null -w '%{http_code}' -X POST \
    http://localhost:8080/auth/token -H 'Content-Type: application/json' \
    -d "{\"username\":\"$u\",\"password\":\"pass123\"}")"
done
```
Both `201`. A wrong password gives `401`.

### 10.2 The viewer cannot write

Sign in to the config UI as **jishnu** and try to save anything:

> `'jishnu' is not allowed to do that (Airflow returned 403 -- viewer role?)`

Nothing in this project enforces that — Airflow does.

### 10.3 Every edit is attributed

Airflow UI → **Browse → Audit Log**, or:

```bash
apsql -c "select to_char(dttm,'HH24:MI:SS') as when, event, owner,
                 substring(extra from 'etl_[a-z_]+') as target
          from log where event like '%variable%' order by dttm desc limit 6"
```

```
 11:22:22 | post_variable   | sathvik | etl_config__crm__hello__staging
 11:10:45 | delete_variable | sathvik | etl_function__normalize_id
```

**Say:** this is why the UI writes through Airflow's API instead of the database — the API
is what produces these rows. Two caveats worth stating: only UI/API/CLI edits are logged
(the framework's own writes land in `audit.run_details`), and `airflow db clean` prunes
this table.

### 10.4 Connections are UI-managed

Airflow → **Admin → Connections**: `postgres`, `sftp_employees`, `aws_imports`. Edit
`sftp_employees`' host, save, and the next run uses it.

**Say:** these deliberately are **not** `AIRFLOW_CONN_*` env vars. Airflow resolves
secrets backend → env var → metastore, so an env var would shadow your edit and the UI
would silently lie.

---

## Part 11 — Client dashboards (2 min)

Config UI → **hr**:

```
schedule  datasets  successful runs  failed runs  avg runtime
@hourly   3         4                0            19s
```

Plus **Execution plan** (waves), **Recent runs**, and **Per-dataset history** with row
counts.

**Say:** the top row and Recent runs come from Airflow's REST API — never copied into our
tables. Row counts and per-dataset outcomes come from `audit.run_details`, because Airflow
does not know them. Joined on `dag_id = <client>_etl` and `run_id`.

---

## Part 12 — Proof without the stack (1 min)

```bash
etl "python scripts/selftest.py" | tail -3
```
> `49/49 checks passed`

```bash
# no Airflow, no Docker, no Postgres: reads the YAML files instead
ETL_CONFIG_SOURCE=files python scripts/selftest.py | tail -3
```
> `39/39 checks passed, 10 skipped`

**Say:** the skipped ones need Airflow, Docker or the DAG classes. Everything else —
identity, manifests, waves, cycles, template resolution and pinning, override semantics,
mapping casts, validation modes — is asserted offline.

```bash
etl "python main.py --list --config-source files" | quiet | head -8
```

The same engine runs with no Airflow at all.

---

## Appendix

### Reset everything

```bash
etl "python scripts/reset_demos.py --drop-data"
etl "python scripts/import_configs.py"
docker compose exec airflow airflow dags trigger hr_etl  -c '{}' -r fresh_hr
docker compose exec airflow airflow dags trigger crm_etl -c '{}' -r fresh_crm
```

### Start completely over

```bash
docker compose down -v          # wipes Postgres and MinIO
docker compose up -d postgres minio sftp && sleep 20
docker compose run --rm seed
docker compose up -d airflow config-ui
```

### If something looks wrong

| symptom | check |
|---|---|
| no DAGs listed | `docker compose exec airflow airflow dags list-import-errors` |
| a client's DAG is named `…_etl` with one failing task | its manifest is invalid — open it in the UI |
| a dataset is SKIPPED unexpectedly | `record_run` task log: it prints configured / selected / skipped |
| a config edit had no effect | wait 15s for the next DAG parse; check `etl_config_index` |
| function fell back to a built-in | `etl_function_index` is missing — `python scripts/import_configs.py` |
| sandbox errors | `docker pull python:3.12-alpine`, and check `/var/run/docker.sock` is mounted |

### Known, deliberate limits

- `/var/run/docker.sock` is mounted into Airflow so the sandbox can start sibling
  containers. That is root-equivalent on the host — fine locally, needs a broker or a
  rootless daemon before anything real.
- The config UI **reads** through the metastore and **writes** through the API. Reading via
  the API too would drop its need for DB credentials, at the cost of more round-trips.
- POC passwords live in `docker-compose.yml`. Change them before exposing either UI.
- Airflow's audit log is prunable by `airflow db clean`; set retention deliberately if you
  rely on it as config history.
