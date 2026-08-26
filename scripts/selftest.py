"""Self-test for the config-driven ETL framework.

Proves the behaviour the framework claims -- client scoping, manifests and DAG
shape, template resolution and pinning, runtime overrides, transformations,
mappings, validation, the function registry and sandbox isolation.

Checks tagged [dag] need Airflow's DAG classes, [var] need Airflow Variables and
[sandbox] needs Docker. Each is skipped when unavailable, so the suite runs fully
offline.

    python scripts/selftest.py
"""
from __future__ import annotations

import contextlib
import copy
import os
import shutil
import sys
import tempfile
import traceback
from pathlib import Path
from typing import Callable, List, Tuple

sys.path.insert(0, os.environ.get("ETL_PROJECT_ROOT", str(Path(__file__).resolve().parent.parent)))

import pandas as pd
import yaml

from config.client import ClientConfig
from config.discovery import load_yaml
from config.models import DatasetConfig
from config.resolver import ConfigResolver
from config.runtime import (
    DatasetSelection,
    RuntimeConfig,
    load_runtime_defaults,
    merge_runtime_config,
    select_datasets,
)
from config.store import FileConfigStore, parse_template_key, parse_variable_key, variable_key
from config.templates import parse_template_ref, resolve_document, template_usage
from connectors import ConnectorFactory
from transform import MappingEngine, TransformationEngine, ValidationError, Validator
from transform.registry import available_operations, get_operation
from utils.paths import project_root

REPO_ROOT = project_root()
REPO_CONFIGS = REPO_ROOT / "configs"
_CHECKS: List[Tuple[str, Callable[[], None]]] = []


class Skipped(Exception):
    """Raised by a check that needs something unavailable."""


def check(name: str):
    def decorator(func: Callable[[], None]):
        _CHECKS.append((name, func))
        return func

    return decorator


def files() -> FileConfigStore:
    return FileConfigStore(REPO_CONFIGS)


def temp_configs() -> Path:
    """Isolated copy of configs/ so persistence tests never touch the repo."""
    target = Path(tempfile.mkdtemp(prefix="etl-configs-")) / "configs"
    shutil.copytree(REPO_CONFIGS, target)
    shutil.rmtree(target / "_versions", ignore_errors=True)
    return target


def variables_or_skip():
    from config.store import VariableConfigStore

    store = VariableConfigStore()
    try:
        clients = store.clients()
    except Exception as exc:
        raise Skipped(f"Airflow Variables unreachable ({type(exc).__name__})")
    if not clients:
        raise Skipped("no etl_client__* Variables seeded")
    return store


def sandbox_or_skip():
    from transform.sandbox import DockerSandbox

    sandbox = DockerSandbox()
    if not sandbox.available():
        raise Skipped("Docker daemon unreachable")
    return sandbox


def dag_factory_or_skip():
    try:
        from etl.dag_factory import build_dag, build_placeholder_dag
    except Exception as exc:
        raise Skipped(f"Airflow DAG classes unavailable ({type(exc).__name__})")
    return build_dag, build_placeholder_dag


@contextlib.contextmanager
def isolated_variables(**env):
    """Exercise parsing/merging against env fixtures only, never a live Variable."""
    import config.runtime as runtime_module

    original = runtime_module._variable_lookups
    keys = ["ETL_RUNTIME_DEFAULTS", "ETL_DATASETS", "ETL_OVERRIDES"]
    saved = {key: os.environ.pop(key, None) for key in keys}
    os.environ.update(env)
    runtime_module._variable_lookups = lambda: []
    try:
        yield
    finally:
        runtime_module._variable_lookups = original
        for key in keys:
            os.environ.pop(key, None)
            if saved[key] is not None:
                os.environ[key] = saved[key]


def manifest(*datasets, client="acme", **dag) -> ClientConfig:
    return ClientConfig.model_validate(
        {"client": client, "dag": dag, "datasets": list(datasets)}
    )


# ---------------------------------------------------------------------------
# identity and keys
# ---------------------------------------------------------------------------
@check("identity is (client, dataset, layer) and survives a key round-trip")
def _key_roundtrip() -> None:
    key = variable_key("hr", "employees", "staging")
    assert key.endswith("hr__employees__staging"), key
    assert parse_variable_key(key) == ("hr", "employees", "staging")
    assert variable_key("hr", "employees", "staging") != \
        variable_key("crm", "employees", "staging")
    assert parse_variable_key(variable_key("crm", "odd__name", "base")) == \
        ("crm", "odd__name", "base")
    assert parse_variable_key("etl_config__hr__employees__nope") is None
    assert parse_variable_key("unrelated") is None
    assert parse_template_key("etl_template__employee_like__v3") == ("employee_like", 3)
    assert parse_template_key("etl_template__broken") is None


@check("every config declares its client, and no two refs collide")
def _configs_declare_client() -> None:
    store = files()
    refs = store.refs()
    assert refs, "no dataset documents found"
    seen = set()
    for ref in refs:
        client, dataset, layer = store.split_ref(ref)
        metadata = (store.load_raw_ref(ref) or {}).get("metadata") or {}
        assert metadata.get("client") == client, (ref, metadata.get("client"))
        assert metadata.get("dataset") == dataset, ref
        assert metadata.get("layer") == layer, ref
        assert ref not in seen, f"duplicate ref {ref}"
        seen.add(ref)


@check("every dataset document is valid once its template is resolved")
def _configs_valid() -> None:
    from config.discovery import expand_env

    store = files()
    for ref in store.refs():
        raw = store.load_raw_ref(ref)
        DatasetConfig.model_validate(expand_env(resolve_document(raw, store, [])))


@check("a document whose metadata disagrees with its location is rejected")
def _identity_guard() -> None:
    root = temp_configs()
    path = root / "hr" / "staging" / "employees.yaml"
    raw = yaml.safe_load(path.read_text())
    raw["metadata"]["client"] = "not_hr"
    path.write_text(yaml.safe_dump(raw, sort_keys=False))
    try:
        FileConfigStore(root).load("hr")
    except ValueError as exc:
        assert "does not match its location" in str(exc), exc
    else:
        raise AssertionError("a client mismatch should have been rejected")


# ---------------------------------------------------------------------------
# client manifests
# ---------------------------------------------------------------------------
@check("each client has a valid manifest, and clients differ in schedule")
def _manifests_valid() -> None:
    store = files()
    clients = store.clients()
    # A superset check: clients added later are legitimate, so assert the seeded
    # ones are present and that every manifest found is valid.
    assert {"crm", "hr"} <= set(clients), clients
    schedules = {}
    for client in clients:
        loaded = store.load_client(client)
        assert loaded.client == client
        assert loaded.dag_id == f"{client}_etl"
        loaded.validate_graph()
        schedules[client] = loaded.dag.schedule
    assert schedules["hr"] != schedules["crm"], \
        "the point of per-client DAGs is independent schedules"


@check("a manifest may not reference a dataset it does not define")
def _manifest_unknown_dependency() -> None:
    try:
        manifest({"dataset": "a", "depends_on": ["ghost"]})
    except Exception as exc:
        assert "ghost" in str(exc), exc
    else:
        raise AssertionError("an unknown depends_on should have been rejected")


@check("a manifest rejects duplicate datasets and self-dependency")
def _manifest_duplicates() -> None:
    for datasets, fragment in (
        ([{"dataset": "a"}, {"dataset": "a"}], "duplicate"),
        ([{"dataset": "a", "depends_on": ["a"]}], "itself"),
    ):
        try:
            manifest(*datasets)
        except Exception as exc:
            assert fragment in str(exc), (fragment, exc)
        else:
            raise AssertionError(f"should have been rejected: {fragment}")


@check("seq_id makes waves; datasets in one wave run in parallel")
def _manifest_waves() -> None:
    plan = manifest({"dataset": "a", "seq_id": 100},
                    {"dataset": "b", "seq_id": 100},
                    {"dataset": "c", "seq_id": 200})
    assert plan.execution_waves() == [["a", "b"], ["c"]]
    assert plan.seq_groups() == [(100, ["a", "b"]), (200, ["c"])]


@check("depends_on orders datasets inside one wave, without a barrier")
def _manifest_depends_on() -> None:
    plan = manifest({"dataset": "dim_a"}, {"dataset": "dim_b"},
                    {"dataset": "fact", "depends_on": ["dim_a"]})
    assert plan.execution_waves() == [["dim_a", "dim_b"], ["fact"]]
    assert plan.seq_groups() == [(100, ["dim_a", "dim_b", "fact"])]
    assert plan.dependency_map()["fact"] == ["dim_a"]


@check("transitive chains order correctly")
def _manifest_chain() -> None:
    plan = manifest({"dataset": "c", "depends_on": ["b"]},
                    {"dataset": "b", "depends_on": ["a"]},
                    {"dataset": "a"})
    assert plan.execution_waves() == [["a"], ["b"], ["c"]]


@check("a cycle and a seq_id contradiction are both rejected")
def _manifest_bad_graphs() -> None:
    cycle = manifest({"dataset": "a", "depends_on": ["b"]},
                     {"dataset": "b", "depends_on": ["a"]})
    try:
        cycle.validate_graph()
    except ValueError as exc:
        assert "circular" in str(exc).lower(), exc
    else:
        raise AssertionError("a cycle should have been rejected")

    clash = manifest({"dataset": "child", "seq_id": 100, "depends_on": ["parent"]},
                     {"dataset": "parent", "seq_id": 200})
    try:
        clash.validate_graph()
    except ValueError as exc:
        assert "would run later" in str(exc), exc
    else:
        raise AssertionError("a seq_id contradiction should have been rejected")


@check("a broken graph still yields an order in non-strict mode")
def _manifest_tolerant() -> None:
    cycle = manifest({"dataset": "a", "depends_on": ["b"]},
                     {"dataset": "b", "depends_on": ["a"]})
    waves = cycle.execution_waves()
    assert sorted(name for wave in waves for name in wave) == ["a", "b"], waves


@check("disabled datasets drop out of the plan")
def _manifest_disabled() -> None:
    plan = manifest({"dataset": "a"}, {"dataset": "b", "enabled": False})
    assert [e.dataset for e in plan.enabled_datasets()] == ["a"]
    assert plan.execution_waves() == [["a"]]


@check("the shipped hr manifest orders employees after departments")
def _shipped_manifest() -> None:
    plan = files().load_client("hr")
    waves = plan.execution_waves()
    assert waves[-1] == ["employees"], waves
    assert "departments" in waves[0], waves
    assert plan.dependency_map()["employees"] == ["departments"]


# ---------------------------------------------------------------------------
# templates
# ---------------------------------------------------------------------------
@check("template references parse, and a bare name is not a pin")
def _template_refs() -> None:
    assert parse_template_ref("employee_like@3") == ("employee_like", 3, False)
    assert parse_template_ref("employee_like@latest") == ("employee_like", None, True)
    assert parse_template_ref("employee_like") == ("employee_like", None, False)
    for bad in ("employee_like@v3", "@3"):
        try:
            parse_template_ref(bad)
        except ValueError:
            pass
        else:
            raise AssertionError(f"'{bad}' should have been rejected")


@check("a template resolves with parameters and keyed overrides")
def _template_resolution() -> None:
    store = files()
    authored = store.load_raw_ref("hr/contractors/staging")
    assert authored.get("extends") == "excel_staging@1", "the fixture must use a template"

    trace: List[str] = []
    resolved = resolve_document(authored, store, trace)
    config = DatasetConfig.model_validate(resolved)

    assert config.target.table == "contractors_stg"
    assert config.data_extractor.flat_file_columns == [
        "employee_id", "first_name", "last_name", "department_id"]
    assert config.transformation_for("employee_id").operations == \
        ["trim", "uppercase", "normalize_id"]
    targets = [m.target_field for m in config.mappings]
    assert "contractor_name" in targets and "department_id" in targets, targets
    assert config.metadata.template == "excel_staging@1"
    assert "extends" not in resolved and "override" not in resolved
    assert any("pinned" in line for line in trace), trace


@check("an unsupplied template parameter fails loudly")
def _template_missing_param() -> None:
    store = files()
    authored = copy.deepcopy(store.load_raw_ref("hr/contractors/staging"))
    authored["with"].pop("table")
    try:
        resolve_document(authored, store, [])
    except ValueError as exc:
        assert "has no value in `with:`" in str(exc), exc
    else:
        raise AssertionError("a missing parameter should have raised")


@check("an undeclared template parameter is rejected")
def _template_unknown_param() -> None:
    store = files()
    authored = copy.deepcopy(store.load_raw_ref("hr/contractors/staging"))
    authored["with"]["nonsense"] = 1
    try:
        resolve_document(authored, store, [])
    except ValueError as exc:
        assert "does not declare parameter" in str(exc), exc
    else:
        raise AssertionError("an undeclared parameter should have raised")


@check("overrides merge lists by key, never by position")
def _template_keyed_merge() -> None:
    from config.templates import apply_override

    document = {
        "transformations": [{"field": "a", "operations": ["trim"]},
                            {"field": "b", "operations": ["upper"]}],
        "mappings": [{"target_field": "x", "target_dtype": "varchar"},
                     {"target_field": "y", "target_dtype": "varchar"}],
    }
    apply_override(document, {
        "transformations": {"a": {"add": ["normalize_id"]}, "b": {"set": ["lower"]}},
        "mappings": {"remove": ["x"],
                     "add": [{"target_field": "y", "target_dtype": "date"},
                             {"target_field": "z", "target_dtype": "int"}]},
    }, [])
    assert document["transformations"] == [
        {"field": "a", "operations": ["trim", "normalize_id"]},
        {"field": "b", "operations": ["lower"]}]
    assert document["mappings"] == [
        {"target_field": "y", "target_dtype": "date"},
        {"target_field": "z", "target_dtype": "int"}], document["mappings"]


@check("set cannot be combined with add/remove in a mappings override")
def _template_ambiguous_override() -> None:
    from config.templates import apply_override

    try:
        apply_override({"mappings": []}, {"mappings": {"set": [], "add": []}}, [])
    except ValueError as exc:
        assert "cannot be combined" in str(exc), exc
    else:
        raise AssertionError("set + add should have been rejected")


@check("a template may not extend another template")
def _template_single_level() -> None:
    root = temp_configs()
    path = root / "_shared" / "templates" / "excel_staging.yaml"
    raw = yaml.safe_load(path.read_text())
    raw["extends"] = "something_else@1"
    path.write_text(yaml.safe_dump(raw, sort_keys=False))
    store = FileConfigStore(root)
    try:
        resolve_document(store.load_raw_ref("hr/contractors/staging"), store, [])
    except ValueError as exc:
        assert "single-level" in str(exc), exc
    else:
        raise AssertionError("a template extending a template should have raised")


@check("template usage is reportable, for impact before a bump")
def _template_usage() -> None:
    usage = template_usage(files())
    assert "excel_staging@1" in usage, usage
    assert "hr/contractors/staging" in usage["excel_staging@1"]


# ---------------------------------------------------------------------------
# selection and runtime overrides
# ---------------------------------------------------------------------------
@check("selection rules: empty runs all, include narrows, exclude always wins")
def _selection_rules() -> None:
    all_datasets = ["a", "b", "c"]
    assert select_datasets(all_datasets, DatasetSelection()) == all_datasets
    assert select_datasets(all_datasets, DatasetSelection(include=["a", "b"])) == ["a", "b"]
    assert select_datasets(all_datasets, DatasetSelection(exclude=["a"])) == ["b", "c"]
    assert select_datasets(
        all_datasets, DatasetSelection(include=["a", "b"], exclude=["a"])) == ["b"]


@check("runtime overrides add, remove and replace operations for one run")
def _runtime_overrides() -> None:
    root = temp_configs()
    base = ConfigResolver(configs_root=root, client="hr").resolve(
        "employees", RuntimeConfig.from_conf({}))
    assert base.staging.transformation_for("employee_id").operations == \
        ["trim", "uppercase"]

    for override, expected in (
        ({"add": ["normalize_id"]}, ["trim", "uppercase", "normalize_id"]),
        ({"remove": ["uppercase"]}, ["trim"]),
        ({"set": ["normalize_id", "validate_id"]}, ["normalize_id", "validate_id"]),
    ):
        runtime = RuntimeConfig.from_conf({"overrides": {"employees": {
            "transformations": {"employee_id": dict(override, persist=False)}}}})
        effective = ConfigResolver(configs_root=root, client="hr").resolve(
            "employees", runtime)
        assert effective.staging.transformation_for("employee_id").operations == \
            expected, (override, expected)

    on_disk = yaml.safe_load((root / "hr" / "staging" / "employees.yaml").read_text())
    assert DatasetConfig.model_validate(on_disk).transformation_for(
        "employee_id").operations == ["trim", "uppercase"], "the stored config changed!"


@check("set combined with add/remove is rejected as ambiguous")
def _runtime_ambiguous() -> None:
    runtime = RuntimeConfig.from_conf({"overrides": {"employees": {
        "transformations": {"employee_id": {"set": ["trim"], "add": ["uppercase"]}}}}})
    try:
        runtime.override_for("employees")
    except Exception as exc:
        assert "ambiguous" in str(exc), exc
    else:
        raise AssertionError("set + add should have been rejected")


@check("a persist=false schema change is run-scoped only")
def _schema_temporary() -> None:
    root = temp_configs()
    runtime = RuntimeConfig.from_conf({"overrides": {"employees": {
        "schema": {"add": {"location": "varchar"}, "persist": False}}}})
    effective = ConfigResolver(configs_root=root, client="hr").resolve(
        "employees", runtime)
    assert "location" in [c for c, _ in effective.staging.effective_columns()]
    assert effective.ephemeral_for("staging") == {"location": "varchar"}
    assert effective.changes_for("staging") == []
    on_disk = yaml.safe_load((root / "hr" / "staging" / "employees.yaml").read_text())
    assert "location" not in [m["target_field"] for m in on_disk["mappings"]]


@check("a persist=true schema change queues Alembic work and bumps the config")
def _schema_persistent() -> None:
    root = temp_configs()
    runtime = RuntimeConfig.from_conf({"overrides": {"employees": {
        "schema": {"add": {"location": "varchar"}, "persist": True}}}})
    effective = ConfigResolver(configs_root=root, client="hr").resolve(
        "employees", runtime)
    assert effective.ephemeral_for("staging") == {}
    changes = effective.changes_for("staging")
    assert len(changes) == 1 and changes[0].op == "add_column", changes
    on_disk = yaml.safe_load((root / "hr" / "staging" / "employees.yaml").read_text())
    assert on_disk["metadata"]["version"] == 2
    assert "location" in [m["target_field"] for m in on_disk["mappings"]]


@check("re-applying the same persist=true override does not churn versions")
def _persist_idempotent() -> None:
    root = temp_configs()
    conf = {"overrides": {"employees": {
        "schema": {"add": {"location": "varchar"}, "persist": True}}}}
    for _ in range(3):
        ConfigResolver(configs_root=root, client="hr").resolve(
            "employees", RuntimeConfig.from_conf(conf))
    on_disk = yaml.safe_load((root / "hr" / "staging" / "employees.yaml").read_text())
    assert on_disk["metadata"]["version"] == 2, on_disk["metadata"]["version"]


@check("Variable defaults apply when the trigger selects nothing")
def _variable_defaults() -> None:
    defaults = {"datasets": {"include": [], "exclude": ["employees"]}}
    ui_form = {"datasets": {"include": [], "exclude": [], "with_dependencies": False},
               "overrides": {}}
    assert merge_runtime_config(defaults, ui_form)["datasets"]["exclude"] == ["employees"]
    trigger = {"datasets": {"include": ["employees"], "exclude": []}}
    assert merge_runtime_config(defaults, trigger)["datasets"]["include"] == ["employees"]


@check("a malformed standing Variable fails loudly instead of being ignored")
def _variable_malformed() -> None:
    with isolated_variables(ETL_RUNTIME_DEFAULTS="{not json"):
        try:
            load_runtime_defaults()
        except ValueError as exc:
            assert "not valid JSON" in str(exc), exc
        else:
            raise AssertionError("malformed defaults should have raised")


# ---------------------------------------------------------------------------
# DAG factory
# ---------------------------------------------------------------------------
@check("[dag] a manifest builds a DAG whose id and tasks follow configuration")
def _dag_from_manifest() -> None:
    build_dag, _ = dag_factory_or_skip()
    dag = build_dag(files().load_client("hr"))
    assert dag.dag_id == "hr_etl"
    ids = {task.task_id for task in dag.tasks}
    for expected in ("record_run", "discover_configs", "validate_config",
                     "validate_manifest", "finalize_run", "employees.select",
                     "employees.resolve_config", "employees.staging_etl",
                     "employees.base_etl", "employees.finalize"):
        assert expected in ids, f"{expected} missing from {sorted(ids)}"


@check("[dag] wave barriers and depends_on edges reach the right tasks")
def _dag_edges() -> None:
    build_dag, _ = dag_factory_or_skip()
    dag = build_dag(files().load_client("hr"))
    upstream = dag.get_task("employees.select").upstream_task_ids
    assert "departments.finalize" in upstream, upstream
    assert "contractors.finalize" in upstream, "wave 100 barrier missing"
    assert "employees.finalize" in dag.get_task("finalize_run").upstream_task_ids


@check("[dag] a disabled dataset produces no tasks")
def _dag_disabled() -> None:
    build_dag, _ = dag_factory_or_skip()
    plan = files().load_client("hr")
    for entry in plan.datasets:
        if entry.dataset == "contractors":
            entry.enabled = False
    dag = build_dag(plan)
    assert not any(t.task_id.startswith("contractors.") for t in dag.tasks)


@check("[dag] two clients build two DAGs with independent schedules")
def _dag_per_client() -> None:
    build_dag, _ = dag_factory_or_skip()
    store = files()
    ids = {client: build_dag(store.load_client(client)).dag_id
           for client in store.clients()}
    assert len(ids) >= 2, ids
    for client, dag_id in ids.items():
        assert dag_id == f"{client}_etl", (client, dag_id)
    assert len(set(ids.values())) == len(ids), f"duplicate dag_ids: {ids}"


@check("[dag] an invalid manifest becomes one broken DAG, not an import error")
def _dag_placeholder() -> None:
    _, build_placeholder = dag_factory_or_skip()
    dag = build_placeholder("acme", "schedule is not valid")
    assert dag.dag_id == "acme_etl"
    assert "broken-config" in dag.tags
    try:
        dag.get_task("invalid_configuration").python_callable()
    except ValueError as exc:
        assert "acme" in str(exc), exc
    else:
        raise AssertionError("the placeholder task should fail when run")


# ---------------------------------------------------------------------------
# connectors, transformations, mappings, validation
# ---------------------------------------------------------------------------
@check("connector factory resolves every source type")
def _factory() -> None:
    assert ConnectorFactory.available() == ["local", "postgresql", "s3", "sftp"]
    store = files()
    types = set()
    for ref in store.refs():
        if ref.endswith("/staging"):
            types.add(resolve_document(store.load_raw_ref(ref), store, [])["source"]["type"])
    assert {"s3", "sftp", "local"} <= types, types


@check("transformations run in the configured order")
def _ordered_transformations() -> None:
    from config.models import Transformation

    engine = TransformationEngine(functions={}, use_registry=False)
    result = engine.apply(pd.DataFrame({"employee_id": ["  emp-001 ", "emp_002"]}),
                          [Transformation(field="employee_id",
                                          operations=["trim", "normalize_id"])])
    assert result["employee_id"].tolist() == ["EMP001", "EMP002"]


@check("registry functions shadow built-ins, and the plan batches them")
def _engine_resolution() -> None:
    engine = TransformationEngine(functions={"trim": "def trim(v):\n    return v\n"})
    assert engine.resolve("trim") == "registry"
    assert engine.resolve("uppercase") == "builtin"
    assert engine.plan(["trim", "trim", "uppercase", "trim"]) == [
        ("registry", ["trim", "trim"]), ("builtin", ["uppercase"]),
        ("registry", ["trim"])]
    try:
        engine.resolve("nope")
    except KeyError as exc:
        assert "Registry functions" in str(exc), exc
    else:
        raise AssertionError("an unknown operation should have raised")


@check("unknown transformation names fail loudly")
def _unknown_operation() -> None:
    try:
        get_operation("does_not_exist")
    except KeyError as exc:
        assert "Registered operations" in str(exc)
    else:
        raise AssertionError("unknown operation should raise")
    for expected in ("trim", "uppercase", "normalize_id", "title_case", "zero_pad_5"):
        assert expected in available_operations()


@check("mapping engine supports direct, concat, default and coalesce")
def _mappings() -> None:
    from config.models import Mapping

    frame = pd.DataFrame({"employee_id": ["E1", "E2"], "first_name": ["John", "Priya"],
                          "last_name": ["Smith", None], "nickname": [None, "P"]})
    result = MappingEngine().apply(frame, [
        Mapping(source_field="employee_id", target_field="employee_id"),
        Mapping(source_field=["first_name", "last_name"], target_field="full_name",
                mapping_type="concat"),
        Mapping(source_field=["nickname", "first_name"], target_field="display",
                mapping_type="coalesce"),
        Mapping(source_field=None, target_field="created_by", mapping_type="default",
                default_value="etl"),
    ])
    assert result["full_name"].tolist() == ["John Smith", "Priya"]
    assert result["display"].tolist() == ["John", "P"]
    assert result["created_by"].tolist() == ["etl", "etl"]


@check("mapping dtypes produce database-ready python values")
def _mapping_casts() -> None:
    from datetime import date

    from config.models import Mapping

    result = MappingEngine().apply(
        pd.DataFrame({"d": ["2019-04-01", None], "n": ["82000.5", "bad"]}),
        [Mapping(source_field="d", target_field="d", target_dtype="date"),
         Mapping(source_field="n", target_field="n", target_dtype="numeric")])
    assert result["d"].tolist() == [date(2019, 4, 1), None]
    assert result["n"].tolist() == [82000.5, None]


@check("validation honours fail / warn / drop_rows")
def _validation() -> None:
    from config.models import Validations

    frame = pd.DataFrame({"id": ["A", "A", None]})
    rules = {"on_error": "fail",
             "rules": [{"field": "id", "rules": ["not_null", "unique"]}]}
    try:
        Validator().validate(frame, Validations.model_validate(rules))
    except ValidationError as exc:
        assert "not_null" in str(exc) and "unique" in str(exc)
    else:
        raise AssertionError("validation should have failed")

    kept, issues = Validator().validate(
        frame, Validations.model_validate(dict(rules, on_error="warn")))
    assert len(kept) == 3 and len(issues) == 2
    dropped, _ = Validator().validate(
        frame, Validations.model_validate(dict(rules, on_error="drop_rows")))
    assert dropped["id"].tolist() == ["A"]


@check("invalid configuration is rejected with a clear message")
def _invalid_configs() -> None:
    base = load_yaml(REPO_CONFIGS / "hr" / "staging" / "employees.yaml", expand=False)

    def expect(mutate, fragment):
        raw = copy.deepcopy(base)
        mutate(raw)
        try:
            DatasetConfig.model_validate(raw)
        except Exception as exc:
            assert fragment in str(exc), f"expected {fragment!r} in: {exc}"
        else:
            raise AssertionError(f"should have been rejected ({fragment})")

    expect(lambda r: r["mappings"][0].update({"target_dtype": "blob"}),
           "not a supported dtype")
    expect(lambda r: r["metadata"].pop("client"), "client")
    expect(lambda r: r["source"].update({"type": "ftp"}), "source.type")
    expect(lambda r: r.__setitem__("nonsense", 1), "nonsense")
    expect(lambda r: r["transformations"].append(
        {"field": "employee_id", "operations": ["trim"]}), "duplicate transformations")


# ---------------------------------------------------------------------------
# function registry and sandbox
# ---------------------------------------------------------------------------
@check("a function must define a callable named after its key")
def _function_validation() -> None:
    from transform.function_registry import validate_function

    validate_function("trim", "def trim(value):\n    return value.strip()\n")
    for code, fragment in (
        ("def other(v):\n    return v\n", "must define a function called 'trim'"),
        ("def trim(v)\n    return v\n", "syntax error"),
    ):
        try:
            validate_function("trim", code)
        except ValueError as exc:
            assert fragment in str(exc), (fragment, exc)
        else:
            raise AssertionError(f"should have been rejected: {fragment}")


@check("[sandbox] user code runs isolated and nulls pass through")
def _sandbox_executes() -> None:
    sandbox = sandbox_or_skip()
    functions = {"trim": "def trim(value):\n    return str(value).strip()\n",
                 "shout": "def shout(value):\n    return value.upper()\n"}
    assert sandbox.run_chain(["trim", "shout"], functions,
                             ["  hi  ", None, "there"]) == ["HI", None, "THERE"]


@check("[sandbox] network and filesystem escapes are blocked")
def _sandbox_isolation() -> None:
    from transform.sandbox import SandboxError

    sandbox = sandbox_or_skip()
    for key, code in {
        "net": ("def net(v):\n    import socket\n"
                "    socket.create_connection(('1.1.1.1', 80), timeout=5)\n"
                "    return 'reached'\n"),
        "wr": "def wr(v):\n    open('/etc/probe','w').write('x')\n    return 'wrote'\n",
    }.items():
        try:
            sandbox.run_chain([key], {key: code}, ["x"])
        except SandboxError:
            pass
        else:
            raise AssertionError(f"sandbox failed to block '{key}'")


# ---------------------------------------------------------------------------
# Airflow Variable store
# ---------------------------------------------------------------------------
@check("[var] clients, configs and templates all load from Variables")
def _var_store() -> None:
    store = variables_or_skip()
    # A superset check on purpose: clients created through the UI are legitimate,
    # so the seeded ones must be present rather than the only ones.
    present = set(store.clients())
    assert {"crm", "hr"} <= present, sorted(present)
    for client in store.clients():
        store.load_client(client).validate_graph()
        for ref in store.refs(client):
            assert store.split_ref(ref)[0] == client, ref
            store.validate_ref(ref)
    assert "excel_staging" in store.template_versions(), store.template_versions()


@check("[var] ${ENV_VAR} is stored verbatim and expanded on load")
def _var_expansion() -> None:
    store = variables_or_skip()
    stored = store.load_raw_ref("crm/customer_address/staging")
    loaded = store.load_ref("crm/customer_address/staging")
    assert "${ETL_S3_BUCKET}" in stored["source"]["bucket"]
    assert "${" not in loaded["source"]["bucket"]


@check("[var] the seeded Variables cover every YAML file")
def _var_coverage() -> None:
    store = variables_or_skip()
    for ref in files().refs():
        assert store.load_raw_ref(ref) is not None, f"{ref} missing from Variables"


def ui_or_skip():
    """The UI module, importable only where FastAPI is installed."""
    try:
        from admin import app as ui
    except Exception as exc:
        raise Skipped(f"config UI unavailable ({type(exc).__name__})")
    return ui


@check("[ui] the mount prefix is decided once and links follow it")
def _ui_prefix_is_single_sourced() -> None:
    ui = ui_or_skip()
    markup = ('<a href="/client/hr">x</a><form action="/config/new">'
              '<a href="%AIRFLOW%/dags">y</a><a href="https://x/y">z</a>')
    rendered = ui._prefix_links(markup)

    if ui.UI_PREFIX:
        # Mounted: this app's own links move under the prefix...
        assert f'href="{ui.UI_PREFIX}/client/hr"' in rendered, rendered
        assert f'action="{ui.UI_PREFIX}/config/new"' in rendered, rendered
        # ...and Airflow's do not, or they would 404 inside the mount.
        assert 'href="/dags"' in rendered, rendered
    else:
        assert 'href="/client/hr"' in rendered, rendered
        assert ui.AIRFLOW_LINK and "http" in rendered

    assert 'href="https://x/y"' in rendered, "external links must survive intact"
    assert "%AIRFLOW%" not in rendered, "sentinel left unresolved"

    source = (REPO_ROOT / "admin" / "app.py").read_text(encoding="utf-8")
    assert source.count("RedirectResponse(") == 1, \
        "redirects must go through redirect(), which applies the prefix"


@check("[ui] the Airflow plugin mounts the app at the prefix the app renders")
def _ui_plugin_agrees_with_app() -> None:
    try:
        from airflow.plugins_manager import AirflowPlugin
    except Exception as exc:
        raise Skipped(f"Airflow unavailable ({type(exc).__name__})")
    sys.path.insert(0, str(REPO_ROOT / "plugins"))
    try:
        import config_ui
    except Exception as exc:
        raise Skipped(f"plugin not importable ({type(exc).__name__})")
    mounts = config_ui.ConfigUIPlugin.fastapi_apps
    assert len(mounts) == 1, mounts
    assert mounts[0]["url_prefix"] == config_ui.URL_PREFIX
    # Without this, the bare "/config" falls through to Airflow's SPA catch-all.
    middlewares = config_ui.ConfigUIPlugin.fastapi_root_middlewares
    assert any(m["middleware"] is config_ui.MountSlashRedirect
               for m in middlewares), middlewares
    # The whole point: one prefix, so rendered links land on the mount.
    assert config_ui.app.__module__.startswith("fastapi")
    from admin import app as ui
    assert ui.UI_PREFIX == config_ui.URL_PREFIX.rstrip("/"), \
        (ui.UI_PREFIX, config_ui.URL_PREFIX)

    # Airflow 3.1+ nav entry. Its href must point at the mount, or the nav item
    # renders an iframe onto a 404.
    views = getattr(config_ui.ConfigUIPlugin, "external_views", [])
    if hasattr(AirflowPlugin, "external_views"):
        assert len(views) == 1, views
        view = views[0]
        assert view["href"] == f"{config_ui.URL_PREFIX}/", view
        assert view["url_route"] and view["destination"] == "nav", view
        # Airflow renders a plugin icon as <img src>, so markup would not show.
        for key in ("icon", "icon_dark_mode"):
            assert view[key].startswith("data:image/svg+xml,"), key


def main() -> int:
    passed, failed, skipped = 0, [], []
    for name, func in _CHECKS:
        try:
            func()
        except Skipped as exc:
            skipped.append(name)
            print(f"skip  {name} -- {exc}")
        except Exception:
            failed.append((name, traceback.format_exc()))
            print(f"FAIL  {name}")
        else:
            passed += 1
            print(f"ok    {name}")

    total = len(_CHECKS) - len(skipped)
    print(f"\n{passed}/{total} checks passed"
          + (f", {len(skipped)} skipped" if skipped else ""))
    for name, tb in failed:
        print(f"\n--- {name} ---\n{tb}")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
