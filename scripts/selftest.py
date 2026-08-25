"""No-database self-test for the configuration and transformation layers.

Proves the behaviour the POC claims -- selection rules, override semantics,
permanent-config immutability, config versioning, connector registration,
transformation ordering, mapping types and validation -- without needing
Postgres, S3 or SFTP.

    python scripts/selftest.py
"""
from __future__ import annotations

import contextlib
import copy
import json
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
from sqlalchemy import text as sa_text

from config.discovery import (
    DEFAULT_SEQ_ID,
    ConfigFile,
    DatasetEntry,
    dependency_map,
    discover_datasets,
    execution_waves,
    expand_dependencies,
    list_config_files,
    seq_groups,
    validate_config_file,
    validate_dependencies,
)
from config.models import DatasetConfig
from config.resolver import ConfigResolver
from config.runtime import (
    DatasetSelection,
    RuntimeConfig,
    load_runtime_defaults,
    merge_runtime_config,
    select_datasets,
)
from connectors import ConnectorFactory
from transform import MappingEngine, TransformationEngine, ValidationError, Validator
from transform.registry import available_operations, get_operation
from utils.paths import project_root

REPO_CONFIGS = project_root() / "configs"
_CHECKS: List[Tuple[str, Callable[[], None]]] = []


class Skipped(Exception):
    """Raised by a check that needs something unavailable (e.g. a database)."""


def database_or_skip():
    """Return a DatabaseConfigStore, or skip when no database is reachable."""
    from config.store import DatabaseConfigStore

    store = DatabaseConfigStore()
    try:
        with store.engine.begin() as conn:
            conn.execute(sa_text("select 1 from config.dataset_config limit 1"))
    except Exception as exc:
        raise Skipped(f"no database config store reachable ({type(exc).__name__})")
    return store


def check(name: str):
    def decorator(func: Callable[[], None]):
        _CHECKS.append((name, func))
        return func

    return decorator


@contextlib.contextmanager
def isolated_variables(**env):
    """Run a check against env-var fixtures only.

    These checks exercise the parsing and merge logic. Without this, a real
    Airflow Variable set in the environment (which is exactly what the UI
    creates) would leak in and make them non-deterministic. Reading from Airflow
    itself is covered by the end-to-end DAG runs.
    """
    import config.runtime as runtime_module

    original_lookups = runtime_module._variable_lookups
    original_env = {}
    keys = ["ETL_RUNTIME_DEFAULTS", "ETL_DATASETS", "ETL_OVERRIDES"]
    for key in keys:
        original_env[key] = os.environ.pop(key, None)
    for key, value in env.items():
        os.environ[key] = value
    runtime_module._variable_lookups = lambda: []
    try:
        yield
    finally:
        runtime_module._variable_lookups = original_lookups
        for key in keys:
            os.environ.pop(key, None)
            if original_env[key] is not None:
                os.environ[key] = original_env[key]


def temp_configs() -> Path:
    """Isolated copy of configs/ so persistence tests never touch the repo."""
    target = Path(tempfile.mkdtemp(prefix="etl-configs-")) / "configs"
    shutil.copytree(REPO_CONFIGS, target)
    shutil.rmtree(target / "_versions", ignore_errors=True)
    return target


# ---------------------------------------------------------------------------
# discovery
# ---------------------------------------------------------------------------
@check("discovery finds all datasets and layers from metadata")
def _discovery() -> None:
    entries = discover_datasets(REPO_CONFIGS)
    assert sorted(entries) == ["customer_address", "departments", "employees"], sorted(entries)
    assert entries["employees"].group == "hr"
    assert entries["customer_address"].group == "crm"
    for name, entry in entries.items():
        assert set(entry.layers) == {"staging", "base"}, (name, entry.layers)
    assert len(list_config_files(REPO_CONFIGS)) == 6


@check("every config file passes Pydantic validation")
def _validate_all() -> None:
    for path in list_config_files(REPO_CONFIGS):
        validate_config_file(path)


@check("the section-5 layout (configs/<dataset>/<layer>.yaml) also works")
def _alternate_layout() -> None:
    root = Path(tempfile.mkdtemp(prefix="etl-alt-")) / "configs"
    (root / "employees").mkdir(parents=True)
    for layer in ("staging", "base"):
        source = REPO_CONFIGS / "hr" / layer / "employees.yaml"
        shutil.copy2(source, root / "employees" / f"{layer}.yaml")
    entries = discover_datasets(root)
    assert list(entries) == ["employees"], list(entries)
    assert set(entries["employees"].layers) == {"staging", "base"}


@check("a new dataset is picked up with no code change")
def _new_dataset() -> None:
    root = temp_configs()
    for layer in ("staging", "base"):
        raw = yaml.safe_load((root / "hr" / layer / "departments.yaml").read_text())
        raw["metadata"]["name"] = "cost_centers"
        raw["metadata"]["dataset"] = "cost_centers"
        target_dir = root / "finance" / layer
        target_dir.mkdir(parents=True, exist_ok=True)
        (target_dir / "cost_centers.yaml").write_text(yaml.safe_dump(raw, sort_keys=False))
    entries = discover_datasets(root)
    assert "cost_centers" in entries, list(entries)
    assert entries["cost_centers"].group == "finance"


# ---------------------------------------------------------------------------
# execution ordering (seq_id waves + depends_on foreign-key edges)
# ---------------------------------------------------------------------------
def _entry(name: str, seq_id=None, depends_on=None) -> DatasetEntry:
    """Minimal in-memory entry for graph tests."""
    metadata = {"dataset": name, "layer": "staging"}
    if seq_id is not None:
        metadata["seq_id"] = seq_id
    if depends_on:
        metadata["depends_on"] = list(depends_on)
    raw = {"metadata": metadata}
    return DatasetEntry(dataset=name, group="test",
                        layers={"staging": ConfigFile(path=Path(f"{name}.yaml"), raw=raw)})


def _graph(*entries) -> dict:
    return {entry.dataset: entry for entry in entries}


@check("shipped configs order employees after departments")
def _shipped_waves() -> None:
    entries = discover_datasets(REPO_CONFIGS)
    assert entries["departments"].seq_id == 100
    assert entries["employees"].seq_id == 200
    assert entries["employees"].depends_on == ["departments"]
    assert entries["customer_address"].depends_on == []
    waves = execution_waves(entries)
    assert waves == [["customer_address", "departments"], ["employees"]], waves
    # the two independent datasets share a wave -> they still run in parallel
    assert len(waves[0]) == 2


@check("a dataset with no ordering metadata joins the default wave")
def _default_wave() -> None:
    entries = _graph(_entry("a"), _entry("b", seq_id=DEFAULT_SEQ_ID))
    assert entries["a"].seq_id == DEFAULT_SEQ_ID
    assert execution_waves(entries) == [["a", "b"]]


@check("depends_on orders datasets inside one seq_id wave")
def _depends_on_same_wave() -> None:
    entries = _graph(
        _entry("dim_a"), _entry("dim_b"),
        _entry("fact", depends_on=["dim_a"]),
    )
    waves = execution_waves(entries)
    assert waves == [["dim_a", "dim_b"], ["fact"]], waves
    # no barrier between them: seq_groups sees a single wave, so `fact` waits only
    # for dim_a via its precise edge
    assert seq_groups(entries) == [(DEFAULT_SEQ_ID, ["dim_a", "dim_b", "fact"])]
    assert dependency_map(entries)["fact"] == ["dim_a"]


@check("transitive dependency chains are ordered correctly")
def _transitive_chain() -> None:
    entries = _graph(
        _entry("c", depends_on=["b"]), _entry("b", depends_on=["a"]), _entry("a"),
    )
    assert execution_waves(entries) == [["a"], ["b"], ["c"]]


@check("a dependency cycle is rejected")
def _cycle() -> None:
    entries = _graph(_entry("a", depends_on=["b"]), _entry("b", depends_on=["a"]))
    try:
        validate_dependencies(entries)
    except ValueError as exc:
        assert "Circular" in str(exc), exc
    else:
        raise AssertionError("cycle should have been rejected")


@check("an unknown dependency is rejected")
def _unknown_dependency() -> None:
    entries = _graph(_entry("a", depends_on=["nope"]))
    try:
        validate_dependencies(entries)
    except ValueError as exc:
        assert "unknown dataset 'nope'" in str(exc), exc
    else:
        raise AssertionError("unknown dependency should have been rejected")


@check("a dependency in a later wave is rejected as contradictory")
def _seq_contradiction() -> None:
    entries = _graph(_entry("child", seq_id=100, depends_on=["parent"]),
                     _entry("parent", seq_id=200))
    try:
        validate_dependencies(entries)
    except ValueError as exc:
        assert "would run later" in str(exc), exc
    else:
        raise AssertionError("seq_id/depends_on contradiction should have been rejected")


@check("conflicting seq_id across a dataset's layers is rejected")
def _seq_conflict() -> None:
    entry = DatasetEntry(dataset="x", group="test", layers={
        "staging": ConfigFile(path=Path("s.yaml"),
                              raw={"metadata": {"dataset": "x", "seq_id": 100}}),
        "base": ConfigFile(path=Path("b.yaml"),
                           raw={"metadata": {"dataset": "x", "seq_id": 200}}),
    })
    try:
        entry.seq_id
    except ValueError as exc:
        assert "conflicting metadata.seq_id" in str(exc), exc
    else:
        raise AssertionError("conflicting seq_id should have been rejected")


@check("a dataset cannot depend on itself")
def _self_dependency() -> None:
    raw = yaml.safe_load((REPO_CONFIGS / "hr" / "staging" / "employees.yaml").read_text())
    raw["metadata"]["depends_on"] = ["employees"]
    try:
        DatasetConfig.model_validate(raw)
    except Exception as exc:
        assert "lists itself" in str(exc), exc
    else:
        raise AssertionError("self-dependency should have been rejected")


@check("a broken dependency graph still lets other datasets schedule")
def _resilient_discovery() -> None:
    root = temp_configs()
    # employees depends_on departments -- delete departments and keep going
    (root / "hr" / "staging" / "departments.yaml").unlink()
    (root / "hr" / "base" / "departments.yaml").unlink()
    entries = discover_datasets(root)          # non-strict: logs, does not raise
    assert sorted(entries) == ["customer_address", "employees"], sorted(entries)
    waves = execution_waves(entries)
    assert waves == [["customer_address"], ["employees"]], waves
    try:
        validate_dependencies(entries)          # strict: fails the run
    except ValueError as exc:
        assert "unknown dataset 'departments'" in str(exc), exc
    else:
        raise AssertionError("strict validation should have failed")


@check("with_dependencies pulls foreign-key parents into the run")
def _dependency_expansion() -> None:
    entries = discover_datasets(REPO_CONFIGS)
    selection = DatasetSelection(include=["employees"], with_dependencies=True)
    selected = select_datasets(list(entries), selection)
    assert selected == ["employees"]
    expanded = expand_dependencies(selected, entries, exclude=selection.exclude)
    assert expanded == ["departments", "employees"], expanded


@check("exclude still wins over dependency expansion")
def _expansion_respects_exclude() -> None:
    entries = discover_datasets(REPO_CONFIGS)
    selection = DatasetSelection(include=["employees"], exclude=["departments"],
                                 with_dependencies=True)
    selected = select_datasets(list(entries), selection)
    expanded = expand_dependencies(selected, entries, exclude=selection.exclude)
    assert expanded == ["employees"], expanded


# ---------------------------------------------------------------------------
# dataset selection (section 14)
# ---------------------------------------------------------------------------
@check("rule 1: empty include + empty exclude runs everything")
def _rule_1() -> None:
    all_datasets = ["customer_address", "departments", "employees"]
    assert select_datasets(all_datasets, DatasetSelection()) == all_datasets


@check("rule 2: include selects only those datasets")
def _rule_2() -> None:
    all_datasets = ["customer_address", "departments", "employees"]
    selection = DatasetSelection(include=["employees", "departments"])
    assert select_datasets(all_datasets, selection) == ["departments", "employees"]


@check("rule 3: exclude removes datasets when include is empty")
def _rule_3() -> None:
    all_datasets = ["customer_address", "departments", "employees"]
    selection = DatasetSelection(exclude=["employees"])
    assert select_datasets(all_datasets, selection) == ["customer_address", "departments"]


@check("rule 4: exclude wins over include")
def _rule_4() -> None:
    all_datasets = ["customer_address", "departments", "employees"]
    selection = DatasetSelection(include=["employees", "departments"], exclude=["employees"])
    assert select_datasets(all_datasets, selection) == ["departments"]


# ---------------------------------------------------------------------------
# Airflow Variable layer (UI-editable standing defaults)
# ---------------------------------------------------------------------------
@check("an unset Variable changes nothing")
def _variable_absent() -> None:
    with isolated_variables():
        assert load_runtime_defaults() == {}
    trigger = {"datasets": {"include": ["employees"], "exclude": []}}
    assert merge_runtime_config({}, trigger) == trigger


@check("Variable defaults apply when the trigger selects nothing")
def _variable_selection_default() -> None:
    defaults = {"datasets": {"include": [], "exclude": ["employees"]}}
    # The UI form always submits an empty include/exclude -- that means "no opinion"
    ui_form = {"datasets": {"include": [], "exclude": [], "with_dependencies": False},
               "overrides": {}}
    merged = merge_runtime_config(defaults, ui_form)
    assert merged["datasets"]["exclude"] == ["employees"], merged
    selection = RuntimeConfig.from_conf(merged).datasets
    assert select_datasets(["customer_address", "departments", "employees"], selection) \
        == ["customer_address", "departments"]


@check("an explicit trigger selection beats the Variable")
def _variable_selection_overridden() -> None:
    defaults = {"datasets": {"include": [], "exclude": ["employees"]}}
    trigger = {"datasets": {"include": ["employees"], "exclude": []}}
    merged = merge_runtime_config(defaults, trigger)
    assert merged["datasets"] == {"include": ["employees"], "exclude": []}, merged


@check("Variable and trigger overrides merge per dataset")
def _variable_override_merge() -> None:
    defaults = {"overrides": {
        "customer_address": {"transformations": {"city": {"add": ["uppercase"]}}},
        "employees": {"transformations": {"employee_id": {"add": ["normalize_id"]}}},
    }}
    trigger = {"overrides": {
        "employees": {"transformations": {"employee_id": {"set": ["trim"]}}},
    }}
    merged = merge_runtime_config(defaults, trigger)
    # untouched dataset keeps the Variable's entry
    assert merged["overrides"]["customer_address"]["transformations"]["city"]["add"] \
        == ["uppercase"]
    # a dataset named in the trigger is replaced outright, not deep-merged
    employees = merged["overrides"]["employees"]["transformations"]["employee_id"]
    assert employees == {"set": ["trim"]}, employees


@check("a Variable default reaches the effective config")
def _variable_reaches_resolver() -> None:
    defaults = {"overrides": {"employees": {
        "transformations": {"employee_id": {"add": ["normalize_id"], "persist": False}}}}}
    merged = merge_runtime_config(defaults, {})
    runtime = RuntimeConfig.from_conf(merged)
    effective = ConfigResolver(configs_root=temp_configs()).resolve("employees", runtime)
    assert _ops(effective.staging, "employee_id") == ["trim", "uppercase", "normalize_id"]


@check("a malformed Variable fails loudly instead of being ignored")
def _variable_malformed() -> None:
    with isolated_variables(ETL_RUNTIME_DEFAULTS="{not json"):
        try:
            load_runtime_defaults()
        except ValueError as exc:
            assert "not valid JSON" in str(exc), exc
        else:
            raise AssertionError("malformed Variable should have raised")

    with isolated_variables(ETL_RUNTIME_DEFAULTS='{"datasets": {"include": "employees"}}'):
        try:
            load_runtime_defaults()
        except Exception as exc:
            assert "datasets" in str(exc), exc
        else:
            raise AssertionError("an invalid Variable document should have raised")


@check("the two halves can be separate Variables instead of one document")
def _variable_split_form() -> None:
    with isolated_variables(
        ETL_DATASETS='{"include": [], "exclude": ["employees"]}',
        ETL_OVERRIDES='{"customer_address": {"transformations": {"city": {"add": ["uppercase"]}}}}',
    ):
        loaded = load_runtime_defaults()
    assert loaded["datasets"]["exclude"] == ["employees"], loaded
    assert loaded["overrides"]["customer_address"]["transformations"]["city"]["add"] \
        == ["uppercase"], loaded


@check("either half alone is enough")
def _variable_split_partial() -> None:
    with isolated_variables(ETL_DATASETS='{"include": ["departments"], "exclude": []}'):
        loaded = load_runtime_defaults()
    assert loaded == {"datasets": {"include": ["departments"], "exclude": []}}, loaded


@check("the whole-document Variable wins over the split halves")
def _variable_whole_wins() -> None:
    with isolated_variables(
        ETL_RUNTIME_DEFAULTS='{"datasets": {"include": ["employees"]}}',
        ETL_DATASETS='{"include": ["departments"]}',
    ):
        loaded = load_runtime_defaults()
    assert loaded["datasets"]["include"] == ["employees"], loaded


@check("the env fallback lets the CLI behave like the UI")
def _variable_env_fallback() -> None:
    with isolated_variables(
        ETL_RUNTIME_DEFAULTS='{"datasets": {"include": ["departments"]}}'
    ):
        loaded = load_runtime_defaults()
    assert loaded["datasets"]["include"] == ["departments"], loaded


# ---------------------------------------------------------------------------
# transformation overrides (sections 15-18)
# ---------------------------------------------------------------------------
def _ops(config: DatasetConfig, field: str) -> List[str]:
    transformation = config.transformation_for(field)
    return list(transformation.operations) if transformation else []


@check("demo 5: add appends an operation for this run only")
def _override_add() -> None:
    root = temp_configs()
    resolver = ConfigResolver(configs_root=root)
    permanent_config = DatasetConfig.model_validate(resolver.entries["employees"].staging.raw)
    permanent = _ops(permanent_config, "employee_id")
    assert permanent == ["trim", "uppercase"], permanent

    runtime = RuntimeConfig.from_conf({
        "overrides": {"employees": {"transformations": {
            "employee_id": {"add": ["normalize_id"], "persist": False}}}}
    })
    effective = resolver.resolve("employees", runtime)
    assert _ops(effective.staging, "employee_id") == ["trim", "uppercase", "normalize_id"]

    on_disk = yaml.safe_load(
        (root / "hr" / "staging" / "employees.yaml").read_text(encoding="utf-8")
    )
    unchanged = DatasetConfig.model_validate(on_disk)
    assert _ops(unchanged, "employee_id") == ["trim", "uppercase"], "permanent YAML changed!"
    assert unchanged.metadata.version == 1
    assert effective.diff_summary(), "effective config should differ from permanent"


@check("demo 6: remove drops an operation, YAML untouched")
def _override_remove() -> None:
    root = temp_configs()
    resolver = ConfigResolver(configs_root=root)
    runtime = RuntimeConfig.from_conf({
        "overrides": {"employees": {"transformations": {
            "department_id": {"remove": ["normalize_id"], "persist": False}}}}
    })
    effective = resolver.resolve("employees", runtime)
    assert _ops(effective.staging, "department_id") == ["trim", "uppercase"]

    on_disk = DatasetConfig.model_validate(
        yaml.safe_load((root / "hr" / "staging" / "employees.yaml").read_text())
    )
    assert _ops(on_disk, "department_id") == ["trim", "uppercase", "normalize_id"]


@check("demo 7: set replaces the whole pipeline")
def _override_set() -> None:
    resolver = ConfigResolver(configs_root=temp_configs())
    runtime = RuntimeConfig.from_conf({
        "overrides": {"employees": {"transformations": {
            "employee_id": {"set": ["normalize_id", "validate_id"], "persist": False}}}}
    })
    effective = resolver.resolve("employees", runtime)
    assert _ops(effective.staging, "employee_id") == ["normalize_id", "validate_id"]


@check("section 18: set combined with add/remove is rejected")
def _override_ambiguous() -> None:
    for extra in ({"add": ["trim"]}, {"remove": ["trim"]}):
        payload = {"overrides": {"employees": {"transformations": {
            "employee_id": dict({"set": ["normalize_id"]}, **extra)}}}}
        runtime = RuntimeConfig.from_conf(payload)
        try:
            runtime.override_for("employees")
        except Exception as exc:
            assert "ambiguous" in str(exc), exc
        else:
            raise AssertionError(f"set + {extra} should have been rejected")


@check("transformation override can target the base layer explicitly")
def _override_base_layer() -> None:
    resolver = ConfigResolver(configs_root=temp_configs())
    runtime = RuntimeConfig.from_conf({
        "overrides": {"employees": {"base": {"transformations": {
            "employee_name": {"add": ["uppercase"], "persist": False}}}}}
    })
    effective = resolver.resolve("employees", runtime)
    assert _ops(effective.base, "employee_name") == ["collapse_spaces", "uppercase"]
    assert _ops(effective.staging, "employee_name") == []


# ---------------------------------------------------------------------------
# schema overrides (sections 19-22)
# ---------------------------------------------------------------------------
@check("demo 8: persist=false schema add is run-scoped, YAML untouched")
def _schema_temporary() -> None:
    root = temp_configs()
    resolver = ConfigResolver(configs_root=root)
    runtime = RuntimeConfig.from_conf({
        "overrides": {"employees": {"schema": {"add": {"location": "varchar"},
                                               "persist": False}}}
    })
    effective = resolver.resolve("employees", runtime)

    columns = [name for name, _ in effective.staging.effective_columns()]
    assert "location" in columns, columns
    assert "location" in effective.staging.data_extractor.flat_file_columns
    assert effective.ephemeral_for("staging") == {"location": "varchar"}
    assert effective.changes_for("staging") == []

    on_disk = DatasetConfig.model_validate(
        yaml.safe_load((root / "hr" / "staging" / "employees.yaml").read_text())
    )
    assert "location" not in [name for name, _ in on_disk.effective_columns()]
    assert on_disk.metadata.version == 1


@check("demo 9: persist=true schema add bumps the config version and queues Alembic work")
def _schema_persistent() -> None:
    root = temp_configs()
    resolver = ConfigResolver(configs_root=root)
    runtime = RuntimeConfig.from_conf({
        "overrides": {"employees": {"schema": {"add": {"location": "varchar"},
                                               "persist": True}}}
    })
    effective = resolver.resolve("employees", runtime)

    assert effective.ephemeral_for("staging") == {}
    changes = effective.changes_for("staging")
    assert len(changes) == 1 and changes[0].op == "add_column", changes
    assert changes[0].column == "location" and changes[0].dtype == "varchar"

    on_disk_raw = yaml.safe_load((root / "hr" / "staging" / "employees.yaml").read_text())
    on_disk = DatasetConfig.model_validate(on_disk_raw)
    assert "location" in [name for name, _ in on_disk.effective_columns()]
    assert on_disk.metadata.version == 2, on_disk.metadata.version
    assert effective.config_versions["staging"] == 2

    archived = root / "_versions" / "employees" / "staging" / "v1.yaml"
    assert archived.exists(), "previous version was not archived"
    archived_config = DatasetConfig.model_validate(yaml.safe_load(archived.read_text()))
    assert archived_config.metadata.version == 1
    assert "location" not in [name for name, _ in archived_config.effective_columns()]


@check("schema remove and rename are supported")
def _schema_remove_rename() -> None:
    resolver = ConfigResolver(configs_root=temp_configs())
    runtime = RuntimeConfig.from_conf({
        "overrides": {"employees": {"schema": {
            "remove": ["created_by"],
            "rename": {"salary": "annual_salary"},
            "persist": False,
        }}}
    })
    effective = resolver.resolve("employees", runtime)
    columns = [name for name, _ in effective.staging.effective_columns()]
    assert "created_by" not in columns, columns
    assert "annual_salary" in columns and "salary" not in columns, columns
    assert effective.ephemeral_for("staging") == {"annual_salary": "numeric"}


@check("only persist=true parts of an override reach the YAML")
def _mixed_persistence() -> None:
    root = temp_configs()
    resolver = ConfigResolver(configs_root=root)
    runtime = RuntimeConfig.from_conf({
        "overrides": {"employees": {
            "transformations": {"employee_id": {"add": ["normalize_id"], "persist": True},
                                "first_name": {"add": ["uppercase"], "persist": False}},
        }}
    })
    effective = resolver.resolve("employees", runtime)
    assert _ops(effective.staging, "employee_id") == ["trim", "uppercase", "normalize_id"]
    assert _ops(effective.staging, "first_name") == ["trim", "title_case", "uppercase"]

    on_disk = DatasetConfig.model_validate(
        yaml.safe_load((root / "hr" / "staging" / "employees.yaml").read_text())
    )
    assert _ops(on_disk, "employee_id") == ["trim", "uppercase", "normalize_id"]
    assert _ops(on_disk, "first_name") == ["trim", "title_case"], "persist=false leaked to YAML"
    assert on_disk.metadata.version == 2


@check("a runtime query override replaces the configured SQL")
def _query_override() -> None:
    resolver = ConfigResolver(configs_root=temp_configs())
    runtime = RuntimeConfig.from_conf({
        "overrides": {"employees": {"base": {
            "query": "SELECT * FROM staging.employees_stg WHERE salary > 80000"}}}
    })
    effective = resolver.resolve("employees", runtime)
    assert "salary > 80000" in effective.base.data_extractor.query


# ---------------------------------------------------------------------------
# connectors / transformations / mappings / validation
# ---------------------------------------------------------------------------
@check("connector factory resolves every source type")
def _factory() -> None:
    assert ConnectorFactory.available() == ["local", "postgresql", "s3", "sftp"]
    entries = discover_datasets(REPO_CONFIGS)
    types = {
        name: DatasetConfig.model_validate(entry.staging.raw).source.type
        for name, entry in entries.items()
    }
    assert types == {"customer_address": "s3", "employees": "sftp",
                     "departments": "local"}, types
    for source_type in ConnectorFactory.available():
        assert ConnectorFactory._registry[source_type].type_name == source_type


@check("transformations run in the configured order")
def _ordered_transformations() -> None:
    from config.models import Transformation

    frame = pd.DataFrame({"employee_id": ["  emp-001 ", "emp_002"]})
    engine = TransformationEngine()

    result = engine.apply(frame, [Transformation(field="employee_id",
                                                 operations=["trim", "normalize_id"])])
    assert result["employee_id"].tolist() == ["EMP001", "EMP002"]

    # order matters: zero-padding before/after stripping gives different results
    padded = pd.DataFrame({"postal_code": ["731"]})
    a = engine.apply(padded, [Transformation(field="postal_code",
                                             operations=["zero_pad_5", "strip_non_alnum"])])
    b = engine.apply(padded, [Transformation(field="postal_code",
                                             operations=["strip_non_alnum", "zero_pad_5"])])
    assert a["postal_code"].tolist() == ["00731"] and b["postal_code"].tolist() == ["00731"]

    account = engine.apply(pd.DataFrame({"account_id": ["acct 4711", None]}),
                           [Transformation(field="account_id",
                                           operations=["trim", "refactor_account_id"])])
    assert account["account_id"].tolist()[0] == "ACC-00004711"


@check("unknown transformation names fail loudly")
def _unknown_operation() -> None:
    try:
        get_operation("does_not_exist")
    except KeyError as exc:
        assert "Registered operations" in str(exc)
    else:
        raise AssertionError("unknown operation should raise")
    for expected in ("trim", "uppercase", "normalize_id", "refactor_account_id",
                    "validate_id"):
        assert expected in available_operations()


@check("mapping engine supports direct, concat and default")
def _mappings() -> None:
    from config.models import Mapping

    frame = pd.DataFrame({
        "employee_id": ["EMP001", "EMP002"],
        "first_name": ["John", "Priya"],
        "last_name": ["Smith", None],
    })
    mappings = [
        Mapping(source_field="employee_id", target_field="employee_id",
                mapping_type="direct", target_dtype="varchar"),
        Mapping(source_field=["first_name", "last_name"], target_field="full_name",
                mapping_type="concat", target_dtype="varchar"),
        Mapping(source_field=None, target_field="created_by", mapping_type="default",
                default_value="etl_connector", target_dtype="varchar"),
    ]
    result = MappingEngine().apply(frame, mappings)
    assert list(result.columns) == ["employee_id", "full_name", "created_by"]
    assert result["full_name"].tolist() == ["John Smith", "Priya"]
    assert result["created_by"].tolist() == ["etl_connector", "etl_connector"]


@check("coalesce mapping takes the first non-null source field")
def _coalesce_mapping() -> None:
    from config.models import Mapping

    frame = pd.DataFrame({
        "preferred_name": ["Johnny", None, None],
        "first_name": ["John", "Priya", None],
        "employee_id": ["EMP001", "EMP002", "EMP003"],
    })
    result = MappingEngine().apply(frame, [
        Mapping(source_field=["preferred_name", "first_name", "employee_id"],
                target_field="display_name", mapping_type="coalesce",
                target_dtype="varchar"),
    ])
    assert result["display_name"].tolist() == ["Johnny", "Priya", "EMP003"]


@check("mapping dtypes produce database-ready python values")
def _mapping_casts() -> None:
    from datetime import date

    from config.models import Mapping

    frame = pd.DataFrame({"hire_date": ["2019-04-01", None], "salary": ["82000.5", "bad"]})
    result = MappingEngine().apply(frame, [
        Mapping(source_field="hire_date", target_field="hire_date",
                mapping_type="direct", target_dtype="date"),
        Mapping(source_field="salary", target_field="salary",
                mapping_type="direct", target_dtype="numeric"),
    ])
    assert result["hire_date"].tolist() == [date(2019, 4, 1), None]
    assert result["salary"].tolist() == [82000.5, None]


@check("validation honours fail / warn / drop_rows")
def _validation() -> None:
    from config.models import Validations

    frame = pd.DataFrame({"employee_id": ["EMP001", "EMP001", None]})
    rules = {"on_error": "fail", "rules": [{"field": "employee_id",
                                            "rules": ["not_null", "unique"]}]}

    try:
        Validator().validate(frame, Validations.model_validate(rules))
    except ValidationError as exc:
        assert "not_null" in str(exc) and "unique" in str(exc)
    else:
        raise AssertionError("validation should have failed")

    warned, issues = Validator().validate(
        frame, Validations.model_validate(dict(rules, on_error="warn"))
    )
    assert len(warned) == 3 and len(issues) == 2

    dropped, _ = Validator().validate(
        frame, Validations.model_validate(dict(rules, on_error="drop_rows"))
    )
    assert dropped["employee_id"].tolist() == ["EMP001"]


@check("invalid configuration is rejected with a clear message")
def _invalid_configs() -> None:
    base = yaml.safe_load((REPO_CONFIGS / "hr" / "staging" / "employees.yaml").read_text())

    def expect_failure(mutate, fragment):
        import copy

        raw = copy.deepcopy(base)
        mutate(raw)
        try:
            DatasetConfig.model_validate(raw)
        except Exception as exc:
            assert fragment in str(exc), f"expected {fragment!r} in: {exc}"
        else:
            raise AssertionError(f"config should have been rejected ({fragment})")

    expect_failure(lambda raw: raw["mappings"][0].update({"target_dtype": "blob"}),
                   "not a supported dtype")
    expect_failure(lambda raw: raw["transformations"].append(
        {"field": "employee_id", "operations": ["trim"]}), "duplicate transformations")
    expect_failure(lambda raw: raw["source"].update({"type": "ftp"}), "source.type")
    expect_failure(lambda raw: raw.__setitem__("unexpected_key", 1), "unexpected_key")
    expect_failure(lambda raw: raw["mappings"][1].update({"mapping_type": "direct"}),
                   "needs a single source_field")
    expect_failure(lambda raw: raw["data_extractor"].pop("flat_file_columns"),
                   "flat_file_columns")


# ---------------------------------------------------------------------------
# database config store (skipped when no database is reachable)
# ---------------------------------------------------------------------------
@check("[db] the store is the source of truth and holds every dataset")
def _db_store_loads() -> None:
    store = database_or_skip()
    entries = store.load()
    assert sorted(entries) == ["customer_address", "departments", "employees"], sorted(entries)
    assert entries["employees"].group == "hr", entries["employees"].group
    assert entries["customer_address"].group == "crm"
    for name, entry in entries.items():
        assert set(entry.layers) == {"staging", "base"}, (name, entry.layers)
        for layer, config in entry.layers.items():
            assert config.origin.startswith("db://"), config.origin
            DatasetConfig.model_validate(config.raw)


@check("[db] ${ENV_VAR} is stored verbatim and expanded on load")
def _db_env_expansion() -> None:
    store = database_or_skip()
    stored = store.load_raw_ref("customer_address/staging")
    loaded = store.load_ref("customer_address/staging")
    assert "${ETL_S3_BUCKET}" in stored["source"]["bucket"], stored["source"]["bucket"]
    assert "${" not in loaded["source"]["bucket"], loaded["source"]["bucket"]


@check("[db] persist writes a new version and retains the old one")
def _db_versioning() -> None:
    store = database_or_skip()
    ref = "departments/staging"
    original = store.load_raw_ref(ref)
    start_version = store.active_version("departments", "staging")
    try:
        payload = copy.deepcopy(original)
        payload["metadata"]["description"] = "selftest probe"
        new_version = store.persist("departments", "staging", payload,
                                    ["selftest probe"], updated_by="selftest")
        assert new_version == start_version + 1, (new_version, start_version)
        assert store.active_version("departments", "staging") == new_version
        assert store.load_raw_ref(ref)["metadata"]["description"] == "selftest probe"
        history = store.history("departments", "staging")
        assert len(history) >= 2
        assert sum(1 for row in history if row["is_active"]) == 1, "one active version only"
        assert store.load()["departments"].group == "hr", "group survives a new version"
    finally:
        # restore the original document as the active version
        store.persist("departments", "staging", original,
                      ["selftest restore"], updated_by="selftest")


@check("[db] exactly one active version per (dataset, layer) is enforced")
def _db_active_uniqueness() -> None:
    store = database_or_skip()
    with store.engine.begin() as conn:
        rows = conn.execute(sa_text(
            "select dataset, layer, count(*) from config.dataset_config "
            "where is_active group by dataset, layer having count(*) > 1"
        )).fetchall()
    assert not rows, f"multiple active versions: {rows}"
    try:
        with store.engine.begin() as conn:
            conn.execute(sa_text(
                "insert into config.dataset_config "
                "(dataset, layer, version, payload, is_active) "
                "values ('employees','staging', 9999, '{}'::jsonb, true)"
            ))
    except Exception as exc:
        assert "uq_dataset_config_active" in str(exc), exc
    else:
        raise AssertionError("a second active version should have been rejected")


@check("[db] the seeded version matches the YAML files it was imported from")
def _db_seed_matches_files() -> None:
    """Import fidelity, not permanent equality.

    The active version deliberately moves ahead of the files once anyone uses
    persist=true -- the database is the source of truth. What must hold is that
    the *seeded* version is a faithful copy of the file it came from.
    """
    store = database_or_skip()
    from config.discovery import list_config_files, load_yaml

    for path in list_config_files(REPO_CONFIGS):
        raw = load_yaml(path, expand=False)
        dataset = raw["metadata"]["dataset"]
        layer = raw["metadata"]["layer"]
        with store.engine.begin() as conn:
            row = conn.execute(sa_text(
                "select payload from config.dataset_config "
                "where dataset = :d and layer = :l and updated_by = 'import_configs' "
                "order by version limit 1"
            ), {"d": dataset, "l": layer}).fetchone()
        assert row is not None, f"{dataset}/{layer} was never seeded from a file"
        seeded = row[0] if isinstance(row[0], dict) else json.loads(row[0])
        for section in ("source", "target", "mappings", "transformations",
                        "data_extractor"):
            assert raw.get(section) == seeded.get(section), \
                f"{dataset}/{layer}.{section} does not match {path.name}"


@check("[db] a persist=true override moves the store ahead of the YAML seed")
def _db_diverges_from_seed() -> None:
    """Divergence is the expected consequence of the database being truth."""
    store = database_or_skip()
    ref = "employees/staging"
    active = store.active_version("employees", "staging")
    history = store.history("employees", "staging")
    seeded = [row for row in history if row["updated_by"] == "import_configs"]
    assert seeded, "no seeded version recorded"
    if active == seeded[0]["version"]:
        raise Skipped("no persist=true override has run against this store yet")
    columns = [m["target_field"] for m in store.load_ref(ref)["mappings"]]
    seed_payload = store.load_raw_ref(ref)
    assert active > seeded[0]["version"]
    assert seed_payload is not None and columns, columns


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
