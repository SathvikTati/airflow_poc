"""Pydantic models for permanent ETL configuration.

These models are the contract every YAML file must satisfy, and they are also
used to re-validate the *effective* configuration after runtime overrides are
applied -- so an override can never produce a configuration the engine would
choke on later.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple, Union

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

Layer = str  # "staging" | "base"

LOGICAL_DTYPES = {
    "varchar", "string", "text", "char",
    "int", "integer", "bigint", "smallint",
    "numeric", "decimal", "float", "double",
    "bool", "boolean",
    "date", "timestamp", "datetime",
    "json", "jsonb",
}

FILE_SOURCE_TYPES = {"s3", "sftp", "local"}
DB_SOURCE_TYPES = {"postgresql"}


class StrictModel(BaseModel):
    """Reject unknown keys so typos in YAML fail loudly at validation time."""

    model_config = ConfigDict(populate_by_name=True, extra="forbid")


def _check_dtype(value: Optional[str], field_name: str) -> Optional[str]:
    if value is None:
        return None
    normalised = value.strip().lower()
    if normalised not in LOGICAL_DTYPES:
        raise ValueError(
            f"{field_name}='{value}' is not a supported dtype. "
            f"Supported: {sorted(LOGICAL_DTYPES)}"
        )
    return normalised


class ConnectionRef(StrictModel):
    """Indirection to a secret store -- never the secret itself."""

    connection_id: str


class Metadata(StrictModel):
    name: str
    # Identity is (client, dataset): two clients may both have an "employees"
    # dataset, and they must not collide in the store or the audit tables.
    client: str = Field(description="Owning client, e.g. hr or crm")
    dataset: str = Field(description="Logical dataset id linking staging and base")
    layer: str
    version: int = 1
    source_system: Optional[str] = None
    description: Optional[str] = None
    owner: Optional[str] = None
    # Provenance stamped by the resolver: which template@version produced this.
    # Recorded in the audit row so a past run stays explainable.
    template: Optional[str] = None
    # --- execution ordering -------------------------------------------------
    # seq_id is a coarse "wave": every dataset in a lower wave finishes before a
    # higher wave starts. depends_on states a hard, per-dataset prerequisite --
    # use it for foreign-key parents. Both are optional; datasets that declare
    # neither all sit in the same wave and run in parallel.
    seq_id: Optional[int] = None
    depends_on: List[str] = Field(default_factory=list)

    @field_validator("layer")
    @classmethod
    def _layer(cls, value: str) -> str:
        if value not in ("staging", "base"):
            raise ValueError("metadata.layer must be 'staging' or 'base'")
        return value

    @field_validator("client", "dataset")
    @classmethod
    def _identifier(cls, value: str) -> str:
        if not value or not value.replace("_", "").replace("-", "").isalnum():
            raise ValueError(
                f"'{value}' must be alphanumeric with underscores or hyphens"
            )
        return value

    @property
    def ref(self) -> str:
        """Globally unique reference: '<client>/<dataset>/<layer>'."""
        return f"{self.client}/{self.dataset}/{self.layer}"

    @field_validator("depends_on")
    @classmethod
    def _depends_on(cls, value: List[str]) -> List[str]:
        seen, ordered = set(), []
        for name in value:
            if name not in seen:
                seen.add(name)
                ordered.append(name)
        return ordered

    @model_validator(mode="after")
    def _no_self_dependency(self) -> "Metadata":
        if self.dataset in self.depends_on:
            raise ValueError(
                f"metadata.depends_on for '{self.dataset}' lists itself"
            )
        return self


class SourceConfig(StrictModel):
    type: str
    connection: ConnectionRef
    # file-based sources
    path: Optional[str] = None
    bucket: Optional[str] = None
    file_type: str = "xlsx"
    sheet_name: Union[str, int] = 0
    header_row: Optional[int] = None
    # database sources
    db_schema: Optional[str] = Field(default=None, alias="schema")
    table: Optional[str] = None

    @field_validator("type")
    @classmethod
    def _type(cls, value: str) -> str:
        allowed = FILE_SOURCE_TYPES | DB_SOURCE_TYPES
        if value not in allowed:
            raise ValueError(f"source.type must be one of {sorted(allowed)}")
        return value

    @model_validator(mode="after")
    def _consistency(self) -> "SourceConfig":
        if self.type in FILE_SOURCE_TYPES:
            if not self.path:
                raise ValueError(f"source.path is required for source.type '{self.type}'")
            if self.file_type not in ("xlsx", "xls"):
                raise ValueError("source.file_type must be 'xlsx' or 'xls' in this POC")
            if self.type == "s3" and not self.bucket:
                raise ValueError("source.bucket is required for source.type 's3'")
        else:
            if not self.db_schema or not self.table:
                raise ValueError(
                    "source.schema and source.table are required for database sources"
                )
        return self

    @property
    def is_file_source(self) -> bool:
        return self.type in FILE_SOURCE_TYPES


class TargetConfig(StrictModel):
    type: str = "postgresql"
    connection: ConnectionRef
    db_schema: str = Field(alias="schema")
    table: str
    load_strategy: str = "truncate"

    @field_validator("type")
    @classmethod
    def _type(cls, value: str) -> str:
        if value != "postgresql":
            raise ValueError("Only 'postgresql' targets are supported in this POC")
        return value

    @field_validator("load_strategy")
    @classmethod
    def _strategy(cls, value: str) -> str:
        if value not in ("truncate", "append"):
            raise ValueError("target.load_strategy must be 'truncate' or 'append'")
        return value

    @property
    def qualified_name(self) -> str:
        return f"{self.db_schema}.{self.table}"


class DataExtractor(StrictModel):
    """How rows are pulled out of the source once it has been reached."""

    flat_file_columns: Optional[List[str]] = None
    query: Optional[str] = None
    strict_columns: bool = True


class Transformation(StrictModel):
    """Ordered list of registry operations applied to one field."""

    field: str
    operations: List[str] = Field(min_length=1)


class Mapping(StrictModel):
    source_field: Optional[Union[str, List[str]]] = None
    target_field: str
    mapping_type: str = "direct"
    default_value: Any = None
    separator: str = " "
    source_dtype: Optional[str] = None
    target_dtype: Optional[str] = "varchar"

    @field_validator("mapping_type")
    @classmethod
    def _mapping_type(cls, value: str) -> str:
        allowed = {"direct", "concat", "default", "coalesce"}
        if value not in allowed:
            raise ValueError(f"mapping_type must be one of {sorted(allowed)}")
        return value

    @field_validator("source_dtype")
    @classmethod
    def _source_dtype(cls, value: Optional[str]) -> Optional[str]:
        return _check_dtype(value, "source_dtype")

    @field_validator("target_dtype")
    @classmethod
    def _target_dtype(cls, value: Optional[str]) -> Optional[str]:
        return _check_dtype(value, "target_dtype")

    @model_validator(mode="after")
    def _consistency(self) -> "Mapping":
        if self.mapping_type in ("concat", "coalesce"):
            if not isinstance(self.source_field, list) or len(self.source_field) < 2:
                raise ValueError(
                    f"mapping_type '{self.mapping_type}' needs a list of >=2 source_field values "
                    f"(target_field={self.target_field})"
                )
        elif self.mapping_type == "direct":
            if not isinstance(self.source_field, str):
                raise ValueError(
                    f"mapping_type 'direct' needs a single source_field "
                    f"(target_field={self.target_field})"
                )
        elif self.mapping_type == "default":
            if self.source_field:
                raise ValueError(
                    f"mapping_type 'default' must not set source_field "
                    f"(target_field={self.target_field})"
                )
        return self

    @property
    def source_fields(self) -> List[str]:
        if self.source_field is None:
            return []
        if isinstance(self.source_field, str):
            return [self.source_field]
        return list(self.source_field)


class ValidationRule(StrictModel):
    field: str
    rules: List[Union[str, Dict[str, Any]]] = Field(min_length=1)


class Validations(StrictModel):
    on_error: str = "fail"
    rules: List[ValidationRule] = Field(default_factory=list)

    @field_validator("on_error")
    @classmethod
    def _on_error(cls, value: str) -> str:
        if value not in ("fail", "warn", "drop_rows"):
            raise ValueError("validations.on_error must be fail|warn|drop_rows")
        return value


class TemplateOverride(StrictModel):
    """Keyed edits applied on top of a template.

    Deliberately *not* a free-form deep merge: config sections are lists, and
    merging lists by position is unpredictable. These use the same
    add/remove/set vocabulary as the runtime JSON, keyed by the field that
    identifies an entry.
    """

    transformations: Dict[str, Dict[str, Any]] = Field(default_factory=dict)
    mappings: Dict[str, Any] = Field(default_factory=dict)
    validations: Optional[Dict[str, Any]] = None
    source: Dict[str, Any] = Field(default_factory=dict)
    target: Dict[str, Any] = Field(default_factory=dict)
    data_extractor: Dict[str, Any] = Field(default_factory=dict)
    metadata: Dict[str, Any] = Field(default_factory=dict)

    @field_validator("mappings")
    @classmethod
    def _mappings(cls, value: Dict[str, Any]) -> Dict[str, Any]:
        allowed = {"add", "remove", "set"}
        unknown = set(value) - allowed
        if unknown:
            raise ValueError(
                f"mappings override supports {sorted(allowed)}, got {sorted(unknown)}"
            )
        return value


class DatasetConfig(StrictModel):
    """One YAML file: a single dataset at a single layer."""

    metadata: Metadata
    source: SourceConfig
    target: TargetConfig
    data_extractor: DataExtractor = Field(default_factory=DataExtractor)
    transformations: List[Transformation] = Field(default_factory=list)
    mappings: List[Mapping] = Field(default_factory=list)
    validations: Optional[Validations] = None
    # Set only on the *authored* document; the resolver strips these after
    # applying them, so a resolved config never still claims to extend anything.
    extends: Optional[str] = None
    with_: Dict[str, Any] = Field(default_factory=dict, alias="with")
    override: Optional[TemplateOverride] = None

    @model_validator(mode="after")
    def _layer_rules(self) -> "DatasetConfig":
        layer = self.metadata.layer
        if layer == "staging":
            if not self.source.is_file_source:
                raise ValueError("staging configs must read from s3, sftp or local")
            if not self.data_extractor.flat_file_columns:
                raise ValueError(
                    "staging configs must declare data_extractor.flat_file_columns"
                )
        else:
            if self.source.type not in DB_SOURCE_TYPES:
                raise ValueError("base configs must read from a database source")
            if not self.data_extractor.query:
                raise ValueError("base configs must declare data_extractor.query")

        if not self.mappings:
            raise ValueError("at least one mapping is required (it defines the target schema)")

        duplicates = _duplicates([m.target_field for m in self.mappings])
        if duplicates:
            raise ValueError(f"duplicate mapping target_field(s): {duplicates}")

        transform_duplicates = _duplicates([t.field for t in self.transformations])
        if transform_duplicates:
            raise ValueError(
                f"duplicate transformations field(s): {transform_duplicates}; "
                "use a single entry with multiple operations"
            )
        return self

    def effective_columns(self) -> List[Tuple[str, str]]:
        """Target schema implied by the mappings: [(column, logical dtype)]."""
        return [(m.target_field, m.target_dtype or "varchar") for m in self.mappings]

    def transformation_for(self, field_name: str) -> Optional[Transformation]:
        for transformation in self.transformations:
            if transformation.field == field_name:
                return transformation
        return None


def _duplicates(values: List[str]) -> List[str]:
    seen, dupes = set(), []
    for value in values:
        if value in seen and value not in dupes:
            dupes.append(value)
        seen.add(value)
    return dupes
