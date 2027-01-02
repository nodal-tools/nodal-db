"""nodal-db: read and write versioned modelling data in DuckDB files.

The types of the compiled module. What each function does is in its docstring
(`help(nodal_db.Database.write_parameter)`) and in the reference:
https://nodal-tools.github.io/nodal-db/reference/
"""

from collections.abc import Callable, Iterator, Mapping, Sequence
from os import PathLike
from types import TracebackType
from typing import Any, Protocol, final

import pyarrow  # only for the types of four methods; the package works without it

__version__: str
__build_commit__: str | None
UNICODE_VERSION: str

_Path = str | PathLike[str]
# Dicts, one for each item; the reference has their keys.
_Items = Sequence[Mapping[str, Any]]
# (class, parameter, alternative, entity)
_ValueKeys = Sequence[tuple[str, str, str, str]]

class _ArrowStream(Protocol):
    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any: ...

class _ArrowArray(Protocol):
    def __arrow_c_array__(self, requested_schema: Any = None) -> Any: ...

# A table of polars, pyarrow or any other library with the Arrow PyCapsule
# interface, an ArrowTable among them.
_ArrowData = _ArrowStream | _ArrowArray

def open(path: _Path) -> Database: ...
def init(
    path: _Path,
    *,
    default_alternative: str | None = None,
    schema_dir: _Path | None = None,
) -> Database: ...
def normalize_identifier(s: str) -> str: ...
def fold_name(s: str) -> str: ...

@final
class Database:
    @property
    def path(self) -> str: ...
    def db_identity(self) -> str: ...
    def database_property(self, key: str) -> str | None: ...
    def database_properties(self) -> list[dict[str, Any]]: ...
    def head_commit(self) -> int: ...
    def query(self, sql: str, *, trusted: bool = False) -> pyarrow.RecordBatchReader: ...
    def reader(
        self,
        *,
        wait: float = 2.0,
        time_limit: float | None = 600.0,
        threads: int = 1,
        memory_limit: str | None = None,
    ) -> Reader: ...
    def read_parameter(
        self,
        class_name: str,
        parameter: str,
        alternative: str,
        *,
        drop_cleared: bool = False,
    ) -> pyarrow.RecordBatch: ...
    def read_values(
        self,
        class_name: str,
        parameter: str,
        entities: Sequence[str],
        alternatives: Sequence[str] | None = None,
        *,
        drop_cleared: bool = False,
    ) -> pyarrow.RecordBatch: ...
    def write_parameter(
        self,
        class_name: str,
        parameter: str,
        alternative: str,
        batch: _ArrowData | Sequence[_ArrowData],
        *,
        user: str,
        message: str = "",
        domains: Mapping[int, Sequence[str]] | None = None,
        retain_content: bool | None = None,
        expect_commit: int | None = None,
        value_metadata: str | Mapping[str, Any] | None = None,
    ) -> dict[str, Any]: ...
    def commit(
        self,
        *,
        segments: _Items | None = None,
        structural: _Items | None = None,
        deletes: _ValueKeys | None = None,
        object_deletes: _Items | None = None,
        purges: _Items | None = None,
        metadata: _Items | None = None,
        user: str,
        message: str = "",
        retain_content: bool | None = None,
        expect_commit: int | None = None,
        covered_writes: str = "refuse",
        value_metadata: str | Mapping[str, Any] | None = None,
        clears: _ValueKeys | None = None,
        delete_dependents: bool = False,
    ) -> dict[str, Any]: ...
    def commit_structural(
        self,
        changes: _Items,
        *,
        user: str,
        message: str = "",
        expect_commit: int | None = None,
    ) -> dict[str, Any]: ...
    def delete_values(
        self,
        keys: _ValueKeys,
        *,
        user: str,
        message: str = "",
        expect_commit: int | None = None,
    ) -> dict[str, Any]: ...
    def clear_values(
        self,
        keys: _ValueKeys,
        *,
        user: str,
        message: str = "",
        retain_content: bool | None = None,
        expect_commit: int | None = None,
    ) -> dict[str, Any]: ...
    def parameter_defaults(self, class_name: str | None = None) -> pyarrow.RecordBatch: ...
    def purge(
        self,
        requests: _Items,
        *,
        user: str,
        message: str = "",
        retain_content: bool | None = None,
        expect_commit: int | None = None,
        delete_dependents: bool = False,
    ) -> dict[str, Any]: ...
    def preview_purge(self, requests: _Items) -> list[dict[str, Any]]: ...
    def preview_object_deletes(self, keys: _Items) -> list[dict[str, Any]]: ...
    def template_export(self, *, json: bool = False) -> str: ...
    def template_plan(
        self,
        template_path: _Path,
        *,
        recreate_removed: bool = False,
    ) -> dict[str, Any]: ...
    def template_apply(
        self,
        template_path: _Path,
        *,
        user: str,
        message: str = "",
        programs: Mapping[str, Callable[[str, str], Any]] | None = None,
        expect_commit: int | None = None,
        allow_retarget: bool = False,
        allow_downgrade: bool = False,
        recreate_removed: bool = False,
    ) -> dict[str, Any]: ...
    def ensure_alternative(
        self,
        name: str,
        *,
        description: str | None = None,
        user: str,
    ) -> int: ...
    def set_scenario_alternatives(
        self,
        scenario: str,
        alternatives: Sequence[str],
        *,
        user: str,
    ) -> int: ...
    def set_entity_activation(
        self,
        class_name: str,
        entity: str,
        alternative: str,
        active: bool | None,
        *,
        user: str,
    ) -> None: ...
    def set_class_active_by_default(
        self,
        class_name: str,
        active_by_default: bool,
        *,
        user: str,
    ) -> None: ...
    def set_class_role(
        self,
        class_name: str,
        role: str,
        *,
        user: str,
        allow_role_mismatch: bool = False,
    ) -> None: ...
    def set_entity_location(
        self,
        class_name: str,
        entity: str,
        *,
        user: str,
        **fields: float | str | None,
    ) -> None: ...
    def set_entity_layout(
        self,
        class_name: str,
        entity: str,
        position: tuple[float, float] | None,
        *,
        user: str,
    ) -> None: ...
    def create_display_mode(
        self,
        name: str,
        *,
        description: str | None = None,
        user: str,
    ) -> int: ...
    def set_class_display(
        self,
        mode: str,
        class_name: str,
        *,
        user: str,
        **fields: str | int | None,
    ) -> None: ...
    def set_class_direction(
        self,
        class_name: str,
        direction: Mapping[str, Any] | None,
        *,
        user: str,
    ) -> None: ...
    def set_relevance_rule(
        self,
        class_name: str,
        positions: Sequence[int],
        within: Sequence[Any],
        *,
        user: str,
    ) -> None: ...
    def drop_value_list(self, name: str, *, user: str) -> None: ...
    def ensure_class(self, name: str, dims: Sequence[str] = (), *, user: str) -> int: ...
    def ensure_parameter(
        self,
        class_name: str,
        name: str,
        *,
        types: _Items | None = None,
        value_list: str | None = None,
        description: str | None = None,
        user: str,
    ) -> int: ...
    def ensure_entity(
        self,
        class_name: str,
        name: str | None = None,
        elements: Sequence[str] = (),
        *,
        user: str,
    ) -> int: ...
    def stamp_template_identity(
        self,
        name: str,
        version: str,
        *,
        allow_overwrite: bool = False,
        user: str,
    ) -> None: ...
    def preview_erase_alternative(
        self,
        alternative: str,
        *,
        expect_present: Sequence[str] = (),
    ) -> dict[str, Any]: ...
    def erase_alternative(
        self,
        alternative: str,
        *,
        user: str,
        note: str | None = None,
        expect_present: Sequence[str] = (),
    ) -> dict[str, Any]: ...
    def extract(
        self,
        dest: _Path,
        *,
        user: str,
        as_of: int | None = None,
        note: str | None = None,
    ) -> dict[str, Any]: ...
    def read_surface_status(self) -> dict[str, Any]: ...
    def refresh_read_surface(self, *, allow_downgrade: bool = False) -> dict[str, Any]: ...
    def compact(
        self,
        *,
        if_needed: bool = False,
        growth: float | None = None,
        max_commits: int | str | None = "auto",
    ) -> dict[str, Any]: ...

@final
class Reader:
    @property
    def path(self) -> str: ...
    @property
    def schema_version(self) -> str: ...
    @property
    def head_commit(self) -> int: ...
    @property
    def properties(self) -> dict[str, str]: ...
    def structure(self) -> Structure: ...
    def entities(
        self,
        scenario: str | None = None,
        classes: Sequence[str] | None = None,
    ) -> ArrowTable: ...
    def activity(self) -> ArrowTable: ...
    def value_keys(
        self,
        scenario: str | None = None,
        classes: Sequence[str] | None = None,
    ) -> ArrowTable: ...
    def values(self, keys: _ArrowData, part_size: int = 150000) -> Values: ...
    def query(
        self,
        sql: str,
        values: Sequence[float | str | bool | None] = (),
    ) -> ArrowTable: ...
    def interrupt(self) -> None: ...
    def close(self) -> None: ...
    def __enter__(self) -> Reader: ...
    def __exit__(
        self,
        _type: type[BaseException] | None = None,
        _value: BaseException | None = None,
        _traceback: TracebackType | None = None,
    ) -> None: ...

@final
class Structure:
    @property
    def classes(self) -> ArrowTable: ...
    @property
    def class_sets(self) -> ArrowTable: ...
    @property
    def parameters(self) -> ArrowTable: ...
    @property
    def types(self) -> ArrowTable: ...
    @property
    def value_lists(self) -> ArrowTable: ...
    @property
    def list_members(self) -> ArrowTable: ...
    @property
    def alternatives(self) -> ArrowTable: ...
    @property
    def scenarios(self) -> ArrowTable: ...
    @property
    def metadata(self) -> ArrowTable: ...

@final
class Values:
    def __iter__(self) -> Iterator[ValuePart]: ...
    def __next__(self) -> ValuePart: ...

@final
class ValuePart:
    @property
    def scalars(self) -> ArrowTable: ...
    @property
    def series(self) -> ArrowTable: ...
    @property
    def entries(self) -> ArrowTable: ...
    @property
    def axes(self) -> ArrowTable: ...

@final
class ArrowTable:
    @property
    def column_names(self) -> list[str]: ...
    def __len__(self) -> int: ...
    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any: ...

class NodalDbError(Exception): ...
class Busy(NodalDbError):
    path: str
    waited: float
    holder: str
class Conflict(NodalDbError): ...
class VersionTooOld(NodalDbError):
    path: str
    cause: str
class SchemaError(NodalDbError): ...
class UnreplayableWal(NodalDbError):
    wal: str
    cause: str
class ShadowedBuiltin(NodalDbError):
    name: str
    schema: str
    kind: str
class TimeLimit(NodalDbError):
    path: str
    limit: float
class Interrupted(NodalDbError):
    path: str
    limit: float | None
class FileChanged(NodalDbError):
    path: str
class CanonError(NodalDbError): ...
class ArrowError(NodalDbError): ...
class DatabaseError(NodalDbError): ...
class Damaged(DatabaseError):
    path: str
    cause: str
class NoPermission(DatabaseError):
    path: str
    cause: str
class OutOfMemory(DatabaseError):
    path: str
    cause: str
class InternalError(NodalDbError): ...
class Inconsistent(InternalError):
    what: str
    problems: list[dict[str, Any]]
    names: list[str]
    keys: list[tuple[int, int, int]]
class ApiError(NodalDbError): ...
class NotNodalDb(ApiError):
    path: str
    reason: str
class UnknownName(ApiError):
    kind: str
    name: str
class SchemaMismatch(ApiError):
    found: str
    expected: str
    remedy: str
class ReadSurfaceStale(ApiError):
    found: str | None
    expected: str
class Stale(ApiError):
    expected: int
    found: int
class CoveredWrite(ApiError):
    key_index: int
    kind: str
    target: str
    class_name: str | None
    resolved: tuple[int, int, int] | None
class WriteAndDeleteSameKey(ApiError):
    key_index: int
    class_name: str
    parameter: str
    alternative: str
    entity: str
    resolved: tuple[int, int, int] | None
class ClearConflict(ApiError):
    key_index: int
    with_channel: str
    other_index: int | None
    class_name: str
    parameter: str
    alternative: str
    entity: str
    resolved: tuple[int, int, int] | None
class ClearUnknownReferent(ApiError):
    key_index: int
    level: str
    name: str
class UndeclaredValueType(ApiError):
    segment_index: int
    class_name: str
    parameter: str
    alternative: str
    entity: str
    entity_count: int
    value_kind: str
    dimensions: list[tuple[str, str]]
    declared: list[str]
class ValueMetadataUnstated(ApiError):
    count: int
    sample: list[str]
class RelevanceViolation(ApiError):
    violations: list[dict[str, Any]]
class TemplateStampedRename(ApiError):
    template_name: str
    template_version: str | None
    renames: list[dict[str, Any]]
class TemplateStampedPurge(ApiError):
    template_name: str
    template_version: str | None
    requests: list[dict[str, Any]]
class ReadSurfaceStaleWarning(UserWarning): ...
