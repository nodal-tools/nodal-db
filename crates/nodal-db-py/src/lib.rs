//! `nodal_db` — the thin Python skin over `nodal-db-core`.
//!
//! **This is the write-path SDK and nothing more**: marshal Arrow tables
//! and scalars in, call the one core, translate `DbError` into the
//! exception hierarchy out. No canonicalization, tier, history, or
//! reconcile rule is implemented here (every write goes through the core's
//! one pipeline) — a rule you cannot find in `nodal-db-core` does not exist
//! in this crate either.
//!
//! ## Connection discipline
//! `Database` holds the PATH only — never a connection. Every method opens,
//! works, and closes inside the core (per-operation connections), so a
//! long-lived `Database` object in a notebook can never starve a writer.
//! `Reader` (`reader.rs`) is the one object that holds the file, between
//! calls too, and its time limit bounds that.
//!
//! ## GIL / reentrancy (template programs)
//! Every entry point releases the GIL (`py.detach`) around the core call, so
//! other Python threads run during DB work. `template_apply` registers plain
//! Python callables as `run:` migration programs: the core invokes them at a
//! point where it holds **no connection and no in-process path lock** (the
//! `run:` step in `reconcile::apply` sits between per-operation commits), and
//! the wrapper re-acquires the GIL (`Python::attach`) only for the call
//! itself. A program that calls back into `nodal_db` therefore re-enters
//! cleanly: its own entry point releases the GIL again and the core opens a
//! fresh per-operation connection. Deadlock would require the core to hold a
//! lock across the callback — it does not, by construction. A Python
//! exception raised by a program aborts the apply and is re-raised to the
//! caller as the ORIGINAL Python exception, not a wrapped message.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use arrow::array::{RecordBatchIterator, RecordBatchReader};
use arrow::record_batch::RecordBatch;
use arrow_pyarrow::{IntoPyArrow, ToPyArrow};
use pyo3::create_exception;
use pyo3::exceptions::{PyException, PyImportError, PyTypeError, PyUserWarning};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyList};

use nodal_db_core::api;
use nodal_db_core::compaction;
use nodal_db_core::conn::{with_read_retrying_as, Access};
use nodal_db_core::erasure;
use nodal_db_core::error::DbError;
use nodal_db_core::extract;
use nodal_db_core::read_surface;
use nodal_db_core::schema_init;
use nodal_db_core::template as tpl;
use nodal_db_core::types::{ObjectDeleteKey, WriteOptions};
use nodal_db_core::verbs;

mod convert;
use convert::*;

mod reader;

// ---------------------------------------------------------------------------
// The exception hierarchy (error taxonomy: one Python class per DbError
// variant family; `building_against_nodal-db.md` — busy/conflict are defined
// outcomes, never hangs or stack traces).
// ---------------------------------------------------------------------------

create_exception!(
    nodal_db,
    NodalDbError,
    PyException,
    "Base class for every nodal-db error."
);
create_exception!(
    nodal_db,
    Busy,
    NodalDbError,
    "The database file is locked by another connection (DbError::Busy). \
     Retry shortly; hold no long-lived handles yourself. Attributes: `path`, \
     `waited` (seconds) and `holder`: \"other_program\", or \"this_program\" \
     when this program itself has the file open in a `Database.reader` (close \
     it first)."
);
create_exception!(
    nodal_db,
    Conflict,
    NodalDbError,
    "A write-write conflict persisted past the bounded retry budget \
     (DbError::Conflict)."
);
create_exception!(
    nodal_db,
    ApiError,
    NodalDbError,
    "Caller-contract error: a batch, name, or argument the core cannot \
     interpret (DbError::Api)."
);
create_exception!(
    nodal_db,
    Stale,
    ApiError,
    "The write's `expect_commit` precondition failed: the database's head \
     commit is not the one the caller expected (DbError::Stale). Nothing was \
     written. Attributes: `expected` and `found` (commit ids). Re-read, \
     re-apply, and retry with the new head. A subclass of ApiError, so \
     `except ApiError` still catches it."
);
create_exception!(
    nodal_db,
    SchemaMismatch,
    ApiError,
    "The database file was made by another nodal-db schema version \
     (DbError::SchemaMismatch): a write failed on it, or compaction, extract \
     or erase refused it, or a reader. Attributes: `found` (the file's \
     schema_version), `expected` (this build's) and `remedy` (\"recreate\": the \
     file is older, \"update\": it is newer, use a newer nodal-db). Re-create the database with this build \
     (init + import), or use a build matching the file. A subclass of \
     ApiError, so `except ApiError` still catches it."
);
create_exception!(
    nodal_db,
    CoveredWrite,
    ApiError,
    "A value write and an object delete covering it (its entity, a \
     container entity of it, its parameter definition, its alternative, or \
     a class above them) were in the same call (DbError::CoveredWrite). \
     Refused up front, nothing was written. Attributes: `key_index` \
     (the covering object-delete key's position in the call), `kind` \
     (its object kind — \"entity\", \"parameter\", \"alternative\", \
     \"class\" or \"scenario\"), `target` (its name, or \"(a, b, ...)\" for \
     an element tuple), `class_name` (its class, None for alternative/class), \
     and `resolved` — the covered write's `(entity_id, \
     parameter_definition_id, alternative_id)` when the in-transaction \
     check found it, else None. A subclass of ApiError, so `except \
     ApiError` still catches it."
);
create_exception!(
    nodal_db,
    ClearConflict,
    ApiError,
    "A call cleared a value and also wrote it (a segment) or deleted it (a \
     value delete) by the same (class, parameter, alternative, entity) key \
     (DbError::ClearConflict). Refused before anything was written, \
     whatever `covered_writes` says. Attributes: `key_index` (the clear \
     key's position in `clears`), `with_channel` (\"segments\" or \
     \"deletes\"), `other_index` (the segment's or delete key's position, \
     or None when unknown), `class_name`, `parameter`, `alternative`, \
     `entity`, and `resolved` (the key's resolved ids when the resolved-id \
     check found it, else None). A subclass of ApiError."
);
create_exception!(
    nodal_db,
    ClearUnknownReferent,
    ApiError,
    "A clear (`clears=` of `commit`, `clear_values`) named a class, \
     parameter, alternative or entity that does not exist \
     (DbError::ClearUnknownReferent). A clear never creates anything; \
     nothing was written. Attributes: `key_index` (the clear key's position \
     in the call), `level` (\"class\", \"parameter\", \"alternative\" or \
     \"entity\") and `name` (the unknown name). A subclass of ApiError, so \
     `except ApiError` still catches it."
);
create_exception!(
    nodal_db,
    WriteAndDeleteSameKey,
    ApiError,
    "A call wrote a value and also deleted it by the same \
     (class, parameter, alternative, entity) key (DbError::WriteAndDeleteSameKey). \
     Refused up front, nothing was written. Attributes: `key_index` \
     (the delete key's position in the call), `class_name`, `parameter`, \
     `alternative`, `entity` (the key, as given), and `resolved` — the \
     same key's resolved `(entity_id, parameter_definition_id, \
     alternative_id)` when the resolved-id check found it, else None. A \
     subclass of ApiError, so `except ApiError` still catches it."
);
create_exception!(
    nodal_db,
    UndeclaredValueType,
    ApiError,
    "A value write whose batch instantiates none of the parameter's declared \
     member types, e.g. a string batch for a parameter declared float only \
     (DbError::UndeclaredValueType). A write never widens the declared type \
     set; nothing was written. One segment may carry batches of several \
     types (pass a list of batches); the check runs per group of batches \
     with the same column types. Attributes: `segment_index` (0-based), \
     `class_name`, `parameter`, `alternative`, `entity` (the first entity \
     of the refused group), `entity_count` (the entities that group \
     carries), `value_kind` (its value column's kind, e.g. \"bool\"), \
     `dimensions` (a list of (name, kind) tuples, empty at rank 0) and \
     `declared` (descriptions of the declared member types). A subclass of \
     ApiError, so `except ApiError` still catches it."
);
create_exception!(
    nodal_db,
    RelevanceViolation,
    ApiError,
    "A save would leave entities without relevance support \
     (DbError::RelevanceViolation): an entity of a class with a relevance \
     rule (`class_relevance`) whose elements at the rule's positions are \
     not the elements at the source positions of any current entity of the \
     rule's sources, checked once at the end of the save. Nothing was \
     written. Attribute `violations`: a list of dicts with `class`, \
     `entity`, `positions`, `elements` (the unsupported sub-tuple, by \
     name), `within` (list of (class, positions)), `cause` (\"created\", \
     \"support_closed\" or \"rule_changed\") and, for support_closed, \
     `support_class` and `support_entity`. Delete the dependents in the \
     same save, or create their support. A subclass of ApiError."
);
create_exception!(
    nodal_db,
    ValueMetadataUnstated,
    ApiError,
    "A save gave a new version to values that carry metadata links without \
     saying what the new versions keep (DbError::ValueMetadataUnstated): \
     pass value_metadata=\"keep\" | \"clear\" | {\"set\": [...]} (or a \
     value_metadata item in metadata=, per save, target or value). Nothing \
     was written. Attributes: `count` (the unstated values) and `sample` (up \
     to ten names, \"class.entity / parameter / alternative\"). A subclass \
     of ApiError."
);
create_exception!(
    nodal_db,
    ReadSurfaceStale,
    ApiError,
    "A read needed a view or macro that the database file lacks because its \
     read surface is older than this nodal-db's (DbError::ReadSurfaceStale). \
     Attributes: `found` (the file's read-surface version, None when the file \
     predates versioning) and `expected` (this build's). Refresh the file with \
     `db.refresh_read_surface()` / `nodal-db maintain refresh-views FILE`, or \
     write to it with this nodal-db. A subclass of ApiError."
);
create_exception!(
    nodal_db,
    ReadSurfaceStaleWarning,
    PyUserWarning,
    "Warning category of the read-surface notices: the file's views and \
     macros are older than this nodal-db's (reads use temporary copies of this \
     build's, at a cost per read, until the file is refreshed), or a refresh \
     before a write failed. Issued once per process per file."
);
create_exception!(
    nodal_db,
    VersionTooOld,
    NodalDbError,
    "The bundled DuckDB is older than the verified line (DbError::VersionTooOld)."
);
create_exception!(
    nodal_db,
    SchemaError,
    NodalDbError,
    "The schema directory could not be read (DbError::SchemaDir)."
);
create_exception!(
    nodal_db,
    DatabaseError,
    NodalDbError,
    "A DuckDB error surfaced unchanged (DbError::Duckdb)."
);
create_exception!(
    nodal_db,
    TemplateStampedRename,
    ApiError,
    "A commit renamed classes or parameters of a template-stamped database \
     (metadata template_name present) without allow_on_template on the item \
     (DbError::TemplateStampedRename). The core cannot tell which classes and \
     parameters the template declares, and a renamed declared one blocks the \
     next apply of a changed template, so such renames are refused by default; \
     nothing was written. Attributes: `template_name`, `template_version` \
     (None when not stamped) and `renames`, a list of dicts (`change_index`, \
     `kind` - \"class\" or \"parameter\" - `class` (None for a \
     class rename), `current`, `new_name`), one per refused item. Ask the user, then \
     resend the allowed items with \"allow_on_template\": True. Case-only \
     renames and description-only revisions need no flag. A subclass of \
     ApiError, so `except ApiError` still catches it."
);
create_exception!(
    nodal_db,
    TemplateStampedPurge,
    ApiError,
    "A purge's vocabulary request (classes, parameters, value_lists) would \
     close classes, parameters or value lists that existed before the call, \
     on a template-stamped database, without allow_on_template \
     (DbError::TemplateStampedPurge); nothing was written. Attributes: \
     `template_name`, `template_version` and `requests`, a list of dicts \
     (`request_index`, `classes`, `parameters`, `value_lists`, `sample`), one \
     per refused request. Ask the user, then resend those requests with \
     \"allow_on_template\": True. A subclass of ApiError."
);
create_exception!(
    nodal_db,
    ShadowedBuiltin,
    NodalDbError,
    "The database file defines a macro named like a DuckDB built-in function \
     in its `main` schema (DbError::ShadowedBuiltin), e.g. `CREATE MACRO \
     lower(x) AS ...` run with direct SQL: DuckDB would use it instead of the \
     built-in for every query on the file, nodal-db's name folding included. \
     Raised by every open of the file; nothing was read or written. \
     Attributes: `name`, `schema` (\"main\") and `kind` (\"macro\" or \
     \"table macro\"). Drop the macro with direct SQL (the message gives the \
     statement), then compact the file: anything written while the macro \
     existed may have left duplicate names, which compaction refuses loudly."
);
create_exception!(
    nodal_db,
    UnreplayableWal,
    NodalDbError,
    "Compaction refused a database whose leftover `<db>.wal` could not be \
     replayed or removed (DbError::UnreplayableWal): a foreign WAL, an older \
     generation of this file's WAL, an unreadable one, or a failed read-write \
     open of the file. Nothing was changed and the WAL was not deleted. \
     Attributes: `wal` (its path) and `cause` (the reason). Not retryable as \
     is: move the WAL aside, then compact. A reader raises it too, for a WAL \
     of another file."
);
create_exception!(
    nodal_db,
    NotNodalDb,
    ApiError,
    "The file is not a nodal-db database (DbError::NotNodalDb; raised by a \
     reader). Attributes: `path` and `reason` (\"not_duckdb\": not a DuckDB \
     file, an empty file included; \"no_tables\": a DuckDB file without \
     nodal-db's tables)."
);
create_exception!(
    nodal_db,
    UnknownName,
    ApiError,
    "A reading function was asked for a scenario, class or value key that the \
     file does not have (DbError::UnknownName). Attributes: `kind` \
     (\"scenario\", \"class\" or \"key\") and `name`, as given; for a key \
     `class.entity / parameter / alternative`, with `#id` for what is missing."
);
create_exception!(
    nodal_db,
    Damaged,
    DatabaseError,
    "DuckDB cannot read the file's content: it was cut short or overwritten \
     (DbError::Damaged; raised by a reader). Attributes: `path` and `cause`. \
     Restore the file from a copy."
);
create_exception!(
    nodal_db,
    NoPermission,
    DatabaseError,
    "This user may not read the database file or its `.wal` \
     (DbError::NoPermission; raised by a reader). Attributes: `path` (the one \
     of the two) and `cause`."
);
create_exception!(
    nodal_db,
    OutOfMemory,
    DatabaseError,
    "A reader's query needed more memory than the reader may use \
     (DbError::OutOfMemory). Attributes: `path` and `cause`. The reader stays \
     open; give a larger `memory_limit` or ask for less at a time."
);
create_exception!(
    nodal_db,
    TimeLimit,
    NodalDbError,
    "A reader's `time_limit` ended (DbError::TimeLimit): its running query was \
     stopped and the file released. Attributes: `path` and `limit` (seconds). \
     Final for this reader; open a new one."
);
create_exception!(
    nodal_db,
    Interrupted,
    NodalDbError,
    "A reader was stopped by its `interrupt()` (DbError::Interrupted). \
     Attributes: `path` and `limit` (the reader's time limit in seconds, or \
     None). Final for this reader; open a new one."
);
create_exception!(
    nodal_db,
    FileChanged,
    NodalDbError,
    "The content of the file may have changed while a reader was open on it: it was \
     written, replaced, removed or given another time of modification, other \
     permissions or another owner (DbError::FileChanged), so what the call \
     has read is not given. It happens when this program opens and closes the \
     file in another way meanwhile (the `duckdb` module, a copy, a hash), \
     which on Linux ends the reader's lock. Attribute: `path`. Final for this reader; open a new one."
);
create_exception!(
    nodal_db,
    CanonError,
    NodalDbError,
    "A canonicalization-pipeline error (DbError::Canon / DbError::Encode)."
);
create_exception!(
    nodal_db,
    ArrowError,
    NodalDbError,
    "An Arrow compute/import error (DbError::Arrow or a batch import failure)."
);
create_exception!(
    nodal_db,
    InternalError,
    NodalDbError,
    "Stored-data damage the core refuses to interpret, or a failed writer-internal \
     invariant (DbError::UnknownAxisKind / DbError::MalformedAxis / DbError::Internal)."
);
create_exception!(
    nodal_db,
    Inconsistent,
    InternalError,
    "The file holds something that no nodal-db write leaves \
     (DbError::Inconsistent; raised by a reader's functions). Attributes: \
     `what` (\"column_types\", \"missing_class\", \"missing_value_list\", \
     \"missing_alternative\", \"duplicate_entity\", \"elements\", \
     \"missing_owner\", \"two_values\", \"broken_value\"), `problems` (one dict \
     for each thing that is wrong: `kind`, `name`, the names it has in the file \
     (`class_name`, `class_set`, `parameter`, `entity`, `alternative`, \
     `scenario`), the `position` of a dimension, `missing` (a dict from what is \
     missing to its id), and for a value its `key` and, if it is broken, \
     `reason`, `form` and `value_kind`; None where it does not apply), `names` \
     (the `name` of each) and `keys` (the `key` of each value: \
     `(parameter_id, entity_id, alternative_id)`)."
);

// ---------------------------------------------------------------------------
// Embedded schema: the ONE compile-time list lives in the core
// (`schema_init::EMBEDDED_SCHEMA`, shared with the CLI `init` verb and
// census-tested against `schema/*.sql`), so `nodal_db.init` works from an
// installed wheel with no repo checkout and cannot drift from the CLI's.
// ---------------------------------------------------------------------------

use nodal_db_core::schema_init::EMBEDDED_SCHEMA;

// ---------------------------------------------------------------------------
// The handle
// ---------------------------------------------------------------------------

/// `pyarrow` is an optional package (`nodal-db[pyarrow]`): a method that
/// returns its objects asks for it before it reads anything.
fn need_pyarrow(py: Python<'_>, method: &str) -> PyResult<()> {
    match py.import("pyarrow") {
        Ok(_) => Ok(()),
        Err(cause) if cause.is_instance_of::<PyImportError>(py) => {
            let err = PyImportError::new_err(format!(
                "Database.{method} returns a pyarrow object, and pyarrow cannot be imported \
                 ({cause}): install it (pip install 'nodal-db[pyarrow]'), or read with \
                 Database.reader(), whose tables need no other package"
            ));
            err.set_cause(py, Some(cause));
            Err(err)
        }
        Err(e) => Err(e),
    }
}

/// A lightweight handle: **it holds the database PATH only, never a
/// connection.** Every method opens a fresh per-operation connection inside
/// the core and closes it before returning — keeping
/// a `Database` object alive is free and never blocks anyone. There is no
/// `close()` because there is nothing to close. The one object that holds the
/// file is the `Reader` that `reader()` opens.
#[pyclass(module = "nodal_db", frozen)]
struct Database {
    path: PathBuf,
}

#[pymethods]
impl Database {
    /// The database file path this handle points at.
    #[getter]
    fn path(&self) -> String {
        self.path.display().to_string()
    }

    fn __repr__(&self) -> String {
        format!("Database({:?})", self.path.display().to_string())
    }

    /// The database's stable identity UUID (minted once at init; survives
    /// compaction). One per-operation read.
    fn db_identity(&self, py: Python<'_>) -> PyResult<String> {
        let path = self.path.clone();
        py.detach(move || api::db_identity(&path))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))
    }

    /// One database property's current value (None when unset; keys are
    /// case-insensitive). One per-operation read.
    fn database_property(&self, py: Python<'_>, key: String) -> PyResult<Option<String>> {
        let path = self.path.clone();
        py.detach(move || api::database_property(&path, &key))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))
    }

    /// Every current database property as a list of dicts `{"key",
    /// "value", "owner"}` (owner "core", "user" or "tool"), ordered by key.
    fn database_properties<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let path = self.path.clone();
        let props = py
            .detach(move || api::database_properties(&path))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        let out = PyList::empty(py);
        for p in props {
            let d = PyDict::new(py);
            d.set_item("key", p.key)?;
            d.set_item("value", p.value)?;
            d.set_item("owner", p.owner)?;
            out.append(d)?;
        }
        Ok(out)
    }

    /// The database's head commit id (`max(commit.id)`, 0 on an empty log).
    /// One per-operation read. Quote it to `expect_commit=` on a later write
    /// to commit only if nobody else committed in between.
    fn head_commit(&self, py: Python<'_>) -> PyResult<i64> {
        let path = self.path.clone();
        py.detach(move || api::head_commit(&path))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))
    }

    /// Run one read-only SQL query and return the result as a
    /// `pyarrow.RecordBatchReader` (zero-copy across the Arrow C data
    /// interface; call `.read_all()` for a `pyarrow.Table`).
    ///
    /// The connection is opened READ-ONLY, used for this one query, and
    /// closed before this returns — the reader you get is backed by
    /// already-materialized batches, never by a live connection, so holding
    /// it does not hold the file. Read through the views/macros
    /// (`read_parameter(...)`, `audit_*`, ...) — "SQL is the API"; base-table
    /// layout is not a contract.
    ///
    /// On a file whose read surface is older than this nodal-db's, the
    /// query runs against the file's own views; if it needs one the file
    /// lacks, it is run once more through temporary copies of this build's
    /// views (a `ReadSurfaceStaleWarning` is issued once per file). A file of
    /// another contract major is always read through this build's views.
    ///
    /// The connection is locked down, like every connection nodal-db opens:
    /// no file access outside the database (`read_csv`, `COPY ... TO`,
    /// `glob`, `ATTACH`), no network, no extension install or load, no
    /// persistent secrets, and no `SET`. This is what makes a file from
    /// someone else safe to open: its own views and macros run on the same
    /// connection. `trusted=True` opens this one query's connection with
    /// DuckDB's full access instead. The file's own views and macros then
    /// also run with full access, so use it only for files you trust;
    /// otherwise read the result here and do the file I/O on your own
    /// DuckDB connection.
    #[pyo3(signature = (sql, *, trusted = false))]
    fn query<'py>(
        &self,
        py: Python<'py>,
        sql: String,
        trusted: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        need_pyarrow(py, "query")?;
        let path = self.path.clone();
        let access = if trusted {
            Access::Trusted
        } else {
            Access::Locked
        };
        let (schema, batches) = py
            .detach(move || {
                with_read_retrying_as(&path, access, |conn| {
                    let mut stmt = conn.prepare(&sql)?;
                    let arrow = stmt.query_arrow([])?;
                    let schema = arrow.get_schema();
                    let batches: Vec<RecordBatch> = arrow.collect();
                    Ok((schema, batches))
                })
            })
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        let reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            batches.into_iter().map(Ok),
            schema,
        ));
        reader.into_pyarrow(py)
    }

    /// Open the file for reading a whole model: a `Reader`, one read-only
    /// connection on which every call sees the same state. Use it in a
    /// `with` block, which closes it:
    ///
    /// ```python
    /// with db.reader() as r:
    ///     table = polars.DataFrame(r.query("SELECT * FROM entity_details"))
    /// ```
    ///
    /// Until it is closed nobody can write the file, and every other call of
    /// this program on the file raises `Busy` (`holder == "this_program"`)
    /// after 1.9 s. Do not open the file in any other way in the same
    /// program meanwhile (the `duckdb` module, a copy, a hash): closing it
    /// there ends this program's lock on the file (Linux), and another program
    /// could write under the reader, whose calls then raise `FileChanged`.
    ///
    /// - `wait`: seconds to wait for a file that is in use, then `Busy`
    ///   (0: one try).
    /// - `time_limit`: seconds from the opening to the close, your own work
    ///   in the block included. When it ends, the running query is stopped
    ///   and the file released, also when no call runs; later calls raise
    ///   `TimeLimit`. `None` is no limit.
    /// - `threads`: DuckDB's threads, 1 to 1024; 1 is as fast for reading a model.
    /// - `memory_limit`: DuckDB's text, such as `"4GiB"`. A query that needs
    ///   more raises `OutOfMemory`; nothing is spilled to disk.
    ///
    /// A file with an older read surface is read through this build's views,
    /// without a warning. A file of another schema version is refused
    /// (`SchemaMismatch`, whose `remedy` says what helps).
    #[pyo3(signature = (*, wait = 2.0, time_limit = Some(600.0), threads = None,
                        memory_limit = None),
           text_signature = "($self, *, wait=2.0, time_limit=600.0, threads=1, memory_limit=None)")]
    fn reader(
        &self,
        py: Python<'_>,
        wait: f64,
        time_limit: Option<f64>,
        threads: Option<&Bound<'_, PyAny>>,
        memory_limit: Option<String>,
    ) -> PyResult<reader::Reader> {
        reader::Reader::open(py, &self.path, wait, time_limit, threads, memory_limit)
    }

    /// Read one parameter (all entities of one class/parameter/alternative)
    /// back through the `read_parameter` SQL macro, as a `pyarrow.RecordBatch`
    /// in the macro's canonical long shape.
    ///
    /// A cleared value (`value_kind == "cleared"`: the alternative has no
    /// value) is a row with every index and value column null;
    /// `drop_cleared=True` leaves such rows out.
    #[pyo3(signature = (class_name, parameter, alternative, *, drop_cleared = false))]
    fn read_parameter<'py>(
        &self,
        py: Python<'py>,
        class_name: String,
        parameter: String,
        alternative: String,
        drop_cleared: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        need_pyarrow(py, "read_parameter")?;
        let path = self.path.clone();
        let opts = api::ReadOptions { drop_cleared };
        let batch = py
            .detach(move || {
                api::read_parameter_with(&path, &class_name, &parameter, &alternative, opts)
            })
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        batch.to_pyarrow(py)
    }

    /// Read a few values of one parameter (mirrors `api::read_values`): the
    /// current rows of every (entity, alternative) pair of `entities` x
    /// `alternatives`, through the `read_values` SQL macro, as a
    /// `pyarrow.RecordBatch` in `read_parameter`'s shape.
    ///
    /// `alternatives=None` (the default) reads every current alternative,
    /// so `db.read_values("unit", "capacity", ["coal"])` is one entity in
    /// all its alternatives; `[]` reads none. Names match
    /// case-insensitively; a name that does not resolve contributes no rows.
    /// Fast for a few values: up to 50 value hits (arrays that exist for the
    /// requested pairs) are fetched by index; above that the read scans every
    /// array of the parameter, as `read_parameter` does. Row order is
    /// unspecified. Cleared values are rows with every index and value column
    /// null (`value_kind == "cleared"`); `drop_cleared=True` leaves them out.
    #[pyo3(signature = (class_name, parameter, entities, alternatives = None, *,
                        drop_cleared = false))]
    fn read_values<'py>(
        &self,
        py: Python<'py>,
        class_name: String,
        parameter: String,
        entities: Vec<String>,
        alternatives: Option<Vec<String>>,
        drop_cleared: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        need_pyarrow(py, "read_values")?;
        let path = self.path.clone();
        let opts = api::ReadOptions { drop_cleared };
        let batch = py
            .detach(move || {
                let ents: Vec<&str> = entities.iter().map(String::as_str).collect();
                let alts: Option<Vec<&str>> = alternatives
                    .as_ref()
                    .map(|v| v.iter().map(String::as_str).collect());
                api::read_values_with(&path, &class_name, &parameter, &ents, alts.as_deref(), opts)
            })
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        batch.to_pyarrow(py)
    }

    /// Write one parameter (one class/parameter/alternative target) from a
    /// logical-long Arrow batch (`pyarrow.RecordBatch`, `pyarrow.Table`, or
    /// any Arrow PyCapsule producer): column 0 = entity names (utf8), then
    /// the dimension columns in declared order, last column = the value.
    /// The CORE decides the storage tier and auto-creates missing referents
    /// with machine-readable warnings in the returned report dict.
    ///
    /// `domains`: optional `{position: [label, ...]}` ordinal domains for
    /// label dimensions (position is 1-based).
    ///
    /// `expect_commit`: commit only if the database's head commit is exactly
    /// this id (see `head_commit()`), else raise `Stale` with nothing
    /// written. Checked inside the write transaction, so read → compute →
    /// write is atomic against other writers.
    ///
    /// A value equal to the stored one is not rewritten: it counts in the
    /// report's `values_unchanged`, not `values_written`. A call that
    /// changes nothing makes no commit: the report's `commit_id` is 0 and
    /// the message is not recorded (use `head_commit()` for the commit the
    /// data is current at).
    ///
    /// `value_metadata`: what the new versions of values that carry metadata
    /// links keep: "keep", "clear" or {"set": [target, ...]}; required when
    /// the write changes such a value (else `ValueMetadataUnstated`).
    ///
    /// `retain_content`: whether the replaced versions keep their content
    /// (None: the parameter's own setting; see `commit`).
    #[pyo3(signature = (class_name, parameter, alternative, batch, *, user, message = String::new(),
                        domains = None, retain_content = None,
                        expect_commit = None, value_metadata = None))]
    #[allow(clippy::too_many_arguments)]
    fn write_parameter<'py>(
        &self,
        py: Python<'py>,
        class_name: String,
        parameter: String,
        alternative: String,
        batch: &Bound<'py, PyAny>,
        user: String,
        message: String,
        domains: Option<HashMap<u8, Vec<String>>>,
        retain_content: Option<bool>,
        expect_commit: Option<i64>,
        value_metadata: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let batches = batches_from_py(batch)?;
        let metadata = metadata_from_py(None, value_metadata)?;
        let path = self.path.clone();
        let opts = WriteOptions {
            retain_content,
            expect_commit,
            ..Default::default()
        };
        let seg = api::Segment {
            class: class_name,
            parameter,
            alternative,
            batches,
            domains: domains_from_py(domains),
        };
        let set = api::ChangeSet {
            segments: vec![seg],
            metadata,
            ..Default::default()
        };
        let report = py
            .detach(move || api::commit(&path, set, &user, &message, opts))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        report_to_py(py, &report)
    }

    /// Commit every channel of one save (value writes, structural changes,
    /// value deletes, object deletes, purges, metadata) atomically under ONE
    /// commit row; the Python face of `api::commit`.
    ///
    /// * `segments`: list of dicts `{"class", "parameter", "alternative",
    ///   "batch", "domains"?}` (see `write_parameter` for the batch shape).
    ///   `batch` may also be a list of Arrow objects whose schemas differ:
    ///   one parameter and alternative with values of several declared
    ///   types in one call (e.g. a float batch and a string batch). Each
    ///   group of batches with the same column types binds to the declared
    ///   member type it instantiates (else `UndeclaredValueType`); an
    ///   entity may appear in one group only.
    /// * `deletes`: list of `(class, parameter, alternative, entity)` tuples
    ///   (resolved case-insensitively, never auto-created; a missing referent
    ///   is a warning + skip, never an error).
    /// * `clears`: list of `(class, parameter, alternative, entity)` tuples:
    ///   each value gets a *cleared* value ("this alternative has no value";
    ///   it masks lower-ranked alternatives in scenario resolution, unlike a
    ///   delete). Every name must exist (`ClearUnknownReferent`); a key the
    ///   same call writes or deletes is refused (`ClearConflict`), whatever
    ///   `covered_writes` says; a clear an object delete covers is refused
    ///   (`CoveredWrite`), or with `covered_writes="delete_wins"` dropped
    ///   like a covered write (a `"dropped_by_delete"` warning with
    ///   `clear_index`). See `clear_values`.
    /// * `object_deletes`: list of dicts `{"kind": "entity"|"parameter"|
    ///   "alternative"|"class"|"scenario", "class"?: str, "name": str | "elements":
    ///   [str], "cascade": bool}`. A delete that leaves entities without
    ///   relevance support raises `RelevanceViolation`, unless the save sets
    ///   `delete_dependents` (below).
    /// * `structural`: list of dicts, each keyed on `"op"` (e.g.
    ///   `{"op": "create_scenario", "name": "high_hydro"}`,
    ///   `{"op": "set_scenario_alternatives", "scenario": "s", "alternatives":
    ///   [...]}`). Applied FIRST, so a same-save value write can target a
    ///   referent a structural item just created. Per-item outcomes land in the
    ///   report's `"structural"` list. The ops: `create_alternative`,
    ///   `rename_alternative`, `create_scenario`, `rename_scenario`,
    ///   `set_scenario_alternatives`, `set_entity_activation`,
    ///   `create_entity`, `rename_entity` (`class`, `current`, `new_name`,
    ///   `description`?), `create_class` (`name`, `dims`,
    ///   `description`?), `rename_class` (`current`, `new_name`,
    ///   `description`?, `allow_on_template`?), `create_parameter`,
    ///   `rename_parameter` (`class`, `current`, `new_name`, `description`?,
    ///   `allow_on_template`?), `set_class_role` (`class`, `role`,
    ///   `allow_role_mismatch`?), `set_relevance_rule` (`class`,
    ///   `positions`, `within`: list of `{"class", "positions"}`; an empty
    ///   `within` drops the rule), `set_entity_location` (`class`,
    ///   `entity`, `lat`?, `lon`?, `alt`?, `shape`?: a key left out keeps
    ///   the stored field, `None` clears it), `set_entity_layout` (`class`,
    ///   `entity`, `position`: `(x, y)` or `None` to clear; outcome kinds
    ///   `"location"` and `"layout"`). `create_class` takes `role`? (`"plain"`,
    ///   `"group"`, `"requires"`, `"excludes"`, `"membership"`,
    ///   `"membership_param"`). A rename keeps the id;
    ///   `new_name == current` with a `description` revises only the
    ///   description (effect `"updated"`), and `description: ""` clears it.
    ///   Within one call a rename may not take a name an earlier rename
    ///   freed (swaps take two commits), and later items, segments and
    ///   deletes must use the new name. On a template-stamped database a
    ///   class or parameter rename that changes the folded name needs
    ///   `"allow_on_template": True`, else `TemplateStampedRename` lists the
    ///   refused items.
    /// * `purges`: list of dicts `{"scope": "values"|"entities"|"activations"|
    ///   "alternatives"|"scenarios"|"classes"|"parameters"|
    ///   "value_lists", <filters>, "allow_outside_scope"?,
    ///   "allow_on_template"?}`; filters: `class`, `parameter`, `alternative`
    ///   (values), `class` (entities, parameters), `class`, `alternative`
    ///   (activations), `except` (alternatives,
    ///   classes, value_lists). Run last, under the same commit: each closes
    ///   everything in its scope except exactly what the same call writes
    ///   (true replace). Outcomes land in the report's `"purges"` list.
    ///   A reach outside the scopes raises `ApiError` unless allowed; a
    ///   vocabulary purge on a template-stamped database raises
    ///   `TemplateStampedPurge` unless `"allow_on_template": True`.
    /// * `metadata`: list of `"op"`-keyed dicts, applied last: `put_source`
    ///   (`source`, `rename`?, `fields`?), `put_license` (`license`,
    ///   `rename`?, `fields`? incl. `spdx`, `policy`), `set_source_licenses`
    ///   (`source`, `licenses`), `create_pair` / `revise_pair` (`pair`:
    ///   `[name, value]`, `value`) / `rename_pair_key` (`from`, `to`),
    ///   `put_role` (`role`, `rename`?, `description`?, `iri`?),
    ///   `set_property` (`key`, `value`: None clears), `delete_source` /
    ///   `delete_license` / `delete_pair` (`cascade`?), `delete_role`,
    ///   `link` / `unlink` (`subject`, `target`, `role`?), `link_value` /
    ///   `unlink_value` (`value`: {class, parameter, alternative, entity},
    ///   `target`, `role`?), `value_metadata` (`scope`: "save" | {class,
    ///   parameter, alternative} | {..., entity}; `action`: "keep" |
    ///   "clear" | {"set": [target, ...]}). Targets: `{"source": ..}`,
    ///   `{"license": ..}`, `{"pair": [name, value]}`, `{"id": n, "kind":
    ///   ..}`; names or ids. Subjects: `{"dataset": True}`, `{"entity":
    ///   [class, name]}`, `{"class": ..}`, `{"parameter": [class, name]}`,
    ///   `{"alternative": ..}`, `{"scenario": ..}`, `{"run": id}`,
    ///   `{"source": ..}`, `{"license": ..}`, `{"value_list": ..}`,
    ///   `{"unit": ..}`. Outcomes land in the report's `"metadata"` list,
    ///   value-link counts in `"value_links"`.
    /// * `value_metadata`: shorthand for one save-scope `value_metadata`
    ///   item ("keep", "clear" or {"set": [...]}). A changed value that has
    ///   metadata links needs a statement, else `ValueMetadataUnstated`.
    /// * `expect_commit`: commit only if the head commit is exactly this id,
    ///   else raise `Stale` with nothing written (see `write_parameter`).
    /// * `retain_content`: whether the versions this call replaces or
    ///   closes keep their content in history. None (the default): each
    ///   parameter's own `retain_content` setting; False: keep none (each
    ///   closed version stays as a content-less stub); True: keep content
    ///   even where the parameter says not to.
    /// * `covered_writes`: `"refuse"` (the default) or `"delete_wins"`; see
    ///   below.
    /// * `delete_dependents`: applies to the whole save. The entities its
    ///   object deletes and purges leave without relevance support are
    ///   closed too, transitively, and listed in the report's
    ///   `"deleted_dependents"` (dicts with `class`, `entity`, `id`,
    ///   `support_class`, `support_entity`, `closed_out`), instead of
    ///   raising `RelevanceViolation`. The widened deletes keep the
    ///   object-delete guards and the save's strictest options: `ApiError`,
    ///   nothing written, when a dependent has a value this save writes or
    ///   was created, revised or given an activation by it; when an object
    ///   delete has `cascade=False` and a dependent has dependent rows or
    ///   N-D entities that use it; when a purge lacks `allow_outside_scope`
    ///   and a dependent has N-D entities that use it. An entity created
    ///   without support, or left without it by a rule change, is refused
    ///   either way.
    ///
    /// Unchanged values are not rewritten (`values_unchanged`), and a call
    /// whose every item changes nothing (unchanged values, deletes that
    /// find nothing, structural no-ops, object deletes that find nothing)
    /// makes no commit: `commit_id` is 0. A call that writes and deletes
    /// the same value, or writes a value and deletes an object it belongs
    /// to (entity, parameter, alternative, class), is refused before
    /// anything is written. With `covered_writes="delete_wins"` it is not:
    /// each such write is dropped before anything runs and reported as a
    /// `"dropped_by_delete"` warning (with `segment_index`, `by` =
    /// `"deletes"` or `"object_deletes"`, and that list's `key_index`, of a
    /// covering delete that took effect), the deletes run as usual and the
    /// other writes proceed. A write is
    /// dropped only when a covering delete takes effect; if none does (a
    /// `cascade=False` delete blocked by other dependents), the call raises
    /// `ApiError` and commits nothing. A dropped write is not a write: if
    /// nothing else changes, nothing is committed.
    #[pyo3(signature = (*, segments = None, structural = None, deletes = None,
                        object_deletes = None, purges = None, metadata = None, user,
                        message = String::new(), retain_content = None,
                        expect_commit = None, covered_writes = "refuse",
                        value_metadata = None, clears = None, delete_dependents = false))]
    #[allow(clippy::too_many_arguments)]
    fn commit<'py>(
        &self,
        py: Python<'py>,
        segments: Option<&Bound<'py, PyAny>>,
        structural: Option<&Bound<'py, PyAny>>,
        deletes: Option<&Bound<'py, PyAny>>,
        object_deletes: Option<&Bound<'py, PyAny>>,
        purges: Option<&Bound<'py, PyAny>>,
        metadata: Option<&Bound<'py, PyAny>>,
        user: String,
        message: String,
        retain_content: Option<bool>,
        expect_commit: Option<i64>,
        covered_writes: &str,
        value_metadata: Option<&Bound<'py, PyAny>>,
        clears: Option<&Bound<'py, PyAny>>,
        delete_dependents: bool,
    ) -> PyResult<Bound<'py, PyDict>> {
        let metadata = metadata_from_py(metadata, value_metadata)?;
        let mut clrs = Vec::new();
        if let Some(c) = clears {
            for item in c.try_iter()? {
                clrs.push(clear_key_from_py(&item?)?);
            }
        }
        let covered_writes = covered_writes_from_str(covered_writes)?;
        let mut segs = Vec::new();
        if let Some(s) = segments {
            for item in s.try_iter()? {
                segs.push(segment_from_py(&item?)?);
            }
        }
        let structs = structural_changes_from_py(structural)?;
        let mut dels = Vec::new();
        if let Some(d) = deletes {
            for item in d.try_iter()? {
                dels.push(delete_key_from_py(&item?)?);
            }
        }
        let mut odels = Vec::new();
        if let Some(o) = object_deletes {
            for item in o.try_iter()? {
                odels.push(object_delete_from_py(&item?)?);
            }
        }
        let purges = purge_requests_from_py(purges)?;
        let path = self.path.clone();
        let opts = WriteOptions {
            retain_content,
            expect_commit,
            covered_writes,
            delete_dependents,
        };
        // The one write entry point: every channel in one change set.
        let set = api::ChangeSet {
            segments: segs,
            structural: structs,
            deletes: dels,
            clears: clrs,
            object_deletes: odels,
            purges,
            metadata,
        };
        let report = py
            .detach(move || api::commit(&path, set, &user, &message, opts))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        report_to_py(py, &report)
    }

    /// Apply structural (create/rename/set-ranks/activation) changes
    /// in one atomic commit — the structural-only convenience over
    /// `commit`. `changes` is a list of
    /// `"op"`-keyed dicts.
    #[pyo3(signature = (changes, *, user, message = String::new(), expect_commit = None))]
    fn commit_structural<'py>(
        &self,
        py: Python<'py>,
        changes: &Bound<'py, PyAny>,
        user: String,
        message: String,
        expect_commit: Option<i64>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let structs = structural_changes_from_py(Some(changes))?;
        let path = self.path.clone();
        let opts = WriteOptions {
            expect_commit,
            ..Default::default()
        };
        let report = py
            .detach(move || api::commit_structural(&path, structs, &user, &message, opts))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        report_to_py(py, &report)
    }

    /// Delete (append-only close-out) named values in one atomic commit —
    /// the deletes-only convenience over `commit`. `keys` is a list
    /// of `(class, parameter, alternative, entity)` tuples. When no key
    /// finds a live value, nothing is committed (`commit_id` 0).
    #[pyo3(signature = (keys, *, user, message = String::new(), expect_commit = None))]
    fn delete_values<'py>(
        &self,
        py: Python<'py>,
        keys: &Bound<'py, PyAny>,
        user: String,
        message: String,
        expect_commit: Option<i64>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let mut dels = Vec::new();
        for item in keys.try_iter()? {
            dels.push(delete_key_from_py(&item?)?);
        }
        let path = self.path.clone();
        let opts = WriteOptions {
            expect_commit,
            ..Default::default()
        };
        let report = py
            .detach(move || api::delete_values(&path, dels, &user, &message, opts))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        report_to_py(py, &report)
    }

    /// Clear named values in one atomic commit — the clears-only convenience
    /// over `commit`. `keys` is a list of `(class, parameter, alternative,
    /// entity)` tuples. Each key gets a *cleared* value: "this alternative
    /// has no value for this parameter". In scenario resolution it masks the
    /// lower-ranked alternatives (a delete, by contrast, lets them through);
    /// a cleared winner means the scenario has no value, and whether a
    /// definition default applies is the caller's choice. Every name must
    /// exist (`ClearUnknownReferent` otherwise). A key already cleared is
    /// unchanged; when nothing changes, nothing is committed (`commit_id` 0).
    /// The report's `values_cleared` counts the clears written.
    #[pyo3(signature = (keys, *, user, message = String::new(), retain_content = None,
                        expect_commit = None))]
    #[allow(clippy::too_many_arguments)]
    fn clear_values<'py>(
        &self,
        py: Python<'py>,
        keys: &Bound<'py, PyAny>,
        user: String,
        message: String,
        retain_content: Option<bool>,
        expect_commit: Option<i64>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let mut clrs = Vec::new();
        for item in keys.try_iter()? {
            clrs.push(clear_key_from_py(&item?)?);
        }
        let path = self.path.clone();
        let opts = WriteOptions {
            retain_content,
            expect_commit,
            ..Default::default()
        };
        let report = py
            .detach(move || api::clear_values(&path, clrs, &user, &message, opts))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        report_to_py(py, &report)
    }

    /// The declared scalar defaults of the database, by name, as a
    /// `pyarrow.RecordBatch` (the `parameter_default_rows` view):
    /// `entity_class`, `parameter`, `value_kind`, the `v_*` value columns
    /// and `parameter_definition_id`, one row per parameter with a
    /// `default_value`. A default is a declared fallback: nodal-db never
    /// substitutes it for a missing or cleared value; apply it as your
    /// application needs. `class_name` restricts the rows to one class
    /// (case-insensitive).
    #[pyo3(signature = (class_name = None))]
    fn parameter_defaults<'py>(
        &self,
        py: Python<'py>,
        class_name: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        need_pyarrow(py, "parameter_defaults")?;
        let path = self.path.clone();
        let batch = py
            .detach(move || api::parameter_defaults(&path, class_name.as_deref()))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        batch.to_pyarrow(py)
    }

    /// Purge: close out every item of each request's scope in one atomic
    /// commit (the purges-only convenience over `commit`; see its
    /// `purges` for the request dicts). A purge keeps history and never
    /// shrinks the file. Returns the report; its `"purges"` list has one
    /// outcome per request (`closed_out`, `objects`, `spared`, `unbound`).
    /// `delete_dependents`: as for `commit` (applies to the whole save).
    #[pyo3(signature = (requests, *, user, message = String::new(), retain_content = None,
                        expect_commit = None, delete_dependents = false))]
    #[allow(clippy::too_many_arguments)]
    fn purge<'py>(
        &self,
        py: Python<'py>,
        requests: &Bound<'py, PyAny>,
        user: String,
        message: String,
        retain_content: Option<bool>,
        expect_commit: Option<i64>,
        delete_dependents: bool,
    ) -> PyResult<Bound<'py, PyDict>> {
        let reqs = purge_requests_from_py(Some(requests))?;
        let path = self.path.clone();
        let opts = WriteOptions {
            retain_content,
            expect_commit,
            delete_dependents,
            ..Default::default()
        };
        let report = py
            .detach(move || api::purge(&path, reqs, &user, &message, opts))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        report_to_py(py, &report)
    }

    /// Read-only preview of purge requests: per request `objects`,
    /// `cascade` (rows it would close, per table), `outside_scope` (its reach
    /// outside every request's scope), `template_stamped` and
    /// `relevance_rules` (the ruled classes whose relevance support it
    /// closes). Nothing is written, so nothing is spared, and the relevance
    /// check does not run: the save refuses a purge that leaves an entity
    /// of those classes without support, and with `delete_dependents` also
    /// closes the dependents, which these counts leave out.
    fn preview_purge<'py>(
        &self,
        py: Python<'py>,
        requests: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyList>> {
        let reqs = purge_requests_from_py(Some(requests))?;
        let path = self.path.clone();
        let previews = py
            .detach(move || api::preview_purge(&path, reqs))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        purge_previews_to_py(py, &previews)
    }

    /// Read-only preview of object deletes: what `cascade=True` would close
    /// out and what `cascade=False` would block on, per key (same dict shape
    /// as `commit`' `object_deletes`, minus `cascade`). Best-effort
    /// snapshot — the commit-time outcome is authoritative.
    fn preview_object_deletes<'py>(
        &self,
        py: Python<'py>,
        keys: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyList>> {
        let mut ks: Vec<ObjectDeleteKey> = Vec::new();
        for item in keys.try_iter()? {
            ks.push(object_key_from_py(&item?)?);
        }
        let path = self.path.clone();
        let previews = py
            .detach(move || api::preview_object_deletes(&path, ks))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        object_previews_to_py(py, &previews)
    }

    // -- template ----------------------------------------------------------

    /// The database's vocabulary as a template document: YAML, or JSON with
    /// `json=True` (the CLI's `template export`). Read-only. Anything the
    /// export cannot represent is reported as a `UserWarning`.
    #[pyo3(signature = (*, json = false))]
    fn template_export(&self, py: Python<'_>, json: bool) -> PyResult<String> {
        let path = self.path.clone();
        let (text, warnings) = py
            .detach(move || {
                let (t, warnings) = tpl::export(&path)?;
                let text = if json {
                    tpl::to_json(&t)?
                } else {
                    tpl::to_yaml(&t)?
                };
                Ok::<_, DbError>((text, warnings))
            })
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        for w in warnings {
            let msg =
                std::ffi::CString::new(w.replace('\0', " ")).expect("NUL bytes were replaced");
            PyErr::warn(py, py.get_type::<PyUserWarning>().as_any(), &msg, 1)?;
        }
        Ok(text)
    }

    /// Read-only dry run of a template reconcile: parse + validate the
    /// template file, diff it against the database, and return the plan as a
    /// dict (`"text"` is the core's human rendering; quote `"db_commit"` to
    /// `template_apply(expect_commit=...)` to pin plan -> apply).
    /// `recreate_removed=True` plans as that apply option would.
    #[pyo3(signature = (template_path, *, recreate_removed = false))]
    fn template_plan<'py>(
        &self,
        py: Python<'py>,
        template_path: PathBuf,
        recreate_removed: bool,
    ) -> PyResult<Bound<'py, PyDict>> {
        let path = self.path.clone();
        let opts = tpl::ApplyOptions {
            recreate_removed,
            ..Default::default()
        };
        let plan = py
            .detach(move || {
                let t = tpl::parse_file(&template_path)?;
                tpl::plan_with(&path, &t, &opts)
            })
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        plan_to_py(py, &plan)
    }

    /// Apply a template: run the pending migration chain (declarative steps
    /// AND `run:` programs), then the additive reconcile diff in one commit.
    /// On a fresh database this IS the load.
    ///
    /// `programs` is the registration surface: a `{name: callable}` dict
    /// of plain Python callables, registered as `run:` migration programs
    /// for the duration of THIS call only. Each is invoked as
    /// `program(db_path, user)` and must do all its writes through the
    /// ordinary API (e.g. `nodal_db.open(db_path).write_parameter(...)`) —
    /// calling back into `nodal_db` from inside a program is the intended
    /// use and is reentrancy-safe (module docs). Programs MUST be idempotent:
    /// a crash between a program's own commit and the apply recording its
    /// progress re-runs it. A program that raises
    /// aborts the apply; the original exception propagates.
    ///
    /// `recreate_removed=True` re-creates the declared classes, parameters
    /// and value lists that were removed locally (an object delete, a purge,
    /// `drop_value_list`); without it a changed template refuses on them,
    /// naming the commit that removed each.
    #[pyo3(signature = (template_path, *, user, message = String::new(), programs = None,
                        expect_commit = None, allow_retarget = false, allow_downgrade = false,
                        recreate_removed = false))]
    #[allow(clippy::too_many_arguments)]
    fn template_apply<'py>(
        &self,
        py: Python<'py>,
        template_path: PathBuf,
        user: String,
        message: String,
        programs: Option<HashMap<String, Py<PyAny>>>,
        expect_commit: Option<i64>,
        allow_retarget: bool,
        allow_downgrade: bool,
        recreate_removed: bool,
    ) -> PyResult<Bound<'py, PyDict>> {
        // Build the registry for the duration of this call. Each entry wraps
        // the Python callable: re-acquire the GIL only for the call
        // (`Python::attach`), translate a raised exception into DbError so
        // the core aborts the chain, and stash the ORIGINAL PyErr so the
        // caller sees their exception, not a rendering of it. No core-side
        // bound relaxation was needed: `Py<PyAny>` is already Send + Sync,
        // so the closure satisfies MigrationRegistry's existing
        // `Fn + Send + Sync` bound as-is (D13 anticipated a relaxation;
        // pyo3's GIL-independent handles make it unnecessary).
        let mut registry = tpl::MigrationRegistry::new();
        let pending: Arc<Mutex<Option<PyErr>>> = Arc::new(Mutex::new(None));
        for (name, callable) in programs.unwrap_or_default() {
            if !callable.bind(py).is_callable() {
                return Err(ApiError::new_err(format!(
                    "program {name:?} is not callable"
                )));
            }
            let pend = pending.clone();
            let pname = name.clone();
            registry.register(&name, move |db: &Path, user: &str| {
                Python::attach(|py| {
                    let db_str = db.display().to_string();
                    match callable.call1(py, (db_str, user)) {
                        Ok(_) => Ok(()),
                        Err(err) => {
                            // INVARIANT this stash depends on: the core's
                            // runner propagates a program's Err IMMEDIATELY
                            // (`program(db, user)?` in reconcile.rs `apply`,
                            // the MigrationStep::Run arm) — the chain aborts,
                            // no later step runs, and the Err we return here
                            // is the Err `apply` returns, so the stashed
                            // PyErr below is exactly the exception the apply
                            // failed on. If the core ever starts swallowing
                            // or deferring program errors, this stash could
                            // surface a STALE exception for an unrelated
                            // failure — revisit this pairing then.
                            let msg = format!("run program {pname:?} raised: {err}");
                            *pend.lock().unwrap() = Some(err);
                            Err(DbError::Api(msg))
                        }
                    }
                })
            });
        }
        let path = self.path.clone();
        let opts = tpl::ApplyOptions {
            allow_retarget,
            allow_downgrade,
            expect_commit,
            recreate_removed,
        };
        let result = py.detach(move || {
            let t = tpl::parse_file(&template_path)?;
            tpl::apply(&path, &t, &registry, &user, &message, &opts)
        });
        match result {
            Ok(outcome) => apply_outcome_to_py(py, &outcome),
            Err(e) => {
                // A program's own Python exception outranks the wrapper text.
                if let Some(orig) = pending.lock().unwrap().take() {
                    return Err(orig);
                }
                Err(db_err(e))
            }
        }
    }

    // -- Migration verbs -------------------------------------------------------
    // Thin 1:1, logic-free exposure of nodal_db_core::verbs — the write
    // surface `run:` migration programs and the Spine importer use. Every
    // rule lives in the core.

    /// Idempotent alternative creation: create when absent (with
    /// `description`), return the existing id otherwise (description applies
    /// on creation only). No-op burns no commit.
    #[pyo3(signature = (name, *, description = None, user))]
    fn ensure_alternative(
        &self,
        py: Python<'_>,
        name: String,
        description: Option<String>,
        user: String,
    ) -> PyResult<i64> {
        let path = self.path.clone();
        py.detach(move || verbs::ensure_alternative(&path, &name, description.as_deref(), &user))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))
    }

    /// Whole-list declarative replace of a scenario's alternative ranking:
    /// close the current rank rows, insert `alternatives` at ranks 1..n, one
    /// commit; no-op when the order already matches (rank values are
    /// order-only semantics). Creates the scenario when absent; alternative
    /// names resolve strictly (never auto-created). Returns the scenario id.
    #[pyo3(signature = (scenario, alternatives, *, user))]
    fn set_scenario_alternatives(
        &self,
        py: Python<'_>,
        scenario: String,
        alternatives: Vec<String>,
        user: String,
    ) -> PyResult<i64> {
        let path = self.path.clone();
        py.detach(move || verbs::set_scenario_alternatives(&path, &scenario, &alternatives, &user))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))
    }

    /// Write/update (`active` True/False) or close (`active=None`) one
    /// entity's per-alternative activation row via the close-out protocol.
    /// Class, entity, and alternative must exist. Idempotent no-ops burn no
    /// commit.
    #[pyo3(signature = (class_name, entity, alternative, active, *, user))]
    fn set_entity_activation(
        &self,
        py: Python<'_>,
        class_name: String,
        entity: String,
        alternative: String,
        active: Option<bool>,
        user: String,
    ) -> PyResult<()> {
        let path = self.path.clone();
        py.detach(move || {
            verbs::set_entity_activation(&path, &class_name, &entity, &alternative, active, &user)
        })
        .map_err(db_err)
        .and_then(|v| with_notices(py, v))
    }

    /// Versioned `entity_class.active_by_default` header update.
    /// Idempotent: an equal flag burns no commit.
    #[pyo3(signature = (class_name, active_by_default, *, user))]
    fn set_class_active_by_default(
        &self,
        py: Python<'_>,
        class_name: String,
        active_by_default: bool,
        user: String,
    ) -> PyResult<()> {
        let path = self.path.clone();
        py.detach(move || {
            verbs::set_class_active_by_default(&path, &class_name, active_by_default, &user)
        })
        .map_err(db_err)
        .and_then(|v| with_notices(py, v))
    }

    /// Set the role of `class_name`: `"group"` (a 0-D class whose entities
    /// are groups), `"requires"` or
    /// `"excludes"` (a 2-D link class: a link (a, b) reads "a requires b",
    /// an explicit deactivation of b making a inactive, or "a excludes b",
    /// reported by `audit_excludes_violation` when both are active; a link
    /// applies per its own activation rows only), `"membership"` or
    /// `"membership_param"` (2 or more dimensions with a group class at
    /// dimension 1: an entity (g, m, …) says (m, …) is a member of g;
    /// `"membership"` has no parameter definitions; read `group_member`)
    /// or `"plain"`. Moving a
    /// class with entities away from its link role is refused unless
    /// `allow_role_mismatch=True` (the entities then stay and no longer
    /// count as links); a group class leaves `"group"` only when no
    /// membership class has it at dimension 1 (no override). The role is the
    /// `role` column of `entity_class_current`. Idempotent.
    #[pyo3(signature = (class_name, role, *, user, allow_role_mismatch = false))]
    fn set_class_role(
        &self,
        py: Python<'_>,
        class_name: String,
        role: String,
        user: String,
        allow_role_mismatch: bool,
    ) -> PyResult<()> {
        let role = convert::class_role_from_str(&role)?;
        let path = self.path.clone();
        py.detach(move || {
            verbs::set_class_role(&path, &class_name, role, allow_role_mismatch, &user)
        })
        .map_err(db_err)
        .and_then(|v| with_notices(py, v))
    }

    /// Patch the geographic location of entity `entity` of `class_name`
    /// (0-D or N-D): keyword arguments `lat`, `lon`, `alt` (numbers;
    /// decimal degrees WGS 84, metres) and `shape` (a geometry document,
    /// e.g. GeoJSON, stored byte for byte). A keyword left out keeps the
    /// stored field; `None` clears it. The result must have `lat` and
    /// `lon` together, `alt` only with them, finite numbers, `lat` in
    /// [-90, 90] and `lon` in [-180, 180]; -0.0 is stored as 0.0. Clearing
    /// the last field removes the location. Read it from `entity_details`.
    /// Idempotent (no commit when nothing changes). The structural op is
    /// `set_entity_location`.
    #[pyo3(signature = (class_name, entity, *, user, **fields))]
    fn set_entity_location(
        &self,
        py: Python<'_>,
        class_name: String,
        entity: String,
        user: String,
        fields: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        let empty = PyDict::new(py);
        let fields = fields.unwrap_or(&empty);
        for k in fields.keys() {
            let k: String = k.extract()?;
            if !["lat", "lon", "alt", "shape"].contains(&k.as_str()) {
                return Err(PyTypeError::new_err(format!(
                    "set_entity_location() got an unexpected keyword argument {k:?} \
                     (lat, lon, alt, shape)"
                )));
            }
        }
        let lat = convert::patch_f64(fields.as_any(), "lat")?;
        let lon = convert::patch_f64(fields.as_any(), "lon")?;
        let alt = convert::patch_f64(fields.as_any(), "alt")?;
        let shape = convert::patch_str(fields.as_any(), "shape")?;
        let path = self.path.clone();
        py.detach(move || {
            verbs::set_entity_location(&path, &class_name, &entity, lat, lon, alt, shape, &user)
        })
        .map_err(db_err)
        .and_then(|v| with_notices(py, v))
    }

    /// Set the graph-layout position of entity `entity` of `class_name`
    /// (0-D or N-D) to `position`, an `(x, y)` pair in abstract layout
    /// units (x right, y down; finite, no range limit), or clear it with
    /// `None`. Shared by every alternative; never touches the entity or its
    /// location. Read it from `entity_details` (`graph_x`, `graph_y`).
    /// Idempotent (no commit when nothing changes). The structural op is
    /// `set_entity_layout`.
    #[pyo3(signature = (class_name, entity, position, *, user))]
    fn set_entity_layout(
        &self,
        py: Python<'_>,
        class_name: String,
        entity: String,
        position: &Bound<'_, PyAny>,
        user: String,
    ) -> PyResult<()> {
        let position = convert::position_from_py(position)?;
        let path = self.path.clone();
        py.detach(move || verbs::set_entity_layout(&path, &class_name, &entity, position, &user))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))
    }

    /// Idempotent display-mode creation: create the mode `name` when absent
    /// (with `description`), return the existing mode's id otherwise (names
    /// compare case-insensitively; the description applies on creation
    /// only). The editor's class colours live in the mode `"default"`. No
    /// commit when the mode exists. The structural op is
    /// `create_display_mode`.
    #[pyo3(signature = (name, *, description = None, user))]
    fn create_display_mode(
        &self,
        py: Python<'_>,
        name: String,
        description: Option<String>,
        user: String,
    ) -> PyResult<i64> {
        let path = self.path.clone();
        py.detach(move || verbs::create_display_mode(&path, &name, description.as_deref(), &user))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))
    }

    /// Patch the presentation of class `class_name` in display mode `mode`
    /// (which must exist; see `create_display_mode`): keyword arguments
    /// `display_status` (`"visible"`, `"hidden"` or `"greyed_out"`; `None`
    /// or left out keeps it), `display_order` (an int), and the colours
    /// `font_color` (text), `background_color` (fill) and `outline_color`
    /// (`"RRGGBB"` or `"#RRGGBB"`, any case, stored as `"#rrggbb"`), `shape`
    /// (how a graph draws the class's entities: `"hexagon"`, `"dot"` or
    /// `"hidden"`, no mark), `size` (how large: `"small"`, `"normal"` or
    /// `"large"`) and `badge` (`"on"` or `"off"`), any case, stored in lower
    /// case. For the order, the colours, the shape, the size and the badge a
    /// keyword left out keeps the stored field and `None` clears it. A row
    /// left visible with nothing else set is removed. Read it from
    /// `entity_class_display(mode_name)`. Idempotent (no commit when nothing
    /// changes). The structural op is `set_class_display`.
    #[pyo3(signature = (mode, class_name, *, user, **fields))]
    fn set_class_display(
        &self,
        py: Python<'_>,
        mode: String,
        class_name: String,
        user: String,
        fields: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        const KEYS: [&str; 8] = [
            "display_status",
            "display_order",
            "font_color",
            "background_color",
            "outline_color",
            "shape",
            "size",
            "badge",
        ];
        let empty = PyDict::new(py);
        let fields = fields.unwrap_or(&empty);
        for k in fields.keys() {
            let k: String = k.extract()?;
            if !KEYS.contains(&k.as_str()) {
                return Err(PyTypeError::new_err(format!(
                    "set_class_display() got an unexpected keyword argument {k:?} \
                     (display_status, display_order, font_color, background_color, \
                     outline_color, shape, size, badge)"
                )));
            }
        }
        let f = fields.as_any();
        let display_status = convert::opt_display_status(f, "display_status")?;
        let display_order = convert::patch_i64(f, "display_order")?;
        let font_color = convert::patch_str(f, "font_color")?;
        let background_color = convert::patch_str(f, "background_color")?;
        let outline_color = convert::patch_str(f, "outline_color")?;
        let shape = convert::patch_str(f, "shape")?;
        let size = convert::patch_str(f, "size")?;
        let badge = convert::patch_str(f, "badge")?;
        let path = self.path.clone();
        py.detach(move || {
            verbs::set_class_display(
                &path,
                &mode,
                &class_name,
                display_status,
                display_order,
                font_color,
                background_color,
                outline_color,
                shape,
                size,
                badge,
                &user,
            )
        })
        .map_err(db_err)
        .and_then(|v| with_notices(py, v))
    }

    /// Declare the arc direction rule of class `class_name` (two or more
    /// dimensions): `direction` is `None` (no rule: every arc is
    /// `"none"`) or a dict `{"default": d, "parameter": p, "dimension": k,
    /// "values": [{"value": v, "direction": d}, ...]}` with directions
    /// `"none"`, `"forward"`, `"reverse"` or `"both"`. Without `parameter`
    /// and `values` the direction is fixed; with them, an entity whose value
    /// of parameter `p` is `v` gets that direction, any other entity the
    /// default. `p` is a parameter of the class; with `"dimension": k`
    /// (1-based) it is a parameter of the class at dimension k, read from
    /// the entity's element there (FlexTool: `connection__node__node` reads
    /// `connection`'s `transfer_method` at dimension 1). Values are str (compared byte for
    /// byte), bool or int, of a kind `p` declares and in its value list.
    /// The rule replaces the class's rule as a whole; a rule of only
    /// `"none"` is no rule. Read it from `class_direction`. Idempotent (no
    /// commit when nothing changes). The structural op is
    /// `set_class_direction`.
    #[pyo3(signature = (class_name, direction, *, user))]
    fn set_class_direction(
        &self,
        py: Python<'_>,
        class_name: String,
        direction: &Bound<'_, PyAny>,
        user: String,
    ) -> PyResult<()> {
        let direction = convert::class_direction_from_py(direction)?;
        let path = self.path.clone();
        py.detach(move || verbs::set_class_direction(&path, &class_name, direction, &user))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))
    }

    /// Set the relevance rule of `class_name` on `positions` (1-based
    /// dimension positions) to exactly `within`: a list of
    /// `{"class": ..., "positions": [...]}` sources (or `(class, positions)`
    /// pairs), OR'ed; an empty `within` drops the rule. An entity of the
    /// class is valid iff its elements at `positions` are the elements at
    /// a source's positions in some current entity of that source's
    /// class; several rules of one class must all hold. The rule is
    /// checked statically (`ApiError`), and the data at the end of the save
    /// (`RelevanceViolation`, nothing written). Read the rules from
    /// `class_relevance`. Idempotent (no commit when nothing changes).
    #[pyo3(signature = (class_name, positions, within, *, user))]
    fn set_relevance_rule(
        &self,
        py: Python<'_>,
        class_name: String,
        positions: Vec<u32>,
        within: &Bound<'_, PyAny>,
        user: String,
    ) -> PyResult<()> {
        let within = convert::relevance_sources_from_py(within)?;
        let path = self.path.clone();
        py.detach(move || verbs::set_relevance_rule(&path, &class_name, &positions, &within, &user))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))
    }

    /// Drop an orphan value list at runtime. Refuses a list a current
    /// definition still binds — rebind/drop those definitions first.
    /// Idempotent: a missing list is a no-op.
    #[pyo3(signature = (name, *, user))]
    fn drop_value_list(&self, py: Python<'_>, name: String, user: String) -> PyResult<()> {
        let path = self.path.clone();
        py.detach(move || verbs::drop_value_list(&path, &name, &user))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))
    }

    /// Idempotent entity-class creation, 0-D or N-D. `dims` are existing
    /// class names in position order. An existing class with matching
    /// dimensions is returned as-is; a mismatch is an error (no in-place
    /// re-dimensioning). Returns the class id.
    #[pyo3(signature = (name, dims = Vec::new(), *, user))]
    fn ensure_class(
        &self,
        py: Python<'_>,
        name: String,
        dims: Vec<String>,
        user: String,
    ) -> PyResult<i64> {
        let path = self.path.clone();
        py.detach(move || verbs::ensure_class(&path, &name, &dims, &user))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))
    }

    /// Idempotent, properly-typed parameter-definition creation. `types` is
    /// a list of member declarations `{"kind": "float"|...|"indexed",
    /// "dims": [{"name": ..., "kind": "label"|"integer"|...}]}`; with no
    /// `types` and a `value_list`, the rank-0 member is inferred from the
    /// list; with neither, the definition loads typeless. An EXISTING
    /// definition is returned as-is — never re-declared, never widened
    /// (to change the type, close out the definition and recreate it).
    /// Returns the definition id.
    #[pyo3(signature = (class_name, name, *, types = None, value_list = None,
                        description = None, user))]
    #[allow(clippy::too_many_arguments)]
    fn ensure_parameter(
        &self,
        py: Python<'_>,
        class_name: String,
        name: String,
        types: Option<Vec<Bound<'_, PyAny>>>,
        value_list: Option<String>,
        description: Option<String>,
        user: String,
    ) -> PyResult<i64> {
        let decls = type_decls_from_py(types)?;
        let path = self.path.clone();
        py.detach(move || {
            verbs::ensure_parameter(
                &path,
                &class_name,
                &name,
                &decls,
                value_list.as_deref(),
                description.as_deref(),
                &user,
            )
        })
        .map_err(db_err)
        .and_then(|v| with_notices(py, v))
    }

    /// Idempotent 0-D / N-D entity creation. 0-D: pass `name`. N-D: pass
    /// `elements` (entity names in declared-dimension order); `name`
    /// defaults to the elements joined with `__`. Elements resolve through
    /// the one shared element-resolution path; an existing entity is
    /// verified against `elements` (same name over a different tuple is an
    /// error). Returns the entity id.
    #[pyo3(signature = (class_name, name = None, elements = Vec::new(), *, user))]
    fn ensure_entity(
        &self,
        py: Python<'_>,
        class_name: String,
        name: Option<String>,
        elements: Vec<String>,
        user: String,
    ) -> PyResult<i64> {
        let path = self.path.clone();
        py.detach(move || {
            verbs::ensure_entity(&path, &class_name, name.as_deref(), &elements, &user)
        })
        .map_err(db_err)
        .and_then(|v| with_notices(py, v))
    }

    /// Stamp `template_name` + `template_version` — the public identity
    /// stamp (non-optional in the importer's commit sequence: an unstamped
    /// DB runs ZERO migration spans and quietly reconciles to head). A
    /// DIFFERENT existing stamp refuses unless `allow_overwrite=True` (mirrors
    /// `allow_retarget`'s posture); restamping the identical identity is a
    /// commit-free no-op.
    #[pyo3(signature = (name, version, *, allow_overwrite = false, user))]
    fn stamp_template_identity(
        &self,
        py: Python<'_>,
        name: String,
        version: String,
        allow_overwrite: bool,
        user: String,
    ) -> PyResult<()> {
        let path = self.path.clone();
        py.detach(move || {
            verbs::stamp_template_identity(&path, &name, &version, allow_overwrite, &user)
        })
        .map_err(db_err)
        .and_then(|v| with_notices(py, v))
    }

    // -- erasure -----------------------------------------------------------

    /// Read-only preview of `erase_alternative`: per-table row counts, an
    /// advisory bytes estimate, referencing scenarios/runs, and the verdict
    /// the same `expect_present` names would produce.
    #[pyo3(signature = (alternative, *, expect_present = Vec::new()))]
    fn preview_erase_alternative<'py>(
        &self,
        py: Python<'py>,
        alternative: String,
        expect_present: Vec<String>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let path = self.path.clone();
        let preview = py
            .detach(move || {
                let key = erase_key(&alternative);
                let expect: Vec<&str> = expect_present.iter().map(String::as_str).collect();
                let opts = erasure::EraseOpts {
                    note: None,
                    expect_present: &expect,
                };
                erasure::preview_erase_alternative(&path, &key, &opts)
            })
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        erase_preview_to_py(py, &preview)
    }

    /// Hard erasure: physically remove every value row of one alternative
    /// and write the `erasure_marker`, in one atomic transaction — the
    /// sanctioned exception to append-only history. `expect_present` lists
    /// alternatives that MUST exist (e.g. the replacement run's) or the
    /// erase refuses, touching nothing.
    #[pyo3(signature = (alternative, *, user, note = None, expect_present = Vec::new()))]
    fn erase_alternative<'py>(
        &self,
        py: Python<'py>,
        alternative: String,
        user: String,
        note: Option<String>,
        expect_present: Vec<String>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let path = self.path.clone();
        let report = py
            .detach(move || {
                let key = erase_key(&alternative);
                let expect: Vec<&str> = expect_present.iter().map(String::as_str).collect();
                let opts = erasure::EraseOpts {
                    note: note.as_deref(),
                    expect_present: &expect,
                };
                erasure::erase_alternative(&path, &key, &opts, &user)
            })
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        erase_report_to_py(py, &report)
    }

    // -- history-free extract / compaction ---------------------------------

    /// Write a history-free copy of this database into the NEW file `dest`:
    /// the content valid at the current commit (or at `as_of`), without the
    /// superseded history. This database is only read; it stays the
    /// complete history (the archive). The copy gets its own identity and a
    /// horizon marker naming this one; as-of reads at commits before the
    /// copy's own commit fail loudly in it. Returns the report dict. Open
    /// the copy with `nodal_db.open(dest)` (this method returns no handle).
    #[pyo3(signature = (dest, *, user, as_of = None, note = None))]
    fn extract<'py>(
        &self,
        py: Python<'py>,
        dest: PathBuf,
        user: String,
        as_of: Option<i64>,
        note: Option<String>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let path = self.path.clone();
        let report = py
            .detach(move || {
                let opts = extract::ExtractOpts {
                    as_of,
                    user: &user,
                    note: note.as_deref(),
                };
                extract::extract(&path, &dest, &opts)
            })
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        extract_report_to_py(py, &report)
    }

    /// The file's read-surface status (one per-operation read; no overlay,
    /// no warning): a dict with `schema_version`, `status` (`"current"`,
    /// `"missing"` = predates versioning, `"older"`, `"drift"` = same
    /// revision, other DDL hash (a development build), `"newer"`), `found`
    /// and `expected` (each `{"contract_major", "revision", "ddl_hash"}`,
    /// `found` None when missing) and `refreshed` (False).
    fn read_surface_status<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let path = self.path.clone();
        let r = py
            .detach(move || api::read_surface_status(&path))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        surface_report_to_py(py, &r)
    }

    /// Replace the file's views and macros with this nodal-db's when the
    /// file's are older (one read-write cycle; a no-op on a current file;
    /// no commit is recorded, data and history are untouched). Any write
    /// with this nodal-db does the same first, so this is for files you only
    /// read (e.g. at the start of a run). A newer file is left alone unless
    /// `allow_downgrade=True` (development only). Fails loudly (ApiError)
    /// when the refresh cannot run, e.g. a table of yours holds a reserved
    /// read-surface name; `SchemaMismatch` on another schema version.
    /// Returns the status dict of `read_surface_status()` (as before the
    /// refresh) with `refreshed` True when it ran.
    #[pyo3(signature = (*, allow_downgrade = false))]
    fn refresh_read_surface<'py>(
        &self,
        py: Python<'py>,
        allow_downgrade: bool,
    ) -> PyResult<Bound<'py, PyDict>> {
        let path = self.path.clone();
        let r = py
            .detach(move || api::refresh_read_surface(&path, allow_downgrade))
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        surface_report_to_py(py, &r)
    }

    /// Rewrite the database file densely packed (keeps every row, history
    /// included, and the identity). Returns the report dict (`swapped`
    /// False = skipped or original kept; `trigger` names why it ran).
    ///
    /// When the rebuilt file is not smaller than the original,
    /// `if_needed=True` keeps the original (`kept_original` True, the
    /// discarded size in `bytes_rebuilt`) and still resets the baseline, so
    /// it does not retry until the next threshold; when it ran on the
    /// commit count (`trigger == "commits"`) it keeps the original only
    /// when the rebuild is larger. A plain `compact()` replaces the file
    /// anyway. A rebuild that is not smaller sets `warning` (a string,
    /// else None).
    ///
    /// `if_needed=True` compacts only when due: the file has grown past
    /// `growth` (default 3.0) times its size after the last compaction, OR
    /// `max_commits` commits have landed since then (the commit-count
    /// backstop; every writer's commits count). **This means
    /// `compact(if_needed=True)` can now fire on the commit count even when
    /// the file has not grown**, and, when the growth gate does not fire,
    /// it opens the database read-only once to read the head commit.
    /// `max_commits`: `"auto"` (default: 60, scaled up to 100 for large
    /// files), an int N, or `None` / `0` to disable the commit count.
    #[pyo3(signature = (*, if_needed = false, growth = None, max_commits = MaxCommits::Auto))]
    fn compact<'py>(
        &self,
        py: Python<'py>,
        if_needed: bool,
        growth: Option<f64>,
        max_commits: MaxCommits,
    ) -> PyResult<Bound<'py, PyDict>> {
        if growth.is_some() && !if_needed {
            return Err(ApiError::new_err(
                "compact: growth applies only with if_needed=True",
            ));
        }
        if !if_needed && !matches!(max_commits, MaxCommits::Auto) {
            return Err(ApiError::new_err(
                "compact: max_commits applies only with if_needed=True",
            ));
        }
        let backstop = max_commits.backstop()?;
        let path = self.path.clone();
        let report = py
            .detach(move || {
                if if_needed {
                    let policy = compaction::CompactionPolicy {
                        growth_factor: growth.unwrap_or(compaction::DEFAULT_GROWTH_FACTOR),
                        max_commits: backstop,
                    };
                    compaction::compact_if_due(&path, policy, None)
                } else {
                    compaction::compact(&path)
                }
            })
            .map_err(db_err)
            .and_then(|v| with_notices(py, v))?;
        compaction_report_to_py(py, &report)
    }
}

/// `compact(max_commits=...)`: `"auto"` (the size-scaled default), an int,
/// or `None` (disabled).
enum MaxCommits {
    Auto,
    Fixed(i64),
    Off,
}

impl<'a, 'py> FromPyObject<'a, 'py> for MaxCommits {
    type Error = PyErr;

    fn extract(obj: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        if obj.is_none() {
            return Ok(MaxCommits::Off);
        }
        // A bool is an int to Python (`True == 1`), so `max_commits=True`
        // would silently mean N = 1: refuse it.
        if obj.is_instance_of::<PyBool>() {
            return Err(PyTypeError::new_err(
                "compact: max_commits must be \"auto\", an int >= 0, or None, not a bool",
            ));
        }
        if let Ok(s) = obj.extract::<String>() {
            if s == "auto" {
                return Ok(MaxCommits::Auto);
            }
            return Err(ApiError::new_err(format!(
                "compact: max_commits must be \"auto\", an int >= 0, or None (got {s:?})"
            )));
        }
        Ok(MaxCommits::Fixed(obj.extract::<i64>()?))
    }
}

impl MaxCommits {
    fn backstop(&self) -> PyResult<compaction::CommitBackstop> {
        Ok(match *self {
            MaxCommits::Auto => compaction::CommitBackstop::SizeScaled,
            MaxCommits::Off => compaction::CommitBackstop::Off,
            MaxCommits::Fixed(n) if n < 0 => {
                return Err(ApiError::new_err(format!(
                    "compact: max_commits must be >= 0 (got {n})"
                )))
            }
            MaxCommits::Fixed(n) => compaction::CommitBackstop::Fixed(n as u64),
        })
    }
}

/// The typed erase target for an alternative name (the only erase scope),
/// mirroring the CLI's construction.
fn erase_key(name: &str) -> ObjectDeleteKey {
    ObjectDeleteKey {
        kind: nodal_db_core::types::ObjectKind::Alternative,
        class: None,
        target: nodal_db_core::types::ObjectRef::Name(name.to_string()),
    }
}

/// Issue the core's read-surface notices of this thread (`read_surface::
/// take_notices`: a stale file, once per process per file; a failed refresh)
/// as `ReadSurfaceStaleWarning`s, then pass `v` through. Called after every
/// core call; a notice of a failed call is issued after the next one.
fn with_notices<T>(py: Python<'_>, v: T) -> PyResult<T> {
    for n in read_surface::take_notices() {
        let msg =
            std::ffi::CString::new(n.message.replace('\0', " ")).expect("NUL bytes were replaced");
        PyErr::warn(
            py,
            py.get_type::<ReadSurfaceStaleWarning>().as_any(),
            &msg,
            1,
        )?;
    }
    Ok(v)
}

// ---------------------------------------------------------------------------
// Module functions
// ---------------------------------------------------------------------------

/// Open a database by path. Cheap: this only records the path (and checks the
/// file exists) — connections are per-operation inside each method call.
#[pyfunction]
fn open(path: PathBuf) -> PyResult<Database> {
    if !path.is_file() {
        return Err(ApiError::new_err(format!(
            "no database file at {:?} (create one with nodal_db.init)",
            path.display().to_string()
        )));
    }
    Ok(Database { path })
}

/// Create a fresh database at `path` and apply the full schema (embedded in
/// this wheel at build time — same files as `nodal-db init`). Seeds NO
/// alternative unless `default_alternative` is given. Refuses a path that
/// already exists (any entry, an empty file included) or has a `.wal` next to it.
/// `schema_dir` is a development-only override (debug builds of the skin;
/// a release wheel refuses it) that applies the schema from a directory
/// instead.
#[pyfunction]
#[pyo3(signature = (path, *, default_alternative = None, schema_dir = None))]
fn init(
    py: Python<'_>,
    path: PathBuf,
    default_alternative: Option<String>,
    schema_dir: Option<PathBuf>,
) -> PyResult<Database> {
    if schema_dir.is_some() && !cfg!(debug_assertions) {
        return Err(ApiError::new_err(
            "schema_dir= is a development-only override; a release build applies \
             only the schema embedded in it",
        ));
    }
    py.detach(move || {
        match schema_dir {
            Some(dir) => schema_init::init_schema_from_dir_with_default(
                &path,
                &dir,
                default_alternative.as_deref(),
            ),
            None => schema_init::init_schema_from_sources_with_default(
                &path,
                EMBEDDED_SCHEMA,
                default_alternative.as_deref(),
            ),
        }
        .map(|()| path)
    })
    .map(|path| Database { path })
    .map_err(db_err)
    .and_then(|v| with_notices(py, v))
}

/// `s` as nodal-db stores a name or an index label: in Unicode
/// Normalization Form C, Unicode 16.0.0 (the text rule; the core's one
/// normalization function, `text::nfc`). The writer applies it to every
/// name and label it is given, so callers never need to; use it to compare
/// or search the way the database does (an editor's filter box, an
/// importer's duplicate check). Never normalize with `unicodedata`: its
/// Unicode version is the interpreter's and can disagree with the store's.
/// String values are stored exactly as written and must not be passed
/// through this.
#[pyfunction]
fn normalize_identifier(s: &str) -> String {
    nodal_db_core::text::nfc(s).into_owned()
}

/// The core's name fold: how nodal-db decides that two names are the same
/// name (`nodal_db_core::types::fold`, an exact copy of DuckDB's `lower()`,
/// Unicode 15.1 simple lowercase, proven equal on every code point). Name
/// identity is `fold_name(normalize_identifier(s))`: names are compared in
/// NFC, so normalize first when the input may not be NFC. Use it, never
/// `str.lower`/`str.casefold` (their tables follow the interpreter's
/// Unicode version and apply the final-sigma rule), wherever a client must
/// predict whether two names collide.
#[pyfunction]
fn fold_name(s: &str) -> String {
    nodal_db_core::types::fold(s)
}

/// The thin Python skin over nodal-db-core. See the crate docs at the top of
/// `lib.rs` for the connection-discipline and GIL/reentrancy contracts.
#[pymodule]
fn nodal_db(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    // The checkout's git commit for a stamped build (`just skin`, releases),
    // None for an unstamped dev build.
    let commit = nodal_db_core::schema_init::BUILD_COMMIT;
    m.add("__build_commit__", (!commit.is_empty()).then_some(commit))?;
    m.add_class::<Database>()?;
    m.add_class::<reader::Reader>()?;
    m.add_class::<reader::ArrowTable>()?;
    m.add_class::<reader::Structure>()?;
    m.add_class::<reader::Values>()?;
    m.add_class::<reader::ValuePart>()?;
    m.add_function(wrap_pyfunction!(open, m)?)?;
    m.add_function(wrap_pyfunction!(init, m)?)?;
    m.add_function(wrap_pyfunction!(normalize_identifier, m)?)?;
    m.add_function(wrap_pyfunction!(fold_name, m)?)?;
    m.add(
        "UNICODE_VERSION",
        format!(
            "{}.{}.{}",
            nodal_db_core::text::UNICODE_VERSION.0,
            nodal_db_core::text::UNICODE_VERSION.1,
            nodal_db_core::text::UNICODE_VERSION.2
        ),
    )?;
    let py = m.py();
    m.add("NodalDbError", py.get_type::<NodalDbError>())?;
    m.add("Busy", py.get_type::<Busy>())?;
    m.add("Conflict", py.get_type::<Conflict>())?;
    m.add("ApiError", py.get_type::<ApiError>())?;
    m.add("Stale", py.get_type::<Stale>())?;
    m.add("CoveredWrite", py.get_type::<CoveredWrite>())?;
    m.add(
        "WriteAndDeleteSameKey",
        py.get_type::<WriteAndDeleteSameKey>(),
    )?;
    m.add(
        "ClearUnknownReferent",
        py.get_type::<ClearUnknownReferent>(),
    )?;
    m.add("ClearConflict", py.get_type::<ClearConflict>())?;
    m.add("UndeclaredValueType", py.get_type::<UndeclaredValueType>())?;
    m.add(
        "ValueMetadataUnstated",
        py.get_type::<ValueMetadataUnstated>(),
    )?;
    m.add("RelevanceViolation", py.get_type::<RelevanceViolation>())?;
    m.add("SchemaMismatch", py.get_type::<SchemaMismatch>())?;
    m.add("ReadSurfaceStale", py.get_type::<ReadSurfaceStale>())?;
    m.add(
        "ReadSurfaceStaleWarning",
        py.get_type::<ReadSurfaceStaleWarning>(),
    )?;
    m.add("VersionTooOld", py.get_type::<VersionTooOld>())?;
    m.add("SchemaError", py.get_type::<SchemaError>())?;
    m.add("DatabaseError", py.get_type::<DatabaseError>())?;
    m.add("UnreplayableWal", py.get_type::<UnreplayableWal>())?;
    m.add("NotNodalDb", py.get_type::<NotNodalDb>())?;
    m.add("UnknownName", py.get_type::<UnknownName>())?;
    m.add("Damaged", py.get_type::<Damaged>())?;
    m.add("NoPermission", py.get_type::<NoPermission>())?;
    m.add("OutOfMemory", py.get_type::<OutOfMemory>())?;
    m.add("FileChanged", py.get_type::<FileChanged>())?;
    m.add("TimeLimit", py.get_type::<TimeLimit>())?;
    m.add("Interrupted", py.get_type::<Interrupted>())?;
    m.add("ShadowedBuiltin", py.get_type::<ShadowedBuiltin>())?;
    m.add(
        "TemplateStampedRename",
        py.get_type::<TemplateStampedRename>(),
    )?;
    m.add(
        "TemplateStampedPurge",
        py.get_type::<TemplateStampedPurge>(),
    )?;
    m.add("CanonError", py.get_type::<CanonError>())?;
    m.add("ArrowError", py.get_type::<ArrowError>())?;
    m.add("InternalError", py.get_type::<InternalError>())?;
    m.add("Inconsistent", py.get_type::<Inconsistent>())?;
    Ok(())
}
