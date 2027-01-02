//! Reading a whole model: [`Reader`], one read-only connection on which
//! several reads see the same state of the file.
//!
//! Every other read of the core opens the file, reads and closes it
//! (`conn`), so two of them may see two commits. A reader keeps the file
//! open instead: from [`Reader::open`] to its close nobody can write it, in
//! this program or another. That is one operation, so it is bounded: a
//! reader has a time limit ([`ReaderOptions::time_limit`], 600 s unless the
//! caller says otherwise), after which it releases the file by itself, and a
//! reader that was forgotten does not block every save for ever.
//!
//! The answer does not depend on the read-surface revision of the file: a
//! file that brings another one than this build's is read through temporary
//! copies of this build's views and macros.
//!
//! ```no_run
//! use nodal_db_core::model_read::{QueryValue, Reader, ReaderOptions, PART_SIZE};
//! # fn main() -> Result<(), nodal_db_core::error::DbError> {
//! let reader = Reader::open("model.duckdb".as_ref(), ReaderOptions::default())?;
//! let structure = reader.structure()?;
//! println!("{} classes", structure.classes.num_rows());
//! let units = reader.entities(Some("high demand"), Some(&["unit"]))?;
//! println!("{} units", units.num_rows());
//! for part in reader.values(&reader.value_keys(None, Some(&["unit"]))?, PART_SIZE)? {
//!     println!("{} time series", part?.series.num_rows());
//! }
//! // For what the functions leave out:
//! let located = reader.query(
//!     "SELECT entity FROM entity_details WHERE class = ? AND lat IS NOT NULL",
//!     &[QueryValue::Text("unit".into())],
//! )?;
//! println!("{} on the map", located.num_rows());
//! # Ok(())
//! # }
//! ```
//!
//! What a caller must know:
//! - **While a reader is open, every other nodal-db call of this program on
//!   the same file** (a write, a read, a second reader) fails with
//!   [`DbError::Busy`] after its usual wait (1.9 s). Do not open the file
//!   in any other way in the same program meanwhile (another library, a copy,
//!   a hash, a look at its first bytes): on Linux, closing it there ends this
//!   program's lock on the file, and another program could write under the
//!   reader. The calls of the reader then fail with [`DbError::FileChanged`].
//! - A reader belongs to the process that opened it. After a `fork`, the
//!   child cannot use it and opens its own; the parent's stays as it was.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use duckdb::arrow::datatypes::SchemaRef;
use duckdb::arrow::record_batch::RecordBatch;
use duckdb::types::{ToSql, ToSqlOutput, Value};
use duckdb::Statement;

use crate::compaction::{is_current_schema_version, SCHEMA_VERSION};
use crate::conn::{assert_min_version, has_commit_table, head_on, require_db_file, utf8_path};
use crate::error::{DbError, NotNodalDb, SchemaRemedy};
use crate::read_surface::{
    check_on, drop_overlay, install_overlay_as, is_one_query, SurfaceObject, SurfaceStatus,
};
use crate::reader::{Call, Control, Session};

mod functions;
mod tables;
mod values;
pub use functions::Structure;
pub use values::{ValuePart, Values, PART_SIZE};

/// DuckDB starts every thread it is told to, whatever the machine has.
const MAX_THREADS: u64 = 1024;

/// How a [`Reader`] opens the file and how much it may take.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReaderOptions {
    /// How long to wait for a file that is in use: a try every 50 ms, then
    /// [`DbError::Busy`]. Zero tries once. Default 2 s.
    pub wait: Duration,
    /// How long the reader may hold the file, from its opening to its close,
    /// the caller's pauses included. When it ends, the running query is
    /// stopped and the file is released, also when no call runs; every later
    /// call fails with [`DbError::TimeLimit`]. `None` is no limit: the
    /// caller then answers for it that the file is released. Default 600 s.
    pub time_limit: Option<Duration>,
    /// DuckDB's threads (1 to 1024). Default 1, which is as fast for the
    /// reads of a model.
    pub threads: u64,
    /// DuckDB's `memory_limit`, in its own words (`"4GiB"`); `None` is the
    /// process's ([`crate::conn::set_resource_limits`]) or DuckDB's own. A
    /// reader never spills to disk: a query that needs more fails with
    /// [`DbError::OutOfMemory`].
    pub memory_limit: Option<String>,
}

impl Default for ReaderOptions {
    fn default() -> Self {
        Self {
            wait: Duration::from_secs(2),
            time_limit: Some(Duration::from_secs(600)),
            threads: 1,
            memory_limit: None,
        }
    }
}

/// Stops a [`Reader`] from any thread. Cheap to clone; outliving the reader
/// does no harm.
#[derive(Clone)]
pub struct InterruptHandle(Arc<Control>);

impl InterruptHandle {
    /// Stop the reader for good: its opening, the running call and all later
    /// ones fail with [`DbError::Interrupted`], and the file is released as
    /// soon as the running query has ended (DuckDB looks for the interrupt
    /// many times a second). Returns at once. On a reader that has ended
    /// already, nothing happens.
    pub fn interrupt(&self) {
        self.0.interrupt();
    }
}

/// A [`Reader`] about to be opened: gives the [`InterruptHandle`] that can
/// stop the wait for a busy file too. [`Reader::open`] is the short form.
pub struct ReaderOpening {
    control: Arc<Control>,
    path: PathBuf,
    options: ReaderOptions,
}

impl ReaderOpening {
    /// Nothing is checked or opened yet.
    pub fn new(path: &Path, options: ReaderOptions) -> Self {
        Self {
            control: Control::new(path, options.time_limit),
            path: path.to_path_buf(),
            options,
        }
    }

    /// The handle that stops the opening and then the reader.
    pub fn interrupt_handle(&self) -> InterruptHandle {
        InterruptHandle(self.control.clone())
    }

    /// Open the file and check it (see [`Reader::open`]).
    pub fn open(self) -> Result<Reader, DbError> {
        let Self {
            control,
            path,
            options,
        } = self;
        if !(1..=MAX_THREADS).contains(&options.threads) {
            return Err(DbError::Api(format!(
                "threads must be from 1 to {MAX_THREADS}, not {}",
                options.threads
            )));
        }
        if options.time_limit == Some(Duration::ZERO) {
            return Err(DbError::Api(
                "time_limit must be longer than 0 (or none for no limit)".into(),
            ));
        }
        let name = utf8_path(&path)?;
        // The `?` of Windows' long form of a path is no part of a name.
        let long = name.strip_prefix(r"\\?\").filter(|_| cfg!(windows));
        if long.unwrap_or(name).contains('?') {
            return Err(DbError::Api(format!(
                "the database path {:?} contains a '?', which DuckDB cannot open; rename it",
                path.display().to_string()
            )));
        }
        require_db_file(&path)?;
        let session = Session::open(
            control,
            options.wait,
            options.threads,
            options.memory_limit.as_deref(),
        )?;
        // On an error the session drops, which closes the file.
        let state = session.call(|call| FileState::check(call, &path))?;
        Ok(Reader {
            session,
            path,
            state,
            copies: Mutex::default(),
        })
    }
}

/// What a reader knows about its file from the opening on.
struct FileState {
    schema_version: String,
    head_commit: i64,
    properties: Vec<(String, String)>,
}

impl FileState {
    /// Is this a nodal-db file of this build's schema? Then what it says of
    /// itself.
    fn check(call: &Call<'_>, path: &Path) -> Result<Self, DbError> {
        let conn = call.conn;
        assert_min_version(conn)?;
        let version = crate::property::schema_version_any(conn);
        // Listed only when the version is not there.
        if !matches!(version, Ok(Some(_))) && !has_commit_table(conn) {
            return Err(DbError::NotNodalDb {
                path: path.to_path_buf(),
                reason: NotNodalDb::NoTables,
            });
        }
        let schema_version = version?.unwrap_or_default();
        if !is_current_schema_version(&schema_version) {
            return Err(schema_mismatch(path, schema_version));
        }
        tables::check(conn)?;
        Ok(Self {
            head_commit: head_on(conn)?,
            properties: crate::property::read_all(conn)?
                .into_iter()
                .map(|(key, value, _owner)| (key, value))
                .collect(),
            schema_version,
        })
    }
}

fn schema_mismatch(path: &Path, found: String) -> DbError {
    let remedy = match SchemaRemedy::of(&found) {
        SchemaRemedy::Recreate => {
            "the file is older: re-create it (init + import) with this nodal-db"
        }
        SchemaRemedy::Update => "the file is newer: update nodal-db",
    };
    DbError::SchemaMismatch {
        message: format!(
            "{} has database schema version {found:?}, this nodal-db reads \
             \"{SCHEMA_VERSION}\"; {remedy}",
            path.display()
        ),
        found,
        expected: SCHEMA_VERSION.to_string(),
    }
}

/// One read-only connection on which a model is read (module docs). Calls
/// from several threads run one after another. Dropping it closes it.
///
/// The reading functions are methods of this type. Each runs its queries in
/// one `Session::call` and returns [`Table`]s.
pub struct Reader {
    session: Session,
    path: PathBuf,
    state: FileState,
    copies: Mutex<Copies>,
}

/// Which views and macros of this build the connection has.
#[derive(Default)]
struct Copies {
    /// All of them: the file's own, or temporary copies over them.
    whole: bool,
    /// Temporary copies of what the activation rule needs.
    activation: Vec<&'static SurfaceObject>,
}

/// The macros that [`Reader::entities`] and [`Reader::value_keys`] call.
const ACTIVATION: &[&str] = &["entity_activation_resolved_in", "entity_inactive_in"];

impl Reader {
    /// Open `path`, waiting [`ReaderOptions::wait`] while it is in use.
    ///
    /// Fails with [`DbError::Busy`]; for a file that cannot be read with
    /// [`DbError::NoPermission`], [`DbError::NotNodalDb`],
    /// [`DbError::NewerDuckdb`], [`DbError::UnreplayableWal`] (a `.wal`
    /// beside it that belongs to another file) or [`DbError::Damaged`]; with
    /// [`DbError::SchemaMismatch`] for another schema version
    /// ([`SchemaRemedy::of`] says what helps); and with [`DbError::Api`] for
    /// a missing file or an option that makes no sense. A file whose columns
    /// have other types than the schema's is
    /// [`crate::error::InconsistentWhat::ColumnTypes`]. The changes in a
    /// `.wal` that a stopped program left are read; neither file is altered.
    pub fn open(path: &Path, options: ReaderOptions) -> Result<Self, DbError> {
        ReaderOpening::new(path, options).open()
    }

    /// The path the reader was opened with.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The file's `schema_version`, which is this build's
    /// ([`SCHEMA_VERSION`]).
    pub fn schema_version(&self) -> &str {
        &self.state.schema_version
    }

    /// The newest commit id (0 on an empty log). Give it to
    /// [`crate::types::WriteOptions::expect_commit`] to write only if nobody
    /// has committed since this read.
    pub fn head_commit(&self) -> i64 {
        self.state.head_commit
    }

    /// The file's current database properties, `(key, value)` by key.
    pub fn properties(&self) -> &[(String, String)] {
        &self.state.properties
    }

    /// The handle that stops this reader from another thread.
    pub fn interrupt_handle(&self) -> InterruptHandle {
        InterruptHandle(self.session.control().clone())
    }

    /// Release the file, once the running call has ended. May be repeated.
    /// Later calls fail with [`DbError::Api`].
    pub fn close(&self) {
        self.session.close();
    }

    /// Make sure, once per reader, that the connection has this build's
    /// whole read surface: the file's own when it is this build's, temporary
    /// copies over it when it is older, newer or changed. The copies cost a
    /// few tenths of a second, which is why only the calls that may need any
    /// view at all ask for them, and only on such a file.
    fn use_own_surface(&self, call: &Call<'_>) -> Result<(), DbError> {
        let mut copies = self.copies();
        if !copies.whole {
            if check_on(call.conn)?.status != SurfaceStatus::Current {
                // A copy that is there already would be in the way.
                drop_overlay(call.conn, &copies.activation)?;
                copies.activation.clear();
                install_overlay_as(call.conn, None, &of_the_file(call))?;
                copies.activation = crate::read_surface::surface().closure(ACTIVATION);
            }
            copies.whole = true;
        }
        Ok(())
    }

    /// Make sure, once per reader, that the connection has temporary copies
    /// of this build's activation macros (some 15 ms). Not the file's own,
    /// whatever version it says it has: a reading function gives the same
    /// answer on every file.
    fn use_activation(&self, call: &Call<'_>) -> Result<(), DbError> {
        let mut copies = self.copies();
        if copies.activation.is_empty() {
            copies.activation =
                install_overlay_as(call.conn, Some(ACTIVATION), &of_the_file(call))?;
        }
        Ok(())
    }

    /// Never waited for: the calls run one after another.
    fn copies(&self) -> MutexGuard<'_, Copies> {
        self.copies.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Run one SQL query in the reader's state, with `values` for its `?`
    /// in order. For what the reading functions leave out: it reads this
    /// build's views and macros, under the rules of the read surface. On a
    /// file with another read surface than this build's, the first query
    /// costs a few tenths of a second more.
    ///
    /// One query only. Anything else (several statements, `SET`, `USE`,
    /// `CREATE TEMP …`) is refused with [`DbError::Api`], as it would change
    /// the state that the reader's other calls read. So is a mistake in the
    /// query, and a number of `values` that is not that of its `?`.
    pub fn query(&self, sql: &str, values: &[QueryValue]) -> Result<Table, DbError> {
        if !is_one_query(sql) {
            return Err(DbError::Api(
                "a reader's query takes one SQL query (SELECT, WITH, FROM, VALUES, DESCRIBE, \
                 …) and no other statement"
                    .into(),
            ));
        }
        self.session.call(|call| {
            self.use_own_surface(call)?;
            let params = duckdb::params_from_iter(values);
            let run = || take_all(call, call.conn.prepare(sql)?, params);
            run().map_err(mistake_in_query)
        })
    }
}

/// The error of a caller's query: a mistake in its text or in the number of
/// its values is the caller's ([`DbError::Api`]), anything else stays.
fn mistake_in_query(e: DbError) -> DbError {
    let DbError::Duckdb(cause) = &e else { return e };
    let text = cause.to_string();
    let in_text = ["Parser Error", "Binder Error", "Catalog Error"];
    if matches!(cause, duckdb::Error::InvalidParameterCount(..))
        || in_text.iter().any(|kind| text.starts_with(kind))
    {
        return DbError::Api(format!("the query cannot run: {text}"));
    }
    e
}

/// The change of a view or macro of this build that [`prepare`] makes of a
/// query.
fn of_the_file<'a>(call: &'a Call<'_>) -> impl Fn(String) -> String + 'a {
    |sql| tables::qualified(&sql, call.database)
}

/// Prepare a query of the reading functions: the base tables in it are those
/// of the file, whatever the connection has beside them.
fn prepare<'a>(call: &Call<'a>, sql: &str) -> Result<Statement<'a>, DbError> {
    let sql = tables::qualified(sql, call.database);
    Ok(call.conn.prepare(&sql)?)
}

/// Run one query of the reading functions and take its whole result.
fn run(call: &Call<'_>, sql: &str, params: impl duckdb::Params) -> Result<Table, DbError> {
    take_all(call, prepare(call, sql)?, params)
}

fn take_all(
    call: &Call<'_>,
    mut stmt: Statement<'_>,
    params: impl duckdb::Params,
) -> Result<Table, DbError> {
    let arrow = stmt.query_arrow(params)?;
    let schema = arrow.get_schema();
    let mut batches = Vec::new();
    for batch in arrow {
        // The conversion to Arrow is not DuckDB's to interrupt.
        call.check()?;
        batches.push(batch);
    }
    Ok(Table { schema, batches })
}

/// A value for a `?` of [`Reader::query`].
#[derive(Clone, Debug, PartialEq)]
pub enum QueryValue {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Text(String),
}

impl ToSql for QueryValue {
    fn to_sql(&self) -> duckdb::Result<ToSqlOutput<'_>> {
        Ok(match self {
            Self::Null => ToSqlOutput::Owned(Value::Null),
            Self::Bool(v) => ToSqlOutput::from(*v),
            Self::Int(v) => ToSqlOutput::from(*v),
            Self::Float(v) => ToSqlOutput::from(*v),
            Self::Text(v) => ToSqlOutput::from(v.as_str()),
        })
    }
}

/// One table of a read, as Arrow batches. `schema` holds for an empty table
/// too.
#[derive(Clone, Debug)]
pub struct Table {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
}

impl Table {
    /// The rows of all batches.
    pub fn num_rows(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Should a temporary table with the name of a base table ever get on the
    /// connection, the reading functions still read the file.
    #[test]
    fn a_temporary_table_does_not_take_the_place_of_one_of_the_file() {
        let dir = tempfile::tempdir().unwrap();
        // A name that SQL needs in quotes; Windows has none with `"`.
        let db = dir.path().join(if cfg!(windows) {
            "a 'b' ä.duckdb"
        } else {
            "a \"b\".duckdb"
        });
        let changes = ["a", "b"].map(|name| crate::types::StructuralChange::CreateScenario {
            name: name.into(),
            description: None,
        });
        crate::schema_init::init_schema_with_default(&db, Some("Base")).unwrap();
        let changes = crate::api::ChangeSet {
            structural: changes.into(),
            ..Default::default()
        };
        crate::api::commit(&db, changes, "me", "", Default::default()).unwrap();
        let r = Reader::open(&db, ReaderOptions::default()).unwrap();
        let counts = || {
            let s = r.structure().unwrap();
            r.entities(Some("a"), None).unwrap();
            r.value_keys(Some("a"), None).unwrap();
            s.tables().map(|(_, t)| t.num_rows())
        };
        let before = counts();
        assert!(before.contains(&2));
        let shadow = |call: &Call<'_>| {
            for table in tables::names() {
                let sql = format!("CREATE TEMP TABLE {table} AS SELECT 1 AS wrong");
                call.conn.execute_batch(&sql)?;
            }
            Ok(())
        };
        r.session.call(shadow).unwrap();
        assert_eq!(counts(), before);
    }
}
