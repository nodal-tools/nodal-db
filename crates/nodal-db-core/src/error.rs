//! The core's error type: [`DbError`], returned by every fallible public
//! function (connections, schema application, canonicalization, the write
//! path, reads, templates, maintenance).
//!
//! The pure `canon` / `encoding` modules keep their own errors; those fold in
//! here via `#[from]`, so every call returns a single `DbError`.

use crate::encoding::EncodeError;
use crate::types::{ObjectKind, StructuralKind};
use crate::MINIMUM_DUCKDB;
use std::path::PathBuf;
use std::time::Duration;

/// The one error type of the core: every fallible public function returns
/// it. Match on the variant to tell retryable states ([`DbError::Busy`],
/// [`DbError::Conflict`], [`DbError::Stale`]) and typed refusals from
/// plain errors.
#[derive(Debug, thiserror::Error)]
pub enum DbError {
    /// The RW (or RO) lock could not be acquired within the bounded-backoff
    /// budget: another connection holds the file. Because an idle read-only
    /// handle starves every commit, this is a first-class, user-visible
    /// (and retryable) state, never a stack trace.
    ///
    /// `holder` says who: another program, or this one, which has a
    /// [`crate::model_read::Reader`] open on the file (retrying helps only
    /// once that reader is closed). `waited` is the time spent waiting.
    #[error("{}", busy_message(*attempts, path, *waited, *holder))]
    Busy {
        attempts: u32,
        path: PathBuf,
        waited: Duration,
        holder: BusyHolder,
    },

    /// The bundled DuckDB is older than the line the schema semantics were
    /// verified on (mirrors `build.py`'s version gate).
    #[error("bundled DuckDB {found} < required {}.{} (schema verified on 2.0.x)",
            MINIMUM_DUCKDB.0, MINIMUM_DUCKDB.1)]
    VersionTooOld { found: String },

    /// The schema directory could not be read (Q4: dir-read for now).
    #[error("schema directory unusable ({path}): {source}")]
    SchemaDir {
        path: String,
        source: std::io::Error,
    },

    /// An `axis` row carried a `kind` the reconstruction does not know.
    #[error("axis id {id}: unknown kind {kind:?} in DB row")]
    UnknownAxisKind { id: i64, kind: String },

    /// A materialized axis reached the write boundary with an empty or
    /// mismatched child list: its declared
    /// `length` must equal the number of coordinate/position child rows, and
    /// must be non-zero. A release-mode check so a malformed axis can never be
    /// persisted (the debug-only `encode_axis` assert is not enough).
    ///
    /// The same guard refuses an axis whose text is not what canon produces
    /// (`problem` says which): a label or tag that is not in NFC,
    /// or a label axis that holds one label twice. Canon never builds
    /// either; a path that bypassed it would store labels whose bytes
    /// depend on write order.
    #[error("{}", malformed_axis_message(kind, *length, *children, problem.as_deref()))]
    MalformedAxis {
        kind: &'static str,
        length: i32,
        children: usize,
        problem: Option<String>,
    },

    /// The history write protocol exhausted its bounded conflict-retry budget:
    /// a concurrent writer kept winning the write-write race on the same key
    /// (DuckDB `TransactionException: Conflict …`). Surfaced to the user, never
    /// a stack trace.
    #[error("write conflict: transaction still lost the race after {attempts} retries")]
    Conflict { attempts: u32 },

    /// The caller's base-version precondition failed: the write was made
    /// with `expect_commit = Some(expected)` (`WriteOptions` /
    /// `conn::TxnOptions`, or the template's `ApplyOptions`), but the
    /// database's head commit is `found`. Checked inside the write
    /// transaction, before the commit row, so nothing was written. Its own
    /// variant so callers can match it structurally: it is neither a
    /// `Conflict` (never retried) nor an `Api` contract error.
    #[error(
        "stale: the database is at commit {found}, expected {expected} \
         — reload and re-apply"
    )]
    Stale { expected: i64, found: i64 },

    /// The database file's `schema_version` is `found`, not this build's
    /// `expected` ([`crate::compaction::SCHEMA_VERSION`]): the file was made
    /// by another nodal-db schema version. Raised by every write cycle
    /// (`conn::with_write_txn` and everything built on it: saves, imports,
    /// structural commits, deletes, verbs), which refuses such a file before
    /// it writes anything, and by the compaction, extract, erase and
    /// read-surface refresh pre-checks. Its own variant so callers
    /// can match it structurally instead of the text; never retried. The
    /// remedy is to re-create the database with this build (init + import)
    /// or to use a build matching the file. `message` is the full text,
    /// worded per operation.
    #[error("{message}")]
    SchemaMismatch {
        found: String,
        expected: String,
        message: String,
    },

    /// A read through the core needed a view or macro that the database
    /// file's read surface lacks, because the file's surface is older than
    /// this build's (`found`: its `nodal_read_surface()` version, `None` when
    /// the file predates versioning; `expected`: this build's). Raised instead
    /// of DuckDB's raw "does not exist" Catalog error by `conn::with_read`;
    /// the core's own named reads and `conn::with_read_retrying` read through
    /// temporary copies of this build's objects instead. The remedy is
    /// `nodal-db maintain refresh-views FILE` (`read_surface::refresh_read_surface`)
    /// or any write with this build, which refreshes the file. Its own
    /// variant, mirroring `SchemaMismatch`; never retried.
    #[error("{message}")]
    ReadSurfaceStale {
        found: Option<String>,
        expected: String,
        message: String,
    },

    /// Compaction refused a database whose leftover `<db>.wal` (a writer
    /// crashed after committing) could not be folded into the file: DuckDB
    /// could not replay it (a foreign WAL, an older generation of this
    /// file's WAL, an unreadable header) or the read-write open and
    /// `CHECKPOINT` of the original failed (a read-only file, a WAL held
    /// open on Windows). Nothing was changed and the WAL is never deleted:
    /// a person decides whether its content matters. Not retryable as is;
    /// move the WAL aside, then compact. `cause` is DuckDB's or the core's
    /// reason.
    ///
    /// A [`crate::model_read::Reader`] raises it too, for a WAL that DuckDB
    /// cannot replay when it opens the file; `operation` says which of the
    /// two it was.
    #[error("{}", unreplayable_wal_message(wal, cause, *operation))]
    UnreplayableWal {
        wal: PathBuf,
        cause: String,
        operation: WalOperation,
    },

    /// A [`crate::model_read::Reader`] was asked to open a file that is not
    /// a nodal-db database; `reason` says what it is instead.
    #[error("{}", not_nodal_db_message(path, *reason))]
    NotNodalDb { path: PathBuf, reason: NotNodalDb },

    /// A file in a storage format of a newer DuckDB than the bundled one
    /// (a reader's opening). Use a newer nodal-db.
    #[error(
        "{} was written by a newer DuckDB than this nodal-db's; use a newer nodal-db ({cause})",
        path.display()
    )]
    NewerDuckdb { path: PathBuf, cause: String },

    /// DuckDB cannot read the file's content (cut short, overwritten, a
    /// checksum that does not match), at a reader's opening or in one of its
    /// queries. `cause` is DuckDB's text.
    #[error("{} is damaged: {cause}", path.display())]
    Damaged { path: PathBuf, cause: String },

    /// This user may not read `path`: the database file, or its `.wal`
    /// (a reader's opening).
    #[error("no permission to read {}: {cause}", path.display())]
    NoPermission { path: PathBuf, cause: String },

    /// A reader's query needed more memory than its `memory_limit`. A reader
    /// never spills to disk. The reader stays open.
    #[error("out of memory while reading {}: {cause}", path.display())]
    OutOfMemory { path: PathBuf, cause: String },

    /// The reader's time limit ended: it stopped the running query and
    /// released the file. Final; open a new reader.
    #[error(
        "the time limit of {} s ended: the reader of {} has released the file; \
         open a new one (with a longer time limit, if it needs one)",
        limit.as_secs_f64(),
        path.display()
    )]
    TimeLimit { path: PathBuf, limit: Duration },

    /// The reader was interrupted ([`crate::model_read::InterruptHandle`]).
    /// Final; open a new reader. `limit` is the time limit it had.
    #[error("the reader of {} was interrupted", path.display())]
    Interrupted {
        path: PathBuf,
        limit: Option<Duration>,
    },

    /// The database file, or its `.wal`, was written, replaced or removed
    /// while a [`crate::model_read::Reader`] was open on it, so what the call
    /// has read may be of two states and is not given. Final; open a new
    /// reader.
    ///
    /// Nobody can write the file under an open reader, unless this program has
    /// itself opened the file another way and closed it again: on Linux that
    /// ends the reader's lock. A new time of modification (`touch`), other
    /// permissions or another owner count as a change, as a write or a copy over
    /// the file can look the same. A new or removed hard link does not.
    #[error(
        "{} was changed while its reader was open, so what was read is not valid; open a new \
         reader, and do not open the file in any other way meanwhile (no copy, no hash)",
        path.display()
    )]
    FileChanged { path: PathBuf },

    /// A reading function of a reader was asked for a scenario, class or value
    /// key that the file does not have. `name` is the name as given; for a key,
    /// `class.entity / parameter / alternative`, with `#id` for what is missing.
    #[error("the database has no {} {name:?}", kind.tag())]
    UnknownName { kind: UnknownKind, name: String },

    /// The file holds something that no nodal-db write leaves, found by a
    /// reading function of a [`crate::model_read::Reader`]: it was changed by
    /// other means. The function gives no table rather than a wrong one; the
    /// reader stays open.
    ///
    /// `problems` has everything of this sort (`what`) that the call found,
    /// each with its facts.
    #[error("{}", inconsistent_message(*what, problems))]
    Inconsistent {
        what: InconsistentWhat,
        problems: Vec<Problem>,
    },

    /// The database file defines a macro (`kind`: "macro" or "table
    /// macro") named like a DuckDB built-in function in its `main` schema
    /// (`schema`, always "main" today), where DuckDB resolves it before the
    /// built-in on every connection: e.g. a `CREATE MACRO lower(x) AS …`
    /// run with direct SQL would silently replace the name fold (engine
    /// rule 8). Raised by every core open of such a file, before any core
    /// SQL runs, so nothing was read or written now. Not retryable as is:
    /// drop the macro with direct SQL (the message gives the statement).
    /// Anything another client wrote while the macro existed may have left
    /// duplicate names or name-index keys that do not match their rows
    /// (the macro computed them; the drop does not recompute them);
    /// compaction rebuilds every index and fails loudly on a duplicate, so
    /// compact the file after the drop. Its own variant so callers can
    /// match it structurally.
    #[error(
        "the database file defines a {kind} `{name}` in its `{schema}` schema, which \
         shadows DuckDB's built-in function of that name for every query on the file \
         (nodal-db's name folding included); nodal-db refuses the file until it is \
         dropped ({}) or moved to another schema. Anything written to the file while \
         it existed may have left duplicate names or name-index keys that do not \
         match their rows: after the drop, compact the file (nodal-db maintain \
         compact), which fails loudly on such a duplicate",
        drop_macro_sql(kind, schema, name)
    )]
    ShadowedBuiltin {
        name: String,
        schema: String,
        kind: String,
    },

    /// A caller-contract error of the public API: a batch it cannot
    /// interpret (wrong column count, a non-string entity column, an
    /// unsupported Arrow type), an empty user, an empty change set, an
    /// unknown or invalid name, a refused combination of items, and the
    /// other refusals that have no typed variant of their own. Never a
    /// stack trace. The message carries its own context (segment ordinal and
    /// class:parameter where known) — no entry-point prefix is added here, so
    /// wrapped errors are never double-prefixed.
    #[error("{0}")]
    Api(String),

    /// A value write in a call also carries an object delete whose cascade covers it — the
    /// cascade closes only rows older than the commit, so under the long
    /// cell diff it would close the unchanged old cells and keep the
    /// changed ones the write just inserted, a partial value under a
    /// closed object. Raised by both the up-front pure-name check
    /// (`api::reject_write_and_object_delete`, `resolved: None`) and its
    /// in-transaction repeat on resolved ids
    /// (`object_delete::written_value_covered`, `resolved` names the
    /// covered write's `(entity_id, parameter_definition_id,
    /// alternative_id)`). A typed variant so a caller can match the refusal
    /// structurally and name the covering object delete, instead of
    /// matching `message`. Boxed (clippy::result_large_err): the
    /// details would otherwise bloat every `Result<_, DbError>` in the
    /// crate, not just this refusal's own callers.
    #[error("{}", .0.message)]
    CoveredWrite(Box<CoveredWriteDetails>),

    /// A call writes a value and also deletes it by the
    /// same key. Deletes run after the writes, so the delete would close
    /// the row the write just inserted when the write changed the value,
    /// but succeed (as a no-op) when it did not — the outcome would depend
    /// on the content, so the call is refused up front whatever it is.
    /// Raised by both the up-front pure-name check
    /// (`api::reject_write_and_delete`, `resolved: None`) and the
    /// resolved-id repeat inside `apply_deletes` (`resolved` names the
    /// same key's `(entity_id, parameter_definition_id, alternative_id)`).
    /// The typed twin of [`DbError::CoveredWrite`]; `message` carries no
    /// ids. Boxed for the same reason as `CoveredWrite`.
    #[error("{}", .0.message)]
    WriteAndDeleteSameKey(Box<WriteAndDeleteSameKeyDetails>),

    /// A clear (`ChangeSet::clears`, `api::clear_values`) names a class,
    /// parameter, alternative or entity that does not exist. A clear never
    /// creates anything: it states "no value here" about an existing
    /// parameter of an existing entity, in an existing alternative (one the
    /// same call's structural changes create counts). Nothing was written;
    /// the transaction rolls back. Boxed like [`DbError::CoveredWrite`].
    #[error("{}", .0.message)]
    ClearUnknownReferent(Box<ClearUnknownReferentDetails>),

    /// A call clears a value and also writes it (a segment) or deletes it
    /// (a value delete) by the same key: the two statements contradict each
    /// other, so the call is refused before anything is written, under
    /// either `CoveredWrites` policy. Raised by the up-front name check
    /// (`resolved: None`) and by the resolved-id repeat (`resolved` names
    /// the key's `(entity_id, parameter_definition_id, alternative_id)`).
    /// The clears' counterpart of [`DbError::WriteAndDeleteSameKey`]; a
    /// clear covered by an object delete is [`DbError::CoveredWrite`].
    /// Boxed like [`DbError::CoveredWrite`].
    #[error("{}", .0.message)]
    ClearConflict(Box<ClearConflictDetails>),

    /// A `commit` call renamed classes or parameters of a
    /// template-stamped database (metadata `template_name` present)
    /// without `allow_on_template` on the item. The core cannot tell which classes and parameters the template
    /// declares, so every rename that changes a class or parameter's folded
    /// name (case-only renames and description-only revisions are exempt),
    /// of an object that existed before the call, is refused by default: a
    /// renamed declared object blocks the next apply of a changed template
    /// until it is renamed back or the template ships a rename hint.
    /// `renames` lists every such item of the call, so a client can ask its
    /// user once and resend the allowed items with `allow_on_template:
    /// true`. Checked after the call's structural changes ran, before any
    /// value write; the transaction rolls back, so nothing was written.
    /// Boxed like [`DbError::CoveredWrite`].
    #[error("{}", .0.message)]
    TemplateStampedRename(Box<TemplateStampedRenameDetails>),

    /// A purge's vocabulary request (`Classes`, `Parameters`, `ValueLists`)
    /// would close classes, parameters or value lists that existed before
    /// the call, on a template-stamped database (metadata `template_name`
    /// present), without `allow_on_template`. The
    /// core cannot tell declared from local vocabulary, so every such
    /// request is refused; `requests` lists each one with what it would
    /// close, so a client can ask once and resend with the flag. Requests
    /// that close only objects the same call created pass, and data scopes
    /// (values, entities, seeds included) need no flag. Checked after the
    /// purge's names resolved and before its outside-scope check; the
    /// transaction rolls back, so nothing was written. Boxed like
    /// [`DbError::CoveredWrite`].
    #[error("{}", .0.message)]
    TemplateStampedPurge(Box<TemplateStampedPurgeDetails>),

    /// A value write whose batch instantiates none of its parameter's
    /// declared member types: for
    /// example a string batch for a parameter declared float only, or an
    /// indexed batch whose dimension names or kinds no member declares.
    /// The write path never widens a declared type set, so nothing was
    /// written (the transaction rolls back). One segment may carry batches
    /// of several value types — each group of batches with the same column
    /// types binds to its own member — and the check runs per group:
    /// `entity` is the first entity of the refused group (in the caller's
    /// row order) and `entity_count` the entities that group carries.
    /// Its own variant (editor request, mixed value types in one commit) so
    /// a caller can match the refusal structurally. Boxed like
    /// [`DbError::CoveredWrite`].
    #[error("{}", .0.message)]
    UndeclaredValueType(Box<UndeclaredValueTypeDetails>),

    /// A save gave a new version to values that carry metadata links
    /// without a keep / set / clear statement for them (a statement per
    /// save, per target or per value of the metadata channel; the CLI's
    /// `--value-metadata`; the skin's `value_metadata=`). The whole call is
    /// rolled back. `count` values were unstated; `sample` names up to ten
    /// as `class.entity / parameter / alternative`.
    #[error("{message}")]
    ValueMetadataUnstated {
        count: usize,
        sample: Vec<String>,
        message: String,
    },

    /// The save would leave entities without relevance support
    /// (specs/membership_roles §5): an entity of a class with a relevance
    /// rule whose elements at the rule's positions match no current entity
    /// of any of the rule's sources, after every channel of the save ran
    /// (the check runs once, at the end). `violations` lists every such
    /// entity, with why it was checked ([`crate::types::ViolationCause`]);
    /// the message names the first 20. The whole save is rolled back.
    /// Delete the dependents in the same save, or create their support.
    #[error("{message}")]
    RelevanceViolation {
        violations: Vec<crate::types::RelevanceViolation>,
        message: String,
    },

    /// A writer-internal invariant failed before any data reached DuckDB —
    /// e.g. the columnar-insert length check (a bound list shorter or longer
    /// than its chunk would be NULL-padded silently by the zip-unnest). Never
    /// a caller error: it signals a core bug, and the transaction is rolled
    /// back like any other failure.
    #[error("internal writer invariant violated: {0}")]
    Internal(String),

    #[error(transparent)]
    Duckdb(#[from] duckdb::Error),

    #[error(transparent)]
    Encode(#[from] EncodeError),

    /// A canonicalization-pipeline error surfaced through the write path.
    #[error(transparent)]
    Canon(#[from] crate::canon::CanonError),

    /// An Arrow compute/project error while slicing the write batch per entity.
    #[error(transparent)]
    Arrow(#[from] duckdb::arrow::error::ArrowError),
}

/// Who holds a busy file ([`DbError::Busy`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BusyHolder {
    /// Another program.
    OtherProgram,
    /// This program: a [`crate::model_read::Reader`] is open on the file, or
    /// (for a reader that waits to open) another call of this program runs.
    ThisProgram,
}

impl BusyHolder {
    /// `"other_program"` or `"this_program"`.
    pub fn tag(self) -> &'static str {
        match self {
            Self::OtherProgram => "other_program",
            Self::ThisProgram => "this_program",
        }
    }
}

/// What a [`DbError::UnreplayableWal`] stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WalOperation {
    /// Compaction, which folds the WAL into the file first.
    Compact,
    /// Opening a [`crate::model_read::Reader`].
    Read,
}

/// Why a file is no nodal-db database ([`DbError::NotNodalDb`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotNodalDb {
    /// Not a DuckDB file at all (an empty file included).
    NotDuckdb,
    /// A DuckDB file without nodal-db's tables.
    NoTables,
}

impl NotNodalDb {
    /// `"not_duckdb"` or `"no_tables"`.
    pub fn tag(self) -> &'static str {
        match self {
            Self::NotDuckdb => "not_duckdb",
            Self::NoTables => "no_tables",
        }
    }
}

/// What a [`DbError::UnknownName`] was to name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnknownKind {
    Scenario,
    Class,
    /// A `(parameter, entity, alternative)` without a value.
    Key,
}

impl UnknownKind {
    /// `"scenario"`, `"class"` or `"key"`.
    pub fn tag(self) -> &'static str {
        match self {
            Self::Scenario => "scenario",
            Self::Class => "class",
            Self::Key => "key",
        }
    }
}

/// What is wrong in a [`DbError::Inconsistent`] file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InconsistentWhat {
    /// A column that the reading functions need is missing or has another
    /// type than the schema gives it (found at the opening).
    ColumnTypes,
    /// A parameter, entity, dimension or class set names a class (or class
    /// set) that is not there.
    MissingClass,
    /// A parameter or list member names a value list that is not there.
    MissingValueList,
    /// A scenario names an alternative that is not there.
    MissingAlternative,
    /// Two entities of a class have the same name or the same elements.
    DuplicateEntity,
    /// An entity's elements are not those its class asks for.
    Elements,
    /// A value, default, type or activity whose parameter, entity (of the
    /// parameter's class) or alternative is not there.
    MissingOwner,
    /// Two values for one key, or two defaults for one parameter.
    TwoValues,
    /// A value whose content and keys do not fit together; [`BrokenReason`]
    /// says why.
    BrokenValue,
}

impl InconsistentWhat {
    pub const ALL: [Self; 9] = [
        Self::ColumnTypes,
        Self::MissingClass,
        Self::MissingValueList,
        Self::MissingAlternative,
        Self::DuplicateEntity,
        Self::Elements,
        Self::MissingOwner,
        Self::TwoValues,
        Self::BrokenValue,
    ];

    /// The word of the Python attribute `what`, such as `"missing_class"`.
    pub fn tag(self) -> &'static str {
        match self {
            Self::ColumnTypes => "column_types",
            Self::MissingClass => "missing_class",
            Self::MissingValueList => "missing_value_list",
            Self::MissingAlternative => "missing_alternative",
            Self::DuplicateEntity => "duplicate_entity",
            Self::Elements => "elements",
            Self::MissingOwner => "missing_owner",
            Self::TwoValues => "two_values",
            Self::BrokenValue => "broken_value",
        }
    }
}

/// An enum whose variants each have a word, the one that Python gives.
macro_rules! words {
    ($(#[$about:meta])* $name:ident { $($(#[$doc:meta])* $variant:ident = $word:literal,)* }) => {
        $(#[$about])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
        pub enum $name {
            $($(#[$doc])* #[doc = concat!("\n\nIts word: `\"", $word, "\"`.")] $variant,)*
        }

        impl $name {
            pub const ALL: &'static [Self] = &[$(Self::$variant),*];

            /// The word of the variant.
            pub fn tag(self) -> &'static str {
                match self {
                    $(Self::$variant => $word,)*
                }
            }
        }
    };
}

words! {
    /// What a [`Problem`] is a problem of.
    ProblemKind {
        /// A column of a table of the file. `name` says which and what is wrong.
        Column = "column",
        /// A parameter, whose class or value list is missing.
        Parameter = "parameter",
        /// A dimension of a class (`position`, from 1), whose class or class set is
        /// missing.
        Dimension = "dimension",
        /// A class set, of which a member is missing.
        ClassSet = "class_set",
        /// The members of a value list that is missing.
        ListMember = "list_member",
        /// The default value of a parameter.
        Default = "default",
        /// The declared types of a parameter.
        Type = "type",
        /// A scenario.
        Scenario = "scenario",
        /// An entity.
        Entity = "entity",
        /// What an alternative says about the activity of an entity.
        Activity = "activity",
        /// The value of a parameter for an entity in an alternative.
        Value = "value",
    }
}

words! {
    /// What can be missing ([`Problem::missing`]).
    MissingKind {
        Class = "class",
        ClassSet = "class_set",
        ValueList = "value_list",
        Parameter = "parameter",
        /// No entity of the parameter's class, for a value.
        Entity = "entity",
        Alternative = "alternative",
    }
}

words! {
    /// The form of a stored value, as in `value_keys`.
    ValueForm {
        Scalar = "scalar",
        Series = "series",
        Entries = "entries",
    }
}

words! {
    /// Why a value cannot be read ([`InconsistentWhat::BrokenValue`]); one
    /// reason, also where there are several.
    BrokenReason {
        /// Its axes do not follow one another from the first level on.
        Levels = "levels",
        /// An axis is not there.
        MissingAxis = "missing_axis",
        /// An axis is of a kind that nodal-db does not have.
        UnknownAxisKind = "unknown_axis_kind",
        /// An axis does not have one key for each of its places.
        AxisKeys = "axis_keys",
        /// An entry is at a place that its axes do not have.
        Position = "position",
        /// The lengths of the axes do not go with the number of numbers or
        /// entries.
        Length = "length",
        /// The content is of a kind (`value_kind`) that nodal-db does not have.
        UnknownKind = "unknown_kind",
        /// The content, or a part of it, is missing.
        NoContent = "no_content",
    }
}

impl BrokenReason {
    /// The reason in a message.
    fn text(self) -> &'static str {
        match self {
            Self::Levels => "a level has no axis",
            Self::MissingAxis => "an axis is missing",
            Self::UnknownAxisKind => "an axis is of an unknown kind",
            Self::AxisKeys => "an axis does not have its keys",
            Self::Position => "an entry is at a place without a key",
            Self::Length => "it does not have as many numbers as its keys ask for",
            Self::UnknownKind => "its content is of an unknown kind",
            Self::NoContent => "content is missing",
        }
    }
}

/// What is broken of a value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Broken {
    pub reason: BrokenReason,
    pub form: ValueForm,
    /// The stored `value_kind` of a scalar, known to nodal-db or not.
    pub value_kind: Option<String>,
}

/// One thing that is wrong in an inconsistent file ([`DbError::Inconsistent`]).
/// It has the names that belong to its kind, as far as the file has them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Problem {
    pub kind: ProblemKind,
    /// All of it in one text, for a message: `class.entity / parameter /
    /// alternative` for a value. What is missing stands as `#id`.
    pub name: String,
    /// The class of the parameter, dimension or entity. For a value, that of its
    /// parameter, or that of its entity if the parameter is missing.
    pub class: Option<String>,
    pub class_set: Option<String>,
    pub parameter: Option<String>,
    pub entity: Option<String>,
    pub alternative: Option<String>,
    pub scenario: Option<String>,
    /// The place of a dimension, from 1.
    pub position: Option<i32>,
    /// What is missing, with the id that the file names it by.
    pub missing: Vec<(MissingKind, i64)>,
    /// `(parameter_id, entity_id, alternative_id)` of a value.
    pub key: Option<(i64, i64, i64)>,
    /// For [`InconsistentWhat::BrokenValue`].
    pub broken: Option<Broken>,
}

impl Problem {
    /// One without facts beside its name.
    pub(crate) fn new(kind: ProblemKind, name: String) -> Self {
        Self {
            kind,
            name,
            class: None,
            class_set: None,
            parameter: None,
            entity: None,
            alternative: None,
            scenario: None,
            position: None,
            missing: vec![],
            key: None,
            broken: None,
        }
    }
}

/// What helps with a file of another schema version
/// ([`DbError::SchemaMismatch`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemaRemedy {
    /// The file is older: re-create it (init and import) with this build.
    Recreate,
    /// The file is newer: use a newer nodal-db.
    Update,
}

impl SchemaRemedy {
    /// The remedy for a file whose `schema_version` is `found`. The versions
    /// before 7 were texts such as `0.6-metadata`, which count as older, as
    /// does a missing one.
    pub fn of(found: &str) -> Self {
        match found.parse::<u32>() {
            Ok(v) if v > crate::compaction::SCHEMA_VERSION => Self::Update,
            _ => Self::Recreate,
        }
    }

    /// `"recreate"` or `"update"`.
    pub fn tag(self) -> &'static str {
        match self {
            Self::Recreate => "recreate",
            Self::Update => "update",
        }
    }
}

fn busy_message(
    attempts: u32,
    path: &std::path::Path,
    waited: Duration,
    holder: BusyHolder,
) -> String {
    match holder {
        BusyHolder::OtherProgram => format!(
            "database busy: could not acquire the lock after {attempts} attempts \
             (another read-only or read-write connection holds the file)"
        ),
        BusyHolder::ThisProgram => format!(
            "database busy: {} is in use by this program (an open reader, or another \
             call); close the reader first (waited {:.1} s)",
            path.display(),
            waited.as_secs_f64()
        ),
    }
}

fn unreplayable_wal_message(wal: &std::path::Path, cause: &str, operation: WalOperation) -> String {
    match operation {
        WalOperation::Compact => format!(
            "{} could not be replayed or removed: {cause}; move it aside to compact",
            wal.display()
        ),
        WalOperation::Read => format!(
            "{} cannot be applied to the database file, which is another or was changed \
             since: {cause}; move it aside to read the file without it",
            wal.display()
        ),
    }
}

fn inconsistent_message(what: InconsistentWhat, problems: &[Problem]) -> String {
    /// How many of them a message spells out.
    const SHOWN: usize = 10;
    let problem = match what {
        InconsistentWhat::ColumnTypes => "a column is missing or has another type",
        InconsistentWhat::MissingClass => "a class is missing that is needed by",
        InconsistentWhat::MissingValueList => "a value list is missing that is needed by",
        InconsistentWhat::MissingAlternative => "a scenario's alternative is missing",
        InconsistentWhat::DuplicateEntity => "two entities have the same name or elements",
        InconsistentWhat::Elements => "the elements are not those of the class",
        InconsistentWhat::MissingOwner => "the parameter, entity or alternative is missing of",
        InconsistentWhat::TwoValues => "there are two values for",
        InconsistentWhat::BrokenValue => "the keys and the content do not fit together in",
    };
    let more = match problems.len().saturating_sub(SHOWN) {
        0 => String::new(),
        n => format!(" and {n} more"),
    };
    let shown = problems.iter().take(SHOWN).map(|p| match &p.broken {
        Some(broken) => format!("{} ({})", p.name, broken.reason.text()),
        None => p.name.clone(),
    });
    format!(
        "the database is inconsistent, which no nodal-db write leaves: {problem}: {}{more}",
        shown.collect::<Vec<_>>().join(", ")
    )
}

fn not_nodal_db_message(path: &std::path::Path, reason: NotNodalDb) -> String {
    let what = match reason {
        NotNodalDb::NotDuckdb => "it is not a DuckDB file",
        NotNodalDb::NoTables => "it is a DuckDB file without nodal-db's tables",
    };
    format!("{} is not a nodal-db database: {what}", path.display())
}

/// [`DbError::CoveredWrite`]'s payload, boxed out of the enum so a
/// large struct variant does not grow every `Result<_, DbError>` in the
/// crate (clippy::result_large_err).
#[derive(Debug)]
pub struct CoveredWriteDetails {
    /// The covering object-delete key's 0-based index in the call.
    pub key_index: usize,
    /// The covering object delete's kind (entity, parameter, alternative,
    /// class, scenario).
    pub kind: ObjectKind,
    /// The covering object delete's target, as written: a name, or
    /// `(a, b, …)` for an element tuple.
    pub target: String,
    /// The covering object delete's class (`None` for `Alternative`/`Class`,
    /// which are addressed by a globally unique name).
    pub class: Option<String>,
    /// The covered write's resolved ids, when the in-transaction check
    /// found them; `None` from the up-front name check, which cannot see
    /// them.
    pub resolved: Option<(i64, i64, i64)>,
    pub message: String,
}

/// [`DbError::WriteAndDeleteSameKey`]'s payload, boxed for the same
/// reason as [`CoveredWriteDetails`].
#[derive(Debug)]
pub struct WriteAndDeleteSameKeyDetails {
    /// The delete key's 0-based index in the call's delete list.
    pub key_index: usize,
    pub class: String,
    pub parameter: String,
    pub alternative: String,
    pub entity: String,
    /// The resolved ids, when the resolved-id check found them; `None`
    /// from the up-front name check.
    pub resolved: Option<(i64, i64, i64)>,
    pub message: String,
}

/// [`DbError::ClearUnknownReferent`]'s payload.
#[derive(Debug)]
pub struct ClearUnknownReferentDetails {
    /// The clear key's 0-based index in the call's clear list.
    pub key_index: usize,
    /// Which name did not resolve: `"class"`, `"parameter"`,
    /// `"alternative"` or `"entity"`.
    pub level: String,
    /// The unresolved name, as written (in NFC).
    pub name: String,
    pub message: String,
}

/// [`DbError::ClearConflict`]'s payload.
#[derive(Debug)]
pub struct ClearConflictDetails {
    /// The clear key's 0-based index in the call's clear list.
    pub key_index: usize,
    /// The other channel: `"segments"` (a value write) or `"deletes"` (a
    /// value delete).
    pub with: String,
    /// The other item's 0-based index in its channel (the segment or the
    /// delete key), when known (`None` from the resolved-id check of a
    /// write, which does not track the segment).
    pub other_index: Option<usize>,
    pub class: String,
    pub parameter: String,
    pub alternative: String,
    pub entity: String,
    /// The resolved ids, when the resolved-id check found them; `None`
    /// from the up-front name check.
    pub resolved: Option<(i64, i64, i64)>,
    pub message: String,
}

/// [`DbError::UndeclaredValueType`]'s payload.
#[derive(Debug)]
pub struct UndeclaredValueTypeDetails {
    /// The refused segment's 0-based index in the call's segment list.
    pub segment_index: usize,
    pub class: String,
    pub parameter: String,
    pub alternative: String,
    /// The first entity of the refused group of batches, as written.
    pub entity: String,
    /// How many entities the refused group carries (`entity` included):
    /// the entities still to be written, i.e. after
    /// `CoveredWrites::DeleteWins` dropped the writes its deletes cover.
    pub entity_count: usize,
    /// The measure kind of the group's value column (`"float"`, `"int"`,
    /// `"bool"`, `"string"`, `"date_time"`; `"duration"` is never inferred
    /// from Arrow).
    pub value_kind: String,
    /// The group's index dimensions in column order: `(name, kind)`, kind
    /// one of `"datetime"`, `"integer"`, `"label"`. Empty for a rank-0
    /// batch.
    pub dimensions: Vec<(String, String)>,
    /// The parameter's declared member types, one description each (e.g.
    /// `"float rank 0"`, `"indexed rank 1 (t: integer)"`).
    pub declared: Vec<String>,
    pub message: String,
}

/// [`DbError::TemplateStampedRename`]'s payload.
#[derive(Debug)]
pub struct TemplateStampedRenameDetails {
    /// The database's stamped `template_name`.
    pub template_name: String,
    /// The database's stamped `template_version`, if any.
    pub template_version: Option<String>,
    /// Every refused rename of the call, in call order.
    pub renames: Vec<TemplateStampedRenameItem>,
    pub message: String,
}

/// One rename [`DbError::TemplateStampedRename`] refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TemplateStampedRenameItem {
    /// The item's position in the call's `structural` vec.
    pub change_index: usize,
    /// `Class` or `Parameter`.
    pub kind: StructuralKind,
    /// The parameter's class as written (`None` for a class rename).
    pub class: Option<String>,
    /// The item's `current`, as written (after NFC).
    pub current: String,
    pub new_name: String,
}

/// [`DbError::TemplateStampedPurge`]'s payload.
#[derive(Debug)]
pub struct TemplateStampedPurgeDetails {
    /// The database's stamped `template_name`.
    pub template_name: String,
    /// The database's stamped `template_version`, if any.
    pub template_version: Option<String>,
    /// Every refused request of the call, in call order.
    pub requests: Vec<TemplateStampedPurgeItem>,
    pub message: String,
}

/// One purge request [`DbError::TemplateStampedPurge`] refused: what it
/// would close of the vocabulary that existed before the call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TemplateStampedPurgeItem {
    /// The request's position in the call's purges.
    pub request_index: usize,
    pub classes: usize,
    pub parameters: usize,
    pub value_lists: usize,
    /// A bounded sample of the names (`class`, `class.parameter`, `list`).
    pub sample: Vec<String>,
}

/// The statement that drops a [`DbError::ShadowedBuiltin`] macro, valid for
/// any name: quoted, with `"` doubled, and schema-qualified only (the user's
/// connection may name the file's catalog differently).
fn drop_macro_sql(kind: &str, schema: &str, name: &str) -> String {
    let table = if kind == "table macro" { " TABLE" } else { "" };
    let q = |s: &str| format!("\"{}\"", s.replace('"', "\"\""));
    let schema = if schema == "main" {
        "main".to_string()
    } else {
        q(schema)
    };
    format!("DROP MACRO{table} {schema}.{}", q(name))
}

fn malformed_axis_message(
    kind: &str,
    length: i32,
    children: usize,
    problem: Option<&str>,
) -> String {
    match problem {
        Some(problem) => format!("malformed axis ({kind}): {problem}"),
        None => {
            format!(
                "malformed materialized axis ({kind}): length {length} != child count {children}"
            )
        }
    }
}
