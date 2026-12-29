//! Plain data types of the public API: values, write options, reports,
//! warnings, structural changes, delete keys and their outcomes. No trait
//! objects and no borrowed lifetimes: every type here is owned `Clone` data a
//! binding (the Python skin) can wrap one to one.

use serde::{Deserialize, Serialize};

/// Scalar measure kinds. `tag()` is the `value_kind` string stored
/// in `value_scalar.value_kind` etc. and hashed by the value encoding. Note `DateTime` -> `"date_time"` (underscore), distinct from the
/// `datetime` axis-kind tag.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ValueKind {
    Float,
    Int,
    Bool,
    String,
    DateTime,
    Duration,
}

/// The `value_kind` tag of a **cleared** value: a scalar-tier row with no
/// payload (every `v_*` column NULL, no declared-member binding) that states
/// "this alternative has no value for this parameter". It takes part in
/// scenario resolution like any value and, when it wins, the scenario has no
/// value for that entity and parameter (whether a definition default applies
/// is the client's choice). Not a [`ValueKind`]: it has no measure, so it
/// never appears in a long cell, an array, a default or a declared type.
pub const CLEARED_KIND: &str = "cleared";

impl ValueKind {
    /// The canonical `value_kind` tag.
    pub fn tag(self) -> &'static str {
        match self {
            ValueKind::Float => "float",
            ValueKind::Int => "int",
            ValueKind::Bool => "bool",
            ValueKind::String => "string",
            ValueKind::DateTime => "date_time",
            ValueKind::Duration => "duration",
        }
    }
}

/// Index (axis) kinds. `Datetime`/`Integer`/`Label` are the kinds
/// this pure pipeline derives from long-form input; `Period`/`TimePattern` axis
/// *encoding* exists but their long-input derivation needs a
/// richer multi-field wire form — deferred to a later chunk (canon returns
/// `CanonError::UnsupportedKind`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum IndexKind {
    Datetime,
    Integer,
    Label,
    Period,
    TimePattern,
}

/// The physical tier.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Tier {
    Scalar,
    Array,
    Long,
}

/// The declared shape of a parameter: ordered `(position, kind)` dimensions.
/// Rank 0 (empty) is a scalar.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeclaredType {
    pub positions: Vec<(u8, IndexKind)>,
}

impl DeclaredType {
    pub fn rank(&self) -> usize {
        self.positions.len()
    }
}

/// Write options the pure pipeline is aware of; the full retention/force
/// semantics land with the history protocol.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriteOptions {
    /// Whether the versions this call replaces or closes (value rewrites,
    /// value and object deletes, purges) keep their content in history.
    /// `None` (the default): each parameter's own `retain_content`
    /// setting. `Some(false)`: keep none; each closed version stays only as
    /// a content-less stub. `Some(true)`: keep content even where the
    /// parameter says not to. Values equal to the stored ones are not
    /// rewritten, so they leave no stub either way.
    pub retain_content: Option<bool>,
    /// Optimistic-concurrency precondition: commit only if the database's
    /// head commit is exactly this id (`conn::TxnOptions::expect_commit`),
    /// else [`crate::error::DbError::Stale`] with nothing written. Honored
    /// **only by the `api` entry points** (`api::commit` and its
    /// wrappers `write_parameter`, `write_segments`, `delete_values`,
    /// `commit_structural`, `delete_objects`), which map it into the
    /// transaction. This struct is also passed per value to
    /// `history::write_value` / `delete_value`, where the field means
    /// nothing: a caller that drives `conn::with_write_txn` + `write_value`
    /// directly gets it silently ignored (use
    /// `conn::with_write_txn_retrying_opts` there). `None` (the default):
    /// no check.
    pub expect_commit: Option<i64>,
    /// What `api::commit` does with a value write that a delete in
    /// the same call covers: a value delete of the same key,
    /// or an object delete whose cascade
    /// reaches the value (its entity or a container of it, its parameter
    /// definition, its alternative, or a class above them). The default,
    /// [`CoveredWrites::Refuse`], refuses the whole call; a script that needs
    /// such a batch opts into [`CoveredWrites::DeleteWins`]. Meaningless
    /// outside the `api` entry points (like `expect_commit`).
    pub covered_writes: CoveredWrites,
    /// Widen the save to the entities its object deletes and purges leave
    /// without relevance support (specs/membership_roles §5.4, owner
    /// decisions Q4 and O4): instead of refusing the save, close them too,
    /// transitively (a closed dependent can be another rule's support), and
    /// list them in [`WriteReport::deleted_dependents`]. Off by default
    /// (RESTRICT: the save is refused with
    /// [`crate::error::DbError::RelevanceViolation`]).
    ///
    /// It applies to the whole save: the relevance check runs once, at
    /// the end of the save, and cannot attribute a closed support to one
    /// request. The widened deletes go through the object-delete guards
    /// and take the save's strictest options: the save is refused (with
    /// [`crate::error::DbError::Api`], nothing written) when a dependent
    /// has a value this save writes, or was created, revised or given an
    /// activation by it; when an object delete of the save says
    /// `cascade: false` and a dependent has dependent rows (values,
    /// activations, …) or N-D entities that use it; and when a purge of
    /// the save lacks `allow_outside_scope` and a dependent has N-D
    /// entities that use it. Only a support closed by a delete widens: an
    /// entity created without support, or left without it by a change of
    /// its rule, is refused either way. Meaningless outside the `api`
    /// entry points (like `expect_commit`).
    pub delete_dependents: bool,
}

/// The policy for a value write that a delete in the same `api::commit`
/// call covers (see [`WriteOptions::covered_writes`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum CoveredWrites {
    /// Refuse the call before anything is written, whatever the content,
    /// the tier or the object delete's `cascade` option (the default):
    /// [`crate::error::DbError::WriteAndDeleteSameKey`] for a value delete
    /// of a written key, [`crate::error::DbError::CoveredWrite`] for an
    /// object delete covering a write.
    #[default]
    Refuse,
    /// The delete wins: every covered write is dropped before anything runs
    /// (it is not resolved, canonicalized, auto-created or written) and
    /// reported as a [`WarningKind::DroppedByDelete`] warning; the deletes
    /// then run as usual and the uncovered writes proceed normally. A write
    /// is dropped only when a covering delete takes effect: a value delete,
    /// or an object delete that ends `Deleted` (or whose target did not
    /// exist). If every delete covering some write fails to take effect (a
    /// RESTRICT delete that ends `Restricted`), the whole call is refused as
    /// [`crate::error::DbError::Api`] and nothing is committed. Coverage is
    /// decided as the database resolves names (DuckDB's `lower()` fold) and,
    /// for an object delete, over its full cascade closure whatever its
    /// `cascade` option.
    DeleteWins,
}

/// A value's identity key. The value encoding includes it: value equality is key + shape + measure, not
/// measure-only.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValueKey {
    pub entity_id: i64,
    pub parameter_definition_id: i64,
    pub alternative_id: i64,
}

/// A single scalar measure — the slot-1 primary measure of the value encoding.
/// Duration is one logical component carried as two fields.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ScalarValue {
    Float(f64),
    Int(i64),
    Bool(bool),
    Str(String),
    DateTime(i64),
    Duration { months: i32, micros: i64 },
}

/// The name fold: how nodal-db decides that two names are the same name
/// (engine rule 8). It is an exact copy of DuckDB's `lower()`, which the
/// schema's `cur_name` columns, their unique indexes and every SQL resolver
/// apply: Unicode 15.1.0 Simple_Lowercase_Mapping, one code point to one,
/// with no context rule (no final sigma), from the vendored table
/// [`crate::fold_table::LOWER`]. `tests/duckdb_lower_guard.rs` proves it
/// equal to the bundled engine's `lower()` on every Unicode scalar value,
/// and [`check_engine_fold`] re-checks the linked engine once per process.
/// Every name compare in Rust calls this and nothing else (a workspace
/// clippy ban keeps raw case mappings out). Apply it to NFC input: name
/// identity is `fold(nfc(s))` (engine rule 10).
pub fn fold(s: &str) -> String {
    if s.is_ascii() {
        // A-Z is the whole ASCII part of the table.
        #[allow(clippy::disallowed_methods)]
        return s.to_ascii_lowercase();
    }
    s.chars().map(fold_char).collect()
}

/// [`fold`] of one code point.
fn fold_char(c: char) -> char {
    if c.is_ascii() {
        // A-Z is the whole ASCII part of the table (inside the fold itself).
        #[allow(clippy::disallowed_methods)]
        return c.to_ascii_lowercase();
    }
    let table = &crate::fold_table::LOWER;
    match table.binary_search_by_key(&c, |&(from, _)| from) {
        Ok(i) => table[i].1,
        Err(_) => c,
    }
}

/// Outcome of the once-per-process engine check ([`check_engine_fold`]):
/// `None` once the engine agreed, the refusal message once it did not.
static ENGINE_FOLD: std::sync::OnceLock<Option<String>> = std::sync::OnceLock::new();

/// Refuse to write through an engine whose `lower()` is not [`fold`].
/// Once per process, on the
/// first write connection, [`engine_fold_mismatch`] compares the engine's
/// `lower()` with the fold's table on every Unicode scalar value and on
/// strings where a context rule (final sigma, `İ`) would show. A mismatch
/// means the linked DuckDB changed its case table (a patched or newer
/// engine): its unique indexes and resolvers would then disagree with the
/// core's checks, so every write is refused with [`DbError::Internal`]
/// naming the first difference. This is the one check that runs in a
/// consumer's build (an editor never runs this repo's guard tests). A
/// failed query is not cached (the next write retries it) and says it
/// came from this check. Public only for the guard test, which runs it on
/// a connection whose `lower()` it has shadowed.
#[doc(hidden)]
pub fn check_engine_fold(conn: &duckdb::Connection) -> Result<(), crate::error::DbError> {
    if let Some(outcome) = ENGINE_FOLD.get() {
        return outcome
            .as_ref()
            .map_or(Ok(()), |m| Err(crate::error::DbError::Internal(m.clone())));
    }
    // A query failure is not cached (the next write retries), but it says
    // where it came from: a write failing here never reached its own SQL.
    let outcome = engine_fold_mismatch(conn, &crate::fold_table::LOWER).map_err(|e| {
        crate::error::DbError::Internal(format!(
            "the engine fold check (docs/dev/engine_rules.md §8: the linked DuckDB's \
             lower() against the core's name fold, once per process before the first \
             write) could not run its query: {e}"
        ))
    })?;
    let outcome = ENGINE_FOLD.get_or_init(|| outcome);
    outcome
        .as_ref()
        .map_or(Ok(()), |m| Err(crate::error::DbError::Internal(m.clone())))
}

/// Strings on which `lower()` of the whole string would differ from the
/// code-point-by-code-point mapping if the engine applied a context rule
/// (Unicode SpecialCasing: final sigma, which a sorted string of all code
/// points never triggers; `İ` with its dot; the Lithuanian and Turkish
/// dot rules; titlecase digraphs; the iota subscript), compared whole by
/// [`engine_fold_mismatch`].
#[doc(hidden)]
pub const FOLD_CONTEXT_PROBES: [&str; 16] = [
    "\u{3a3}",
    "\u{391}\u{3a3}",
    "\u{391}\u{3a3} ",
    "\u{391}\u{3a3}.",
    "\u{391}\u{3a3}\u{301}",
    "\u{391}\u{301}\u{3a3}",
    "\u{391}\u{3a3}\u{391}",
    "\u{391}\u{3a3}'\u{391}",
    "A\u{3a3}",
    "\u{3a3}\u{3a3}",
    "\u{130}",
    "\u{130}\u{307}",
    "I\u{307}",
    "I\u{300}",
    "\u{1c4}\u{1c5}\u{1c6}",
    "\u{399}\u{345}",
];

/// `s` mapped code point by code point through `table` (sorted
/// `(code point, lowercase)` pairs, like [`crate::fold_table::LOWER`]).
fn map_by_table(table: &[(char, char)], s: &str) -> String {
    s.chars()
        .map(
            |c| match table.binary_search_by_key(&c, |&(from, _)| from) {
                Ok(i) => table[i].1,
                Err(_) => c,
            },
        )
        .collect()
}

fn hex_cps(s: &str) -> String {
    s.chars()
        .map(|c| format!("U+{:04X}", c as u32))
        .collect::<Vec<_>>()
        .join(" ")
}

/// The engine check's comparison, with the expected mapping injectable (the
/// guard test passes a wrong table to see the refusal; the core passes
/// [`crate::fold_table::LOWER`], which is what [`fold`] applies): `None` when
/// the engine's `lower()` is the code-point-by-code-point mapping `table`,
/// else the refusal message naming the first difference.
///
/// Two statements: `lower()` of one string holding every Unicode scalar
/// value in order (about 4.4 MB; every code point the engine changes must be
/// exactly a `table` entry, and every entry must be changed), then `lower()`
/// of each [`FOLD_CONTEXT_PROBES`] string, each compared whole with its
/// mapping. Together that is every code point plus the context rules
/// Unicode defines. It costs about 50 ms in a release build (about 120 ms
/// in a debug build; measured 2026-11, DuckDB 2.0.0, mostly the engine's
/// `lower()` of the long string), once per process;
/// `tests/duckdb_lower_guard.rs` prints it.
#[doc(hidden)]
pub fn engine_fold_mismatch(
    conn: &duckdb::Connection,
    table: &[(char, char)],
) -> Result<Option<String>, crate::error::DbError> {
    let refuse = |what: String| {
        Some(format!(
            "the linked DuckDB's lower() is not the core's name fold ({what}): this build's \
             engine changed its case table, so names would collide differently in the \
             database than in the core's checks; writes are refused (see \
             docs/dev/engine_rules.md §8 and the DuckDB upgrade procedure in CONTRIBUTING.md)"
        ))
    };
    // 1. Every scalar value, in one string.
    let all: String = (0..=0x10_FFFFu32).filter_map(char::from_u32).collect();
    let engine: String = conn.query_row("SELECT lower(?)", [&all], |r| r.get(0))?;
    if engine.chars().count() != all.chars().count() {
        // A one-to-many (or many-to-one) mapping: name the code point from a
        // per-code-point probe.
        return Ok(refuse(per_code_point_difference(conn, table)?));
    }
    let mut entries = table.iter().peekable();
    for (c, e) in all.chars().zip(engine.chars()) {
        let want = match entries.peek() {
            Some(&&(from, to)) if from == c => {
                entries.next();
                to
            }
            _ => c,
        };
        if e != want {
            return Ok(refuse(format!(
                "U+{:04X} lowers to U+{:04X} in the engine, U+{:04X} in the core",
                c as u32, e as u32, want as u32
            )));
        }
    }
    // 2. The context strings, whole.
    let sql = format!(
        "SELECT {}",
        vec!["lower(?)"; FOLD_CONTEXT_PROBES.len()].join(", ")
    );
    let lowered: Vec<String> = conn.query_row(
        &sql,
        duckdb::params_from_iter(FOLD_CONTEXT_PROBES.iter()),
        |r| (0..FOLD_CONTEXT_PROBES.len()).map(|i| r.get(i)).collect(),
    )?;
    for (probe, engine) in FOLD_CONTEXT_PROBES.iter().zip(lowered) {
        let want = map_by_table(table, probe);
        if engine != want {
            return Ok(refuse(format!(
                "the string {} lowers to {} in the engine, {} in the core",
                hex_cps(probe),
                hex_cps(&engine),
                hex_cps(&want)
            )));
        }
    }
    Ok(None)
}

/// The refusal detail when `lower()` of the all-code-points string did not
/// line up with it (a one-to-many or context mapping): the first code point
/// whose `lower()` on its own differs from `table`, from one row per code
/// point. Runs only on the way to a refusal.
fn per_code_point_difference(
    conn: &duckdb::Connection,
    table: &[(char, char)],
) -> Result<String, crate::error::DbError> {
    let mut stmt = conn.prepare(
        "SELECT cp::UINTEGER, lower(chr(cp::INTEGER)) \
         FROM (SELECT * FROM range(1, 55296) UNION ALL SELECT * FROM range(57344, 1114112)) t(cp) \
         ORDER BY cp",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let cp: u32 = row.get(0)?;
        let engine: String = row.get(1)?;
        let c = char::from_u32(cp).unwrap_or('\u{fffd}');
        let want = map_by_table(table, &c.to_string());
        if engine != want {
            return Ok(format!(
                "U+{cp:04X} lowers to {} in the engine, {} in the core",
                hex_cps(&engine),
                hex_cps(&want)
            ));
        }
    }
    Ok(
        "lower() of the string of all code points differs from lower() of each \
        code point on its own (a context rule)"
            .into(),
    )
}

/// The store's name **hygiene floor** for classes/entities/parameters (was the
/// `#2373` charset CHECK `[A-Za-z0-9_]+`, relaxed for Spine/FlexTool interop —
/// hyphens, spaces, dots, `%`, `__`, non-ASCII letters etc. are all allowed).
/// A name is valid iff it is non-empty, equals its trimmed form (no
/// leading/trailing whitespace), and contains no ASCII control characters
/// (bytes < 0x20 or 0x7f, including newlines, tabs, and NUL). The DB CHECK is
/// gone, so the writer is strictly *stricter* than the DB — the safe direction,
/// never "writer accepts, DB rejects". This is the canonical
/// predicate: mirrored in Rust so a caller-contract problem fails as a clean
/// error, never a raw CHECK error mid-transaction. Shared by the G8 verbs and
/// the structural channel's pure prepare; the
/// template IR and reconcile predicates delegate here so they cannot drift.
pub(crate) fn charset_ok(s: &str) -> bool {
    !s.is_empty() && s == s.trim() && !s.chars().any(|c| c.is_ascii_control())
}

impl ScalarValue {
    /// A canonical identity string for scalar equality/dedup (kind-prefixed;
    /// float text is Rust's shortest round-trip form, so `1` written as float
    /// and `1.0` collapse). One encoding shared by the template IR's literal
    /// canonicalization, the reconcile diff, and list-member matching — a
    /// single definition so they cannot drift.
    pub(crate) fn identity_string(&self) -> String {
        match self {
            // Canonical first, so -0.0 and 0.0 (and every NaN) share one
            // identity, matching what is stored.
            ScalarValue::Float(f) => format!("f:{}", crate::encoding::canonical_value_f64(*f)),
            ScalarValue::Int(i) => format!("i:{i}"),
            ScalarValue::Bool(b) => format!("b:{b}"),
            ScalarValue::Str(s) => format!("s:{s}"),
            ScalarValue::DateTime(t) => format!("d:{t}"),
            ScalarValue::Duration { months, micros } => format!("u:{months}:{micros}"),
        }
    }

    pub fn kind(&self) -> ValueKind {
        match self {
            ScalarValue::Float(_) => ValueKind::Float,
            ScalarValue::Int(_) => ValueKind::Int,
            ScalarValue::Bool(_) => ValueKind::Bool,
            ScalarValue::Str(_) => ValueKind::String,
            ScalarValue::DateTime(_) => ValueKind::DateTime,
            ScalarValue::Duration { .. } => ValueKind::Duration,
        }
    }
}

/// One long-tier cell: the 0-based axis positions in declared-dimension order,
/// and the cell's measure.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LongRow {
    pub positions: Vec<i32>,
    pub value: ScalarValue,
}

/// The shaped payload of a canonicalized value, per tier.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ShapedData {
    /// Rank 0.
    Scalar(ScalarValue),
    /// Tier A: dense float payload, row-major flattened in declared order.
    Array(Vec<f64>),
    /// Tier L rank>=1: sparse/ragged cells, canonical row-major order.
    Long(Vec<LongRow>),
}

/// A machine-readable warning surfaced to the caller of the public write API
/// (`api::commit` and its wrappers). The founding case is name-resolution
/// auto-create: a referent
/// named in the write did not exist and was created, which the caller MUST be
/// able to detect programmatically — never a mere log line.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WarningKind {
    /// A named referent (class / parameter / alternative / entity /
    /// parameter_type) was auto-created because name resolution found
    /// no current row.
    AutoCreated,
    /// A tz-bearing `Timestamp(µs, tz)` batch column was accepted: a tz-aware timestamp is a well-defined instant and is stored as the
    /// UTC-µs instant unchanged, but the tz display metadata is dropped —
    /// surfaced here so tz-aware feeds are never silently reinterpreted.
    TimezoneNormalized { column: String, tz: String },
    /// A [`DeleteKey`](crate::api::DeleteKey) named a referent that has no
    /// current row (case-insensitive lookup missed at `level` —
    /// `"class"` / `"parameter"` / `"alternative"` / `"entity"`); the key
    /// was skipped, never a hard error. `key_index` is the key's position in
    /// the caller's `deletes` vec, so the caller maps a skip back to its
    /// source key.
    UnknownReferent { key_index: usize, level: String },
    /// A [`DeleteKey`](crate::api::DeleteKey) fully resolved but held no live
    /// value; the delete was a no-op. `key_index` is the key's position in the
    /// caller's `deletes` vec.
    NothingToDelete { key_index: usize },
    /// A value write was dropped because a delete in the same call covers
    /// it ([`CoveredWrites::DeleteWins`]): nothing was written for it.
    /// `segment_index` is the segment's position in the caller's `segments`
    /// vec; `by` names one covering delete that took effect (a value delete
    /// if any, else the lowest-index object delete that took effect).
    /// `object_type` is `"value"`, `name` is
    /// `class:parameter/alternative/entity` in the segment's spelling and
    /// `id` is 0.
    DroppedByDelete {
        segment_index: usize,
        by: CoveringDelete,
    },
    /// A clear (`ChangeSet::clears`) that an object delete of the same call
    /// covers, dropped under [`CoveredWrites::DeleteWins`] like a covered
    /// segment write: `clear_index` is its position in the caller's
    /// `clears`, `by` a covering object delete that took effect. `name` is
    /// `class:parameter/alternative/entity`. Not a write. (A value delete of
    /// a cleared key is refused under either policy:
    /// [`crate::error::DbError::ClearConflict`].)
    ClearDroppedByDelete {
        clear_index: usize,
        by: CoveringDelete,
    },
    /// Identifiers the writer normalized to NFC (Unicode 16.0.0) before
    /// storing or looking them up (the text rule, `text.rs`): `what` is
    /// `"label"` (index labels and label-domain entries) or `"name"`
    /// (entity, class, parameter, alternative, scenario names). One
    /// warning per segment and kind, never one per string: `count` is the
    /// number of distinct spellings that changed, `written` the first of
    /// them as the caller wrote it and `stored` its NFC form, which is
    /// what reads return. `object_type` is `"segment"` (`name` is
    /// `class:parameter/alternative`, normalized) or `"structural"` (the
    /// structural changes of the call; `name` is empty); `id` is 0.
    TextNormalized {
        what: String,
        count: usize,
        written: String,
        stored: String,
    },
    /// A name reference resolved, by the case-insensitive name identity
    /// (engine rule 8: DuckDB `lower()`, of which [`fold`] is the exact
    /// Rust copy), to an existing object whose stored spelling differs
    /// from the one written (after NFC): the write went to that object,
    /// under its stored name. Fires for every write-path reference to an
    /// existing object (value writes, value deletes, object deletes,
    /// structural references and idempotent creates), including objects
    /// created or renamed earlier in the same call; never for the
    /// reference that creates an object, a rename's new name, the verbs
    /// (they return ids, not reports) or reads. One warning per group and
    /// referent table, never one per string: `what` is the group
    /// (`"segment"`, `"delete"`, `"object_delete"` or `"structural"`),
    /// `spellings` every distinct (written spelling, resolved row) pair that
    /// resolved this way, in input order (one spelling resolving to two rows,
    /// e.g. entities of two classes, is two entries), `count` its length,
    /// and `written`/`stored` the first entry's pair.
    /// `object_type` is the referent's object type (`"class"`,
    /// `"parameter"`, `"alternative"`, `"entity"`, `"scenario"`,
    /// `"value_list"`), `name` the segment
    /// (`class:parameter/alternative`, as written) or empty, and `id` the
    /// first resolved row's id. Not a write by itself. A client that sends
    /// the spellings it loaded never sees one.
    NameFolded {
        what: String,
        count: usize,
        written: String,
        stored: String,
        spellings: Vec<FoldedSpelling>,
    },
    /// A purge request's scope holds more long-tier cells plus array
    /// elements than `threshold` ([`crate::purge::PURGE_LARGE_CELLS`]): one
    /// long transaction that holds the write lock and needs memory in
    /// proportion (measured: about 105 million long cells, ten minutes and
    /// 3.4 GB at the peak, within a 6.4 GB DuckDB limit). Not a refusal.
    /// `cells` counts the scope before the call's survivors are spared (an
    /// upper bound). `object_type` is `"purge"`, `name` empty, `id` 0.
    PurgeLarge {
        request_index: usize,
        cells: u64,
        threshold: u64,
    },
}

/// The object-type tag reports use for a referent table: `"class"` for
/// `entity_class`, `"parameter"` for `parameter_definition` (the same tags
/// as [`ObjectKind::tag`]) and `"value_list"` for `parameter_value_list`;
/// every other table name is its own tag.
pub(crate) fn object_type_tag(table: &str) -> &str {
    match table {
        "entity_class" => "class",
        "parameter_definition" => "parameter",
        "parameter_value_list" => "value_list",
        other => other,
    }
}

/// One reference of a [`WarningKind::NameFolded`] warning: the spelling
/// written (NFC), the stored spelling it resolved to, and that row's id in
/// the warning's referent table (`object_type`). The id says which object
/// (two entities of different classes can share a spelling); a summary
/// over several warnings counts a name once per (`object_type`, `id`,
/// `written`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FoldedSpelling {
    pub written: String,
    pub stored: String,
    pub id: i64,
}

/// The delete that covers a dropped write ([`WarningKind::DroppedByDelete`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum CoveringDelete {
    /// A value delete of the same key; `key_index` is its position in the
    /// caller's `deletes` vec.
    Value { key_index: usize },
    /// An object delete whose cascade reaches the value; `key_index` is its
    /// position in the caller's `object_deletes` vec.
    Object { key_index: usize },
}

/// One structured warning. For [`WarningKind::AutoCreated`], `object_type` is
/// the referent's object type (`"class"`, `"parameter"`, `"alternative"`,
/// `"entity"`, `"parameter_type"`), `name` the resolved name,
/// `id` the id assigned to the created row. For
/// [`WarningKind::TimezoneNormalized`], `object_type` is `"column"`, `name`
/// the column name, and `id` is 0 (no row was created).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Warning {
    pub kind: WarningKind,
    pub object_type: String,
    pub name: String,
    pub id: i64,
}

/// The aggregate result of one `api::write_parameter` call (plan Part 3
/// `types`: "tiers touched, rows written, axes reused/created, commit id"),
/// plus the machine-readable auto-create warnings. Owned and
/// FFI-friendly. One report covers every per-entity value written by the call.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WriteReport {
    /// The commit id stamped on every row this call wrote (the validity edge).
    /// `0` when the call changed nothing (every value unchanged, every delete
    /// a miss, every structural item a no-op, every object delete not found):
    /// no commit was made and the head did
    /// not move. Use `api::head_commit` for the commit the data is current
    /// at.
    pub commit_id: i64,
    /// Distinct per-entity values written (one canonicalized value per
    /// entity), plus values deleted. An unchanged value is not counted here
    /// but in [`Self::values_unchanged`].
    pub values_written: usize,
    /// Values whose write was skipped because the stored value already
    /// equals it (same tier, binding, axes and stored payload): no row was
    /// closed out or inserted for them.
    pub values_unchanged: usize,
    /// Cleared values written (`ChangeSet::clears`): each a new `cleared`
    /// version, also counted in [`Self::values_written`]. A clear of a key
    /// whose current value is already cleared counts in
    /// [`Self::values_unchanged`] instead.
    pub values_cleared: usize,
    /// Physical rows inserted/replaced as current across all values.
    pub rows_written: usize,
    /// Physical rows closed out / moved to a `_hist` twin across all values.
    pub rows_closed: usize,
    /// New `axis` rows inserted while resolving axes for this call.
    pub axes_created: usize,
    /// Existing `axis` rows reused (content-verified) for this call.
    pub axes_reused: usize,
    /// Distinct tiers written (first-seen order); a tier whose values were
    /// all unchanged is not listed.
    pub tiers: Vec<Tier>,
    /// Machine-readable warnings.
    pub warnings: Vec<Warning>,
    /// Per-request outcomes of any object deletes in this commit (empty for
    /// pure value writes/deletes). Additive field — a
    /// structured result, not a warning, so the CLI's exhaustive `WarningKind`
    /// match is untouched.
    pub object_deletes: Vec<ObjectDeleteOutcome>,
    /// Per-item outcomes of any structural (create/rename/set-ranks/activation)
    /// changes in this commit.
    /// Empty for pure value work. Additive, like `object_deletes`.
    pub structural: Vec<StructuralOutcome>,
    /// Per-request outcomes of any purges in this commit.
    /// Additive, like `object_deletes`.
    pub purges: Vec<PurgeOutcome>,
    /// The entities this commit closed because its deletes left them
    /// without relevance support ([`WriteOptions::delete_dependents`]), in
    /// the order they were closed.
    pub deleted_dependents: Vec<DeletedDependent>,
    /// Set when the database file's read surface was older than this
    /// build's and the refresh that runs before the write failed (a user
    /// table holding a reserved read-surface name): the write itself went
    /// through. `nodal-db maintain refresh-views` reports the cause loudly.
    /// Additive, like `object_deletes`.
    pub read_surface_warning: Option<String>,
    /// Per-item outcomes of the metadata channel (`ChangeSet::metadata`), in
    /// item order. Additive, like `object_deletes`.
    pub metadata: Vec<MetadataOutcome>,
    /// What happened to value metadata links in this call.
    pub value_links: ValueLinkCounts,
}

impl WriteReport {
    /// Fold one per-value [`WriteOutcome`] into the aggregate. An unchanged
    /// outcome counts in `values_unchanged` and notes no tier.
    pub fn absorb(&mut self, o: &WriteOutcome) {
        if o.unchanged {
            self.values_unchanged += 1;
        } else {
            self.values_written += 1;
            if let Some(t) = o.tier {
                self.note_tier(t);
            }
        }
        self.rows_written += o.rows_written;
        self.rows_closed += o.rows_closed;
        self.axes_created += o.axes_created;
        self.axes_reused += o.axes_reused;
    }

    /// Record `t` in `tiers` if not yet seen. The write path calls this when
    /// a scalar is canonicalized, before its deferred set-based write is
    /// absorbed, so `tiers` keeps the order in which values were met, not
    /// the order in which they were written.
    pub(crate) fn note_tier(&mut self, t: Tier) {
        if !self.tiers.contains(&t) {
            self.tiers.push(t);
        }
    }

    /// Fold one delete's [`WriteOutcome`] (`history::delete_values`) into the
    /// aggregate.
    /// A delete writes no new current row and touches no tier, so this only
    /// folds `rows_closed` and — because a no-op delete (no live value) closes
    /// nothing — counts a "value deleted" in `values_written` **only** when it
    /// actually closed ≥1 row (keeps the write-path `absorb`
    /// untouched). Never pushes to `tiers` (a delete's tier is `None`).
    pub fn absorb_delete(&mut self, o: &WriteOutcome) {
        self.rows_closed += o.rows_closed;
        if o.rows_closed > 0 {
            self.values_written += 1;
        }
    }
}

/// The full result of one `history::write_value` / `history::delete_value` call.
/// Owned, FFI-friendly; folds into a [`WriteReport`] for callers
/// that only want the summary.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriteOutcome {
    /// The tier now current for the key; `None` after a delete.
    pub tier: Option<Tier>,
    /// Version stamped on the new current row(s); `0` after a delete. For
    /// an unchanged write, the version of the current row. Long: the
    /// highest version among the value's current cells after the write
    /// (versions are per cell; a cell diff leaves equal cells at theirs).
    pub version: u32,
    /// The stored value already equals the written one (same tier, binding,
    /// axes and stored payload), so nothing was written: `rows_written` and
    /// `rows_closed` are 0.
    pub unchanged: bool,
    /// Long tier: the current cells left as they were. Every cell of an
    /// unchanged long value; the equal cells of a cell diff; 0 for a long
    /// value rewritten whole and for the other tiers.
    pub cells_unchanged: usize,
    /// Rows newly inserted (or, on the array tier, replaced) as current.
    /// Long: the changed and added cells of a cell diff.
    pub rows_written: usize,
    /// Rows closed out (from/to tiers) or moved to the `_hist` twin (array).
    pub rows_closed: usize,
    /// New `axis` rows inserted while resolving this value's axes.
    pub axes_created: usize,
    /// Existing `axis` rows reused (content-verified dedup) for this value.
    pub axes_reused: usize,
}

// ---------------------------------------------------------------------------
// Object deletion (object_delete plan §1). Names, not ids — the core resolves
// (lookup-only, case-insensitive, never auto-created), exactly like DeleteKey.
// ---------------------------------------------------------------------------

/// Which object kind a delete targets. P1 implements
/// `Alternative` only; the other variants are defined now so the enum (and the
/// leg registry) is complete for P2/P3/P4.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ObjectKind {
    Entity,
    Parameter,
    Alternative,
    Class,
    Scenario,
}

impl ObjectKind {
    /// A lowercase tag for messages/reports.
    pub fn tag(self) -> &'static str {
        match self {
            ObjectKind::Entity => "entity",
            ObjectKind::Parameter => "parameter",
            ObjectKind::Alternative => "alternative",
            ObjectKind::Class => "class",
            ObjectKind::Scenario => "scenario",
        }
    }
}

/// How to address the target object. Two channels
/// for an N-D entity: its own unique `Name`, or its identifying `Elements`
/// tuple. Keeping it an enum (not two `Option`s) makes the "exactly one
/// channel" contract unrepresentable-when-wrong. P1 exercises only `Name`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ObjectRef {
    Name(String),
    /// Element entity NAMES in declared-dimension order (only valid for an
    /// `Entity` in an N-D class; resolved in P3).
    Elements(Vec<String>),
}

/// A typed object-delete target. `class` is REQUIRED
/// for `Entity`/`Parameter` (both are per-class) and None for
/// `Alternative`/`Class` (addressed by their own globally-unique name).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ObjectDeleteKey {
    pub kind: ObjectKind,
    pub class: Option<String>,
    pub target: ObjectRef,
}

/// Cascade opt-in per request. This is the
/// REPORT CONTRACT, never a guard:
///   cascade:false ⇒ if the object has any dependent, close out NOTHING for
///                   this key and return `Restricted{blockers}`; if it has
///                   none, delete the bare object and return `Deleted{empty}`.
///   cascade:true  ⇒ close out the object + all dependents and return
///                   `Deleted{counts}`.
/// The core never refuses a cascade:true request.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectDeleteOpts {
    pub cascade: bool,
}

/// An entity a save closed because its deletes left it without relevance
/// support ([`WriteOptions::delete_dependents`],
/// [`WriteReport::deleted_dependents`]).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeletedDependent {
    pub class: String,
    pub entity: String,
    pub id: i64,
    /// The closed supporting entity it depended on: (class, entity).
    pub support: (String, String),
    /// What its close-out closed (the entity, its identity rows and its
    /// dependents, the N-D entities that use it included).
    pub closed_out: CascadeCounts,
}

/// Per-dependent-table close-out count.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableCount {
    pub table: String,
    pub rows: usize,
}

/// What a cascade closed out. `object_rows` counts the
/// target object row(s) (and, for entity/parameter/class, its identity rows);
/// `per_table` is the machine-readable dependent breakdown; `total_rows` is the
/// precomputed headline (object_rows + Σ per_table.rows).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CascadeCounts {
    pub object_rows: usize,
    pub per_table: Vec<TableCount>,
    pub total_rows: usize,
}

/// One RESTRICT blocker: a dependent table still
/// referencing the target, with a bounded sample of rendered identifiers for
/// the editor's red-block breakdown.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Blocker {
    pub table: String,
    pub column: String,
    pub count: usize,
    pub sample: Vec<String>,
}

/// The outcome for one object-delete request. No
/// `residual_danglers` (change-model ruling 2: a `run` leg to a closed-out —
/// not absent — object is coherent as-of, fixed by the audit-view change, not
/// by a report field).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ObjectDeleteResult {
    Deleted {
        closed_out: CascadeCounts,
    },
    Restricted {
        blockers: Vec<Blocker>,
    },
    /// Target did not resolve, or already closed out, or was created in this
    /// same commit (the `valid_from < commit_id` guard matched nothing) —
    /// folded into one variant so an idempotent whole-save retry is safe.
    NotFound,
}

/// One request's outcome, mapped back to the caller's staged item by
/// `key_index`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectDeleteOutcome {
    pub key_index: usize,
    pub kind: ObjectKind,
    pub result: ObjectDeleteResult,
}

// ---------------------------------------------------------------------------
// Structural (non-value) writes — the fourth `api::commit` channel
// (structural_write_api_plan §2.2). Names, not ids; the core resolves strictly
// (lookup-only, never auto-created — the opposite of the value path), except
// the `Create*` ops and the scenario auto-create inside SetScenarioAlternatives.
// ---------------------------------------------------------------------------

/// A sanctioned create/update of a structural (non-value) object, applied inside
/// `api::commit`' atomic commit. Removal is
/// NOT here — it rides `object_deletes` ([`ObjectKind`]).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum StructuralChange {
    /// Idempotent create. Existing (folded) name ⇒ its id, no write.
    /// `description` applies on create only.
    CreateAlternative {
        name: String,
        description: Option<String>,
    },
    /// Versioned rename and/or description revision (close-out + same-id
    /// successor, version + 1). A `new_name` that differs from the stored
    /// name at all (case or Unicode form included, after NFC) is a rename,
    /// reported `Renamed`; the same bytes with a description change is a
    /// description-only revision, reported `Updated`. `description: None`
    /// keeps the stored description, `Some("")` clears it (a stored
    /// description is never the empty string), `Some(d)` sets it. The same
    /// bytes with no description change is a `NoOp`. The new name may not
    /// fold to a name an earlier rename of the same call freed (in-call
    /// swaps take two commits), and later items, segments and deletes of
    /// the call may not address the old name (it is refused unless a
    /// same-call create made the name exist again).
    RenameAlternative {
        current: String,
        new_name: String,
        description: Option<String>,
    },
    CreateScenario {
        name: String,
        description: Option<String>,
    },
    /// As [`StructuralChange::RenameAlternative`], for a scenario.
    RenameScenario {
        current: String,
        new_name: String,
        description: Option<String>,
    },
    /// Declarative: set the scenario's ordered alternative membership to EXACTLY
    /// this list. `alternatives[i]` takes rank i+1; the LAST element wins
    /// (higher-rank-wins). Creates the scenario when absent. An empty list clears
    /// the ranking. Alternatives resolve strictly; at most one per scenario per
    /// commit.
    SetScenarioAlternatives {
        scenario: String,
        alternatives: Vec<String>,
    },
    /// Per-edge activation of one entity in one alternative. `active: None`
    /// closes the current row (revert to class default). Idempotent.
    SetEntityActivation {
        class: String,
        entity: String,
        alternative: String,
        active: Option<bool>,
    },
    /// Idempotent 0-D/N-D entity create (existing ⇒ its id, verifies tuple).
    /// `description` applies on create only: an existing entity is a NoOp
    /// that verifies the element tuple and ignores it (the first of two
    /// creates of one entity in a call wins); `Some("")` stores no
    /// description. Free text: never NFC-normalized.
    CreateEntity {
        class: String,
        name: Option<String>,
        elements: Vec<String>,
        description: Option<String>,
    },
    /// Versioned rename and/or description revision of one entity of
    /// `class`, addressed by the names the class and the entity have at
    /// this point of the call, with [`StructuralChange::RenameAlternative`]'s
    /// rules (effects, description, swaps, old-name references). The id is
    /// preserved, so elements, N-D entities that use it, activations,
    /// values, locations and metadata follow; nothing else is
    /// rewritten. Names are unique per class, and a class's entity names
    /// must also stay unique across every class set the class belongs to.
    ///
    /// An N-D entity's name is independent of its elements: renaming an
    /// element does not rename the N-D entities that use it (read their
    /// elements from the `entity_byname` view; never parse an N-D name).
    RenameEntity {
        class: String,
        current: String,
        new_name: String,
        description: Option<String>,
    },
    /// Idempotent entity-class create (0-D or N-D). `description` applies on
    /// create only (an existing class is a NoOp that checks the dims and
    /// ignores it); `Some("")` stores no description. `role` (default
    /// [`ClassRole::Plain`]) is the new class's role, checked against `dims`;
    /// on an existing class a stated role must equal its role (change it
    /// with [`StructuralChange::SetClassRole`]).
    CreateClass {
        name: String,
        dims: Vec<String>,
        description: Option<String>,
        #[serde(default)]
        role: Option<ClassRole>,
    },
    /// Versioned change of an existing class's role ([`ClassRole`]):
    /// `Group` needs a 0-D class, `Requires` and `Excludes` a 2-D one,
    /// `Membership` and `MembershipParam` 2 or more dimensions with a class
    /// of role `Group` at dimension 1 (set that class's role first, earlier
    /// in the save). Entering `Membership` (also from `MembershipParam`) is
    /// refused while the class has parameter definitions; a class leaves
    /// `Group` only when no membership class has it at dimension 1 (no
    /// override: change their role first, earlier in the save). Moving a
    /// class that has current entities (links) away from its link role (to
    /// any other role, the other link role included) is refused unless
    /// `allow_role_mismatch`: the entities then stay and no longer count as
    /// links (resolution reads links of link classes only); the flag covers
    /// only that. An equal role is a NoOp.
    SetClassRole {
        class: String,
        role: ClassRole,
        #[serde(default)]
        allow_role_mismatch: bool,
    },
    /// Versioned rename and/or description revision of an entity class,
    /// with [`StructuralChange::RenameAlternative`]'s rules (effects,
    /// description, swaps, old-name references). The id is preserved, so
    /// dimensions, entities, parameters, values and N-D classes that use it
    /// follow the rename; class names are unique across the database.
    ///
    /// On a template-stamped database (metadata `template_name` present) a
    /// rename that changes the folded name of a class that existed before
    /// the call is refused with [`crate::error::DbError::TemplateStampedRename`]
    /// unless `allow_on_template` is true: the core cannot tell which
    /// classes the template declares, and a renamed declared class blocks
    /// the next reconcile of a changed template. Case-only and
    /// description-only revisions need no flag.
    RenameClass {
        current: String,
        new_name: String,
        description: Option<String>,
        #[serde(default)]
        allow_on_template: bool,
    },
    /// Versioned rename and/or description revision of one parameter
    /// definition of `class` (addressed by its name at this point of the
    /// call), with [`StructuralChange::RenameClass`]'s rules; names
    /// are unique per class. Values, defaults, type members and units follow
    /// the id; no value is rewritten.
    RenameParameter {
        class: String,
        current: String,
        new_name: String,
        description: Option<String>,
        #[serde(default)]
        allow_on_template: bool,
    },
    /// Idempotent, typed parameter-definition create.
    CreateParameter {
        class: String,
        name: String,
        types: Vec<crate::template::ir::TypeDecl>,
        value_list: Option<String>,
        description: Option<String>,
    },
    /// Declarative: the relevance rule of `class` on `positions` is exactly
    /// `within` (specs/membership_roles §5). An entity of `class` is valid
    /// iff its elements at `positions` are the elements at the positions of
    /// some source of `within` in some current entity of that source's
    /// class; several rules of one class must all hold. `positions` are
    /// 1-based dimension positions of `class`, distinct, at least one; each
    /// source names another class and as many of its positions, pairwise of
    /// compatible types (the same class, a class and a class set containing
    /// it, or two class sets with a common member). The rule's identity is
    /// (`class`, `positions` in ascending order, each source's positions
    /// permuted with them). An empty `within` drops the rule. Checked
    /// statically when applied; the data is checked once, at the end of the
    /// save: the save is refused with [`crate::error::DbError::RelevanceViolation`]
    /// when any entity is left without support. Outcome
    /// [`StructuralKind::RelevanceRule`] with the class id: `Created`,
    /// `Updated` (sources changed), `Cleared` (dropped) or `NoOp`.
    SetRelevanceRule {
        class: String,
        positions: Vec<u32>,
        within: Vec<RelevanceSource>,
    },
    /// Patch the geographic location of one entity (0-D or N-D) of
    /// `class`: the `entity_location` row. Each field is a [`Patch`]:
    /// `Keep` leaves the stored field, `Clear` empties it, `Set` writes it.
    /// The resulting row must have `lat` and `lon` both set or both empty,
    /// and `alt` only with them; numbers must be finite, `lat` in
    /// [-90, 90] and `lon` in [-180, 180] (decimal degrees, WGS 84), and
    /// -0.0 is stored as 0.0. `shape` (a geometry document, e.g. GeoJSON)
    /// is stored byte for byte, never parsed; it may stand alone. A row
    /// left with all four fields empty is closed. Strict names: the class
    /// and the entity must exist (an entity created earlier in the call
    /// counts; after a rename of this call, address it by its new name).
    /// Outcome [`StructuralKind::Location`] with the entity id: `Created`,
    /// `Updated`, `Cleared` or `NoOp`.
    SetEntityLocation {
        class: String,
        entity: String,
        #[serde(default)]
        lat: Patch<f64>,
        #[serde(default)]
        lon: Patch<f64>,
        #[serde(default)]
        alt: Patch<f64>,
        #[serde(default)]
        shape: Patch<String>,
    },
    /// Set (`Some((graph_x, graph_y))`) or clear (`None`) the shared
    /// graph-layout position of one entity (0-D or N-D) of `class`: the
    /// `entity_layout` row, in abstract layout units (x right, y down; no
    /// range limit), not per alternative. Numbers must be finite; -0.0 is
    /// stored as 0.0. Never touches the entity or its location. Strict
    /// names, as [`StructuralChange::SetEntityLocation`]. Outcome
    /// [`StructuralKind::Layout`] with the entity id: `Created`, `Updated`,
    /// `Cleared` or `NoOp`.
    SetEntityLayout {
        class: String,
        entity: String,
        /// Required in the serialized form too: a missing key is an error,
        /// never a silent clear (as the Python op).
        #[serde(deserialize_with = "required_option")]
        position: Option<(f64, f64)>,
    },
    /// Idempotent create of a display mode (a named set of per-class
    /// presentation, read by `entity_class_display(mode_name)`; the
    /// editor's colours live in the mode `default`). As
    /// [`StructuralChange::CreateAlternative`]: an existing (folded) name
    /// is a `NoOp` with its id; `description` applies on create only.
    /// Outcome [`StructuralKind::DisplayMode`] with the mode id.
    CreateDisplayMode {
        name: String,
        description: Option<String>,
    },
    /// Patch the presentation of `class` in display mode `mode`: the
    /// `entity_class_display_mode` row. `display_status` `None` keeps the
    /// stored status (`Visible` when there is no row); the other fields are
    /// [`Patch`]es. Colours are `RRGGBB` or `#RRGGBB` in any case, stored
    /// as `#rrggbb` (the same colour in another spelling is a `NoOp`);
    /// `font_color` is the text colour, `background_color` the fill,
    /// `outline_color` the outline. `display_order` must fit an INTEGER.
    /// `shape` is how a graph draws the class's entities: a word of
    /// [`CLASS_SHAPES`] in any case, stored in lower case (any other word,
    /// `none` and `""` included, is refused); not declared = the client's
    /// default. `size` is how large a graph draws them: a word of
    /// [`CLASS_SIZES`], the same way; not declared = `normal` (the
    /// client's default). `badge` is whether a graph marks them with a
    /// badge: a word of [`CLASS_BADGES`], the same way; not declared = the
    /// client's default (`off`). Shape, size and badge are independent (no
    /// cross-check). A row left visible, with no order, no colour, no
    /// shape, no size and no badge, is closed. Strict
    /// names: the mode and the class must exist (created earlier in the
    /// call counts; after a rename of this call, address the class by its
    /// new name); the mode is never created here. Outcome
    /// [`StructuralKind::ClassDisplay`] with the class id: `Created`,
    /// `Updated`, `Cleared` or `NoOp`.
    SetClassDisplay {
        mode: String,
        class: String,
        #[serde(default)]
        display_status: Option<DisplayStatus>,
        #[serde(default)]
        display_order: Patch<i64>,
        #[serde(default)]
        font_color: Patch<String>,
        #[serde(default)]
        background_color: Patch<String>,
        #[serde(default)]
        outline_color: Patch<String>,
        #[serde(default)]
        shape: Patch<String>,
        #[serde(default)]
        size: Patch<String>,
        #[serde(default)]
        badge: Patch<String>,
    },
    /// Declarative: the arc direction rule of `class` is exactly
    /// `direction` (`None` = no rule; a class without a rule is
    /// [`Direction::None`]). The rule is the `direction_rule` rows of the
    /// class: one `default` row and one row per mapped value, every row
    /// carrying the parameter (NULL for a fixed direction). An entity's
    /// direction is the one mapped to its value of the parameter; with no
    /// value, a cleared value or an unmapped value it is the rule's default
    /// (the parameter's own default value is not used). The core computes
    /// no direction itself.
    ///
    /// Refused: a rule that stores rows on a class with fewer than two
    /// dimensions (a drop, or a rule of only `none`, on such a class is a
    /// `NoOp`); an unknown parameter (of `class`, or with
    /// `parameter_dimension` of the class at that dimension); `values`
    /// without `parameter`; a `parameter`
    /// without `values`; a value whose kind the parameter does not declare
    /// as a scalar (rank-0) type; a value outside the parameter's value
    /// list; the same value twice; a float, date-time or duration value.
    /// String values are data: compared and stored byte for byte (no
    /// fold, no NFC). A rule of only `none` (default `none`, no parameter)
    /// is no rule. Rows that do not change stay; a changed row is closed
    /// and succeeded (version + 1). Strict names (created or renamed
    /// earlier in the call counts). Outcome [`StructuralKind::ClassDirection`]
    /// with the class id: `Created`, `Updated`, `Cleared` or `NoOp`.
    SetClassDirection {
        class: String,
        /// Required in the serialized form too: a missing key is an error,
        /// never a silent drop (`null` drops).
        #[serde(deserialize_with = "required_option")]
        direction: Option<ClassDirection>,
    },
}

/// The direction of an arc (an N-D entity) as a client draws it
/// (`direction_rule.direction`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    /// An arc with no direction mark (a class without a rule).
    #[default]
    None,
    /// From the lower to the higher element position.
    Forward,
    /// From the higher to the lower element position.
    Reverse,
    /// Two-way.
    Both,
}

impl Direction {
    /// The stored tag (`'none'`, `'forward'`, `'reverse'`, `'both'`).
    pub fn tag(self) -> &'static str {
        match self {
            Direction::None => "none",
            Direction::Forward => "forward",
            Direction::Reverse => "reverse",
            Direction::Both => "both",
        }
    }

    /// Parse a stored or user-given tag (case-insensitive).
    pub fn parse(s: &str) -> Option<Direction> {
        match fold(s.trim()).as_str() {
            "none" => Some(Direction::None),
            "forward" => Some(Direction::Forward),
            "reverse" => Some(Direction::Reverse),
            "both" => Some(Direction::Both),
            _ => None,
        }
    }
}

/// The direction rule of a class ([`StructuralChange::SetClassDirection`]):
/// the `default` direction, and the directions mapped to values of
/// `parameter` (a parameter of the class, or of the class at dimension
/// `parameter_dimension`). `values` are [`ScalarValue::Str`],
/// [`ScalarValue::Bool`] or [`ScalarValue::Int`]; their order does not
/// matter. No parameter and no values: a fixed direction.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ClassDirection {
    pub default: Direction,
    #[serde(default)]
    pub parameter: Option<String>,
    /// `None`: `parameter` is the class's own. `Some(k)` (1-based): it is
    /// a parameter of the class at dimension `k` (a class, not a class
    /// set), read from the entity's element there — e.g.
    /// `connection__node__node` reading `connection.transfer_method` at
    /// dimension 1.
    #[serde(default)]
    pub parameter_dimension: Option<u32>,
    #[serde(default)]
    pub values: Vec<(ScalarValue, Direction)>,
}

/// The shapes a graph can draw a class's entities with
/// (`entity_class_display_mode.shape`, [`StructuralChange::SetClassDisplay`]),
/// in lower case. The writer checks a shape against this list (the column
/// has no CHECK, so a new shape is one more word here, not a schema change);
/// a client draws NULL, and a word it does not know, as its default.
/// `none` is reserved (it means "remove" in templates and on the command
/// line) and never becomes a shape. `hidden` is a shape, not the display
/// status `hidden`: the class stays in the lists, and a graph draws no mark
/// for its entities (a relation such an entity is in the middle of is drawn
/// as a plain line, and the entity is reached through it).
pub const CLASS_SHAPES: &[&str] = &["hexagon", "dot", "hidden"];

/// The sizes a graph can draw a class's entities in
/// (`entity_class_display_mode.size`, [`StructuralChange::SetClassDisplay`]),
/// in lower case, smallest first. Checked by the writer like
/// [`CLASS_SHAPES`] (no CHECK: a new step is one more word here); NULL
/// means `normal` (the client's default). `none` is reserved the same way.
/// Independent of the shape (a client may ignore it for some shapes).
pub const CLASS_SIZES: &[&str] = &["small", "normal", "large"];

/// Whether a graph marks a class's entities with a badge
/// (`entity_class_display_mode.badge`, [`StructuralChange::SetClassDisplay`]),
/// in lower case. Checked by the writer like [`CLASS_SHAPES`] (no CHECK);
/// NULL means no opinion, which a client draws as `off`. `none` is
/// reserved the same way. Independent of the shape and the size.
pub const CLASS_BADGES: &[&str] = &["on", "off"];

/// The visibility of a class in a display mode
/// (`entity_class_display_mode.display_status`): shown, hidden, or shown
/// greyed out.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DisplayStatus {
    /// Shown (the default of a class without a row).
    #[default]
    Visible,
    /// Not shown.
    Hidden,
    /// Shown greyed out.
    GreyedOut,
}

impl DisplayStatus {
    /// The stored tag (`'visible'`, `'hidden'`, `'greyed_out'`).
    pub fn tag(self) -> &'static str {
        match self {
            DisplayStatus::Visible => "visible",
            DisplayStatus::Hidden => "hidden",
            DisplayStatus::GreyedOut => "greyed_out",
        }
    }

    /// Parse a stored or user-given tag (case-insensitive).
    pub fn parse(s: &str) -> Option<DisplayStatus> {
        match fold(s.trim()).as_str() {
            "visible" => Some(DisplayStatus::Visible),
            "hidden" => Some(DisplayStatus::Hidden),
            "greyed_out" => Some(DisplayStatus::GreyedOut),
            _ => None,
        }
    }
}

/// Deserialize an `Option` field that must be present (`null` = `None`):
/// a `deserialize_with` field gets no implicit default, unlike a plain
/// `Option`.
fn required_option<'de, D, T>(d: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(d)
}

/// One field of a patch: leave the stored value alone (`Keep`, the
/// default), remove it (`Clear`), or write this value (`Set`). In the
/// Python skin a key that is absent is `Keep` and `None` is `Clear`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Patch<T> {
    #[default]
    Keep,
    Clear,
    Set(T),
}

impl<T> Patch<T> {
    /// The field after the patch, given the stored one.
    pub fn apply(self, current: Option<T>) -> Option<T> {
        match self {
            Patch::Keep => current,
            Patch::Clear => None,
            Patch::Set(v) => Some(v),
        }
    }

    /// The value a `Set` writes.
    pub fn set_value(&self) -> Option<&T> {
        match self {
            Patch::Set(v) => Some(v),
            _ => None,
        }
    }
}

/// One source of a relevance rule ([`StructuralChange::SetRelevanceRule`]):
/// a class and as many of its dimension positions (1-based) as the rule
/// has.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RelevanceSource {
    pub class: String,
    pub positions: Vec<u32>,
}

/// One entity a save would leave without relevance support
/// ([`crate::error::DbError::RelevanceViolation`]).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelevanceViolation {
    /// The ruled class and the entity, by their current names.
    pub class: String,
    pub entity: String,
    /// The rule's positions (ascending) and the entity's elements there,
    /// by name: the unsupported sub-tuple.
    pub positions: Vec<u32>,
    pub elements: Vec<String>,
    /// The rule's current sources: class name and positions.
    pub within: Vec<(String, Vec<u32>)>,
    pub cause: ViolationCause,
}

/// Why a [`RelevanceViolation`] was checked in this save.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ViolationCause {
    /// The entity was created in this save.
    Created,
    /// An entity that supported it (`class`, `entity`) was closed in this
    /// save.
    SupportClosed { class: String, entity: String },
    /// The rule was set, changed, or lost a source in this save.
    RuleChanged,
}

impl ViolationCause {
    /// The snake_case tag (`created`, `support_closed`, `rule_changed`).
    pub fn tag(&self) -> &'static str {
        match self {
            ViolationCause::Created => "created",
            ViolationCause::SupportClosed { .. } => "support_closed",
            ViolationCause::RuleChanged => "rule_changed",
        }
    }
}

/// The role of an entity class (`entity_class.role`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClassRole {
    /// No special role.
    #[default]
    Plain,
    /// A 0-D class whose entities are groups.
    Group,
    /// A 2-D link class: a link (a, b) reads "a requires b"
    /// (`requires_edge`). In a scenario where the link applies, an explicit
    /// deactivation of b (own, or propagated to b) makes a inactive unless
    /// a has its own activation row.
    Requires,
    /// A 2-D link class: a link (a, b) reads "a excludes b": they should
    /// not both be active in a scenario where the link applies
    /// (`excludes_edge`). No effect on resolution; reported by the advisory
    /// `audit_excludes_violation`.
    Excludes,
    /// An N-D class (2 or more dimensions) whose dimension 1 is a class of
    /// role `Group`: an entity (g, m2, …, mn) says the tuple (m2, …, mn) is
    /// a member of the group g (`group_member`). No parameter definitions.
    /// Its entities are ordinary N-D entities (the element rule; no
    /// propagation from a group to its members).
    Membership,
    /// `Membership` whose entities also carry parameters.
    MembershipParam,
}

impl ClassRole {
    /// The stored tag (`'plain'`, `'group'`, `'requires'`, `'excludes'`,
    /// `'membership'`, `'membership_param'`).
    pub fn tag(self) -> &'static str {
        match self {
            ClassRole::Plain => "plain",
            ClassRole::Group => "group",
            ClassRole::Requires => "requires",
            ClassRole::Excludes => "excludes",
            ClassRole::Membership => "membership",
            ClassRole::MembershipParam => "membership_param",
        }
    }

    /// Parse a stored or user-given tag (case-insensitive).
    pub fn parse(s: &str) -> Option<ClassRole> {
        match fold(s.trim()).as_str() {
            "plain" => Some(ClassRole::Plain),
            "group" => Some(ClassRole::Group),
            "requires" => Some(ClassRole::Requires),
            "excludes" => Some(ClassRole::Excludes),
            "membership" => Some(ClassRole::Membership),
            "membership_param" => Some(ClassRole::MembershipParam),
            _ => None,
        }
    }

    /// Whether this is a link role (`Requires` or `Excludes`): the class's
    /// entities are 2-D links whose activation is their own rows only
    /// (exempt from propagation and from the element rule).
    pub fn is_link(self) -> bool {
        matches!(self, ClassRole::Requires | ClassRole::Excludes)
    }

    /// Whether this is a membership role (`Membership` or
    /// `MembershipParam`): an N-D class whose dimension 1 is a group class.
    pub fn is_membership(self) -> bool {
        matches!(self, ClassRole::Membership | ClassRole::MembershipParam)
    }

    /// The number of dimensions a class of this role must have, if fixed:
    /// 0 for `Group`, 2 for the link roles. `None` for the membership
    /// roles, whose shape (2 or more dimensions, a group class at
    /// dimension 1) is checked as a whole.
    pub fn required_dims(self) -> Option<usize> {
        match self {
            ClassRole::Plain | ClassRole::Membership | ClassRole::MembershipParam => None,
            ClassRole::Group => Some(0),
            ClassRole::Requires | ClassRole::Excludes => Some(2),
        }
    }

    /// The smallest number of dimensions a class of this role may have: 2
    /// for the membership roles (a group and at least one member
    /// dimension), else the fixed count or 0.
    pub fn min_dims(self) -> usize {
        if self.is_membership() {
            2
        } else {
            self.required_dims().unwrap_or(0)
        }
    }
}

impl std::fmt::Display for ClassRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.tag())
    }
}

/// Which structural object an outcome concerns.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StructuralKind {
    Alternative,
    Scenario,
    ScenarioRanking,
    Activation,
    Entity,
    Class,
    Parameter,
    /// A relevance rule; the outcome id is the ruled class's id.
    RelevanceRule,
    /// An entity's geographic location (`entity_location`); the outcome id
    /// is the entity's id.
    Location,
    /// An entity's graph-layout position (`entity_layout`); the outcome id
    /// is the entity's id.
    Layout,
    /// A display mode (`display_mode`); the outcome id is the mode's id.
    DisplayMode,
    /// A class's presentation in a display mode
    /// (`entity_class_display_mode`); the outcome id is the class's id.
    ClassDisplay,
    /// A class's arc direction rule (`direction_rule`); the outcome id is
    /// the class's id.
    ClassDirection,
}

impl StructuralKind {
    /// The snake_case tag reports use (the Python skin's strings, and this
    /// type's serde and `Display` form).
    pub fn tag(self) -> &'static str {
        match self {
            StructuralKind::Alternative => "alternative",
            StructuralKind::Scenario => "scenario",
            StructuralKind::ScenarioRanking => "scenario_ranking",
            StructuralKind::Activation => "activation",
            StructuralKind::Entity => "entity",
            StructuralKind::Class => "class",
            StructuralKind::Parameter => "parameter",
            StructuralKind::RelevanceRule => "relevance_rule",
            StructuralKind::Location => "location",
            StructuralKind::Layout => "layout",
            StructuralKind::DisplayMode => "display_mode",
            StructuralKind::ClassDisplay => "class_display",
            StructuralKind::ClassDirection => "class_direction",
        }
    }
}

impl std::fmt::Display for StructuralKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.tag())
    }
}

/// What a structural change did: tell "created
/// a new object" from "it already existed", and "changed" from "already so".
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StructuralEffect {
    Created,
    Renamed,
    Updated,
    NoOp,
    Cleared,
}

impl StructuralEffect {
    /// The snake_case tag reports use (the Python skin's strings, and this
    /// type's serde and `Display` form).
    pub fn tag(self) -> &'static str {
        match self {
            StructuralEffect::Created => "created",
            StructuralEffect::Renamed => "renamed",
            StructuralEffect::Updated => "updated",
            StructuralEffect::NoOp => "no_op",
            StructuralEffect::Cleared => "cleared",
        }
    }
}

impl std::fmt::Display for StructuralEffect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.tag())
    }
}

/// One structural item's outcome, mapped back to the caller's `structural` vec
/// by `change_index`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StructuralOutcome {
    /// Position in the caller's `structural` vec.
    pub change_index: usize,
    pub kind: StructuralKind,
    /// The affected/created object id (0 where n/a, e.g. a cleared activation row).
    pub id: i64,
    pub effect: StructuralEffect,
}

// ---------------------------------------------------------------------------
// Purge (entity_descriptions_purge plan §3): a bulk, versioned close-out of
// every item in a named scope, in the same atomic commit as the call's other
// channels. Names, not ids; resolved lookup-only, case-insensitively.
// ---------------------------------------------------------------------------

/// What one purge request closes. Every filter name is
/// resolved lookup-only after the call's structural changes; an unknown or
/// blank name is refused, and so is a name a rename of the same call freed.
///
/// **True replace.** A purge closes everything in its scope except exactly
/// what the same call writes, at each scope's own level: a value key the
/// call writes (unchanged ones included), an activation or scenario
/// ranking it sets, an object it names or creates. Sparing goes
/// upward to the objects a spared row's identity references (an entity's
/// class and elements, a parameter's class and bound list, …); a spared
/// object keeps only its row and identity rows, and every dependent closes
/// unless spared at its own level.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PurgeScope {
    /// Values (all tiers, with their value metadata), optionally of one
    /// class, one parameter of it (`parameter` needs `class`), and one
    /// alternative. Never closes objects.
    Values {
        class: Option<String>,
        parameter: Option<String>,
        alternative: Option<String>,
    },
    /// Entities of one class (or all), with the full entity cascade: their
    /// values, activations, locations, graph positions, units, metadata and
    /// annotations, and the N-D entities that use them as elements.
    Entities { class: Option<String> },
    /// Activation rows, of one class's entities (or all) and one
    /// alternative (or all).
    Activations {
        class: Option<String>,
        alternative: Option<String>,
    },
    /// Every alternative except those named, with their values,
    /// activations and scenario rankings.
    Alternatives {
        #[serde(default)]
        except: Vec<String>,
    },
    /// Every scenario with its ranking.
    Scenarios,
    /// Every entity class except those named, with the full class cascade
    /// (entities, parameters, dimensions, display modes, direction rules,
    /// class-set membership, annotations, and the classes that use a purged
    /// class as a dimension).
    Classes {
        #[serde(default)]
        except: Vec<String>,
    },
    /// Every parameter definition (of one class, or all) with its types,
    /// defaults, values, units, value metadata, annotations and the
    /// direction rules that map its values.
    Parameters { class: Option<String> },
    /// Every value list except those named, with its members and
    /// annotations.
    ValueLists {
        #[serde(default)]
        except: Vec<String>,
    },
}

/// One purge request: a scope and its two opt-ins.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PurgeRequest {
    pub scope: PurgeScope,
    /// Allow the request to close objects outside its scope that its
    /// cascade reaches (N-D entities of other classes, classes that use a
    /// purged class as a dimension) and, for `ValueLists`, to remove the
    /// binding of a list a parameter outside every scope of the call still
    /// binds. Without it such a reach refuses the whole call, listing it.
    #[serde(default)]
    pub allow_outside_scope: bool,
    /// Allow a vocabulary request (`Classes`, `Parameters`, `ValueLists`) to
    /// close classes, parameters or lists that existed before the call on a
    /// template-stamped database. Without it the call is refused with
    /// `DbError::TemplateStampedPurge`.
    #[serde(default)]
    pub allow_on_template: bool,
}

impl PurgeRequest {
    /// A request with every opt-in off.
    pub fn new(scope: PurgeScope) -> Self {
        PurgeRequest {
            scope,
            allow_outside_scope: false,
            allow_on_template: false,
        }
    }
}

/// What one purge request did, in `WriteReport::purges`.
/// Counts come from the close-out statements' row counts: a row two
/// requests (or an object delete and a request) reach is counted once, by
/// the first that closed it.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PurgeOutcome {
    /// Position in the call's purge requests.
    pub request_index: usize,
    /// Rows closed: `object_rows` the objects and their identity rows,
    /// `per_table` the dependents (value tiers included).
    pub closed_out: CascadeCounts,
    /// Objects closed (their own rows, identity rows not counted).
    pub objects: usize,
    /// What the call's own writes spared: `object_rows` the objects in
    /// scope that survived, `per_table` the dependent rows the call
    /// re-states (values, activations, rankings, value
    /// metadata).
    pub spared: CascadeCounts,
    /// Value-list bindings removed (`ValueLists` with
    /// `allow_outside_scope`).
    pub unbound: usize,
}

/// Read-only preview of one purge request. Computed with
/// no survivors (nothing is written), so its counts, `outside_scope` and
/// `template_stamped` are upper bounds of what a call that also writes
/// would close.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PurgePreview {
    pub request_index: usize,
    /// Objects the request would close.
    pub objects: usize,
    /// Rows it would close, distinct per table.
    pub cascade: CascadeCounts,
    /// Its reach outside its scope (one entry per reached kind and class,
    /// with a count and a bounded sample); non-empty refuses the call
    /// without `allow_outside_scope`.
    pub outside_scope: Vec<Blocker>,
    /// Long-tier cells plus array elements in its scope (the memory guard).
    pub cells: u64,
    /// [`WarningKind::PurgeLarge`] when `cells` passes the threshold.
    pub warnings: Vec<Warning>,
    /// It would close vocabulary that exists on a template-stamped
    /// database (refused without `allow_on_template`).
    pub template_stamped: bool,
    /// The ruled classes (sorted) whose relevance support the request
    /// closes: a current rule of a class that stays, with a source class
    /// whose entities the request closes. The save checks those rules
    /// (refused with [`crate::error::DbError::RelevanceViolation`], or,
    /// with `delete_dependents`, widened to the dependents); the preview
    /// does not run that check, so its counts leave the dependents out.
    pub relevance_rules: Vec<String>,
}

/// Read-only preview of ONE object delete.
/// Carries BOTH framings of the same dependency set so the editor renders the
/// cascade preview or the restrict block from one call. The commit-time
/// `ObjectDeleteOutcome` is authoritative; this is a best-effort snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectDeletePreview {
    pub key_index: usize,
    pub kind: ObjectKind,
    pub found: bool,
    pub cascade: CascadeCounts,
    pub blockers: Vec<Blocker>,
}

// ---------------------------------------------------------------------------
// The metadata channel (`api::ChangeSet::metadata`)
// ---------------------------------------------------------------------------

/// A source, license or role, by id or by name (names are case-insensitive).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Ref {
    Id(i64),
    Name(String),
}

/// A pair of the pool, by id or by its `(name, value)`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PairRef {
    Id(i64),
    Pair { name: String, value: String },
}

/// What a link points at. A value link takes a source or a pair; values
/// reach licenses through their sources.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Target {
    Source(Ref),
    License(Ref),
    Pair(PairRef),
}

/// What an object link hangs on.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Subject {
    /// The dataset as a whole.
    Dataset,
    /// An entity, by its class and (0-D or N-D) name.
    Entity {
        class: String,
        name: String,
    },
    Class(String),
    Parameter {
        class: String,
        name: String,
    },
    Alternative(String),
    Scenario(String),
    Run(i64),
    Source(Ref),
    License(Ref),
    ValueList(String),
    Unit(String),
}

/// One value, by its four names.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ValueAddr {
    pub class: String,
    pub parameter: String,
    pub alternative: String,
    pub entity: String,
}

/// The role of a link: none, or a role created with `PutRole`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RoleSel {
    NoRole,
    Named(String),
}

/// One link: its target and role.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct LinkSpec {
    pub target: Target,
    pub role: RoleSel,
}

/// Where a keep / set / clear statement applies (precedence Value > Target
/// > Save).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Scope {
    /// Every value that gets a new version in this call (the per-save
    /// default).
    Save,
    /// Every value of one `(class, parameter, alternative)` that gets a new
    /// version in this call.
    Target {
        class: String,
        parameter: String,
        alternative: String,
    },
    /// One value. `Set` and `Clear` also apply when the value is unchanged
    /// (an edit of its links); `Keep` on an unchanged value is a no-op.
    Value(ValueAddr),
}

/// What happens to the links of a new value version.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Action {
    /// The new version keeps the old version's links.
    Keep,
    /// The new version has no links.
    Clear,
    /// The new version has exactly these links.
    Set(Vec<LinkSpec>),
}

/// The descriptive fields of a source (`PutSource` writes exactly these;
/// `None` clears a field). Dates are ISO `YYYY-MM-DD`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SourceFields {
    pub title: Option<String>,
    pub path: Option<String>,
    pub edition: Option<String>,
    pub publisher: Option<String>,
    pub issued: Option<String>,
    pub retrieved: Option<String>,
    pub citation: Option<String>,
    pub description: Option<String>,
}

/// The fields of a license. `policy` is an ODRL policy (JSON-LD), stored
/// as given and never interpreted; it must parse as JSON.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct LicenseFields {
    pub title: Option<String>,
    pub path: Option<String>,
    pub spdx: bool,
    pub policy: Option<String>,
}

/// One item of the metadata channel.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MetadataChange {
    /// Create the source (an unknown `Ref::Name`) or revise it to exactly
    /// `fields` (and `new_name`); `Ref::Id` never creates.
    PutSource {
        source: Ref,
        new_name: Option<String>,
        fields: SourceFields,
    },
    PutLicense {
        license: Ref,
        new_name: Option<String>,
        fields: LicenseFields,
    },
    /// The exact set of licenses of a source.
    SetSourceLicenses {
        source: Ref,
        licenses: Vec<Ref>,
    },
    /// Create a pair (no-op when it exists; a key that differs from an
    /// existing key only in case is stored in the existing spelling).
    CreatePair {
        name: String,
        value: String,
    },
    /// A pair's new value (same id).
    RevisePair {
        pair: PairRef,
        value: String,
    },
    /// Re-spell or rename the key of every pair of `current`.
    RenamePairKey {
        current: String,
        new_name: String,
    },
    /// Create or revise a role.
    PutRole {
        role: Ref,
        new_name: Option<String>,
        description: Option<String>,
        iri: Option<String>,
    },
    /// Set (or with `None`, clear) a user or tool database property.
    SetProperty {
        key: String,
        value: Option<String>,
    },
    /// Delete a source; without `cascade` a remaining link restricts it.
    DeleteSource {
        source: Ref,
        cascade: bool,
    },
    DeleteLicense {
        license: Ref,
        cascade: bool,
    },
    DeletePair {
        pair: PairRef,
        cascade: bool,
    },
    /// Delete a role (restricted while any link uses it).
    DeleteRole {
        role: Ref,
    },
    Link {
        subject: Subject,
        link: LinkSpec,
    },
    Unlink {
        subject: Subject,
        target: Target,
        role: RoleSel,
    },
    LinkValue {
        value: ValueAddr,
        link: LinkSpec,
    },
    UnlinkValue {
        value: ValueAddr,
        target: Target,
        role: RoleSel,
    },
    /// A keep / set / clear statement for new value versions.
    ValueMetadata {
        scope: Scope,
        action: Action,
    },
}

/// The kind of object a metadata outcome is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetadataKind {
    Source,
    License,
    SourceLicenses,
    Pair,
    Role,
    Property,
    Link,
    ValueLink,
    ValueMetadata,
}

impl MetadataKind {
    /// The snake_case tag reports use (the Python skin's strings, and this
    /// type's serde and `Display` form).
    pub fn tag(self) -> &'static str {
        match self {
            MetadataKind::Source => "source",
            MetadataKind::License => "license",
            MetadataKind::SourceLicenses => "source_licenses",
            MetadataKind::Pair => "pair",
            MetadataKind::Role => "role",
            MetadataKind::Property => "property",
            MetadataKind::Link => "link",
            MetadataKind::ValueLink => "value_link",
            MetadataKind::ValueMetadata => "value_metadata",
        }
    }
}

impl std::fmt::Display for MetadataKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.tag())
    }
}

/// What one metadata item did.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MetadataEffect {
    Created,
    Updated,
    Renamed,
    NoOp,
    Cleared,
    Deleted,
    /// A delete without `cascade` blocked by links (nothing closed).
    Restricted,
    /// The item's subject or value was deleted by this call
    /// (`CoveredWrites::DeleteWins`); nothing was done.
    DroppedByDelete,
}

impl MetadataEffect {
    /// The snake_case tag reports use (the Python skin's strings, and this
    /// type's serde and `Display` form).
    pub fn tag(self) -> &'static str {
        match self {
            MetadataEffect::Created => "created",
            MetadataEffect::Updated => "updated",
            MetadataEffect::Renamed => "renamed",
            MetadataEffect::NoOp => "no_op",
            MetadataEffect::Cleared => "cleared",
            MetadataEffect::Deleted => "deleted",
            MetadataEffect::Restricted => "restricted",
            MetadataEffect::DroppedByDelete => "dropped_by_delete",
        }
    }
}

impl std::fmt::Display for MetadataEffect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.tag())
    }
}

/// One metadata item's outcome (`WriteReport::metadata`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataOutcome {
    /// The item's position in `ChangeSet::metadata`.
    pub item_index: usize,
    pub kind: MetadataKind,
    /// The object's id (0 for a property, a statement or a key rename).
    pub id: i64,
    pub effect: MetadataEffect,
    /// Links closed by the item (a delete's cascade, a rename never).
    pub links_closed: usize,
    /// What restricted a delete (`Restricted`).
    pub blockers: Vec<Blocker>,
}

/// What happened to value links in one call (`WriteReport::value_links`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValueLinkCounts {
    /// Links a new value version kept (closed and reopened).
    pub kept: usize,
    /// Links set (inserted) by a statement or a `LinkValue`.
    pub set: usize,
    /// Links a statement or an `UnlinkValue` removed.
    pub cleared: usize,
    /// Links closed because their value was deleted by this call (a value
    /// delete, an object delete, a purge).
    pub closed_by_delete: usize,
    /// Links carried to another value (a template merge); 0 on the write
    /// path.
    pub carried: usize,
}

#[cfg(test)]
mod tests {
    use super::ScalarValue;

    #[test]
    fn report_tags_match_serde_and_display() {
        use super::{MetadataEffect as M, StructuralEffect as S, StructuralKind as K};
        let json = |v: serde_json::Value| v.as_str().unwrap().to_string();
        for e in [S::Created, S::Renamed, S::Updated, S::NoOp, S::Cleared] {
            assert_eq!(json(serde_json::to_value(e).unwrap()), e.tag());
            assert_eq!(e.to_string(), e.tag());
        }
        let all = [
            M::Created,
            M::Updated,
            M::Renamed,
            M::NoOp,
            M::Cleared,
            M::Deleted,
            M::Restricted,
            M::DroppedByDelete,
        ];
        for e in all {
            assert_eq!(json(serde_json::to_value(e).unwrap()), e.tag());
        }
        let tags: Vec<&str> = all.iter().map(|e| e.tag()).collect();
        assert_eq!(
            tags,
            [
                "created",
                "updated",
                "renamed",
                "no_op",
                "cleared",
                "deleted",
                "restricted",
                "dropped_by_delete"
            ]
        );
        assert_eq!(S::NoOp.tag(), M::NoOp.tag());
        assert_eq!(K::Class.tag(), super::ObjectKind::Class.tag());
        assert_eq!(K::Parameter.tag(), super::ObjectKind::Parameter.tag());
        assert_eq!(json(serde_json::to_value(K::Class).unwrap()), "class");
    }

    #[test]
    fn new_kind_tags_match_serde() {
        use super::StructuralKind as K;
        for k in [
            K::Location,
            K::Layout,
            K::DisplayMode,
            K::ClassDisplay,
            K::ClassDirection,
        ] {
            assert_eq!(serde_json::to_value(k).unwrap(), k.tag());
        }
    }

    /// A serialized `SetEntityLayout` must carry `position`: a missing key
    /// is an error, never a clear; `null` is the clear.
    #[test]
    fn set_entity_layout_position_is_required_in_serde() {
        use super::StructuralChange as SC;
        let missing = r#"{"SetEntityLayout": {"class": "node", "entity": "n1"}}"#;
        let err = serde_json::from_str::<SC>(missing).unwrap_err();
        assert!(err.to_string().contains("position"), "{err}");
        let clear = r#"{"SetEntityLayout": {"class": "node", "entity": "n1", "position": null}}"#;
        assert_eq!(
            serde_json::from_str::<SC>(clear).unwrap(),
            SC::SetEntityLayout {
                class: "node".into(),
                entity: "n1".into(),
                position: None
            }
        );
        let set =
            r#"{"SetEntityLayout": {"class": "node", "entity": "n1", "position": [1.5, -2.0]}}"#;
        let v = serde_json::from_str::<SC>(set).unwrap();
        assert_eq!(
            serde_json::from_str::<SC>(&serde_json::to_string(&v).unwrap()).unwrap(),
            v
        );
        assert!(
            matches!(v, SC::SetEntityLayout { position: Some((x, y)), .. } if x == 1.5 && y == -2.0)
        );
    }

    #[test]
    fn float_identity_string_is_canonical() {
        // -0.0 and 0.0 are one stored value, so one identity; every NaN too.
        let f = |x: f64| ScalarValue::Float(x).identity_string();
        assert_eq!(f(-0.0), f(0.0));
        let nans = [
            0x7ff8_0000_0000_0000u64,
            0xfff8_0000_0000_0000,
            0x7ff0_0000_0000_0001,
            0x7fff_ffff_ffff_ffff,
            0xfff0_0000_0000_0001,
        ];
        for b in nans {
            assert_eq!(f(f64::from_bits(b)), f(f64::NAN), "{b:#018x}");
        }
        assert_ne!(f(1.5), f(-1.5));
    }
}
