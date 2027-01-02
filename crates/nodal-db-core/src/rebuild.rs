//! The shared whole-file rebuild machinery (moved out of `compaction`
//! unchanged): the base-table catalog maps ([`TABLE_ORDER`],
//! [`GENERATED_COLUMNS`], [`CLUSTER_KEYS`]), real-column discovery and the
//! catalog drift check, the read-only source ATTACH, the sequence restore, and
//! the temp-file durability helpers.
//!
//! Two callers share it: [`crate::compaction`] (a verbatim repack of the same
//! file) and [`crate::extract`] (a history-free copy into a new file). One set
//! of maps, so a schema edit touches one module, not two. Compaction's own
//! temp naming, orphan sweep and baseline sidecar stay in `compaction`: their
//! prefixes are part of its on-disk contract.

use std::fs;
use std::path::{Path, PathBuf};

use duckdb::{Connection, OptionalExt};

use crate::compaction::SCHEMA_VERSION;
use crate::error::DbError;
use crate::held::patiently;

/// Base tables in a safe insertion order. The ONLY engine-enforced FKs
/// are `→ commit(id)` and `→ axis(id)` (verified across `001–065`), so
/// **`commit` first, then `axis`, then the rest in any order** satisfies every
/// referential constraint. `value_array_hist` carries no FK by design.
pub(crate) const TABLE_ORDER: &[&str] = &[
    // FK targets first.
    "commit",
    "axis",
    // References commit only (`at_commit`, `horizon_commit`); append-only
    // erasure trace (erasure_compaction_plan §1.1) — copied verbatim like
    // every base table (§4.2: erased rows are simply not there, so compaction
    // stays copy-verbatim-and-self-check).
    "erasure_marker",
    // The rest — no remaining engine FKs to order among.
    "database_property",
    "metadata_pair",
    "source",
    "license",
    "source_license",
    "metadata_role",
    "object_metadata_link",
    "value_metadata_link",
    "run",
    "alternative",
    "scenario",
    "scenario_alternative",
    "entity_alternative",
    "axis_datetime",
    "axis_period",
    "axis_label",
    "axis_integer",
    "axis_float",
    "axis_time_pattern",
    "display_mode",
    "entity_class_display_mode",
    "direction_rule",
    "entity_class",
    "class_set",
    "class_set_member",
    "entity_class_dimension",
    "relevance_rule",
    "entity",
    "entity_element",
    "entity_location",
    "entity_layout",
    "units_of_measure",
    "parameter_value_list",
    "list_value",
    "parameter_definition",
    "entity_parameter_unit",
    "parameter_type",
    "parameter_type_dimension",
    "value_scalar",
    "value_long",
    "value_array",
    "value_array_hist",
    "definition_value_scalar",
    "definition_value_long",
    "definition_value_array",
    "semantic_annotation",
];

/// How the history-free extract selects one base table's rows
/// (`crate::extract`). Compaction copies every row of every table and never
/// consults this map; only the extract's own catalog check requires coverage,
/// so a new table can never make a compaction on the commit path fail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Selection {
    /// `commit`: every commit up to the horizon, verbatim.
    CommitLog,
    /// Append-only trace tables (`erasure_marker`, `run`): kept (as of N:
    /// filtered to what existed at N).
    Trace,
    /// Every table with a `valid_to_commit` column except `value_array_hist`:
    /// the rows valid at the horizon.
    Versioned,
    /// `value_array`: all live rows (as of N: live rows from <= N plus the
    /// `_hist` rows valid at N, promoted to live).
    ArrayLive,
    /// `value_array_hist`: never carried (as of N it feeds `ArrayLive`).
    ArrayHist,
    /// `axis`: only the axes the carried value rows reference.
    Axis,
    /// The six `axis_*` child tables: the children of the carried axes.
    AxisChild,
}

/// The extract's selection class per base table. Must cover every
/// [`TABLE_ORDER`] entry exactly (checked by [`check_selection`]).
pub(crate) const SELECTION: &[(&str, Selection)] = &[
    ("commit", Selection::CommitLog),
    ("axis", Selection::Axis),
    ("erasure_marker", Selection::Trace),
    ("database_property", Selection::Versioned),
    ("metadata_pair", Selection::Versioned),
    ("source", Selection::Versioned),
    ("license", Selection::Versioned),
    ("source_license", Selection::Versioned),
    ("metadata_role", Selection::Versioned),
    ("object_metadata_link", Selection::Versioned),
    ("value_metadata_link", Selection::Versioned),
    ("run", Selection::Trace),
    ("alternative", Selection::Versioned),
    ("scenario", Selection::Versioned),
    ("scenario_alternative", Selection::Versioned),
    ("entity_alternative", Selection::Versioned),
    ("axis_datetime", Selection::AxisChild),
    ("axis_period", Selection::AxisChild),
    ("axis_label", Selection::AxisChild),
    ("axis_integer", Selection::AxisChild),
    ("axis_float", Selection::AxisChild),
    ("axis_time_pattern", Selection::AxisChild),
    ("display_mode", Selection::Versioned),
    ("entity_class_display_mode", Selection::Versioned),
    ("direction_rule", Selection::Versioned),
    ("entity_class", Selection::Versioned),
    ("class_set", Selection::Versioned),
    ("class_set_member", Selection::Versioned),
    ("entity_class_dimension", Selection::Versioned),
    ("relevance_rule", Selection::Versioned),
    ("entity", Selection::Versioned),
    ("entity_element", Selection::Versioned),
    ("entity_location", Selection::Versioned),
    ("entity_layout", Selection::Versioned),
    ("units_of_measure", Selection::Versioned),
    ("parameter_value_list", Selection::Versioned),
    ("list_value", Selection::Versioned),
    ("parameter_definition", Selection::Versioned),
    ("entity_parameter_unit", Selection::Versioned),
    ("parameter_type", Selection::Versioned),
    ("parameter_type_dimension", Selection::Versioned),
    ("value_scalar", Selection::Versioned),
    ("value_long", Selection::Versioned),
    ("value_array", Selection::ArrayLive),
    ("value_array_hist", Selection::ArrayHist),
    ("definition_value_scalar", Selection::Versioned),
    ("definition_value_long", Selection::Versioned),
    ("definition_value_array", Selection::Versioned),
    ("semantic_annotation", Selection::Versioned),
];

/// The selection class of one table; a table missing from [`SELECTION`] is a
/// hard error (the same drift discipline as [`cluster_order`]).
pub(crate) fn selection_for(table: &str) -> Result<Selection, DbError> {
    SELECTION
        .iter()
        .find(|(t, _)| *t == table)
        .map(|(_, s)| *s)
        .ok_or_else(|| {
            DbError::Api(format!(
                "extract catalog drift: table {table:?} has no SELECTION entry \
                 (a schema edit added a table; update rebuild::SELECTION)"
            ))
        })
}

/// The extract's catalog check for [`SELECTION`], against the live real
/// columns: every table is classed, no class names a missing table, and the
/// classes agree with the columns (`Versioned` iff the table has a
/// `valid_to_commit` column, apart from `value_array_hist`; `AxisChild`
/// tables carry `axis_id`). Not part of compaction's [`check_catalog`].
pub(crate) fn check_selection(real_cols: &[(String, Vec<String>)]) -> Result<(), DbError> {
    if SELECTION.len() != TABLE_ORDER.len() {
        return Err(DbError::Api(format!(
            "extract catalog drift: SELECTION has {} entries, TABLE_ORDER {} \
             (update rebuild::SELECTION)",
            SELECTION.len(),
            TABLE_ORDER.len()
        )));
    }
    for (table, cols) in real_cols {
        let class = selection_for(table)?;
        let has = |c: &str| cols.iter().any(|x| x == c);
        let ok = match class {
            Selection::Versioned => has("valid_to_commit"),
            Selection::ArrayHist => has("valid_to_commit") && has("array_id"),
            Selection::AxisChild => has("axis_id") && !has("valid_to_commit"),
            Selection::CommitLog | Selection::Trace | Selection::ArrayLive | Selection::Axis => {
                !has("valid_to_commit")
            }
        };
        if !ok {
            return Err(DbError::Api(format!(
                "extract catalog drift: table {table:?} no longer fits its selection \
                 class {class:?} (update rebuild::SELECTION)"
            )));
        }
    }
    Ok(())
}

/// The authoritative per-table `GENERATED ALWAYS AS … VIRTUAL` column set.
/// These recompute from
/// the base columns and CANNOT be inserted into, so they are excluded from both
/// the copy and the self-check hash. Tables absent from this list have no
/// generated columns.
///
/// **R3 (honest drift guard):** `information_schema.columns.is_generated` is
/// NULL for VIRTUAL columns on the bundled engine, so the runtime cross-check
/// ([`check_catalog`]) can only confirm these names STILL EXIST and that the set
/// of base tables is unchanged — it cannot confirm a listed column is still
/// *generated*, nor detect a NEW generated column added within an existing
/// table. Keyed to [`SCHEMA_VERSION`]; retire this map once a bundled DuckDB
/// reliably populates the standard flag.
pub(crate) const GENERATED_COLUMNS: &[(&str, &[&str])] = &[
    ("database_property", &["cur_key"]),
    ("metadata_pair", &["cur_id", "cur_name", "cur_val"]),
    ("source", &["cur_id", "cur_name"]),
    ("license", &["cur_id", "cur_name"]),
    ("source_license", &["cur_s", "cur_l"]),
    ("metadata_role", &["cur_id", "cur_name"]),
    (
        "object_metadata_link",
        &["cur_ot", "cur_o", "cur_tk", "cur_t", "cur_r"],
    ),
    (
        "value_metadata_link",
        &["cur_tk", "cur_t", "cur_r", "cur_a", "cur_p", "cur_e"],
    ),
    ("display_mode", &["cur_id", "cur_name"]),
    ("entity_class_display_mode", &["cur_dm", "cur_ec"]),
    ("direction_rule", &["cur_c", "cur_k", "cur_v"]),
    ("alternative", &["cur_id", "cur_name"]),
    ("scenario", &["cur_id", "cur_name"]),
    ("scenario_alternative", &["cur_s", "cur_a", "cur_r"]),
    ("entity_alternative", &["cur_e", "cur_a"]),
    ("value_scalar", &["ce", "cp", "ca"]),
    ("value_long", &["ce", "cp", "ca", "c1", "c2", "c3", "c4"]),
    ("definition_value_scalar", &["cp", "cs"]),
    (
        "definition_value_long",
        &["cp", "cs", "c1", "c2", "c3", "c4"],
    ),
    ("definition_value_array", &["cp", "cs"]),
    ("entity_class", &["cur_id", "cur_name"]),
    ("class_set", &["cur_id", "cur_name"]),
    ("class_set_member", &["cur_s", "cur_c"]),
    ("entity_class_dimension", &["cur_c", "cur_p"]),
    ("relevance_rule", &["cur_k", "cur_p", "cur_t", "cur_q"]),
    ("entity", &["cur_id", "cur_cls", "cur_name"]),
    ("entity_element", &["cur_e", "cur_p"]),
    ("entity_location", &["cur_e"]),
    ("entity_layout", &["cur_e"]),
    ("units_of_measure", &["cur_id", "cur_name"]),
    ("parameter_value_list", &["cur_id", "cur_name"]),
    ("list_value", &["cur_id", "cur_l", "cur_o"]),
    ("parameter_definition", &["cur_id", "cur_cls", "cur_name"]),
    ("entity_parameter_unit", &["cur_e", "cur_p"]),
    ("parameter_type", &["cur_id"]),
    ("parameter_type_dimension", &["cur_t", "cur_p"]),
    ("semantic_annotation", &["cur_id"]),
];

/// Generated columns for one table (empty slice if none).
fn generated_for(table: &str) -> &'static [&'static str] {
    GENERATED_COLUMNS
        .iter()
        .find(|(t, _)| *t == table)
        .map(|(_, c)| *c)
        .unwrap_or(&[])
}

/// Per-table clustering key columns for the rebuild copy's `ORDER BY`.
/// The rule, applied uniformly by [`cluster_order`]:
///
///   - table has a `valid_to_commit` column (from/to tiers and all narrow
///     versioned tables; also `value_array_hist`, whose liveness expression is
///     constant-false) ⇒ `ORDER BY (valid_to_commit IS NULL) DESC,
///     valid_to_commit, <keys>, valid_from_commit` — **current-first**; the
///     current prefix is in key order (its `valid_to_commit` is all NULL);
///     the closed rows are grouped **by close commit**, then key, then
///     history order;
///   - otherwise (append-only tables, axis children, the all-live
///     `value_array`) ⇒ `ORDER BY <keys>` — natural/key order, locality only.
///
/// **Mechanism, stated correctly**:
/// the current-first win is **cheap contiguous validity-vector filtering**
/// (~2× faster current-state scans on a 2 M-row/50%-dead fixture), NOT
/// row-group skipping — 1.5.5 does not use null-count segment stats to
/// eliminate row groups on `valid_to_commit IS NULL`; both layouts scan every
/// row. Min/max zone maps DO prune on the sortable key columns (verified), so
/// the key part buys genuine skipping for keyed reads. Insertion order
/// verifiably persists through CHECKPOINT and reopen. The B3 self-check is
/// order-independent (`count` + `bit_xor(hash(...))`), so clustering needs
/// zero self-check changes; determinism costs no flag surface, and the sort
/// is bounded by compaction already being a whole-file rewrite.
///
/// **Closed rows by close commit.** The first cut sorted closed rows
/// by key, which interleaves every cell's versions. DuckDB keeps a hidden
/// persistent ART for each `REFERENCES` (not listed in `duckdb_indexes()`);
/// with the row ids of one commit scattered, the two commit-FK ARTs of
/// `value_long` grew ≈9×, and `valid_from_commit` / `valid_to_commit` /
/// `version` lost their run-length encoding. Compaction then grew
/// history-heavy files (1.81 → 2.94 GB at 228 M rows); by close commit it
/// shrinks them (→ 1.38 GB). The trade: closed rows lose per-key locality
/// (a cell's history spans close-commit groups, so key-filtered history
/// reads prune less) and gain min/max pruning on `valid_to_commit` (the
/// as-of pruning route §4.1 names). Current rows are unaffected.
///
/// Every listed column is validated against the live catalog at repack time
/// ([`cluster_order`] hard-errors on a missing column), so this map cannot
/// silently drift from the DDL. Every TABLE_ORDER entry must appear here.
pub(crate) const CLUSTER_KEYS: &[(&str, &[&str])] = &[
    // Append-only: id / natural key (verbatim order).
    ("commit", &["id"]),
    ("axis", &["id"]),
    ("erasure_marker", &["id"]),
    ("run", &["id"]),
    ("axis_datetime", &["axis_id", "pos"]),
    ("axis_period", &["axis_id", "pos"]),
    ("axis_label", &["axis_id", "pos"]),
    ("axis_integer", &["axis_id", "pos"]),
    ("axis_float", &["axis_id", "pos"]),
    ("axis_time_pattern", &["axis_id", "pos", "term_no"]),
    // All-live array tier: key triple (locality only — no validity column).
    (
        "value_array",
        &["entity_id", "parameter_definition_id", "alternative_id"],
    ),
    // History twin: key triple (+ valid_from via the uniform versioned rule).
    (
        "value_array_hist",
        &["entity_id", "parameter_definition_id", "alternative_id"],
    ),
    // From/to value tiers: key triple (long adds its position tuple).
    (
        "value_scalar",
        &["entity_id", "parameter_definition_id", "alternative_id"],
    ),
    (
        "value_long",
        &[
            "entity_id",
            "parameter_definition_id",
            "alternative_id",
            "i1_pos",
            "i2_pos",
            "i3_pos",
            "i4_pos",
        ],
    ),
    (
        "definition_value_scalar",
        &["parameter_definition_id", "slot"],
    ),
    (
        "definition_value_long",
        &[
            "parameter_definition_id",
            "slot",
            "i1_pos",
            "i2_pos",
            "i3_pos",
            "i4_pos",
        ],
    ),
    (
        "definition_value_array",
        &["parameter_definition_id", "slot"],
    ),
    // Narrow versioned tables: their identity/key columns.
    ("database_property", &["key"]),
    ("metadata_pair", &["id"]),
    ("source", &["id"]),
    ("license", &["id"]),
    ("source_license", &["source_id", "license_id"]),
    ("metadata_role", &["id"]),
    (
        "object_metadata_link",
        &["object_type", "object_id", "target_kind", "target_id"],
    ),
    (
        "value_metadata_link",
        &[
            "entity_id",
            "parameter_definition_id",
            "alternative_id",
            "target_kind",
            "target_id",
        ],
    ),
    ("alternative", &["id"]),
    ("scenario", &["id"]),
    ("scenario_alternative", &["scenario_id", "alternative_id"]),
    ("entity_alternative", &["entity_id", "alternative_id"]),
    ("display_mode", &["id"]),
    (
        "entity_class_display_mode",
        &["display_mode_id", "entity_class_id"],
    ),
    (
        "direction_rule",
        &["entity_class_id", "value_kind", "value_text"],
    ),
    ("entity_class", &["id"]),
    ("class_set", &["id"]),
    ("class_set_member", &["class_set_id", "member_class_id"]),
    ("entity_class_dimension", &["entity_class_id", "position"]),
    (
        "relevance_rule",
        &[
            "entity_class_id",
            "positions",
            "target_class_id",
            "target_positions",
        ],
    ),
    ("entity", &["id"]),
    ("entity_element", &["entity_id", "position"]),
    ("entity_location", &["entity_id"]),
    ("entity_layout", &["entity_id"]),
    ("units_of_measure", &["id"]),
    ("parameter_value_list", &["id"]),
    ("list_value", &["id"]),
    ("parameter_definition", &["id"]),
    (
        "entity_parameter_unit",
        &["entity_id", "parameter_definition_id"],
    ),
    ("parameter_type", &["id"]),
    (
        "parameter_type_dimension",
        &["parameter_type_id", "position"],
    ),
    ("semantic_annotation", &["id"]),
];

/// The `ORDER BY` clause for one table's rebuild copy (see [`CLUSTER_KEYS`]).
/// Hard-errors on a table missing from the map or a key column absent from the
/// live catalog (`real_cols` — the same drift discipline as [`check_catalog`]).
pub(crate) fn cluster_order(table: &str, real_cols: &[String]) -> Result<String, DbError> {
    let keys = CLUSTER_KEYS
        .iter()
        .find(|(t, _)| *t == table)
        .map(|(_, k)| *k)
        .ok_or_else(|| {
            DbError::Api(format!(
                "compaction catalog drift: table {table:?} has no CLUSTER_KEYS entry \
                 (a schema edit added a table; update rebuild::CLUSTER_KEYS)"
            ))
        })?;
    for k in keys {
        if !real_cols.iter().any(|c| c == k) {
            return Err(DbError::Api(format!(
                "compaction catalog drift: cluster key column {k:?} of table {table:?} \
                 is gone (update rebuild::CLUSTER_KEYS)"
            )));
        }
    }
    let mut parts: Vec<String> = Vec::with_capacity(keys.len() + 2);
    let versioned = real_cols.iter().any(|c| c == "valid_to_commit");
    if versioned {
        // Current-first (D-E4): live rows form one contiguous prefix.
        parts.push("(\"valid_to_commit\" IS NULL) DESC".to_string());
        // Closed rows grouped by CLOSE COMMIT before the keys (D-E4 amended
        // 2026-10-24, `specs/compaction_growth_FINDINGS.md`). Key-first order
        // interleaves the versions of each cell, which scatters the row ids
        // of one commit id; that bloats the engine's hidden FK indexes on
        // `valid_from_commit` / `valid_to_commit` → `commit` (≈9× on
        // history-heavy long tables) and drops the commit columns (and
        // `version`) from RLE to bit-packing. Net: compaction GREW such
        // files (1.81 → 2.94 GB); this order shrinks them. Current rows
        // all tie on NULL here, so they still fall through to key order.
        parts.push(q("valid_to_commit"));
    }
    parts.extend(keys.iter().map(|k| q(k)));
    if versioned {
        parts.push(q("valid_from_commit"));
    }
    Ok(format!(" ORDER BY {}", parts.join(", ")))
}

/// Quote a SQL identifier (double-quote, embedded `"` doubled). Every table and
/// column name flows through this so reserved words (`commit`, `values`,
/// `timestamp`, `user`, …) are always safe.
pub(crate) fn q(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

/// Confirm the freshly-init'd temp seeded [`SCHEMA_VERSION`] (guards the const
/// against DDL drift). Read before B1 wipes `database_property`.
pub(crate) fn assert_temp_schema_version(conn: &Connection) -> Result<(), DbError> {
    let v: String = crate::property::read(conn, "schema_version")?.unwrap_or_default();
    if !crate::compaction::is_current_schema_version(&v) {
        return Err(DbError::Api(format!(
            "internal: fresh temp seeded schema_version {v:?} != compaction::SCHEMA_VERSION \
             {SCHEMA_VERSION:?} — the const has drifted from the DDL"
        )));
    }
    Ok(())
}

/// Per-table ordered real (insertable) columns: catalog columns minus the
/// [`GENERATED_COLUMNS`] set, in `ordinal_position` order. Ordered so the copy's
/// INSERT list and SELECT list line up positionally.
pub(crate) fn discover_real_columns(
    conn: &Connection,
) -> Result<Vec<(String, Vec<String>)>, DbError> {
    let mut out = Vec::with_capacity(TABLE_ORDER.len());
    for table in TABLE_ORDER {
        let mut stmt = conn.prepare(
            "SELECT column_name FROM information_schema.columns \
             WHERE table_name = ? ORDER BY ordinal_position",
        )?;
        let names: Vec<String> = stmt
            .query_map([table], |r| r.get::<_, String>(0))?
            .collect::<Result<_, _>>()?;
        let gen = generated_for(table);
        let real: Vec<String> = names
            .into_iter()
            .filter(|c| !gen.contains(&c.as_str()))
            .collect();
        out.push((table.to_string(), real));
    }
    Ok(out)
}

/// R3 cross-check against the live temp catalog: (a) the set of base tables is
/// exactly [`TABLE_ORDER`]; (b) every column named in [`GENERATED_COLUMNS`]
/// still exists on its table. Hard-error on any divergence.
pub(crate) fn check_catalog(
    conn: &Connection,
    real_cols: &[(String, Vec<String>)],
) -> Result<(), DbError> {
    // (a) base-table set.
    let mut stmt = conn.prepare(
        "SELECT table_name FROM information_schema.tables WHERE table_type = 'BASE TABLE'",
    )?;
    let mut found: Vec<String> = stmt
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<Result<_, _>>()?;
    found.sort();
    let mut expected: Vec<String> = TABLE_ORDER.iter().map(|t| t.to_string()).collect();
    expected.sort();
    if found != expected {
        return Err(DbError::Api(format!(
            "compaction catalog drift: base tables {found:?} != known set {expected:?} \
             (a schema edit added/removed a table; update rebuild::TABLE_ORDER + \
             GENERATED_COLUMNS)"
        )));
    }
    // (b) each mapped generated column still exists on its table. Rebuild the
    // full column list per table (real + generated) from the catalog to check
    // presence.
    for (table, gens) in GENERATED_COLUMNS {
        let mut cstmt = conn
            .prepare("SELECT column_name FROM information_schema.columns WHERE table_name = ?")?;
        let cols: Vec<String> = cstmt
            .query_map([table], |r| r.get::<_, String>(0))?
            .collect::<Result<_, _>>()?;
        for g in *gens {
            if !cols.iter().any(|c| c == g) {
                return Err(DbError::Api(format!(
                    "compaction catalog drift: generated column {g:?} of table {table:?} is gone \
                     (update rebuild::GENERATED_COLUMNS)"
                )));
            }
        }
    }
    // Also fail if any table produced an empty real-column list (impossible for
    // the real schema; catches a wholesale-generated map mistake).
    for (table, real) in real_cols {
        if real.is_empty() {
            return Err(DbError::Api(format!(
                "compaction: table {table:?} has no real columns to copy \
                 (GENERATED_COLUMNS over-claims)"
            )));
        }
    }
    Ok(())
}

/// The catalog alias every rebuild attaches its source under. Deliberately
/// unlikely as a file stem: DuckDB names a database's default catalog after
/// its file name up to the first dot (the rebuild's temp is
/// `rebuild.duckdb`, catalog `rebuild`; a caller's own temp could be
/// `src.duckdb...`, catalog `src`), and an alias equal to that name makes
/// `ATTACH` fail ("database with name ... already exists").
/// [`attach_source_ro`] refuses the remaining collision loudly.
pub(crate) const SRC: &str = "nodal_rebuild_source";

/// ATTACH the source read-only on the temp connection, mapping a busy file lock
/// to [`DbError::Busy`] (same UX as a busy commit). `conn` must come from
/// [`crate::conn::open_for_rebuild`] for this `src_path`: it is the one
/// connection allowed to attach exactly this file (engine rule 12); the
/// path is spelled the same way here ([`crate::conn::attach_path`]).
pub(crate) fn attach_source_ro(conn: &Connection, src_path: &Path) -> Result<(), DbError> {
    let path = crate::conn::attach_path(src_path)?;
    let current: String = conn.query_row("SELECT current_database()", [], |r| r.get(0))?;
    if current == SRC {
        return Err(DbError::Api(format!(
            "the database file name {:?} collides with the rebuild's internal catalog \
             alias; rename the file",
            src_path.display().to_string()
        )));
    }
    // Single-quote-escape the path for the SQL literal.
    let lit = path.replace('\'', "''");
    let sql = format!("ATTACH '{lit}' AS {SRC} (READ_ONLY)");
    conn.execute_batch(&sql).map_err(|e| {
        if crate::reader::is_busy(src_path, false, &e) {
            DbError::Busy {
                attempts: 1,
                path: src_path.to_path_buf(),
                waited: std::time::Duration::ZERO,
                holder: crate::error::BusyHolder::OtherProgram,
            }
        } else {
            DbError::Duckdb(e)
        }
    })?;
    // The source is read under `USE` (extract), where its `main` macros
    // resolve before the built-ins: the shadowing guard covers it too
    // (engine rule 8). Uncached: one listing per rebuild.
    crate::conn::check_no_shadowed_builtins(conn)
}

/// Restore each fresh sequence to the source's state (B2, confirmed on bundled
/// 1.5.5; re-verified on 2.0.0). The fresh sequences sit at their DDL start after `init_schema`; left
/// there, the next auto-created id would be 1 and collide with copied ids /
/// violate a `one_current_*` index.
///
/// **Mechanism (B2 — locked):** `CREATE OR REPLACE SEQUENCE … START WITH n`
/// alone FAILS (dependency error — the column DEFAULT `nextval('seq')` depends
/// on it) and `ALTER SEQUENCE … RESTART` is unimplemented. The working dance is
/// per sequence: DROP the column DEFAULT → `CREATE OR REPLACE … START WITH n` →
/// re-add the DEFAULT.
///
/// `n = last_value + increment_by` so the NEXT `nextval` equals it (mirrors the
/// source's last handed-out id; DuckDB `nextval` is non-transactional so
/// mirroring `last_value` — not `max(id)+1` — is the non-destructive bar). A
/// source sequence that has handed out nothing (`last_value` NULL) restarts at
/// the source's `start_value`: after a rebuild every sequence is re-created
/// with `START WITH n` and reports NULL until its next use, so a second
/// rebuild must carry `n`, not fall back to the DDL start.
///
/// **The whole sequence spec is re-emitted** (F10 fix): `INCREMENT BY`,
/// `MINVALUE`, `MAXVALUE` and `CYCLE` are read from the source and written back
/// with the new start. A bare `START WITH n` silently resets the increment to
/// 1, which for `seq_value_array` (stride 2) would let new `array_id`s fall next
/// to copied ones — dense id sets that DuckDB rewrites into range filters, so
/// payload reads lose the index scan. `n = last_value + increment_by` keeps the
/// ids' parity.
///
/// **B2b:** `duckdb_sequences()` returns rows for BOTH databases under ATTACH,
/// so the source state read is filtered by `database_name` ([`SRC`]).
pub(crate) fn restore_sequences(conn: &Connection) -> Result<(), DbError> {
    // (table, column, sequence) for every column whose DEFAULT is nextval('…').
    // Read from the temp's own catalog (main db).
    let mut stmt = conn.prepare(
        "SELECT table_name, column_name, column_default FROM information_schema.columns \
         WHERE column_default LIKE 'nextval(%' AND table_catalog = current_database() \
           AND table_schema = 'main'",
    )?;
    let mapping: Vec<(String, String, String)> = stmt
        .query_map([], |r| {
            let t: String = r.get(0)?;
            let c: String = r.get(1)?;
            let d: String = r.get(2)?;
            Ok((t, c, parse_seq_name(&d)))
        })?
        .collect::<Result<_, _>>()?;

    for (table, column, seq) in mapping {
        // Source state for THIS sequence (B2b: filter by database_name).
        let row: Option<SeqState> = conn
            .query_row(
                &format!(
                    "SELECT last_value, start_value, increment_by, min_value, max_value, cycle \
                     FROM duckdb_sequences() \
                     WHERE database_name = '{SRC}' AND sequence_name = ?"
                ),
                [&seq],
                |r| {
                    Ok(SeqState {
                        last: r.get(0)?,
                        start: r.get(1)?,
                        inc: r.get(2)?,
                        min: r.get(3)?,
                        max: r.get(4)?,
                        cycle: r.get(5)?,
                    })
                },
            )
            // No row = missing in the source. Any other error is real: a
            // silent fallback to the DDL start would re-issue copied ids.
            .optional()?;
        let Some(SeqState {
            last,
            start,
            inc,
            min,
            max,
            cycle,
        }) = row
        else {
            // Missing in the source ⇒ leave the fresh sequence at its DDL start.
            continue;
        };
        // Never handed out (NULL last_value) ⇒ the source's next id is its
        // start value. That is NOT always the DDL start: a sequence a previous
        // rebuild re-created with `START WITH n` and that has not been used
        // since reports NULL too, and resetting it to the DDL start would
        // re-issue ids already in the copied rows.
        let n = match last {
            Some(last) => last + inc,
            None => start,
        };
        let cycle = if cycle { "CYCLE" } else { "NO CYCLE" };
        // The confirmed drop-default → replace → re-add-default dance, with
        // the full sequence spec (see the F10 note above).
        conn.execute_batch(&format!(
            "ALTER TABLE {t} ALTER COLUMN {c} DROP DEFAULT; \
             CREATE OR REPLACE SEQUENCE {s} START WITH {n} INCREMENT BY {inc} \
               MINVALUE {min} MAXVALUE {max} {cycle}; \
             ALTER TABLE {t} ALTER COLUMN {c} SET DEFAULT nextval('{seq}');",
            t = q(&table),
            c = q(&column),
            s = q(&seq),
            seq = seq.replace('\'', "''"),
        ))?;
    }
    Ok(())
}

/// One source sequence's state, as `duckdb_sequences()` reports it.
struct SeqState {
    last: Option<i64>,
    start: i64,
    inc: i64,
    min: i64,
    max: i64,
    cycle: bool,
}

/// Extract `seq` from a `nextval('seq')` DEFAULT expression.
fn parse_seq_name(default_expr: &str) -> String {
    default_expr
        .split_once('\'')
        .and_then(|(_, rest)| rest.split_once('\''))
        .map(|(name, _)| name.to_string())
        .unwrap_or_default()
}

/// The directory holding `path`, for directory operations (`read_dir`,
/// fsync). `Path::parent` returns `""` for a bare file name (`x.duckdb`),
/// which `read_dir` and `File::open` reject; that is the current directory.
pub(crate) fn parent_dir(path: &Path) -> &Path {
    match path.parent() {
        Some(d) if !d.as_os_str().is_empty() => d,
        _ => Path::new("."),
    }
}

/// 64 unpredictable bits for a temp file name: std's `RandomState` keys are
/// seeded from the OS's random source, hashed with the time and a counter.
pub(crate) fn random_tag() -> String {
    use std::hash::{BuildHasher, Hasher};
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u64(N.fetch_add(1, Ordering::Relaxed));
    if let Ok(t) = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        h.write_u128(t.as_nanos());
    }
    format!("{:016x}", h.finish())
}

/// The file name of the database inside a [`create_temp_db`] directory.
/// DuckDB names a database's catalog after its file name up to the first
/// dot (`rebuild`), never the rebuild's source alias [`SRC`].
const TEMP_DB_NAME: &str = "rebuild.duckdb";

/// Create a new private directory `<dir>/<stem>.<pid>.<random>.tmp` and
/// return the path of a (not yet existing) database file inside it (finding
/// L3). `mkdir` fails on any existing entry, a planted symlink included,
/// the random part makes the name unpredictable, and on Unix the directory
/// is `0700`, so nobody else can plant the database file, its `.wal` or
/// DuckDB's spill directory (`<db>.tmp`, created next to the file) in it.
/// The directory sits next to the target, so the final rename or hard link
/// stays on one filesystem. [`remove_temp`] removes it again.
pub(crate) fn create_temp_db(dir: &Path, stem: &str) -> Result<PathBuf, DbError> {
    let mut last = None;
    for _ in 0..8 {
        let sub = dir.join(format!(
            "{stem}.{}.{}.tmp",
            std::process::id(),
            random_tag()
        ));
        #[cfg_attr(not(unix), allow(unused_mut))]
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        match builder.create(&sub) {
            Ok(()) => return Ok(sub.join(TEMP_DB_NAME)),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => last = Some(e),
            Err(e) => {
                return Err(DbError::Api(format!(
                    "cannot create the temp directory {:?}: {e}",
                    sub.display().to_string()
                )))
            }
        }
    }
    Err(DbError::Api(format!(
        "cannot create a temp directory for {:?} in {:?}: {}",
        stem,
        dir.display().to_string(),
        last.expect("eight attempts ran")
    )))
}

/// Remove an abandoned temp entry found by an orphan sweep: a
/// [`create_temp_db`] directory with everything in it (`remove_dir_all`
/// never follows a symlink), or a file or symlink of an older build.
pub(crate) fn remove_orphan(path: &Path) {
    match fs::symlink_metadata(path) {
        Ok(m) if m.is_dir() => {
            let _ = fs::remove_dir_all(path);
        }
        Ok(_) => {
            let _ = fs::remove_file(path);
        }
        Err(_) => {}
    }
}

/// Remove a temp file and its WAL sidecar (abort cleanup).
///
/// A [`create_temp_db`] file's private directory goes too, with whatever
/// DuckDB left in it (its spill directory): only ever the directory this
/// process created, recognized by the file name inside it.
pub(crate) fn remove_temp(temp_path: &Path) {
    crate::conn::forget_builtin_guard(temp_path);
    let _ = fs::remove_file(temp_path);
    let mut wal = temp_path.as_os_str().to_os_string();
    wal.push(".wal");
    let _ = fs::remove_file(PathBuf::from(wal));
    if temp_path.file_name() == Some(std::ffi::OsStr::new(TEMP_DB_NAME)) {
        let sub = temp_path.parent().filter(|s| {
            s.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(".tmp"))
        });
        if let Some(sub) = sub {
            let _ = fs::remove_dir_all(sub);
        }
    }
}

/// fsync a file's bytes to disk. Windows flushes only a file that is open
/// for writing.
pub(crate) fn fsync_file(path: &Path) -> Result<(), DbError> {
    patiently(|| {
        let mut options = fs::OpenOptions::new();
        options.read(true).write(cfg!(windows));
        options.open(path)?.sync_all()
    })
    .map_err(|source| DbError::SchemaDir {
        path: path.display().to_string(),
        source,
    })
}

/// fsync a directory entry (POSIX durability step for the rename). Best-effort:
/// on non-Unix a directory handle cannot be fsync'd — the atomic-replace API
/// carries the durability guarantee there (design risk #2).
#[cfg(unix)]
pub(crate) fn fsync_dir(dir: &Path) {
    if let Ok(f) = fs::File::open(dir) {
        let _ = f.sync_all();
    }
}

#[cfg(not(unix))]
pub(crate) fn fsync_dir(_dir: &Path) {}

#[cfg(test)]
mod parent_dir_tests {
    use super::parent_dir;
    use std::path::Path;

    #[test]
    fn bare_file_name_is_the_current_directory() {
        assert_eq!(parent_dir(Path::new("x.duckdb")), Path::new("."));
        assert_eq!(parent_dir(Path::new("d/x.duckdb")), Path::new("d"));
        assert_eq!(parent_dir(Path::new("/x.duckdb")), Path::new("/"));
    }
}
