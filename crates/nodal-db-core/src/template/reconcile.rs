//! Template reconcile: the three-layer migration model plus the fresh-init
//! load, which is the same operation against an empty vocabulary (so a load
//! and a re-apply are idempotent).
//!
//! - **Declarative reconcile.** [`plan`] diffs the DB's current vocabulary
//!   against the template and emits the minimal ADDITIVE write set
//!   ([`Action`]); [`apply`] executes it in one commit. Re-applying an
//!   unchanged template is a no-op (`template_content_hash` short-circuit,
//!   then an empty diff).
//! - **Identity hints.** The closed [`super::ir::MigrationStep`] vocabulary
//!   (renames with collision policy and value translation,
//!   `rename_list_member` with its default-on value rewrite,
//!   `move_parameter`, the `merge_*` steps, and the explicit `drop_*`
//!   close-outs) executes as ordinary from/to close-out versioning — one
//!   commit per step, so history shows each migration step. Drops route
//!   through the ONE object-delete cascade; the plan shows their blast radius
//!   via the same delete preview.
//! - **The `run:` escape hatch.** Named tool-side programs from the caller's
//!   [`MigrationRegistry`], executed in declared order **through the public
//!   write API** (each program commits via `api::commit` etc.; the template
//!   records identity and ordering only, so no second write path exists).
//!
//! ## Chain integrity
//! `apply` guards, in order, BEFORE any write: the staleness check
//! (`ApplyOptions::expect_commit`), the retarget guard (a DB stamped with a
//! DIFFERENT `template_name` refuses unless `allow_retarget` — ONE decision,
//! here, for every front end), the engine-schema note, the no-op
//! short-circuit, the downgrade guard (the stamped version is
//! forward-reachable FROM the template's own version through its chain), the
//! unreachable-chain guard (a stamped version the template's non-empty chain
//! cannot walk to the target refuses loudly; only a template with NO
//! `migrations:` at all bridges by plain reconcile), and the blocked
//! pre-check (the full simulated plan must carry no reshape blockers before
//! any span commits).
//!
//! **Crash resume.** Each declarative step's commit also records the step's
//! progress (`template_migration_step`, in the same commit — atomic); the
//! span's version stamp clears it. An interrupted chain resumes by skipping
//! completed steps. A step that SKIPS (a `drop_list_member` that would strand
//! data) records no progress and PAUSES the chain: the span's version never
//! stamps, any stale certified hash is closed, and the next apply retries the
//! paused step — version advancement stays blocked until the operator clears
//! the blocker (explicit destruction is never evaporated). A `run:` program
//! commits through the public API on its own, so its progress record lands
//! AFTER it in a separate commit — a crash in that window re-runs the
//! program. **`run:` programs MUST therefore be idempotent** (true
//! cross-program atomicity is impossible from outside the program's own
//! commits, so the contract is stated rather than pretended away).
//!
//! ## Partial-apply honesty
//! When anything the template declares could not be applied (a narrowed type
//! member kept because values bind it, a
//! default withheld because a non-scalar default occupies the slot, a seed
//! entity that cannot be created because its name or element tuple is taken
//! after a user's entity rename, and what depends on such a seed), the
//! apply does NOT certify convergence: `template_name`/`template_version`
//! stamp, but `template_content_hash` is withheld (and a stale one closed
//! out), so the no-op short-circuit can never certify unconverged state —
//! plan/apply keep replanning until the skips clear, then the hash lands.
//!
//! ## Layering
//! Layered composition is REDECLARATION-based: a second template composes by
//! declaring its own (disjoint) vocabulary in full; element-closure
//! validation is per-document, so a layered template that seeds N-D entities
//! must declare their element entities itself. One primary template per DB
//! (the last applied stamps identity).
//!
//! **Write-path discipline.** This module lives in the one core and writes
//! structural rows exactly the way `api.rs`'s auto-create resolvers do (same
//! tables, same from/to protocol); declared type members go through
//! `api::create_parameter_type` (the one insert path); defaults and the
//! rename-hint value rewrite are value writes and land through `history`. No
//! domain row is written outside this crate. Usage guards (the narrowing and
//! move checks) are plain COUNT aggregates — no `error()`-style side-effect
//! guards anywhere, so no projection-pushdown hazard class applies.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::Path;

use duckdb::{params, Connection};
use serde_json::{json, Map, Value};

use crate::api::{
    create_parameter_type, lookup_class_set, lookup_entity_class, lookup_parameter, lookup_unit,
    lookup_value_list, parse_index_kind,
};
use crate::conn::{
    core_write_txn_retrying, core_write_txn_retrying_opts, head_on, with_read_plain, TxnOptions,
};
use crate::entity_tuple::TupleIndex;
use crate::error::DbError;
use crate::history::{
    close_definition_default, drop_scalar_values_not_matching, literal_cols,
    rewrite_definition_string_values, rewrite_scalar_string_values, write_definition_default,
};
use crate::object_delete::{
    apply_object_delete, prepare_object_deletes, preview_one,
    resolve_element as resolve_element_in_dim,
};
use crate::text::stored_description;
use crate::types::{
    fold, ClassRole, IndexKind, ObjectDeleteKey, ObjectDeleteOpts, ObjectDeleteResult, ObjectKind,
    ObjectRef, ScalarValue, ValueKind, WriteReport,
};

use super::dbvocab::{read_vocab, DbParam, DbVocab};
use super::ir::{
    self, effective_member_kind, Checked, Class, ListMember, Migration, MigrationStep,
    MissingSource, OnCollision, Parameter, Template, TypeDecl, UnmappedValues,
};
use crate::property;

// ---------------------------------------------------------------------------
// The migration-program registry (Layer 3)
// ---------------------------------------------------------------------------

/// A named tool-side migration program: runs with the DB path
/// and the commit author, and does ALL its writes through the public write API
/// (its own commits). The IR's `run:` step names it; the registry binds it.
/// **Contract: programs must be idempotent** (module docs, "Crash resume").
pub type MigrationProgram = Box<dyn Fn(&Path, &str) -> Result<(), DbError> + Send + Sync>;

/// The runner's program table. A tool registers its migration code here;
/// an IR `run:` step naming an unregistered program is a hard error (the
/// chain cannot silently skip an imperative step).
#[derive(Default)]
pub struct MigrationRegistry {
    programs: HashMap<String, MigrationProgram>,
}

impl MigrationRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(
        &mut self,
        name: &str,
        program: impl Fn(&Path, &str) -> Result<(), DbError> + Send + Sync + 'static,
    ) {
        self.programs.insert(name.to_string(), Box::new(program));
    }

    fn get(&self, name: &str) -> Option<&MigrationProgram> {
        self.programs.get(name)
    }
}

/// Caller-side switches for [`apply`] (review items 1, 2, 16). All default
/// off/None; the CLI deliberately does not expose the two `allow_*` overrides
/// yet.
#[derive(Clone, Copy, Debug, Default)]
pub struct ApplyOptions {
    /// Permit applying a template whose `template_name` differs from the
    /// name already stamped on the DB (identity keys are restamped).
    pub allow_retarget: bool,
    /// Permit applying a template whose version the DB's stamped version is
    /// AHEAD of (per the template's own chain) — a downgrade.
    pub allow_downgrade: bool,
    /// Refuse unless the DB is exactly at this commit id (the id `plan`
    /// printed) — the plan→apply staleness guard. Re-verified inside the
    /// final write transaction against the commits this apply itself made
    /// (`conn::TxnOptions`). A mismatch, outside or inside, is
    /// `DbError::Stale`.
    pub expect_commit: Option<i64>,
    /// Re-create the declared classes, parameters and value lists that
    /// were removed locally (closed by a commit that is not template-owned — an object delete, a purge, a
    /// `drop_value_list`), as ordinary creates with new ids, noted in the
    /// plan. Without it a changed template blocks on them.
    pub recreate_removed: bool,
}

// ---------------------------------------------------------------------------
// The plan model
// ---------------------------------------------------------------------------

/// A value-list member ready to write (kind + typed value resolved at plan
/// time). `ordinal` is the member's 1-based template position — ordinal IS
/// semantic (Decision 1 rider), so reconcile maintains template order.
#[derive(Clone, Debug)]
pub struct PlannedListMember {
    pub kind: String,
    pub value: ScalarValue,
    pub description: Option<String>,
    pub ordinal: i64,
}

/// One existing `list_value` row to revise (close-out + reinsert, same id) —
/// the row id is threaded from the diff's snapshot so the executor never
/// re-matches by value (review item 17: no float-equality SQL).
#[derive(Clone, Debug)]
pub struct MemberRevision {
    pub id: i64,
    pub ordinal: i64,
    pub description: Option<String>,
    /// Human rendering for the plan.
    pub display: String,
}

#[derive(Clone, Debug)]
pub struct PlannedDim {
    pub position: i64,
    pub referent: String,
    pub is_set: bool,
}

/// One planned (and then applied) reconcile write. Carries the full payload
/// needed to execute, so plan and apply cannot diverge by re-interpretation —
/// apply re-diffs inside its transaction and executes exactly these.
#[derive(Clone, Debug)]
pub enum Action {
    CreateUnit {
        name: String,
        description: Option<String>,
        quantity_kind: Option<String>,
    },
    UpdateUnit {
        name: String,
        description: Option<String>,
        quantity_kind: Option<String>,
    },
    CreateValueList {
        name: String,
        description: Option<String>,
        members: Vec<PlannedListMember>,
    },
    UpdateValueList {
        name: String,
        description: Option<String>,
    },
    /// Bring an existing list's members to the template's state: revisions
    /// (ordinal/description, two-phase close-then-reinsert so the
    /// `(list, ordinal)` unique index never sees a transient collision) and
    /// additions, in template order.
    SyncListMembers {
        list: String,
        revise: Vec<MemberRevision>,
        add: Vec<PlannedListMember>,
    },
    CreateClass {
        name: String,
        description: Option<String>,
        active_by_default: bool,
        required: bool,
        display_order: Option<i64>,
        role: ClassRole,
    },
    /// Revise a declared class's fields. A `role` change away from a link
    /// role over current links is a plan blocker, and is re-checked (and
    /// refused) when it runs.
    UpdateClass {
        name: String,
        description: Option<String>,
        active_by_default: bool,
        required: bool,
        display_order: Option<i64>,
        role: ClassRole,
    },
    /// Dimension rows of a NEW class, emitted after every `CreateClass` so
    /// forward references between new classes resolve.
    CreateClassDims {
        class: String,
        dims: Vec<PlannedDim>,
    },
    CreateClassSet {
        name: String,
        description: Option<String>,
    },
    UpdateClassSet {
        name: String,
        description: Option<String>,
    },
    AddClassSetMember {
        set: String,
        member: String,
    },
    CreateParameter {
        class: String,
        name: String,
        description: Option<String>,
        value_list: Option<String>,
        unit: Option<String>,
        required: bool,
        display_order: Option<i64>,
        types: Vec<TypeDecl>,
    },
    UpdateParameter {
        class: String,
        name: String,
        description: Option<String>,
        value_list: Option<String>,
        unit: Option<String>,
        required: bool,
        display_order: Option<i64>,
    },
    AddParameterType {
        class: String,
        parameter: String,
        member: TypeDecl,
    },
    /// Close out a declared member the template no longer carries
    /// ("narrowing is flagged when current data instantiates a removed
    /// member"). Apply skips-with-warning when any current value binds it —
    /// a skip withholds convergence (module docs).
    NarrowParameterType {
        class: String,
        parameter: String,
        pt_id: i64,
        describe: String,
    },
    SetDefault {
        class: String,
        parameter: String,
        kind: String,
        value: ScalarValue,
    },
    ClearDefault {
        class: String,
        parameter: String,
    },
    CreateSeedEntity {
        class: String,
        name: String,
        description: Option<String>,
        elements: Vec<String>,
    },
    /// Set the relevance rule of a declared class on `positions` (canonical)
    /// to exactly `within` (class names, canonical positions); an empty
    /// `within` drops a rule the template does not declare (the template
    /// owns the rules of its declared classes, specs/membership_roles §9).
    SetRelevanceRule {
        class: String,
        positions: Vec<u32>,
        within: Vec<(String, Vec<u32>)>,
    },
    /// Create the display mode `default`, where the template's class
    /// colours live (emitted when a declared colour needs it).
    CreateDisplayMode {
        name: String,
    },
    /// Set the colours of a declared class with a `colors:` key in the
    /// display mode `default` to exactly these (`None` clears); the row's
    /// display status and order are the user's and are kept.
    SetClassColors {
        class: String,
        text: Option<String>,
        fill: Option<String>,
        outline: Option<String>,
    },
    /// Set the shape of a declared class with a `shape:` key in the display
    /// mode `default` (`None` removes it, `shape: none`); the row's other
    /// fields are kept.
    SetClassShape {
        class: String,
        shape: Option<String>,
    },
    /// Set the size of a declared class with a `size:` key, as
    /// `SetClassShape`.
    SetClassSize {
        class: String,
        size: Option<String>,
    },
    /// Set the badge of a declared class with a `badge:` key, as
    /// `SetClassShape`.
    SetClassBadge {
        class: String,
        badge: Option<String>,
    },
    /// Set the direction rule of a declared class with a `direction:` key
    /// to exactly `direction` (`None` drops it).
    SetClassDirection {
        class: String,
        direction: Option<crate::types::ClassDirection>,
    },
    /// Replace the template-owned keys of the Decision-7 `presentation`
    /// document; `doc` is the full merged document to store.
    SetPresentation {
        doc: String,
    },
    SetAuditRules {
        doc: Option<String>,
    },
    /// Stamp `template_name`/`template_version`; stamp `template_content_hash`
    /// ONLY when the apply converged (no skips), else close any stale hash
    /// (module docs, "Partial-apply honesty").
    StampIdentity {
        name: String,
        version: String,
        content_hash: String,
    },
}

fn scalar_display(v: &ScalarValue) -> String {
    match v {
        ScalarValue::Float(f) => format!("{f}"),
        ScalarValue::Int(i) => format!("{i}"),
        ScalarValue::Bool(b) => format!("{b}"),
        ScalarValue::Str(s) => format!("{s:?}"),
        ScalarValue::DateTime(t) => format!("datetime({t})"),
        ScalarValue::Duration { months, micros } => format!("duration({months}mo,{micros}us)"),
    }
}

impl fmt::Display for Action {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Action::CreateUnit { name, .. } => write!(f, "create unit {name}"),
            Action::UpdateUnit { name, .. } => write!(f, "update unit {name}"),
            Action::CreateValueList { name, members, .. } => {
                write!(f, "create value_list {name} ({} members)", members.len())
            }
            Action::UpdateValueList { name, .. } => write!(f, "update value_list {name}"),
            Action::SyncListMembers { list, revise, add } => {
                write!(f, "sync value_list {list} members:")?;
                for a in add {
                    write!(f, " +{}@{}", scalar_display(&a.value), a.ordinal)?;
                }
                for r in revise {
                    write!(f, " ~{}@{}", r.display, r.ordinal)?;
                }
                Ok(())
            }
            Action::CreateClass { name, .. } => write!(f, "create class {name}"),
            Action::UpdateClass { name, .. } => write!(f, "update class {name}"),
            Action::CreateClassDims { class, dims } => {
                let d: Vec<String> = dims
                    .iter()
                    .map(|d| {
                        if d.is_set {
                            format!("{{class_set: {}}}", d.referent)
                        } else {
                            d.referent.clone()
                        }
                    })
                    .collect();
                write!(f, "declare dimensions of {class}: [{}]", d.join(", "))
            }
            Action::CreateClassSet { name, .. } => write!(f, "create class_set {name}"),
            Action::UpdateClassSet { name, .. } => write!(f, "update class_set {name}"),
            Action::AddClassSetMember { set, member } => {
                write!(f, "add class_set member {set}: {member}")
            }
            Action::CreateParameter {
                class, name, types, ..
            } => {
                write!(
                    f,
                    "create parameter {class}.{name} ({} type member(s))",
                    types.len()
                )
            }
            Action::UpdateParameter { class, name, .. } => {
                write!(f, "update parameter {class}.{name}")
            }
            Action::AddParameterType {
                class,
                parameter,
                member,
            } => {
                write!(
                    f,
                    "widen type set of {class}.{parameter}: + {}",
                    member.describe()
                )
            }
            Action::NarrowParameterType {
                class,
                parameter,
                describe,
                ..
            } => {
                write!(f, "narrow type set of {class}.{parameter}: - {describe}")
            }
            Action::SetDefault {
                class,
                parameter,
                kind,
                value,
            } => {
                write!(
                    f,
                    "set default of {class}.{parameter}: {kind} {}",
                    scalar_display(value)
                )
            }
            Action::ClearDefault { class, parameter } => {
                write!(f, "clear default of {class}.{parameter}")
            }
            Action::CreateSeedEntity {
                class,
                name,
                elements,
                ..
            } => {
                if elements.is_empty() {
                    write!(f, "seed entity {class}: {name}")
                } else {
                    write!(f, "seed entity {class}: {name} = ({})", elements.join(", "))
                }
            }
            Action::SetRelevanceRule {
                class,
                positions,
                within,
            } => {
                let p = crate::relevance::positions_label(positions);
                if within.is_empty() {
                    write!(f, "set relevance rule of {class} {p}: drop")
                } else {
                    write!(
                        f,
                        "set relevance rule of {class} {p} within {}",
                        crate::relevance::within_label(within)
                    )
                }
            }
            Action::CreateDisplayMode { name } => write!(f, "create display mode {name}"),
            Action::SetClassColors {
                class,
                text,
                fill,
                outline,
            } => {
                let set: Vec<String> = [("text", text), ("fill", fill), ("outline", outline)]
                    .into_iter()
                    .filter_map(|(k, v)| v.as_ref().map(|v| format!("{k} {v}")))
                    .collect();
                let shown = if set.is_empty() {
                    "none".to_string()
                } else {
                    set.join(", ")
                };
                write!(f, "set colours of {class} (mode default): {shown}")
            }
            Action::SetClassShape { class, shape } => write!(
                f,
                "set shape of {class} (mode default): {}",
                shape.as_deref().unwrap_or("none")
            ),
            Action::SetClassSize { class, size } => write!(
                f,
                "set size of {class} (mode default): {}",
                size.as_deref().unwrap_or("none")
            ),
            Action::SetClassBadge { class, badge } => write!(
                f,
                "set badge of {class} (mode default): {}",
                badge.as_deref().unwrap_or("none")
            ),
            Action::SetClassDirection { class, direction } => match direction {
                None => write!(f, "set direction of {class}: drop"),
                Some(d) => {
                    write!(f, "set direction of {class}: default {}", d.default.tag())?;
                    if let Some(p) = &d.parameter {
                        let mut values: Vec<(&str, String, &str)> = d
                            .values
                            .iter()
                            .filter_map(|(v, dir)| {
                                crate::class_direction::value_key(v)
                                    .ok()
                                    .map(|(k, t)| (k, t, dir.tag()))
                            })
                            .collect();
                        values.sort();
                        let shown: Vec<String> = values
                            .iter()
                            .map(|(k, t, dir)| {
                                format!("{} {dir}", crate::class_direction::value_label(k, t))
                            })
                            .collect();
                        match d.parameter_dimension {
                            None => write!(f, "; {p}: {}", shown.join(", "))?,
                            Some(k) => write!(f, "; {p} at dimension {k}: {}", shown.join(", "))?,
                        }
                    }
                    Ok(())
                }
            },
            Action::SetPresentation { .. } => {
                write!(f, "store parameter groups (presentation document)")
            }
            Action::SetAuditRules { doc } => match doc {
                Some(_) => write!(f, "store audit_rules document"),
                None => write!(f, "clear audit_rules document"),
            },
            Action::StampIdentity {
                name,
                version,
                content_hash,
            } => write!(
                f,
                "stamp identity: template_name={name} template_version={version} \
                 template_content_hash={content_hash} (hash withheld if any skips)"
            ),
        }
    }
}

/// One pending migration span, rendered for the plan.
#[derive(Clone, Debug)]
pub struct PlannedSpan {
    pub from: String,
    pub to: String,
    pub steps: Vec<String>,
}

/// The dry-run output: pending migration spans, the
/// diff's action list, blockers (apply refuses while any exist), skips
/// (declared state the apply will NOT converge on — convergence withheld),
/// warnings, and notes.
#[derive(Clone, Debug, Default)]
pub struct ReconcilePlan {
    pub template_name: String,
    pub template_version: String,
    pub content_hash: String,
    pub db_template_name: Option<String>,
    pub db_template_version: Option<String>,
    /// `max(commit.id)` at plan time — quote it to `ApplyOptions::expect_commit`
    /// to make apply refuse if anything moved in between (review item 16).
    pub db_commit: i64,
    pub pending_migrations: Vec<PlannedSpan>,
    pub actions: Vec<Action>,
    pub blocked: Vec<String>,
    /// Declared template state that will be skipped, not applied (narrow
    /// kept, non-scalar default in the way). Non-empty
    /// skips withhold `template_content_hash` (module docs).
    pub skipped: Vec<String>,
    pub warnings: Vec<String>,
    pub notes: Vec<String>,
    pub no_op: bool,
}

impl fmt::Display for ReconcilePlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "template {} version {} (content hash {})",
            self.template_name, self.template_version, self.content_hash
        )?;
        match (&self.db_template_name, &self.db_template_version) {
            (Some(n), Some(v)) => writeln!(
                f,
                "database: template {n} version {v} at commit {}",
                self.db_commit
            )?,
            (Some(n), None) => writeln!(
                f,
                "database: template {n} (no version stamped) at commit {}",
                self.db_commit
            )?,
            _ => writeln!(
                f,
                "database: no template stamped (fresh load) at commit {}",
                self.db_commit
            )?,
        }
        if self.no_op {
            writeln!(
                f,
                "NO-OP: the database already carries this template version"
            )?;
            return Ok(());
        }
        for span in &self.pending_migrations {
            writeln!(f, "migration {} -> {}:", span.from, span.to)?;
            for s in &span.steps {
                writeln!(f, "  * {s}")?;
            }
        }
        if !self.actions.is_empty() {
            writeln!(f, "reconcile actions ({}):", self.actions.len())?;
            for a in &self.actions {
                writeln!(f, "  + {a}")?;
            }
        }
        for b in &self.blocked {
            writeln!(f, "  BLOCKED: {b}")?;
        }
        for s in &self.skipped {
            writeln!(f, "  skip (convergence withheld): {s}")?;
        }
        for w in &self.warnings {
            writeln!(f, "  warning: {w}")?;
        }
        for n in &self.notes {
            writeln!(f, "  note: {n}")?;
        }
        Ok(())
    }
}

/// One `run:` program execution, with the commit ids it produced through the
/// public API (derived from the commit-id watermark around the call).
#[derive(Clone, Debug)]
pub struct RunProgramReport {
    pub program: String,
    pub commits: Vec<i64>,
}

/// The outcome of [`apply`].
#[derive(Debug, Default)]
pub struct ApplyOutcome {
    /// True when nothing needed to change (content-hash short-circuit or an
    /// empty diff): no commit was made.
    pub no_op: bool,
    /// Commit ids THIS apply made directly: one per executed migration step /
    /// progress record / version stamp, plus the final reconcile commit.
    pub commits: Vec<i64>,
    /// `run:` program executions with their public-API commit ids.
    pub run_programs: Vec<RunProgramReport>,
    /// The plan as APPLIED (recomputed inside the final transaction).
    pub plan: ReconcilePlan,
    /// False when any skip occurred: `template_content_hash` was withheld
    /// (module docs, "Partial-apply honesty"). A chain-step skip (a
    /// `drop_list_member` that would strand data) PAUSES the chain before
    /// its progress record: the span's version does not stamp, `plan.skipped`
    /// says why, and a re-apply RETRIES the paused step.
    pub converged: bool,
    pub warnings: Vec<String>,
    /// Informational chain-step notes: cascade close-out counts of executed
    /// drops and no-op/already-applied notes.
    pub notes: Vec<String>,
}

// ---------------------------------------------------------------------------
// Public entry points
// ---------------------------------------------------------------------------

/// Process-local registry of databases with an [`apply`] in flight, keyed by
/// [`crate::conn::canonical_path_key`]. See the guard comment in [`apply`];
/// the RAII guard removes the entry on every exit path (success, error,
/// panic-unwind).
static APPLIES_IN_FLIGHT: std::sync::OnceLock<std::sync::Mutex<HashSet<std::path::PathBuf>>> =
    std::sync::OnceLock::new();

struct ApplyInFlight(std::path::PathBuf);

impl ApplyInFlight {
    fn enter(db: &Path) -> Result<Self, DbError> {
        let key = crate::conn::canonical_path_key(db);
        let mut set = APPLIES_IN_FLIGHT
            .get_or_init(Default::default)
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if !set.insert(key.clone()) {
            return Err(DbError::Api(format!(
                "template apply is already in flight for {} in this process — a run: \
                 migration program must not re-apply a template to the database it is \
                 migrating (the nested apply would re-execute the program's own \
                 pending step, recursing); let the outer apply finish instead",
                db.display()
            )));
        }
        Ok(Self(key))
    }
}

impl Drop for ApplyInFlight {
    fn drop(&mut self) {
        let mut set = APPLIES_IN_FLIGHT
            .get_or_init(Default::default)
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        set.remove(&self.0);
    }
}

/// The head commit id (`conn::head_on`: `COALESCE(max(id), 0)`).
fn max_commit(conn: &Connection) -> Result<i64, DbError> {
    head_on(conn)
}

/// Read-only dry run: validate, snapshot the DB vocabulary, simulate any
/// pending migration chain on the snapshot (renames applied in memory; `run:`
/// programs noted, not simulated), and diff. Guard conditions apply would
/// refuse on are surfaced as blockers. One per-operation RO connection.
/// Best-effort snapshot — [`apply`] recomputes
/// everything; quote `db_commit` to `expect_commit` to pin it.
pub fn plan(db: &Path, t: &Template) -> Result<ReconcilePlan, DbError> {
    plan_with(db, t, &ApplyOptions::default())
}

/// [`plan`] with the apply's options that change the diff
/// (`recreate_removed`: the dry run shows the re-creates instead of the
/// removed-locally blockers).
pub fn plan_with(db: &Path, t: &Template, opts: &ApplyOptions) -> Result<ReconcilePlan, DbError> {
    // Names in NFC (the text rule, `crate::text`).
    let t = &ir::nfc_names(t);
    let chk = ir::validate(t)?;
    with_read_plain(db, |conn| {
        crate::property::require_current(conn)?;
        let mut warnings = chk.warnings.clone();
        let mut vocab = read_vocab(conn, &mut warnings)?;
        let db_commit = max_commit(conn)?;
        // Surface apply's own refusals read-only (retarget + chain guards) so
        // the dry run predicts them.
        let mut guard_blocks: Vec<String> = Vec::new();
        if let Some(dbn) = &vocab.template_name {
            if fold(dbn) != fold(&t.template.name) {
                guard_blocks.push(format!(
                    "apply will refuse: database is stamped with template {dbn:?} — \
                     applying {:?} is an identity retarget \
                     (ApplyOptions::allow_retarget)",
                    t.template.name
                ));
            }
        }
        let guard = chain_guards(&vocab, t, &ApplyOptions::default());
        let spans = pending_spans(&vocab, t);
        let mut planned_spans = Vec::new();
        let mut chain_blocked: Vec<String> = Vec::new();
        for m in &spans {
            planned_spans.push(PlannedSpan {
                from: m.from.clone(),
                to: m.to.clone(),
                steps: m
                    .steps
                    .iter()
                    .map(|s| {
                        // D14: drop/merge steps carry their blast radius in
                        // the plan (delete preview against the pre-chain DB —
                        // best-effort, like the rest of the dry run).
                        let line = match blast_radius_note(conn, s) {
                            Ok(Some(note)) => format!("{} — {note}", s.describe()),
                            _ => s.describe(),
                        };
                        // A member rename remaps the direction rules mapping
                        // the member (as of the span's start).
                        match s {
                            MigrationStep::RenameListMember {
                                list,
                                from,
                                rewrite_values: true,
                                ..
                            } => {
                                let classes = rules_mapping(&vocab, list, from);
                                if classes.is_empty() {
                                    line
                                } else {
                                    format!(
                                        "{line} — remaps the direction rule of {}",
                                        classes.join(", ")
                                    )
                                }
                            }
                            _ => line,
                        }
                    })
                    .collect(),
            });
            simulate_span(&mut vocab, t, m, &mut warnings, &mut chain_blocked);
        }
        let mut p = diff(&vocab, &chk, opts.recreate_removed)?;
        p.db_commit = db_commit;
        p.pending_migrations = planned_spans;
        if let Err(e) = guard {
            guard_blocks.push(format!("apply will refuse: {e}"));
        }
        guard_blocks.extend(chain_blocked);
        p.blocked.splice(0..0, guard_blocks);
        p.warnings.splice(0..0, warnings);
        Ok(p)
    })
}

/// The D14 blast-radius annotation for a plan's drop/merge steps: the delete
/// preview's cascade counts against the CURRENT database (best-effort — a
/// chain step running before this one may create, rename, or already close
/// the target; the apply-time cascade is authoritative). `Ok(None)` for steps
/// that destroy nothing.
fn blast_radius_note(conn: &Connection, step: &MigrationStep) -> Result<Option<String>, DbError> {
    let key = match step {
        MigrationStep::DropParameter { class, parameter } => ObjectDeleteKey {
            kind: ObjectKind::Parameter,
            class: Some(class.clone()),
            target: ObjectRef::Name(parameter.clone()),
        },
        MigrationStep::DropClass { class } => ObjectDeleteKey {
            kind: ObjectKind::Class,
            class: None,
            target: ObjectRef::Name(class.clone()),
        },
        // The stale source a collision-rename or a merge would close — only
        // when the collision/merge will actually fire as of plan time (the
        // target name is live too); otherwise these steps are plain renames
        // and destroy nothing.
        MigrationStep::RenameParameter {
            class,
            from,
            to,
            on_collision: OnCollision::DropSource,
            ..
        }
        | MigrationStep::MergeParameter {
            class, from, to, ..
        } => {
            let both_live = match lookup_entity_class(conn, class)? {
                Some(cid) => {
                    lookup_parameter(conn, cid, to)?.is_some()
                        && lookup_parameter(conn, cid, from)?.is_some()
                }
                None => false,
            };
            if !both_live {
                return Ok(None);
            }
            ObjectDeleteKey {
                kind: ObjectKind::Parameter,
                class: Some(class.clone()),
                target: ObjectRef::Name(from.clone()),
            }
        }
        _ => return Ok(None),
    };
    let pv = preview_one(conn, 0, &key)?;
    if !pv.found {
        return Ok(Some(
            "target not present at plan time (best-effort preview; earlier chain steps \
             may introduce or rename it)"
                .into(),
        ));
    }
    let verb = match step {
        MigrationStep::DropParameter { .. } | MigrationStep::DropClass { .. } => "would close",
        _ => "source close-out would cover",
    };
    Ok(Some(format!(
        "{verb} {} row(s) as of plan time ({} object row(s); {})",
        pv.cascade.total_rows,
        pv.cascade.object_rows,
        per_table_summary(&pv.cascade.per_table)
    )))
}

/// Apply the template under the full guard sequence (module docs): the
/// pending migration chain (one commit per declarative step with its progress
/// record; `run:` programs through the registry and the public API; a
/// version stamp per span), then the final reconcile diff in ONE commit that
/// also stamps identity.
pub fn apply(
    db: &Path,
    t: &Template,
    registry: &MigrationRegistry,
    user: &str,
    message: &str,
    opts: &ApplyOptions,
) -> Result<ApplyOutcome, DbError> {
    // Names in NFC (the text rule, `crate::text`).
    let t = &ir::nfc_names(t);
    let chk = ir::validate(t)?;
    if user.trim().is_empty() {
        return Err(DbError::Api("user must be non-empty".into()));
    }
    // Nested-apply guard (py-skin review): a `run:` program that calls `apply`
    // on the database it is migrating would re-execute its own step — the
    // outer chain's substamp for it lands only AFTER it returns, so the inner
    // apply sees it pending and recurses unboundedly. Refuse a second
    // in-flight apply on the same DB (same canonical-path identity as
    // `conn::path_lock`) with a typed error naming the reentrancy.
    // PROCESS-LOCAL ONLY, deliberately: a second *process* applying to the
    // same file is indistinguishable from any other concurrent writer and
    // cannot be detected here — that window remains, as it does for every
    // cross-process write race (VMP Part 5 conflict semantics own it).
    let _in_flight = ApplyInFlight::enter(db)?;
    let mut out = ApplyOutcome {
        converged: true,
        ..Default::default()
    };
    out.warnings.extend(chk.warnings.iter().cloned());

    // --- Pre-flight: metadata keys only (cheap; review item 21). ---
    struct Pre {
        name: Option<String>,
        version: Option<String>,
        hash: Option<String>,
        schema_version: Option<String>,
        substamp: Option<String>,
        commit: i64,
    }
    let pre = with_read_plain(db, |conn| {
        Ok(Pre {
            name: property::read(conn, "template_name")?,
            version: property::read(conn, "template_version")?,
            hash: property::read(conn, "template_content_hash")?,
            schema_version: property::read(conn, "schema_version")?,
            substamp: property::read(conn, "template_migration_step")?,
            commit: max_commit(conn)?,
        })
    })?;

    // Staleness (review item 16): the caller pinned the plan's commit.
    // A `DbError::Stale` (save_path_open_reduction plan D2): the same
    // structural error a stale `WriteOptions::expect_commit` gives.
    if let Some(exp) = opts.expect_commit {
        if pre.commit != exp {
            return Err(DbError::Stale {
                expected: exp,
                found: pre.commit,
            });
        }
    }

    // Retarget guard (review item 1): ONE decision, in core, for every front
    // end. `allow_retarget` is the explicit opt-in (not CLI-exposed yet).
    if let Some(dbn) = &pre.name {
        if fold(dbn) != fold(&t.template.name) {
            if !opts.allow_retarget {
                return Err(DbError::Api(format!(
                    "database is stamped with template {dbn:?}; refusing to apply \
                     {:?} (identity retarget) — this is an explicit opt-in \
                     (ApplyOptions::allow_retarget), not a default",
                    t.template.name
                )));
            }
            out.warnings.push(format!(
                "retargeting: identity keys restamp from template {dbn:?} to {:?} \
                 (v1 layering is only sound for disjoint namespaces)",
                t.template.name
            ));
        }
    }

    // Engine-schema note (review item 12): BEFORE the short-circuit, so it is
    // never silenced by a no-op.
    if let (Some(engine), Some(dbv)) = (&t.template.engine_schema, &pre.schema_version) {
        if engine != dbv {
            out.warnings.push(format!(
                "template declares engine_schema {engine:?} but the database's \
                 schema_version is {dbv:?} (compatibility note only, not a block)"
            ));
        }
    }

    // Fast idempotency short-circuit (§7): same template, same version, same
    // certified content — nothing to do, no commit. An absent hash (a prior
    // PARTIAL apply) never matches, so unconverged state keeps replanning.
    if pre.name.as_deref() == Some(t.template.name.as_str())
        && pre.version.as_deref() == Some(t.template.version.as_str())
        && pre.hash.as_deref() == Some(chk.hash.as_str())
    {
        out.no_op = true;
        out.plan = ReconcilePlan {
            template_name: t.template.name.clone(),
            template_version: t.template.version.clone(),
            content_hash: chk.hash.clone(),
            db_template_name: pre.name,
            db_template_version: pre.version,
            db_commit: pre.commit,
            no_op: true,
            ..Default::default()
        };
        return Ok(out);
    }

    // --- Chain guards + blocked pre-check (review items 2, 3), one snapshot. ---
    let spans = with_read_plain(db, |conn| {
        let mut w = Vec::new();
        let mut chain_blocked = Vec::new();
        let mut vocab = read_vocab(conn, &mut w)?;
        chain_guards(&vocab, t, opts)?;
        let spans = pending_spans(&vocab, t);
        for m in &spans {
            simulate_span(&mut vocab, t, m, &mut w, &mut chain_blocked);
        }
        let mut sim = diff(&vocab, &chk, opts.recreate_removed)?;
        sim.blocked.splice(0..0, chain_blocked);
        if !sim.blocked.is_empty() {
            return Err(blocked_error(&sim));
        }
        Ok(spans)
    })?;

    // Every named program across the WHOLE chain must be registered before
    // any step runs (never leave a chain half-applied over a typo).
    for span in &spans {
        for step in &span.steps {
            if let MigrationStep::Run(p) = step {
                if registry.get(p).is_none() {
                    return Err(DbError::Api(format!(
                        "migration {} -> {}: run program {p:?} is not registered \
                         (register it in the MigrationRegistry)",
                        span.from, span.to
                    )));
                }
            }
        }
    }

    // Crash-resume position from the progress substamp (module docs).
    let resume = parse_substamp(pre.substamp.as_deref());
    // The commit-id cursor: what max(commit.id) should be after OUR latest
    // write — advanced by every commit we (or a run: program) make, verified
    // inside the final transaction when expect_commit pinned the base.
    let mut cursor = pre.commit;
    // Chain-step side reports (D14): notes carry the executed cascades'
    // blast radii; a skip PAUSES the chain (below).
    let mut chain_effects = StepEffects::default();
    // Set when a step SKIPPED (D14 pause semantics): (warning, version the
    // DB stays at). A skipped step does NOT substamp and its span does NOT
    // version-stamp — the chain stays pending at that step and a re-apply
    // RETRIES it (completed steps skip via their substamps). Destruction was
    // explicitly requested, so an unresolvable drop is surfaced to the
    // operator, never evaporated.
    let mut paused: Option<(String, String)> = None;

    // --- Layer 2/3: the pending migration chain, in span/step order. ---
    'spans: for span in &spans {
        let done_through: i64 = match &resume {
            Some((f, to, idx)) if *f == span.from && *to == span.to => *idx,
            _ => -1,
        };
        for (i, step) in span.steps.iter().enumerate() {
            if (i as i64) <= done_through {
                continue; // completed before an interruption (substamp)
            }
            let substamp = format!("{}->{}:{i}", span.from, span.to);
            match step {
                MigrationStep::Run(p) => {
                    // Layer 3: tool-side program through the public write API.
                    let program = registry.get(p).unwrap();
                    program(db, user)?;
                    let after = with_read_plain(db, max_commit)?;
                    out.run_programs.push(RunProgramReport {
                        program: p.clone(),
                        commits: ((cursor + 1)..=after).collect(),
                    });
                    // Progress substamp in its own commit (the program owns
                    // its commits) — hence the run:-idempotency contract.
                    let msg = format!(
                        "template {} migration {} -> {}: progress after run {p}",
                        t.template.name, span.from, span.to
                    );
                    let c = core_write_txn_retrying(db, user, &msg, |conn, c| {
                        // The range starts after the last template-owned
                        // commit, not at this apply's cursor: after a crash
                        // between the program's commits and this one, the
                        // re-run's range still covers the earlier run's.
                        // Known window (documented, owner ruling
                        // 2026-11-19): a commit another writer made in that
                        // crash window, or between the last template commit
                        // and this apply, falls in the range too, so a
                        // removal it made counts as template-owned. A
                        // program's own commits carry no step marker, so
                        // the range cannot be narrowed to them.
                        let first = super::dbvocab::template_owned(conn)?
                            .iter()
                            .map(|&(_, b)| b + 1)
                            .max()
                            .unwrap_or(cursor + 1)
                            .min(cursor + 1);
                        property::set_core(conn, c, "template_migration_step", &substamp)?;
                        // The program's commits through this one are
                        // template-owned (V-S1): the range.
                        property::set_core(
                            conn,
                            c,
                            "template_applied_commit",
                            &format!("{first}..={c}"),
                        )?;
                        // The chain moved the content past any certified
                        // hash: close it so a stale certification can never
                        // outlive a partially-walked chain.
                        property::clear_core(conn, c, "template_content_hash")?;
                        Ok(c)
                    })?;
                    out.commits.push(c);
                    cursor = c;
                }
                declarative => {
                    let desc = declarative.describe();
                    let msg = format!(
                        "template {} migration {} -> {}: {desc}",
                        t.template.name, span.from, span.to
                    );
                    let effects = core_write_txn_retrying(db, user, &msg, |conn, c| {
                        let mut fx = StepEffects::default();
                        execute_step(conn, c, declarative, &mut fx)?;
                        // A step that closes entities (drop_class, …) is a
                        // save like any other: the relevance rules hold at
                        // its end (a step sets no rule: no drops).
                        crate::relevance::check(conn, c, &Default::default())?;
                        property::set_core(conn, c, "template_applied_commit", &c.to_string())?;
                        // Same-commit progress substamp: atomic with the
                        // step — but a SKIPPED step does NOT substamp (D14
                        // pause semantics): re-apply must retry it.
                        if fx.skips.is_empty() {
                            property::set_core(conn, c, "template_migration_step", &substamp)?;
                        }
                        // Never leave a stale certified hash behind a
                        // partially-walked chain (also atomic with the step).
                        property::clear_core(conn, c, "template_content_hash")?;
                        Ok((c, fx))
                    })?;
                    out.commits.push(effects.0);
                    cursor = effects.0;
                    let skipped_now = !effects.1.skips.is_empty();
                    let why = effects.1.skips.join("; ");
                    chain_effects.absorb(effects.1, &format!("{} -> {}", span.from, span.to));
                    if skipped_now {
                        paused = Some((
                            format!(
                                "migration chain PAUSED at {} -> {} step {i} ({desc}): \
                                 {why} — template_version stays at {:?} and no content \
                                 hash is certified; re-applying RETRIES this step once \
                                 the blocker clears",
                                span.from, span.to, span.from
                            ),
                            span.from.clone(),
                        ));
                        break 'spans;
                    }
                }
            }
        }
        // Span stamp: bump the version AND clear the substamp, atomically —
        // an interrupted chain resumes at the right span (§4.4). Never
        // reached for a paused span (the loop broke before it).
        let msg = format!(
            "template {} migration {} -> {}: version stamp",
            t.template.name, span.from, span.to
        );
        let c = core_write_txn_retrying(db, user, &msg, |conn, c| {
            property::set_core(conn, c, "template_version", &span.to)?;
            property::clear_core(conn, c, "template_migration_step")?;
            property::set_core(conn, c, "template_applied_commit", &c.to_string())?;
            Ok(c)
        })?;
        out.commits.push(c);
        cursor = c;
    }

    // --- D14 pause: the chain stopped at a skipped step. No version stamp,
    // no reconcile, no certification — the outcome reports the skip, why,
    // and that a re-apply retries the paused step. ---
    if let Some((warning, at_version)) = paused {
        out.notes = chain_effects.notes.clone();
        out.warnings.push(warning);
        out.converged = false;
        out.plan = ReconcilePlan {
            template_name: t.template.name.clone(),
            template_version: t.template.version.clone(),
            content_hash: chk.hash.clone(),
            db_template_name: pre.name.clone(),
            db_template_version: Some(at_version),
            db_commit: cursor,
            skipped: chain_effects.skips.clone(),
            ..Default::default()
        };
        return Ok(out);
    }

    // --- Layer 1: the final reconcile, one commit, identity stamped. ---
    // Pre-check RO so an empty diff never burns a commit (§7 idempotency);
    // the write txn re-diffs, so a racing writer only costs one replan,
    // never a wrong apply.
    // Past here the chain ran to completion (a skip returned above), so the
    // only skips left are the reconcile's own.
    out.notes = chain_effects.notes.clone();
    let pre_plan = with_read_plain(db, |conn| {
        let mut w = Vec::new();
        let vocab = read_vocab(conn, &mut w)?;
        diff(&vocab, &chk, opts.recreate_removed)
    })?;
    if !pre_plan.blocked.is_empty() {
        return Err(blocked_error(&pre_plan));
    }
    if pre_plan.actions.is_empty() {
        out.no_op = out.commits.is_empty();
        out.converged = pre_plan.skipped.is_empty();
        if !out.converged {
            out.warnings.push(format!(
                "template_content_hash withheld: {} declared item(s) skipped — nothing \
                 changed, so nothing was committed; the template will replan until it \
                 converges",
                pre_plan.skipped.len()
            ));
        }
        out.plan = pre_plan;
        return Ok(out);
    }

    let msg = if message.is_empty() {
        format!(
            "template {} version {}: apply",
            t.template.name, t.template.version
        )
    } else {
        message.to_string()
    };
    // Staleness re-check INSIDE the transaction (review item 16): the world
    // outside our own commits must not have moved. `TxnOptions` checks the
    // head after BEGIN and before this commit's row, so it must equal the
    // cursor (our latest commit, or the pinned base); a mismatch is
    // `DbError::Stale` (plan C6).
    let txn = TxnOptions {
        expect_commit: opts.expect_commit.map(|_| cursor),
    };
    let applied = core_write_txn_retrying_opts(db, user, &msg, txn, |conn, c| {
        let mut w = Vec::new();
        let vocab = read_vocab(conn, &mut w)?;
        let mut p = diff(&vocab, &chk, opts.recreate_removed)?;
        if !p.blocked.is_empty() {
            return Err(blocked_error(&p));
        }
        let mut ctx = ExecCtx {
            skipped: p.skipped.clone(),
            warnings: Vec::new(),
            ids: IdCache::default(),
            tuples: TupleIndex::new(
                p.actions
                    .iter()
                    .filter_map(|a| match a {
                        Action::CreateSeedEntity {
                            class, elements, ..
                        } => elements.first().map(|e| (class.as_str(), e.as_str())),
                        _ => None,
                    })
                    .collect(),
            ),
            rule_drops: Default::default(),
        };
        for a in &p.actions {
            execute_action(conn, c, a, &mut ctx)?;
        }
        // The relevance rules hold at the end of the apply (seeds, rule
        // changes; specs/membership_roles §5.4).
        crate::relevance::check(conn, c, &ctx.rule_drops)?;
        // Every template-apply commit is template-owned (purge plan §3.8,
        // V-S1): what it closes is never "removed locally".
        property::set_core(conn, c, "template_applied_commit", &c.to_string())?;
        p.skipped = ctx.skipped;
        p.warnings.extend(ctx.warnings);
        p.warnings.splice(0..0, w);
        Ok((c, p))
    })?;
    out.commits.push(applied.0);
    out.plan = applied.1;
    out.converged = out.plan.skipped.is_empty();
    if !out.converged {
        out.warnings.push(format!(
            "template_content_hash withheld: {} declared item(s) skipped — the apply \
             is PARTIAL and will replan until it converges",
            out.plan.skipped.len()
        ));
    }
    out.warnings.extend(out.plan.warnings.iter().cloned());
    Ok(out)
}

fn blocked_error(p: &ReconcilePlan) -> DbError {
    DbError::Api(format!(
        "template apply refused: {} blocking conflict(s):\n  - {}",
        p.blocked.len(),
        p.blocked.join("\n  - ")
    ))
}

/// Parse the `template_migration_step` progress record: `from->to:index`.
fn parse_substamp(v: Option<&str>) -> Option<(String, String, i64)> {
    let v = v?;
    let (span, idx) = v.rsplit_once(':')?;
    let (from, to) = span.split_once("->")?;
    Some((from.to_string(), to.to_string(), idx.parse().ok()?))
}

// ---------------------------------------------------------------------------
// Chain guards + selection + in-memory simulation
// ---------------------------------------------------------------------------

/// The chain-integrity guards (review item 2), evaluated on the snapshot:
/// downgrade (the stamped version is forward-reachable FROM the template's
/// version through its own chain) and unreachable (a non-empty chain that
/// cannot walk from the stamped version to the target). A template with NO
/// `migrations:` block bridges any same-name version gap by plain reconcile —
/// the declarative-reconcile case, made explicit here.
fn chain_guards(vocab: &DbVocab, t: &Template, opts: &ApplyOptions) -> Result<(), DbError> {
    let Some(dbv) = &vocab.template_version else {
        return Ok(());
    };
    // Chains are same-name lineage only.
    match &vocab.template_name {
        Some(n) if fold(n) == fold(&t.template.name) => {}
        _ => return Ok(()),
    }
    if dbv == &t.template.version {
        return Ok(());
    }
    // Downgrade: walk FORWARD from the template's version; reaching the
    // stamped version means the DB is ahead of this template.
    if !opts.allow_downgrade {
        let mut cur = t.template.version.clone();
        let mut seen = HashSet::new();
        while seen.insert(cur.clone()) {
            match t.migrations.iter().find(|m| m.from == cur) {
                Some(m) => {
                    if &m.to == dbv {
                        return Err(DbError::Api(format!(
                            "database is at template version {dbv:?}, AHEAD of this \
                             template's version {:?} (per its own migration chain) — \
                             refusing the downgrade (ApplyOptions::allow_downgrade to \
                             override)",
                            t.template.version
                        )));
                    }
                    cur = m.to.clone();
                }
                None => break,
            }
        }
    }
    if t.migrations.is_empty() {
        return Ok(()); // §4.2 L1: plain reconcile bridges; no chain declared.
    }
    // Unreachable: the declared chain must walk from the stamped version to
    // the template's version, else refuse loudly (never silently reconcile
    // across a gap the template itself says needs migrations).
    let mut cur = dbv.clone();
    let mut seen = HashSet::new();
    while cur != t.template.version {
        if !seen.insert(cur.clone()) {
            return Err(DbError::Api(format!(
                "template migration chain loops at version {cur:?} — the chain must be \
                 linear"
            )));
        }
        match t.migrations.iter().find(|m| m.from == cur) {
            Some(m) => cur = m.to.clone(),
            None => {
                return Err(DbError::Api(format!(
                    "database is at template version {dbv:?} but the template's \
                     migration chain has no path from there to {:?} (nearest dead end \
                     at {cur:?}) — this template cannot upgrade that database",
                    t.template.version
                )))
            }
        }
    }
    Ok(())
}

/// The spans to run: follow the chain from the DB's stamped version toward the
/// template's version. No stamped version (fresh DB), a different stamped
/// template name, or already-at-target ⇒ no spans. Gap/cycle handling lives in
/// [`chain_guards`] (which runs first); this walk mirrors it.
fn pending_spans(vocab: &DbVocab, t: &Template) -> Vec<Migration> {
    match &vocab.template_name {
        Some(n) if fold(n) == fold(&t.template.name) => {}
        _ => return Vec::new(),
    }
    let Some(mut cur) = vocab.template_version.clone() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    while cur != t.template.version {
        if !seen.insert(cur.clone()) {
            break;
        }
        match t.migrations.iter().find(|m| m.from == cur) {
            Some(m) => {
                cur = m.to.clone();
                out.push(m.clone());
            }
            None => break,
        }
    }
    out
}

/// Remove a class from the snapshot along with everything a DB-side class
/// cascade would take: dependent dimension classes (B2, recursive), class-set
/// memberships and entities of the removed classes — so the
/// plan's diff sees the post-drop vocabulary.
/// Forget every simulated direction rule naming parameter `pid` (a step
/// that drops or moves the parameter closes the rules): the rule of its
/// own class and rules of classes reading it at a dimension.
fn drop_rules_naming(vocab: &mut DbVocab, pid: i64) {
    for c in vocab.classes.values_mut() {
        if c.direction
            .as_ref()
            .is_some_and(|d| d.parameter_id == Some(pid))
        {
            c.direction = None;
        }
    }
}

/// The classes whose direction rule maps the string `from` through a
/// parameter bound to `list` (the class's own or an element class's), by
/// name: what a `rename_list_member` remaps.
fn rules_mapping(vocab: &DbVocab, list: &str, from: &str) -> Vec<String> {
    let bound: HashSet<i64> = vocab
        .classes
        .values()
        .flat_map(|c| c.params.values())
        .filter(|p| p.value_list.as_deref().map(fold) == Some(fold(list)))
        .map(|p| p.id)
        .collect();
    vocab
        .classes
        .values()
        .filter(|c| {
            c.direction.as_ref().is_some_and(|d| {
                d.parameter_id.is_some_and(|p| bound.contains(&p))
                    && d.values
                        .contains_key(&("string".to_string(), from.to_string()))
            })
        })
        .map(|c| c.name.clone())
        .collect()
}

/// The simulation of [`remap_direction_rules`]: the `from` mapping becomes a
/// `to` mapping (an existing `to` mapping wins).
fn simulate_remap(vocab: &mut DbVocab, list: &str, from: &str, to: &str) {
    for name in rules_mapping(vocab, list, from) {
        if let Some(d) = vocab
            .classes
            .get_mut(&fold(&name))
            .and_then(|c| c.direction.as_mut())
        {
            if let Some(dir) = d.values.remove(&("string".to_string(), from.to_string())) {
                d.values
                    .entry(("string".to_string(), to.to_string()))
                    .or_insert(dir);
            }
        }
    }
}

fn simulate_drop_class(vocab: &mut DbVocab, class: &str) {
    let mut doomed: HashSet<String> = HashSet::new();
    doomed.insert(fold(class));
    loop {
        let mut grew = false;
        for (key, c) in vocab.classes.iter() {
            if doomed.contains(key) {
                continue;
            }
            let hits = c.dims.iter().any(
                |d| matches!(d, super::dbvocab::DbDimRef::Class(n) if doomed.contains(&fold(n))),
            );
            if hits {
                doomed.insert(key.clone());
                grew = true;
            }
        }
        if !grew {
            break;
        }
    }
    // The drop is template-owned: the live names it closes are no longer
    // "removed locally" after it (the latest closure decides).
    let closed: HashSet<String> = vocab
        .classes
        .keys()
        .filter(|k| doomed.contains(*k))
        .cloned()
        .collect();
    vocab.removed_classes.retain(|k, _| !closed.contains(k));
    // The entity cascade, as the real class delete runs it
    // (`object_delete::cascade_edges`): every entity of a doomed class, then,
    // transitively, every entity with a closed element (edge B1), whatever
    // its class — this reaches surviving classes whose dimension is a class
    // set containing a doomed class.
    let doomed_ids: HashSet<i64> = vocab
        .classes
        .iter()
        .filter(|(k, _)| doomed.contains(*k))
        .map(|(_, c)| c.id)
        .collect();
    let mut closed_ents: HashSet<i64> = vocab
        .entities
        .values()
        .filter(|e| doomed_ids.contains(&e.class_id))
        .map(|e| e.id)
        .collect();
    loop {
        let more: Vec<i64> = vocab
            .entities
            .values()
            .filter(|e| {
                !closed_ents.contains(&e.id)
                    && e.element_ids.iter().any(|el| closed_ents.contains(el))
            })
            .map(|e| e.id)
            .collect();
        if more.is_empty() {
            break;
        }
        closed_ents.extend(more);
    }
    vocab.entities.retain(|_, e| !closed_ents.contains(&e.id));
    vocab.classes.retain(|k, _| !doomed.contains(k));
    // Recount what the role-change blockers read (known counts only).
    for c in vocab.classes.values_mut() {
        if c.live_entities.is_some() {
            c.live_entities = Some(
                vocab
                    .entities
                    .values()
                    .filter(|e| e.class_id == c.id)
                    .count() as i64,
            );
        }
    }
    for s in vocab.class_sets.values_mut() {
        s.members.retain(|m| !doomed.contains(&fold(m)));
    }
}

/// The order of a class's role revision among the apply's `UpdateClass`
/// actions (specs/membership_roles §3.3): entering `group` first (a
/// membership class entering its role needs its dimension-1 class to be a
/// group), then leaving a membership role (before its group class leaves
/// `group`), then the rest. Stable within a rank (the template's order).
fn role_revision_rank(from: ClassRole, to: ClassRole) -> u8 {
    if from != ClassRole::Group && to == ClassRole::Group {
        0
    } else if from.is_membership() && !to.is_membership() {
        1
    } else {
        2
    }
}

/// Reorder the `UpdateClass` actions at `updates` (index, rank) by rank,
/// in place: the other actions keep their slots.
fn order_role_revisions(actions: &mut [Action], updates: &[(usize, u8)]) {
    let mut ranked: Vec<(u8, Action)> = updates
        .iter()
        .map(|&(i, r)| (r, actions[i].clone()))
        .collect();
    ranked.sort_by_key(|(r, _)| *r);
    for (&(i, _), (_, a)) in updates.iter().zip(ranked) {
        actions[i] = a;
    }
}

/// The role-change plan blockers of a declared class `c` that exists as
/// `db` (specs/membership_roles §3.3), on the database's vocabulary after
/// the simulated migration steps; pushed to `p.blocked` (true = blocked).
/// With unknown counts (a `run:` program ran first) the definition check
/// is a note and the apply's `check_role_change` decides.
/// - entering `membership` (also from `membership_param`) while the class
///   has parameter definitions;
/// - leaving `group` while a membership class keeps the class at dimension
///   1 after the apply (a class the template does not declare: a declared
///   membership class has a declared group class at dimension 1, checked
///   by `ir::validate`).
fn role_blocked(
    vocab: &DbVocab,
    t: &Template,
    c: &Class,
    db: &super::dbvocab::DbClass,
    p: &mut ReconcilePlan,
) -> bool {
    let mut blocked = false;
    if c.role == ClassRole::Membership && db.role != ClassRole::Membership {
        let n = db.params.len() as i64;
        if db.live_entities.is_none() {
            p.notes.push(format!(
                "class {:?}: enters role membership; its parameter definitions are checked \
                 after the migration steps",
                c.name
            ));
        } else if n > 0 {
            p.blocked.push(format!(
                "{} (a migration step or the API) — the template declares role membership",
                crate::structural::membership_with_definitions_error(&c.name, n)
            ));
            blocked = true;
        }
    }
    if db.role == ClassRole::Group && c.role != ClassRole::Group {
        let declared: HashSet<String> = t.classes.iter().map(|k| fold(&k.name)).collect();
        let me = fold(&c.name);
        let mut over: Vec<String> = vocab
            .classes
            .iter()
            .filter(|(k, v)| {
                !declared.contains(*k)
                    && v.role.is_membership()
                    && v.dims
                        .first()
                        .is_some_and(|d| !d.is_set() && fold(d.referent_name()) == me)
            })
            .map(|(_, v)| v.name.clone())
            .collect();
        over.sort_by_key(|n| fold(n));
        if !over.is_empty() {
            p.blocked.push(format!(
                "{} (or declare role: group)",
                crate::structural::leaving_group_error(&c.name, &over)
            ));
            blocked = true;
        }
    }
    blocked
}

/// Can `step` change the counts the role-change blockers read (current
/// entities per class) in a way the simulation does not follow? A `run:`
/// program is opaque. `drop_class` closes entities, which
/// `simulate_drop_class` recomputes by running the entity cascade on the
/// snapshot. Renames, moves, merges and the parameter / list drops touch no
/// entity.
/// Exhaustive on purpose: a new step kind must answer.
fn step_is_opaque_to_counts(step: &MigrationStep) -> bool {
    match step {
        MigrationStep::Run(_) => true,
        MigrationStep::DropClass { .. }
        | MigrationStep::RenameClass { .. }
        | MigrationStep::RenameParameter { .. }
        | MigrationStep::RenameValueList { .. }
        | MigrationStep::RenameListMember { .. }
        | MigrationStep::MoveParameter { .. }
        | MigrationStep::MergeParameter { .. }
        | MigrationStep::MergeListMember { .. }
        | MigrationStep::DropParameter { .. }
        | MigrationStep::DropValueList { .. }
        | MigrationStep::DropListMember { .. } => false,
    }
}

/// After a simulated span with a step the simulation cannot follow
/// ([`step_is_opaque_to_counts`]: a `run:` program) the counts the
/// role-change blockers read are unknown: current entities per class
/// (leaving a link role, `requires` or `excludes`). The diff then defers
/// those checks to the apply's re-diff
/// after the chain; every other span keeps exact counts, so a blocker
/// refuses the apply before anything is written.
fn forget_live_counts(vocab: &mut DbVocab) {
    for c in vocab.classes.values_mut() {
        c.live_entities = None;
    }
}

/// Apply one span's renames/moves/merges/drops to the in-memory snapshot so
/// the plan's diff reflects post-migration names. `run:` steps are opaque
/// (noted). Conditions apply would REFUSE on (a `drop_value_list` whose list
/// is still bound after the simulated prior steps) land in `blocked`, and so
/// does a rename hint whose source a user renamed to a name the template
/// does not declare (`t` answers "declared").
fn simulate_span(
    vocab: &mut DbVocab,
    t: &Template,
    m: &Migration,
    warnings: &mut Vec<String>,
    blocked: &mut Vec<String>,
) {
    if m.steps.iter().any(step_is_opaque_to_counts) {
        forget_live_counts(vocab);
    }
    for step in &m.steps {
        match step {
            MigrationStep::RenameClass { from, to, .. } => {
                if let Some(mut c) = vocab.classes.remove(&fold(from)) {
                    c.name = to.clone();
                    vocab.classes.insert(fold(to), c);
                    // Propagate into every by-name cross-reference of the
                    // snapshot: dimension referents and class-set members
                    // (the physical rename keeps the id, so the DB needs no
                    // such touch-up — only this in-memory name view does).
                    for c in vocab.classes.values_mut() {
                        for d in &mut c.dims {
                            if let super::dbvocab::DbDimRef::Class(n) = d {
                                if fold(n) == fold(from) {
                                    *n = to.clone();
                                }
                            }
                        }
                    }
                    for s in vocab.class_sets.values_mut() {
                        for m in &mut s.members {
                            if fold(m) == fold(from) {
                                *m = to.clone();
                            }
                        }
                    }
                } else if !vocab.classes.contains_key(&fold(to)) {
                    // Neither side live: if the source is an earlier
                    // spelling of a live class (a user renamed it to a third
                    // name), the hint has nothing to rename and the final
                    // reconcile would create an empty target beside it.
                    // A live name the template declares is a chain that
                    // already ran further (end-stamped field databases).
                    for r in vocab.renamed_classes.get(&fold(from)).into_iter().flatten() {
                        let Some(live) = vocab.classes.values().find(|c| c.id == r.id) else {
                            continue;
                        };
                        if !t.classes.iter().any(|c| fold(&c.name) == fold(&live.name)) {
                            blocked.push(format!(
                                "rename_class {from} -> {to}: the database's class {:?} was \
                                 renamed to {:?} (commit {}), so the hint finds nothing to \
                                 rename and {to:?} would be created empty beside it; rename \
                                 {:?} to {to:?} (or back to {from:?}) first",
                                r.old_name, live.name, r.at_commit, live.name
                            ));
                        }
                    }
                }
            }
            MigrationStep::RenameParameter {
                class,
                from,
                to,
                on_collision,
                ..
            } => {
                if let Some(c) = vocab.classes.get(&fold(class)) {
                    // The template's declaration of the hint's own class
                    // (named as it is at this point of the simulated
                    // chain); none means nothing of it is declared.
                    let t_class = t.classes.iter().find(|tc| fold(&tc.name) == fold(class));
                    if !c.params.contains_key(&fold(from)) && !c.params.contains_key(&fold(to)) {
                        // As for rename_class: a source a user renamed to a
                        // third name.
                        for r in vocab
                            .renamed_parameters
                            .get(&(c.id, fold(from)))
                            .into_iter()
                            .flatten()
                        {
                            let Some(live) = c.params.values().find(|p| p.id == r.id) else {
                                continue;
                            };
                            let declared = t_class.is_some_and(|tc| {
                                tc.parameters
                                    .iter()
                                    .any(|p| fold(&p.name) == fold(&live.name))
                            });
                            if !declared {
                                blocked.push(format!(
                                    "rename_parameter {class}.{from} -> {to}: the database's \
                                     parameter {class}.{} was renamed to {:?} (commit {}), so \
                                     the hint finds nothing to rename and {to:?} would be \
                                     created empty beside it; rename {:?} to {to:?} (or back \
                                     to {from:?}) first",
                                    r.old_name, live.name, r.at_commit, live.name
                                ));
                            }
                        }
                    }
                }
                let mut closed = None;
                if let Some(c) = vocab.classes.get_mut(&fold(class)) {
                    if *on_collision == OnCollision::DropSource
                        && c.params.contains_key(&fold(to))
                        && fold(from) != fold(to)
                    {
                        // v28 shape: target already live ⇒ the source is the
                        // stale row and closes (with its values) instead;
                        // its cascade closes a rule naming it.
                        closed = c.params.remove(&fold(from)).map(|p| p.id);
                    } else if let Some(mut p) = c.params.remove(&fold(from)) {
                        p.name = to.clone();
                        c.params.insert(fold(to), p);
                    }
                }
                if let Some(pid) = closed {
                    drop_rules_naming(vocab, pid);
                }
            }
            MigrationStep::MergeParameter {
                class, from, to, ..
            } => {
                let mut closed = None;
                if let Some(c) = vocab.classes.get_mut(&fold(class)) {
                    if c.params.contains_key(&fold(to)) {
                        // merge: source closes (its cascade closes a rule
                        // naming it)
                        closed = c.params.remove(&fold(from)).map(|p| p.id);
                    } else if let Some(mut p) = c.params.remove(&fold(from)) {
                        p.name = to.clone(); // target absent: create-by-rename
                        c.params.insert(fold(to), p);
                    }
                }
                if let Some(pid) = closed {
                    drop_rules_naming(vocab, pid);
                }
            }
            MigrationStep::RenameValueList { from, to, .. } => {
                if let Some(mut l) = vocab.value_lists.remove(&fold(from)) {
                    l.name = to.clone();
                    let new_name = l.name.clone();
                    vocab.value_lists.insert(fold(to), l);
                    for c in vocab.classes.values_mut() {
                        for p in c.params.values_mut() {
                            if p.value_list.as_deref().map(fold) == Some(fold(from)) {
                                p.value_list = Some(new_name.clone());
                            }
                        }
                    }
                }
            }
            MigrationStep::RenameListMember {
                list,
                from,
                to,
                rewrite_values,
                ..
            } => {
                if let Some(l) = vocab.value_lists.get_mut(&fold(list)) {
                    for mem in &mut l.members {
                        if mem.value_kind == "string" {
                            if let ScalarValue::Str(s) = &mem.value {
                                if s == from {
                                    mem.value = ScalarValue::Str(to.clone());
                                }
                            }
                        }
                    }
                }
                if *rewrite_values {
                    simulate_remap(vocab, list, from, to);
                }
            }
            MigrationStep::MoveParameter {
                name,
                from_class,
                to_class,
            } => {
                // A `membership` class has no definitions (the apply's
                // `refuse_definition_on_membership` refuses the move).
                if vocab
                    .classes
                    .get(&fold(to_class))
                    .is_some_and(|tc| tc.role == ClassRole::Membership)
                {
                    blocked.push(format!(
                        "migration {} -> {}: move_parameter {name:?} to {}",
                        m.from,
                        m.to,
                        crate::structural::membership_definition_error(to_class)
                    ));
                }
                let taken = vocab
                    .classes
                    .get_mut(&fold(from_class))
                    .and_then(|c| c.params.remove(&fold(name)));
                if let Some(p) = &taken {
                    drop_rules_naming(vocab, p.id); // the step closes them
                }
                if let (Some(p), Some(tc)) = (taken, vocab.classes.get_mut(&fold(to_class))) {
                    tc.params.insert(fold(name), p);
                }
            }
            MigrationStep::MergeListMember { list, from, to, .. } => {
                if let Some(l) = vocab.value_lists.get_mut(&fold(list)) {
                    let has_to = l
                        .members
                        .iter()
                        .any(|mem| matches!(&mem.value, ScalarValue::Str(s) if s == to));
                    if has_to {
                        l.members
                            .retain(|mem| !matches!(&mem.value, ScalarValue::Str(s) if s == from));
                    } else {
                        for mem in &mut l.members {
                            if matches!(&mem.value, ScalarValue::Str(s) if s == from) {
                                mem.value = ScalarValue::Str(to.clone());
                            }
                        }
                    }
                }
            }
            MigrationStep::DropParameter { class, parameter } => {
                let removed = vocab
                    .classes
                    .get_mut(&fold(class))
                    .and_then(|c| Some((c.id, c.params.remove(&fold(parameter))?.id)));
                if let Some((id, pid)) = removed {
                    drop_rules_naming(vocab, pid); // the cascade closes them (R6.7)
                    vocab.removed_parameters.remove(&(id, fold(parameter)));
                }
            }
            MigrationStep::DropClass { class } => simulate_drop_class(vocab, class),
            MigrationStep::DropValueList { list } => {
                let bound: Vec<String> = vocab
                    .classes
                    .values()
                    .flat_map(|c| {
                        c.params
                            .values()
                            .filter(|&p| p.value_list.as_deref().map(fold) == Some(fold(list)))
                            .map(|p| format!("{}.{}", c.name, p.name))
                    })
                    .collect();
                if bound.is_empty() {
                    if vocab.value_lists.remove(&fold(list)).is_some() {
                        vocab.removed_value_lists.remove(&fold(list));
                    }
                } else {
                    blocked.push(format!(
                        "apply will refuse: drop_value_list {list:?} — {} definition(s) \
                         still bind it after the preceding steps ({}); drop or rebind \
                         them first",
                        bound.len(),
                        bound.join(", ")
                    ));
                }
            }
            MigrationStep::DropListMember { list, value } => {
                if let Some(l) = vocab.value_lists.get_mut(&fold(list)) {
                    l.members
                        .retain(|mem| !matches!(&mem.value, ScalarValue::Str(s) if s == value));
                }
            }
            MigrationStep::Run(p) => warnings.push(format!(
                "migration {} -> {}: run {p:?} is imperative — its effects are not \
                 simulated; the planned diff below may shift after it executes",
                m.from, m.to
            )),
        }
    }
}

// ---------------------------------------------------------------------------
// The diff (Layer 1)
// ---------------------------------------------------------------------------

/// Compute the additive reconcile plan between a vocabulary snapshot and a
/// validated template. Pure — no DB access.
fn diff(vocab: &DbVocab, chk: &Checked<'_>, recreate: bool) -> Result<ReconcilePlan, DbError> {
    let t = chk.template;
    let mut p = ReconcilePlan {
        template_name: t.template.name.clone(),
        template_version: t.template.version.clone(),
        content_hash: chk.hash.clone(),
        db_template_name: vocab.template_name.clone(),
        db_template_version: vocab.template_version.clone(),
        ..Default::default()
    };

    if let (Some(engine), Some(dbv)) = (&t.template.engine_schema, &vocab.schema_version) {
        if engine != dbv {
            p.warnings.push(format!(
                "template declares engine_schema {engine:?} but the database's \
                 schema_version is {dbv:?} (compatibility note only, not a block)"
            ));
        }
    }

    // --- units ---
    for u in &t.units {
        match vocab.units.get(&fold(&u.name)) {
            None => p.actions.push(Action::CreateUnit {
                name: u.name.clone(),
                description: u.description.clone(),
                quantity_kind: u.quantity_kind.clone(),
            }),
            Some(db) => {
                if db.description != u.description || db.quantity_kind != u.quantity_kind {
                    p.actions.push(Action::UpdateUnit {
                        name: u.name.clone(),
                        description: u.description.clone(),
                        quantity_kind: u.quantity_kind.clone(),
                    });
                }
            }
        }
    }

    // --- value lists (ordinal IS semantic: template order is maintained,
    //     extras re-numbered after the template members — review item 13) ---
    for l in &t.value_lists {
        match vocab.value_lists.get(&fold(&l.name)) {
            None if removed_locally(
                "value list",
                &l.name,
                vocab.removed_value_lists.get(&fold(&l.name)),
                recreate,
                &mut p,
            ) => {}
            None => p.actions.push(Action::CreateValueList {
                name: l.name.clone(),
                description: l.description.clone(),
                members: l
                    .members
                    .iter()
                    .enumerate()
                    .map(|(i, m)| planned_member(m, i as i64 + 1))
                    .collect(),
            }),
            Some(db) => {
                if db.description != l.description {
                    p.actions.push(Action::UpdateValueList {
                        name: l.name.clone(),
                        description: l.description.clone(),
                    });
                }
                let mut db_index: HashMap<(String, String), &super::dbvocab::DbListMember> =
                    HashMap::new();
                for m in &db.members {
                    db_index.insert((m.value_kind.clone(), m.value.identity_string()), m);
                }
                let mut revise: Vec<MemberRevision> = Vec::new();
                let mut add: Vec<PlannedListMember> = Vec::new();
                let mut matched: HashSet<(String, String)> = HashSet::new();
                for (i, m) in l.members.iter().enumerate() {
                    let desired_ordinal = i as i64 + 1;
                    let kind = effective_member_kind(m)
                        .map_err(|e| DbError::Api(format!("value_list {:?}: {e}", l.name)))?;
                    let sv = m.value.resolve(&kind).map_err(DbError::Api)?;
                    let key = (kind.clone(), sv.identity_string());
                    matched.insert(key.clone());
                    match db_index.get(&key) {
                        None => add.push(PlannedListMember {
                            kind,
                            value: sv,
                            description: m.description.clone(),
                            ordinal: desired_ordinal,
                        }),
                        Some(dbm) => {
                            if dbm.ordinal != desired_ordinal || dbm.description != m.description {
                                revise.push(MemberRevision {
                                    id: dbm.id,
                                    ordinal: desired_ordinal,
                                    description: m.description.clone(),
                                    display: scalar_display(&sv),
                                });
                            }
                        }
                    }
                }
                // Extras (DB members not in the template): kept, re-homed to
                // tail ordinals AFTER the template members in their current
                // relative order.
                let mut next_tail = l.members.len() as i64;
                for m in &db.members {
                    let key = (m.value_kind.clone(), m.value.identity_string());
                    if !matched.contains(&key) {
                        next_tail += 1;
                        p.warnings.push(format!(
                            "value_list {:?}: member {} is not in the template — left in \
                             place (member removal is not additive; a rename is a \
                             rename_list_member hint)",
                            l.name,
                            scalar_display(&m.value)
                        ));
                        if m.ordinal != next_tail {
                            revise.push(MemberRevision {
                                id: m.id,
                                ordinal: next_tail,
                                description: m.description.clone(),
                                display: scalar_display(&m.value),
                            });
                        }
                    }
                }
                if !revise.is_empty() || !add.is_empty() {
                    p.actions.push(Action::SyncListMembers {
                        list: l.name.clone(),
                        revise,
                        add,
                    });
                }
            }
        }
    }

    // --- classes (header + field updates; dims for new classes; blockers for
    //     reshape) ---
    // (index in `p.actions`, rank) of every `UpdateClass` below: the role
    // revisions are applied in rank order (`role_revision_rank`).
    let mut updates: Vec<(usize, u8)> = Vec::new();
    for c in &t.classes {
        match vocab.classes.get(&fold(&c.name)) {
            None if renamed_away_class(vocab, t, c, &mut p.blocked) => {}
            None if removed_locally(
                "class",
                &c.name,
                vocab.removed_classes.get(&fold(&c.name)),
                recreate,
                &mut p,
            ) => {}
            None => {
                p.actions.push(Action::CreateClass {
                    name: c.name.clone(),
                    description: c.description.clone(),
                    active_by_default: c.active_by_default,
                    required: c.required,
                    display_order: c.display_order,
                    role: c.role,
                });
                if !c.dimensions.is_empty() {
                    p.actions.push(Action::CreateClassDims {
                        class: c.name.clone(),
                        dims: c
                            .dimensions
                            .iter()
                            .enumerate()
                            .map(|(i, d)| PlannedDim {
                                position: i as i64 + 1,
                                referent: d.referent_name().to_string(),
                                is_set: d.is_set(),
                            })
                            .collect(),
                    });
                }
            }
            Some(db) => {
                let t_dims: Vec<(bool, String)> = c
                    .dimensions
                    .iter()
                    .map(|d| (d.is_set(), fold(d.referent_name())))
                    .collect();
                let d_dims: Vec<(bool, String)> = db
                    .dims
                    .iter()
                    .map(|d| (d.is_set(), fold(d.referent_name())))
                    .collect();
                if t_dims != d_dims {
                    p.blocked.push(format!(
                        "class {:?}: declared dimensions differ from the database's \
                         (template: {:?}, db: {:?}) — re-dimensioning a live class is \
                         the deferred in-place reshape door",
                        c.name, t_dims, d_dims
                    ));
                    continue;
                }
                // The template owns the declared classes' fields, the role
                // included (as `active_by_default`). Moving a class with
                // links away from its link role blocks; with an unknown count
                // (a migration chain runs first) the apply re-diffs after it.
                if db.role.is_link() && c.role != db.role {
                    match db.live_entities {
                        Some(n) if n > 0 => {
                            p.blocked.push(format!(
                                "class {:?}: the template declares role {}, but it is a \
                                 {} class with {n} current entit(y/ies) (links) — declare \
                                 role: {}, or delete its entities first (a migration step or \
                                 the API)",
                                c.name, c.role, db.role, db.role
                            ));
                            continue;
                        }
                        Some(_) => {}
                        None => p.notes.push(format!(
                            "class {:?}: leaves role {}; its entities are checked after the \
                             migration steps",
                            c.name, db.role
                        )),
                    }
                }
                if role_blocked(vocab, t, c, db, &mut p) {
                    continue;
                }
                if db.description != c.description
                    || db.active_by_default != c.active_by_default
                    || db.required != c.required
                    || db.display_order != c.display_order
                    || db.role != c.role
                {
                    updates.push((p.actions.len(), role_revision_rank(db.role, c.role)));
                    p.actions.push(Action::UpdateClass {
                        name: c.name.clone(),
                        description: c.description.clone(),
                        active_by_default: c.active_by_default,
                        required: c.required,
                        display_order: c.display_order,
                        role: c.role,
                    });
                }
            }
        }
    }

    order_role_revisions(&mut p.actions, &updates);

    // --- class sets ---
    for s in &t.class_sets {
        match vocab.class_sets.get(&fold(&s.name)) {
            None => {
                p.actions.push(Action::CreateClassSet {
                    name: s.name.clone(),
                    description: s.description.clone(),
                });
                for m in &s.members {
                    p.actions.push(Action::AddClassSetMember {
                        set: s.name.clone(),
                        member: m.clone(),
                    });
                }
            }
            Some(db) => {
                if db.description != s.description {
                    p.actions.push(Action::UpdateClassSet {
                        name: s.name.clone(),
                        description: s.description.clone(),
                    });
                }
                let existing: HashSet<String> = db.members.iter().map(|m| fold(m)).collect();
                for m in &s.members {
                    if !existing.contains(&fold(m)) {
                        p.actions.push(Action::AddClassSetMember {
                            set: s.name.clone(),
                            member: m.clone(),
                        });
                    }
                }
                let wanted: HashSet<String> = s.members.iter().map(|m| fold(m)).collect();
                for m in &db.members {
                    if !wanted.contains(&fold(m)) {
                        p.warnings.push(format!(
                            "class_set {:?}: member {m:?} is not in the template — left in \
                             place (member removal narrows entity acceptance; not additive)",
                            s.name
                        ));
                    }
                }
            }
        }
    }

    // --- parameters ---
    for (ci, c) in t.classes.iter().enumerate() {
        let db_class = vocab.classes.get(&fold(&c.name));
        for (pi, param) in c.parameters.iter().enumerate() {
            let eff = &chk.effective_types[&(ci, pi)];
            let db_param = db_class.and_then(|dc| dc.params.get(&fold(&param.name)));
            match db_param {
                None if db_class.is_some_and(|dc| {
                    renamed_away_parameter(vocab, dc, c, param, &mut p.blocked)
                }) => {}
                None if db_class.is_some_and(|dc| {
                    removed_locally(
                        "parameter",
                        &format!("{}.{}", c.name, param.name),
                        vocab.removed_parameters.get(&(dc.id, fold(&param.name))),
                        recreate,
                        &mut p,
                    )
                }) => {}
                None => {
                    p.actions.push(Action::CreateParameter {
                        class: c.name.clone(),
                        name: param.name.clone(),
                        description: param.description.clone(),
                        value_list: param.value_list.clone(),
                        unit: param.unit.clone(),
                        required: param.required,
                        display_order: param.display_order,
                        types: eff.clone(),
                    });
                    if let Some(dv) = param.default.value() {
                        p.actions.push(Action::SetDefault {
                            class: c.name.clone(),
                            parameter: param.name.clone(),
                            kind: dv.kind.clone(),
                            value: dv.value.resolve(&dv.kind).map_err(DbError::Api)?,
                        });
                    }
                }
                Some(dbp) => {
                    diff_parameter(&mut p, c, param, eff, dbp)?;
                }
            }
        }
    }

    // --- seed scaffolding ---
    // Creation order must respect element dependencies (an entity's elements
    // may themselves be seeded N-D entities, §8.2.2): fixpoint over the seed
    // list, creating an entity only once every element resolves against a
    // dimension-appropriate (class, name) — DB-existing or created earlier in
    // this plan (review item 9: keyed on (folded class, folded name), never
    // name alone). Validation guarantees elements reference declared seed
    // entities, so a stall is a cycle — surfaced as a blocker.
    //
    // A declared seed that cannot be created is SKIPPED with a note, never
    // an error (entity_rename_PLAN E4, §6.2), and the skip withholds the
    // content hash (the apply is partial until the user resolves it): an
    // N-D seed whose name is taken by an entity over another tuple, an N-D
    // seed whose tuple a database entity already holds (one entity per
    // tuple, E2), and a seed whose element is a skipped seed. No rename is recognized: a 0-D seed the user
    // renamed away is created again under its declared name.
    if let Some(seed) = &t.seed {
        let mut available: HashSet<(String, String)> = vocab.entities.keys().cloned().collect();
        // The database's N-D tuples: (folded class, element ids) -> holders.
        let mut db_tuples: HashMap<(String, Vec<i64>), Vec<&str>> = HashMap::new();
        for e in vocab.entities.values() {
            if !e.element_ids.is_empty() {
                db_tuples
                    .entry((fold(&e.class), e.element_ids.clone()))
                    .or_default()
                    .push(&e.name);
            }
        }
        // (folded class, folded name) of every seed that will not be created.
        let mut skipped_seeds: HashSet<(String, String)> = HashSet::new();
        let mut pending: Vec<&ir::SeedEntity> = Vec::new();
        for e in &seed.entities {
            let name = e.effective_name();
            let key = (fold(&e.class), fold(&name));
            match vocab.entities.get(&key) {
                None => pending.push(e),
                Some(db) => {
                    let want: Vec<String> = e
                        .elements
                        .clone()
                        .unwrap_or_default()
                        .iter()
                        .map(|s| fold(s))
                        .collect();
                    let have: Vec<String> = db.elements.iter().map(|s| fold(s)).collect();
                    if want != have {
                        p.skipped.push(format!(
                            "seed {}:{name} not created: the name is taken by an entity with \
                             elements [{}]",
                            e.class,
                            db.elements.join(", ")
                        ));
                        skipped_seeds.insert(key);
                    }
                }
            }
        }
        // The folded member classes a dimension accepts.
        let dim_classes = |dim: &ir::DimRef| -> Vec<String> {
            match dim {
                ir::DimRef::Class(cls) => vec![fold(cls)],
                ir::DimRef::Set { class_set } => chk
                    .set_ix
                    .get(&fold(class_set))
                    .map(|&sx| t.class_sets[sx].members.iter().map(|m| fold(m)).collect())
                    .unwrap_or_default(),
            }
        };
        let dims_of = |e: &ir::SeedEntity| -> &[ir::DimRef] {
            chk.class_ix
                .get(&fold(&e.class))
                .map(|&ci| t.classes[ci].dimensions.as_slice())
                .unwrap_or(&[])
        };
        let els_of = |e: &ir::SeedEntity| -> Vec<String> { e.elements.clone().unwrap_or_default() };
        while !pending.is_empty() {
            // A seed whose element is a skipped seed is skipped too.
            let mut skipped_now = false;
            pending.retain(|e| {
                let hit = els_of(e).into_iter().zip(dims_of(e)).find(|(el, dim)| {
                    dim_classes(dim)
                        .iter()
                        .any(|c| skipped_seeds.contains(&(c.clone(), fold(el))))
                });
                match hit {
                    Some((el, _)) => {
                        let name = e.effective_name();
                        p.skipped.push(format!(
                            "seed {}:{name} not created: its element {el:?} was skipped",
                            e.class
                        ));
                        skipped_seeds.insert((fold(&e.class), fold(&name)));
                        skipped_now = true;
                        false
                    }
                    None => true,
                }
            });
            // An element that names entities of two member classes of a
            // class-set dimension cannot be resolved (a data inconsistency
            // the executor would meet mid-apply): a blocker.
            let mut blocked_now = false;
            pending.retain(|e| {
                for (i, (el, dim)) in els_of(e).into_iter().zip(dims_of(e)).enumerate() {
                    let hits: Vec<String> = dim_classes(dim)
                        .into_iter()
                        .filter(|c| available.contains(&(c.clone(), fold(&el))))
                        .collect();
                    if hits.len() > 1 {
                        p.blocked.push(format!(
                            "seed entity {}:{}: element {el:?} at position {} is ambiguous \
                             across the class-set dimension: it names entities of {hits:?}",
                            e.class,
                            e.effective_name(),
                            i + 1
                        ));
                        blocked_now = true;
                        return false;
                    }
                }
                true
            });
            let ready: Vec<usize> = pending
                .iter()
                .enumerate()
                .filter(|(_, e)| {
                    chk.class_ix.contains_key(&fold(&e.class))
                        && els_of(e).iter().zip(dims_of(e)).all(|(el, dim)| {
                            dim_classes(dim)
                                .iter()
                                .any(|c| available.contains(&(c.clone(), fold(el))))
                        })
                })
                .map(|(i, _)| i)
                .collect();
            if ready.is_empty() {
                if skipped_now || blocked_now {
                    continue;
                }
                p.blocked.push(format!(
                    "seed entities form an element-reference cycle: {:?}",
                    pending
                        .iter()
                        .map(|e| e.effective_name())
                        .collect::<Vec<_>>()
                ));
                break;
            }
            for &i in &ready {
                let e = pending[i];
                let name = e.effective_name();
                let key = (fold(&e.class), fold(&name));
                let els = els_of(e);
                // The element ids, when every element is a database entity
                // (an element this plan creates has a new id: no holder).
                let ids: Option<Vec<i64>> = els
                    .iter()
                    .zip(dims_of(e))
                    .map(|(el, dim)| {
                        dim_classes(dim)
                            .iter()
                            .find_map(|c| vocab.entities.get(&(c.clone(), fold(el))))
                            .map(|x| x.id)
                    })
                    .collect();
                let holders = match ids {
                    Some(ids) if !els.is_empty() => db_tuples.get(&(key.0.clone(), ids)),
                    _ => None,
                };
                if let Some(h) = holders {
                    p.skipped.push(format!(
                        "seed {}:{name} not created: its elements [{}] exist as {}",
                        e.class,
                        els.join(", "),
                        h.iter()
                            .map(|n| format!("{n:?}"))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ));
                    skipped_seeds.insert(key);
                    continue;
                }
                available.insert(key);
                p.actions.push(Action::CreateSeedEntity {
                    class: e.class.clone(),
                    name,
                    description: e.description.clone(),
                    elements: els,
                });
            }
            for &i in ready.iter().rev() {
                pending.remove(i);
            }
        }
    }

    // --- relevance rules (specs/membership_roles §9): the template owns the
    // rules of its declared classes, so each declared class's rules become
    // exactly the declared ones (hand-set rules on declared classes are
    // dropped; undeclared classes are untouched). A predicted violation of
    // the result is a plan blocker (§5.4). ---
    relevance_actions(vocab, t, &mut p);

    // --- colours and direction (Q1 of the editor requests): a declared
    // class with a `colors:` / `direction:` key gets exactly the declared
    // value; without the key the template has no opinion and the class's
    // values stay; undeclared classes are untouched. ---
    display_direction_actions(vocab, t, &mut p);

    // --- presentation document (groups, D8) ---
    let desired_presentation = desired_presentation(t);
    let current_sub = vocab.presentation.as_ref().map(presentation_subtree);
    if desired_presentation != current_sub.unwrap_or(Value::Null) {
        let mut doc = match &vocab.presentation {
            Some(Value::Object(m)) => m.clone(),
            _ => Map::new(),
        };
        doc.remove("parameter_groups");
        doc.remove("parameter_group_membership");
        doc.insert("version".into(), Value::from(ir::DOCUMENT_VERSION));
        if let Value::Object(sub) = &desired_presentation {
            for (k, v) in sub {
                doc.insert(k.clone(), v.clone());
            }
        }
        p.actions.push(Action::SetPresentation {
            doc: serde_json::to_string(&Value::Object(doc)).expect("json"),
        });
    }

    // --- audit rules document (D4) ---
    let desired_rules = ir::normalized_audit_rules(t);
    let current_rules: Option<Value> = vocab
        .audit_rules
        .as_deref()
        .and_then(|s| serde_json::from_str(s).ok());
    if desired_rules != current_rules {
        p.actions.push(Action::SetAuditRules {
            doc: desired_rules
                .as_ref()
                .map(|v| serde_json::to_string(v).expect("json")),
        });
    }

    // --- identity stamps. The hash the stamp should leave: the template's
    // own when nothing was skipped, none when anything was (convergence
    // withheld). So a stamped hash with skips re-emits the stamp, and the
    // executor CLOSES the stale hash (a certified hash on unconverged state
    // is the one lie the short-circuit would believe); a repeat apply whose
    // skips persist, with name and version stamped and the hash already
    // withheld, plans nothing and commits nothing (a no-op is no commit). ---
    let desired_hash = p.skipped.is_empty().then_some(chk.hash.as_str());
    let identity_dirty = vocab.template_name.as_deref() != Some(t.template.name.as_str())
        || vocab.template_version.as_deref() != Some(t.template.version.as_str())
        || vocab.template_content_hash.as_deref() != desired_hash;
    if identity_dirty {
        p.actions.push(Action::StampIdentity {
            name: t.template.name.clone(),
            version: t.template.version.clone(),
            content_hash: chk.hash.clone(),
        });
    }

    // Execution-order pass: STABLE sort by kind precedence so every action's
    // referents exist when it runs (units/lists first, class headers before
    // sets, sets before set-typed dimension rows, definitions before
    // defaults, identity stamps last). Within a
    // kind, template/diff order is preserved (incl. the seed fixpoint order).
    p.actions.sort_by_key(action_rank);
    p.no_op = p.actions.is_empty() && p.blocked.is_empty();
    Ok(p)
}

/// The removed-locally blocker for a declared
/// class, parameter or value list missing from the database: when an
/// object of its folded name was closed by a commit that is not
/// template-owned (an object delete, a purge, `drop_value_list`), a changed
/// template must not silently undo that removal. Blocks, naming the commit,
/// unless `recreate` (`ApplyOptions::recreate_removed`): then the create
/// goes ahead, noted. Returns whether it blocked. Seeds are data and never
/// block.
fn removed_locally(
    kind: &str,
    name: &str,
    removed: Option<&super::dbvocab::RemovedLocally>,
    recreate: bool,
    p: &mut ReconcilePlan,
) -> bool {
    let Some(r) = removed else {
        return false;
    };
    if recreate {
        p.notes.push(format!(
            "{kind} `{name}` was removed locally in commit {}: re-created \
             (recreate_removed), with a new id",
            r.at_commit
        ));
        return false;
    }
    p.blocked.push(format!(
        "{kind} `{name}` was removed locally in commit {}: re-create it with \
         `recreate_removed`, or drop it from the template",
        r.at_commit
    ));
    true
}

/// The renamed-away blocker for a declared class missing from the database:
/// when its folded name is an
/// earlier spelling of a live class (a user renamed it away, e.g. in the
/// editor), re-creating it would fork the class into a second, empty one
/// (its parameters with template defaults, its seeds) while the renamed
/// class keeps the data. Blocks, naming the rename, unless the template
/// also declares that class's current name: then the template itself
/// renamed it through its own history and a new class under the old name
/// is what it means. Returns whether it blocked.
fn renamed_away_class(
    vocab: &DbVocab,
    t: &Template,
    c: &ir::Class,
    blocked: &mut Vec<String>,
) -> bool {
    let Some(olds) = vocab.renamed_classes.get(&fold(&c.name)) else {
        return false;
    };
    let declared = |name: &str| t.classes.iter().any(|x| fold(&x.name) == fold(name));
    let mut hit = false;
    for r in olds {
        let Some(live) = vocab.classes.values().find(|x| x.id == r.id) else {
            continue;
        };
        if declared(&live.name) {
            continue;
        }
        hit = true;
        blocked.push(format!(
            "class {:?}: the template declares it, but the database's class {:?} was \
             renamed to {:?} (commit {}) — re-creating {:?} would fork it into a second, \
             empty class. Rename it back, or ship a rename_class hint ({} -> {}) and \
             declare {:?}",
            c.name, r.old_name, live.name, r.at_commit, c.name, r.old_name, live.name, live.name
        ));
    }
    hit
}

/// [`renamed_away_class`] for a declared parameter of a matched class `dc`
/// whose folded name is an earlier spelling of a live parameter of that
/// same class (a moved parameter is not a rename and never blocks).
fn renamed_away_parameter(
    vocab: &DbVocab,
    dc: &super::dbvocab::DbClass,
    c: &ir::Class,
    param: &Parameter,
    blocked: &mut Vec<String>,
) -> bool {
    let Some(olds) = vocab.renamed_parameters.get(&(dc.id, fold(&param.name))) else {
        return false;
    };
    let declared = |name: &str| c.parameters.iter().any(|x| fold(&x.name) == fold(name));
    let mut hit = false;
    for r in olds {
        let Some(live) = dc.params.values().find(|x| x.id == r.id) else {
            continue;
        };
        if declared(&live.name) {
            continue;
        }
        hit = true;
        blocked.push(format!(
            "parameter {}.{}: the template declares it, but the database's parameter \
             {}.{} was renamed to {:?} (commit {}) — re-creating {:?} would fork it into \
             a second, empty parameter. Rename it back, or ship a rename_parameter hint \
             ({}.{} -> {}) and declare {:?}",
            c.name,
            param.name,
            dc.name,
            r.old_name,
            live.name,
            r.at_commit,
            param.name,
            c.name,
            r.old_name,
            live.name,
            live.name
        ));
    }
    hit
}

/// The apply precedence of an action kind (see the sort above).
/// The relevance actions and blockers of the plan (see `diff`): one
/// `SetRelevanceRule` per declared class and positions whose declared
/// sources differ from the database's, and, for every declared rule, a
/// blocker when the entities it checks after the apply would lack support:
/// every entity of the class when the rule changes, the class's planned
/// seeds otherwise; support = the source classes' current entities and
/// planned seeds. Computed on the (simulated) database vocabulary by
/// element names; after an opaque migration step the count is unknown and
/// the apply's end-of-save check decides (a note).
fn relevance_actions(vocab: &DbVocab, t: &Template, p: &mut ReconcilePlan) {
    // An entity as the blocker sees it: (name, folded element names,
    // element names).
    type Ent = (String, Vec<String>, Vec<String>);
    // Planned seeds per folded class.
    let mut seeds: HashMap<String, Vec<Ent>> = HashMap::new();
    for a in &p.actions {
        if let Action::CreateSeedEntity {
            class,
            name,
            elements,
            ..
        } = a
        {
            seeds.entry(fold(class)).or_default().push((
                name.clone(),
                elements.iter().map(|e| fold(e)).collect(),
                elements.clone(),
            ));
        }
    }
    // The current (or seeded) entities of a folded class, as (name, folded
    // elements, elements).
    let entities_of = |cf: &str| -> Vec<Ent> {
        let mut out: Vec<Ent> = vocab
            .entities
            .iter()
            .filter(|((c, _), _)| c == cf)
            .map(|(_, e)| {
                (
                    e.name.clone(),
                    e.elements.iter().map(|x| fold(x)).collect(),
                    e.elements.clone(),
                )
            })
            .collect();
        out.extend(seeds.get(cf).cloned().unwrap_or_default());
        out
    };
    let mut actions = Vec::new();
    for c in &t.classes {
        let cf = fold(&c.name);
        let declared = ir::canonical_relevance(c);
        let db = vocab.classes.get(&cf);
        let have: std::collections::BTreeMap<Vec<u32>, Vec<(String, Vec<u32>)>> = db
            .map(|d| {
                d.relevance
                    .iter()
                    .map(|(pos, sources)| {
                        let mut named: Vec<(String, Vec<u32>)> = sources
                            .iter()
                            .map(|(tid, q)| {
                                (
                                    vocab.class_name_by_id(*tid).unwrap_or("?").to_string(),
                                    q.clone(),
                                )
                            })
                            .collect();
                        named.sort_by(|a, b| (fold(&a.0), &a.1).cmp(&(fold(&b.0), &b.1)));
                        (pos.clone(), named)
                    })
                    .collect()
            })
            .unwrap_or_default();
        let same = |a: &[(String, Vec<u32>)], b: &[(String, Vec<u32>)]| {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|(x, y)| fold(&x.0) == fold(&y.0) && x.1 == y.1)
        };
        let mut changed: HashSet<Vec<u32>> = HashSet::new();
        for (pos, want) in &declared {
            if !have.get(pos).is_some_and(|h| same(h, want)) {
                changed.insert(pos.clone());
                actions.push(Action::SetRelevanceRule {
                    class: c.name.clone(),
                    positions: pos.clone(),
                    within: want.clone(),
                });
            }
        }
        for pos in have.keys() {
            if !declared.contains_key(pos) {
                actions.push(Action::SetRelevanceRule {
                    class: c.name.clone(),
                    positions: pos.clone(),
                    within: Vec::new(),
                });
            }
        }
        // The blocker, per declared rule.
        for (pos, want) in &declared {
            let rule_changes = changed.contains(pos);
            let k_seeds = seeds.get(&cf).map(Vec::len).unwrap_or(0);
            if !rule_changes && k_seeds == 0 {
                continue;
            }
            if db.is_some_and(|d| d.live_entities.is_none()) {
                p.notes.push(format!(
                    "class {:?}: relevance rule {} is checked after the migration steps",
                    c.name,
                    crate::relevance::positions_label(pos)
                ));
                continue;
            }
            let project = |els: &[String], ps: &[u32]| -> Option<Vec<String>> {
                ps.iter()
                    .map(|&q| els.get(q as usize - 1).cloned())
                    .collect()
            };
            let mut support: HashSet<Vec<String>> = HashSet::new();
            for (src, q) in want {
                for (_, els, _) in entities_of(&fold(src)) {
                    if let Some(k) = project(&els, q) {
                        support.insert(k);
                    }
                }
            }
            let candidates: Vec<Ent> = if rule_changes {
                entities_of(&cf)
            } else {
                seeds.get(&cf).cloned().unwrap_or_default()
            };
            let mut bad: Vec<(String, Vec<String>)> = candidates
                .into_iter()
                .filter(|(_, els, _)| !project(els, pos).is_some_and(|k| support.contains(&k)))
                .map(|(name, _, shown)| {
                    let tuple: Vec<String> = pos
                        .iter()
                        .map(|&q| shown.get(q as usize - 1).cloned().unwrap_or_default())
                        .collect();
                    (name, tuple)
                })
                .collect();
            if bad.is_empty() {
                continue;
            }
            bad.sort_by_key(|(n, _)| fold(n));
            p.blocked.push(format!(
                "class {:?}: relevance rule {} within {}: {} entit(y/ies) have no support \
                 (e.g. {:?}: ({})); delete them or create their support first (a migration \
                 step or the API)",
                c.name,
                crate::relevance::positions_label(pos),
                crate::relevance::within_label(want),
                bad.len(),
                bad[0].0,
                bad[0].1.join(", ")
            ));
        }
    }
    p.actions.extend(actions);
}

/// The colour, shape, size, badge and direction actions of the plan (see
/// `diff`): a `SetClassColors` / `SetClassShape` / `SetClassSize` /
/// `SetClassBadge` / `SetClassDirection` per declared class whose key
/// differs from the database, and the display mode `default` when a
/// declared colour, shape, size or badge needs it and it is missing (a
/// removal never needs it).
fn display_direction_actions(vocab: &DbVocab, t: &Template, p: &mut ReconcilePlan) {
    let mut need_mode = false;
    let mut actions = Vec::new();
    for c in &t.classes {
        let db = vocab.classes.get(&fold(&c.name));
        if let Some(col) = &c.colors {
            let want = [col.text.clone(), col.fill.clone(), col.outline.clone()];
            let have = db.map(|d| d.colors.clone()).unwrap_or_default();
            if want != have {
                need_mode |= want.iter().any(Option::is_some);
                actions.push(Action::SetClassColors {
                    class: c.name.clone(),
                    text: col.text.clone(),
                    fill: col.fill.clone(),
                    outline: col.outline.clone(),
                });
            }
        }
        for (key, v, words) in super::ir::class_words(c) {
            let Some(v) = v else { continue };
            let want = super::ir::wanted_word(v, words);
            let have = db.and_then(|d| match key {
                "shape" => d.shape.clone(),
                "size" => d.size.clone(),
                _ => d.badge.clone(),
            });
            if want != have {
                need_mode |= want.is_some();
                let class = c.name.clone();
                actions.push(match key {
                    "shape" => Action::SetClassShape { class, shape: want },
                    "size" => Action::SetClassSize { class, size: want },
                    _ => Action::SetClassBadge { class, badge: want },
                });
            }
        }
        if let Some(d) = &c.direction {
            let cd = d.to_class_direction();
            let want = (!crate::class_direction::is_none_only(&cd)).then_some(cd);
            if !same_direction(vocab, c, db, want.as_ref()) {
                actions.push(Action::SetClassDirection {
                    class: c.name.clone(),
                    direction: want,
                });
            }
        }
    }
    if need_mode && !vocab.has_default_mode {
        p.actions.push(Action::CreateDisplayMode {
            name: "default".into(),
        });
    }
    p.actions.extend(actions);
}

/// Whether the database class `db` has exactly the rule `want` (`None` =
/// no rule) of the template class `tc`; the parameter compares by id (in
/// the class at `want`'s dimension when it names one), so a parameter
/// still to be created never matches.
fn same_direction(
    vocab: &DbVocab,
    tc: &super::ir::Class,
    db: Option<&super::dbvocab::DbClass>,
    want: Option<&crate::types::ClassDirection>,
) -> bool {
    let have = db.and_then(|d| d.direction.as_ref());
    let (Some(have), Some(want)) = (have, want) else {
        return have.is_none() && want.is_none();
    };
    if have.parameter_dimension != want.parameter_dimension {
        return false;
    }
    let owner = match want.parameter_dimension {
        None => db,
        Some(k) => match tc.dimensions.get((k as usize).wrapping_sub(1)) {
            Some(super::ir::DimRef::Class(name)) => vocab.classes.get(&fold(name)),
            _ => None,
        },
    };
    let pid = match &want.parameter {
        None => None,
        Some(name) => match owner.and_then(|d| d.params.get(&fold(name))) {
            Some(p) => Some(p.id),
            None => return false,
        },
    };
    let values: std::collections::BTreeMap<(String, String), crate::types::Direction> = want
        .values
        .iter()
        .filter_map(|(v, dir)| {
            crate::class_direction::value_key(v)
                .ok()
                .map(|(k, t)| ((k.to_string(), t), *dir))
        })
        .collect();
    have.default == want.default && have.parameter_id == pid && have.values == values
}

fn action_rank(a: &Action) -> u8 {
    match a {
        Action::CreateUnit { .. } | Action::UpdateUnit { .. } => 0,
        Action::CreateValueList { .. }
        | Action::UpdateValueList { .. }
        | Action::SyncListMembers { .. } => 1,
        Action::CreateClass { .. }
        | Action::UpdateClass { .. }
        | Action::CreateDisplayMode { .. } => 2,
        Action::CreateClassSet { .. }
        | Action::UpdateClassSet { .. }
        | Action::AddClassSetMember { .. } => 3,
        Action::CreateClassDims { .. } => 4,
        Action::CreateParameter { .. }
        | Action::UpdateParameter { .. }
        | Action::AddParameterType { .. }
        | Action::NarrowParameterType { .. } => 5,
        Action::SetDefault { .. } | Action::ClearDefault { .. } => 6,
        Action::CreateSeedEntity { .. } => 7,
        // After the parameters a rule names exist (R6.6).
        Action::SetRelevanceRule { .. }
        | Action::SetClassColors { .. }
        | Action::SetClassShape { .. }
        | Action::SetClassSize { .. }
        | Action::SetClassBadge { .. }
        | Action::SetClassDirection { .. } => 8,
        Action::SetPresentation { .. } | Action::SetAuditRules { .. } => 9,
        Action::StampIdentity { .. } => 10,
    }
}

/// Diff one existing parameter: field updates, type-set widening/narrowing,
/// default changes.
fn diff_parameter(
    p: &mut ReconcilePlan,
    c: &Class,
    param: &Parameter,
    eff: &[TypeDecl],
    dbp: &DbParam,
) -> Result<(), DbError> {
    let list_eq = opt_name_eq(&param.value_list, &dbp.value_list);
    let unit_eq = opt_name_eq(&param.unit, &dbp.unit);
    if dbp.description != param.description
        || !list_eq
        || !unit_eq
        || dbp.required != param.required
        || dbp.display_order != param.display_order
    {
        p.actions.push(Action::UpdateParameter {
            class: c.name.clone(),
            name: param.name.clone(),
            description: param.description.clone(),
            value_list: param.value_list.clone(),
            unit: param.unit.clone(),
            required: param.required,
            display_order: param.display_order,
        });
    }

    // Type set: skip entirely for a typeless template declaration (§2.2 —
    // typeless means unconstrained; auto-materialized members stay).
    if !(param.types.is_none() && param.value_list.is_none()) {
        let t_keys: Vec<_> = eff.iter().map(|m| m.match_key()).collect();
        let db_keys: Vec<_> = dbp.types.iter().map(|m| m.match_key()).collect();
        for (i, m) in eff.iter().enumerate() {
            if !db_keys.contains(&t_keys[i]) {
                p.actions.push(Action::AddParameterType {
                    class: c.name.clone(),
                    parameter: param.name.clone(),
                    member: m.clone(),
                });
            }
        }
        for (i, m) in dbp.types.iter().enumerate() {
            if !t_keys.contains(&db_keys[i]) {
                p.actions.push(Action::NarrowParameterType {
                    class: c.name.clone(),
                    parameter: param.name.clone(),
                    pt_id: m.pt_id,
                    describe: m.describe(),
                });
            }
        }
    }

    // Defaults (D12, jkiviluo 2026-09-22 — KEEP): OMISSION of `default:` is
    // no opinion — the database keeps its default, silently (the normal
    // case, not an event; omission never destroys). Clearing requires the
    // explicit `default: null` instruction. A NON-SCALAR default row
    // (long/array mirror) still blocks both Set and the explicit Clear
    // conservatively (review item 6): v1 IR cannot express or supersede one,
    // so the item is skipped and convergence withheld.
    match (&param.default, &dbp.default) {
        (ir::DefaultSpec::Unspecified, _) => {}
        (ir::DefaultSpec::Value(dv), maybe_db) => {
            if dbp.has_nonscalar_default {
                p.skipped.push(format!(
                    "parameter {}.{}: a non-scalar default occupies the slot — the \
                     template's scalar default is NOT applied (v1 IR cannot express or \
                     supersede it)",
                    c.name, param.name
                ));
            } else {
                let sv = dv.value.resolve(&dv.kind).map_err(DbError::Api)?;
                let changed = match maybe_db {
                    None => true,
                    Some(dbd) => {
                        dbd.value_kind != dv.kind
                            || dbd.value.identity_string() != sv.identity_string()
                    }
                };
                if changed {
                    p.actions.push(Action::SetDefault {
                        class: c.name.clone(),
                        parameter: param.name.clone(),
                        kind: dv.kind.clone(),
                        value: sv,
                    });
                }
            }
        }
        (ir::DefaultSpec::Clear, maybe_db) => {
            if dbp.has_nonscalar_default {
                p.skipped.push(format!(
                    "parameter {}.{}: `default: null` cannot clear a NON-SCALAR default \
                     (v1 IR cannot express or supersede it) — skipped",
                    c.name, param.name
                ));
            } else if maybe_db.is_some() {
                p.actions.push(Action::ClearDefault {
                    class: c.name.clone(),
                    parameter: param.name.clone(),
                });
            }
        }
    }
    Ok(())
}

fn opt_name_eq(a: &Option<String>, b: &Option<String>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(x), Some(y)) => fold(x) == fold(y),
        _ => false,
    }
}

fn planned_member(m: &ListMember, ordinal: i64) -> PlannedListMember {
    let kind = effective_member_kind(m).expect("validated");
    let value = m.value.resolve(&kind).expect("validated");
    PlannedListMember {
        kind,
        value,
        description: m.description.clone(),
        ordinal,
    }
}

/// The template-owned subtree of the presentation document.
fn desired_presentation(t: &Template) -> Value {
    let mut sub = Map::new();
    if !t.parameter_groups.is_empty() {
        let mut groups: Vec<&ir::ParameterGroup> = t.parameter_groups.iter().collect();
        groups.sort_by_key(|g| fold(&g.name));
        let arr: Vec<Value> = groups
            .iter()
            .map(|g| {
                let mut m = Map::new();
                m.insert("name".into(), json!(g.name));
                if let Some(c) = &g.color {
                    m.insert("color".into(), json!(c));
                }
                if let Some(o) = g.order {
                    m.insert("order".into(), json!(o));
                }
                Value::Object(m)
            })
            .collect();
        sub.insert("parameter_groups".into(), Value::Array(arr));
    }
    let mut membership = Map::new();
    for c in &t.classes {
        for p in &c.parameters {
            if let Some(g) = &p.group {
                membership.insert(format!("{}.{}", c.name, p.name), json!(g));
            }
        }
    }
    if !membership.is_empty() {
        sub.insert(
            "parameter_group_membership".into(),
            Value::Object(membership),
        );
    }
    if sub.is_empty() {
        Value::Null
    } else {
        Value::Object(sub)
    }
}

/// Extract the template-owned subtree from a stored presentation document.
fn presentation_subtree(doc: &Value) -> Value {
    let mut sub = Map::new();
    if let Value::Object(m) = doc {
        if let Some(g) = m.get("parameter_groups") {
            sub.insert("parameter_groups".into(), g.clone());
        }
        if let Some(g) = m.get("parameter_group_membership") {
            sub.insert("parameter_group_membership".into(), g.clone());
        }
    }
    if sub.is_empty() {
        Value::Null
    } else {
        Value::Object(sub)
    }
}

// ---------------------------------------------------------------------------
// Action execution (apply side; runs inside the one reconcile transaction)
// ---------------------------------------------------------------------------

/// Per-apply execution context: name→id memoization (one lookup per name per
/// transaction), apply-time skips (convergence), and warnings.
#[derive(Default)]
struct ExecCtx<'a> {
    skipped: Vec<String>,
    warnings: Vec<String>,
    ids: IdCache,
    /// The element tuples of the N-D seed classes, for the backstop of the
    /// element-tuple rule (scoped to the plan's seed creates).
    tuples: TupleIndex<'a>,
    /// The relevance-rule rows the apply's rule actions closed.
    rule_drops: crate::relevance::RuleDrops,
}

/// Name→id cache for one transaction (review item 21). Safe: the transaction
/// is the only writer, and every id this cache stores was current when first
/// resolved inside it.
#[derive(Default)]
struct IdCache {
    class: HashMap<String, i64>,
    set: HashMap<String, i64>,
    list: HashMap<String, i64>,
    unit: HashMap<String, i64>,
    param: HashMap<(String, String), i64>,
}

fn require<T>(v: Option<T>, what: &str, name: &str) -> Result<T, DbError> {
    v.ok_or_else(|| {
        DbError::Api(format!(
            "{what} {name:?} not found (reconcile ordering bug?)"
        ))
    })
}

impl IdCache {
    fn class(&mut self, conn: &Connection, name: &str) -> Result<i64, DbError> {
        if let Some(&id) = self.class.get(&fold(name)) {
            return Ok(id);
        }
        let id = require(lookup_entity_class(conn, name)?, "class", name)?;
        self.class.insert(fold(name), id);
        Ok(id)
    }
    fn set(&mut self, conn: &Connection, name: &str) -> Result<i64, DbError> {
        if let Some(&id) = self.set.get(&fold(name)) {
            return Ok(id);
        }
        let id = require(lookup_class_set(conn, name)?, "class_set", name)?;
        self.set.insert(fold(name), id);
        Ok(id)
    }
    fn list(&mut self, conn: &Connection, name: &str) -> Result<i64, DbError> {
        if let Some(&id) = self.list.get(&fold(name)) {
            return Ok(id);
        }
        let id = require(lookup_value_list(conn, name)?, "value_list", name)?;
        self.list.insert(fold(name), id);
        Ok(id)
    }
    fn unit(&mut self, conn: &Connection, name: &str) -> Result<i64, DbError> {
        if let Some(&id) = self.unit.get(&fold(name)) {
            return Ok(id);
        }
        let id = require(lookup_unit(conn, name)?, "unit", name)?;
        self.unit.insert(fold(name), id);
        Ok(id)
    }
    fn param(&mut self, conn: &Connection, class: &str, name: &str) -> Result<i64, DbError> {
        let key = (fold(class), fold(name));
        if let Some(&id) = self.param.get(&key) {
            return Ok(id);
        }
        let cid = self.class(conn, class)?;
        let id = require(
            lookup_parameter(conn, cid, name)?,
            "parameter",
            &format!("{class}.{name}"),
        )?;
        self.param.insert(key, id);
        Ok(id)
    }
}

// --- per-table row specs + the ONE close-out-then-reinsert site per table
//     (review item 20: replaces the hand-written copies; RenameParameter /
//     MoveParameter / UpdateParameter share one parameter_definition INSERT) --

/// Count the CURRENT parameter definitions still bound to a value list — the
/// orphan-only guard shared by the `drop_value_list` migration step and the
/// [`crate::verbs::drop_value_list`] verb (a bound list has a live binding a
/// close would strand).
pub(crate) fn value_list_binding_count(conn: &Connection, lid: i64) -> Result<i64, DbError> {
    Ok(conn.query_row(
        "SELECT count(*) FROM parameter_definition \
         WHERE valid_to_commit IS NULL AND parameter_value_list_id = ?",
        params![lid],
        |r| r.get(0),
    )?)
}

/// Close out a value list, its member rows and the list's and members'
/// `semantic_annotation` rows under `c`. Caller checks [`value_list_binding_count`]
/// first. Returns the number of member rows closed; exactly one list row
/// must close.
pub(crate) fn close_value_list(conn: &Connection, c: i64, lid: i64) -> Result<usize, DbError> {
    let closed = close_value_lists_where(conn, c, &format!("= {lid}"))?;
    if closed.lists != 1 {
        return Err(DbError::Api(format!(
            "revision of parameter_value_list id {lid}: expected exactly one current row, \
             closed {}",
            closed.lists
        )));
    }
    Ok(closed.members)
}

/// What [`close_value_lists_set`] closed.
#[derive(Default)]
pub(crate) struct ClosedLists {
    pub(crate) lists: usize,
    pub(crate) members: usize,
    pub(crate) annotations: usize,
}

/// [`close_value_list`] over every list id of the txn-local id table `set`
/// (the purge's set form; no one-row check).
pub(crate) fn close_value_lists_set(
    conn: &Connection,
    c: i64,
    set: &str,
) -> Result<ClosedLists, DbError> {
    close_value_lists_where(conn, c, &format!("IN (SELECT id FROM {set})"))
}

/// The one body of both forms: `ids` is the list-id predicate (`= <id>` or
/// `IN (…)`). Every close carries the same-commit guard.
fn close_value_lists_where(conn: &Connection, c: i64, ids: &str) -> Result<ClosedLists, DbError> {
    let guard = "valid_from_commit < ? AND valid_to_commit IS NULL";
    let annotations = conn.execute(
        &format!(
            "UPDATE semantic_annotation SET valid_to_commit = ? WHERE {guard} AND \
             ((object_type = 'parameter_value_list' AND object_id {ids}) OR \
              (object_type = 'list_value' AND object_id IN \
                 (SELECT id FROM list_value WHERE parameter_value_list_id {ids})))"
        ),
        params![c, c],
    )?;
    // The lists' own metadata links close with them (no registry leg: value
    // lists close only through this door).
    let ids_sql = format!("SELECT id FROM parameter_value_list WHERE id {ids}");
    crate::metadata::close_object_links_of(conn, c, "parameter_value_list", &ids_sql)?;
    let members = conn.execute(
        &format!(
            "UPDATE list_value SET valid_to_commit = ? \
             WHERE parameter_value_list_id {ids} AND {guard}"
        ),
        params![c, c],
    )?;
    let lists = conn.execute(
        &format!("UPDATE parameter_value_list SET valid_to_commit = ? WHERE id {ids} AND {guard}"),
        params![c, c],
    )?;
    Ok(ClosedLists {
        lists,
        members,
        annotations,
    })
}

/// Close the current row of `table` carrying `id` (versioned tables share
/// the id across versions; exactly one row is current). Returns rows closed.
fn close_row(conn: &Connection, c: i64, table: &str, id: i64) -> Result<usize, DbError> {
    let n = conn.execute(
        &format!("UPDATE {table} SET valid_to_commit = ? WHERE id = ? AND valid_to_commit IS NULL"),
        params![c, id],
    )?;
    if n != 1 {
        return Err(DbError::Api(format!(
            "revision of {table} id {id}: expected exactly one current row, closed {n}"
        )));
    }
    Ok(n)
}

pub(crate) struct PdRow {
    pub(crate) id: i64,
    pub(crate) entity_class_id: i64,
    pub(crate) name: String,
    pub(crate) description: Option<String>,
    pub(crate) parameter_value_list_id: Option<i64>,
    pub(crate) unit_id: Option<i64>,
    pub(crate) required: bool,
    pub(crate) display_order: Option<i64>,
    pub(crate) retain_content: bool,
    pub(crate) version: i64,
    /// The current row's `valid_from_commit`: equal to the writing commit
    /// when this commit created or already revised it.
    pub(crate) valid_from: i64,
}

pub(crate) fn read_pd_row(conn: &Connection, pd_id: i64) -> Result<PdRow, DbError> {
    Ok(conn.query_row(
        "SELECT id, entity_class_id, name, description, parameter_value_list_id, unit_id, \
                required, display_order, retain_content, version, valid_from_commit \
         FROM parameter_definition WHERE cur_id = ?",
        params![pd_id],
        |r| {
            Ok(PdRow {
                id: r.get(0)?,
                entity_class_id: r.get(1)?,
                name: r.get(2)?,
                description: r.get(3)?,
                parameter_value_list_id: r.get(4)?,
                unit_id: r.get(5)?,
                required: r.get(6)?,
                display_order: r.get(7)?,
                retain_content: r.get(8)?,
                version: r.get(9)?,
                valid_from: r.get(10)?,
            })
        },
    )?)
}

/// The one `parameter_definition` revision site: close the current row, insert
/// the successor (same id, `version + 1`) from `row`. A row this commit
/// created or already revised (`valid_from == c`) is edited in place instead,
/// so
/// two revisions of one definition in one commit bump its version once.
pub(crate) fn revise_pd_row(conn: &Connection, c: i64, row: &PdRow) -> Result<(), DbError> {
    let description = stored_description(row.description.as_deref());
    if row.valid_from == c {
        conn.execute(
            "UPDATE parameter_definition SET entity_class_id = ?, name = ?, description = ?, \
                    parameter_value_list_id = ?, unit_id = ?, required = ?, \
                    display_order = ?, retain_content = ? \
             WHERE id = ? AND valid_to_commit IS NULL",
            params![
                row.entity_class_id,
                row.name,
                description,
                row.parameter_value_list_id,
                row.unit_id,
                row.required,
                row.display_order,
                row.retain_content,
                row.id
            ],
        )?;
        return Ok(());
    }
    close_row(conn, c, "parameter_definition", row.id)?;
    conn.execute(
        "INSERT INTO parameter_definition \
           (id, entity_class_id, name, description, parameter_value_list_id, unit_id, \
            required, display_order, retain_content, valid_from_commit, version) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        params![
            row.id,
            row.entity_class_id,
            row.name,
            description,
            row.parameter_value_list_id,
            row.unit_id,
            row.required,
            row.display_order,
            row.retain_content,
            c,
            row.version + 1
        ],
    )?;
    Ok(())
}

pub(crate) struct EcRow {
    pub(crate) id: i64,
    pub(crate) name: String,
    pub(crate) description: Option<String>,
    pub(crate) active_by_default: bool,
    pub(crate) required: bool,
    pub(crate) display_order: Option<i64>,
    pub(crate) role: ClassRole,
    pub(crate) version: i64,
    /// The current row's `valid_from_commit`.
    pub(crate) valid_from: i64,
}

/// A stored `entity_class.role` tag (the DDL CHECKs the six values).
pub(crate) fn stored_role(tag: &str) -> Result<ClassRole, DbError> {
    ClassRole::parse(tag)
        .ok_or_else(|| DbError::Internal(format!("entity_class.role {tag:?} is not a role")))
}

pub(crate) fn read_ec_row(conn: &Connection, id: i64) -> Result<EcRow, DbError> {
    let (row, role) = conn.query_row(
        "SELECT id, name, description, active_by_default, required, display_order, version, \
                valid_from_commit, role \
         FROM entity_class WHERE cur_id = ?",
        params![id],
        |r| {
            Ok((
                EcRow {
                    id: r.get(0)?,
                    name: r.get(1)?,
                    description: r.get(2)?,
                    active_by_default: r.get(3)?,
                    required: r.get(4)?,
                    display_order: r.get(5)?,
                    role: ClassRole::Plain,
                    version: r.get(6)?,
                    valid_from: r.get(7)?,
                },
                r.get::<_, String>(8)?,
            ))
        },
    )?;
    Ok(EcRow {
        role: stored_role(&role)?,
        ..row
    })
}

/// The one `entity_class` revision site: close the current row, insert the
/// same-id successor at `version + 1`; or, for a row this commit created or
/// already revised (`valid_from == c`), edit it in place.
pub(crate) fn revise_ec_row(conn: &Connection, c: i64, row: &EcRow) -> Result<(), DbError> {
    let description = stored_description(row.description.as_deref());
    if row.valid_from == c {
        conn.execute(
            "UPDATE entity_class SET name = ?, description = ?, active_by_default = ?, \
                    required = ?, display_order = ?, role = ? \
             WHERE id = ? AND valid_to_commit IS NULL",
            params![
                row.name,
                description,
                row.active_by_default,
                row.required,
                row.display_order,
                row.role.tag(),
                row.id
            ],
        )?;
        return Ok(());
    }
    close_row(conn, c, "entity_class", row.id)?;
    conn.execute(
        "INSERT INTO entity_class \
           (id, name, description, active_by_default, required, display_order, role, \
            valid_from_commit, version) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        params![
            row.id,
            row.name,
            description,
            row.active_by_default,
            row.required,
            row.display_order,
            row.role.tag(),
            c,
            row.version + 1
        ],
    )?;
    Ok(())
}

/// The one `scenario` create site: the G8
/// verb `set_scenario_alternatives`' scenario auto-create, the structural
/// `CreateScenario`/`SetScenarioAlternatives` appliers all insert here, so
/// `scenario` keeps a single writer.
pub(crate) fn insert_scenario_row(
    conn: &Connection,
    c: i64,
    name: &str,
    description: Option<&str>,
) -> Result<i64, DbError> {
    Ok(conn.query_row(
        "INSERT INTO scenario (name, description, valid_from_commit) VALUES (?, ?, ?) RETURNING id",
        params![name, stored_description(description), c],
        |r| r.get(0),
    )?)
}

/// Versioned scenario rename (close current row + insert same-id successor,
/// version+1) — mirrors [`revise_list_row`]. A row this commit created or
/// already revised (`valid_from == c`) is edited in place.
pub(crate) fn revise_scenario_row(
    conn: &Connection,
    c: i64,
    id: i64,
    name: &str,
    description: Option<&str>,
    version: i64,
    valid_from: i64,
) -> Result<(), DbError> {
    revise_identity_row(
        conn,
        c,
        "scenario",
        id,
        name,
        description,
        version,
        valid_from,
    )
}

/// Versioned alternative rename (close + same-id successor, version+1) — mirrors
/// [`revise_list_row`]. The insert site for a NEW alternative stays
/// `api::insert_alternative_row`. A row this commit created or already
/// revised (`valid_from == c`) is edited in place.
pub(crate) fn revise_alternative_row(
    conn: &Connection,
    c: i64,
    id: i64,
    name: &str,
    description: Option<&str>,
    version: i64,
    valid_from: i64,
) -> Result<(), DbError> {
    revise_identity_row(
        conn,
        c,
        "alternative",
        id,
        name,
        description,
        version,
        valid_from,
    )
}

/// The shared body of the two name-only identity tables' revision sites.
#[allow(clippy::too_many_arguments)]
fn revise_identity_row(
    conn: &Connection,
    c: i64,
    table: &str,
    id: i64,
    name: &str,
    description: Option<&str>,
    version: i64,
    valid_from: i64,
) -> Result<(), DbError> {
    let description = stored_description(description);
    if valid_from == c {
        conn.execute(
            &format!(
                "UPDATE {table} SET name = ?, description = ? \
                 WHERE id = ? AND valid_to_commit IS NULL"
            ),
            params![name, description, id],
        )?;
        return Ok(());
    }
    close_row(conn, c, table, id)?;
    conn.execute(
        &format!(
            "INSERT INTO {table} (id, name, description, valid_from_commit, version) \
             VALUES (?, ?, ?, ?, ?)"
        ),
        params![id, name, description, c, version + 1],
    )?;
    Ok(())
}
struct ListRow {
    id: i64,
    name: String,
    description: Option<String>,
    version: i64,
}

fn read_list_row(conn: &Connection, id: i64) -> Result<ListRow, DbError> {
    Ok(conn.query_row(
        "SELECT id, name, description, version FROM parameter_value_list WHERE cur_id = ?",
        params![id],
        |r| {
            Ok(ListRow {
                id: r.get(0)?,
                name: r.get(1)?,
                description: r.get(2)?,
                version: r.get(3)?,
            })
        },
    )?)
}

fn revise_list_row(conn: &Connection, c: i64, row: &ListRow) -> Result<(), DbError> {
    close_row(conn, c, "parameter_value_list", row.id)?;
    conn.execute(
        "INSERT INTO parameter_value_list (id, name, description, valid_from_commit, version) \
         VALUES (?, ?, ?, ?, ?)",
        params![row.id, row.name, row.description, c, row.version + 1],
    )?;
    Ok(())
}

/// One `list_value` member row (full payload — reads precede closes so the
/// pre-image is always available).
struct MemberRow {
    id: i64,
    list_id: i64,
    ordinal: i64,
    description: Option<String>,
    semantic_link: Option<String>,
    value_kind: String,
    v_float: Option<f64>,
    v_int: Option<i64>,
    v_bool: Option<bool>,
    v_str: Option<String>,
    version: i64,
}

fn read_member_row(conn: &Connection, id: i64) -> Result<MemberRow, DbError> {
    Ok(conn.query_row(
        "SELECT id, parameter_value_list_id, ordinal, description, semantic_link, \
                value_kind, v_float, v_int, v_bool, v_str, version \
         FROM list_value WHERE cur_id = ?",
        params![id],
        |r| {
            Ok(MemberRow {
                id: r.get(0)?,
                list_id: r.get(1)?,
                ordinal: r.get(2)?,
                description: r.get(3)?,
                semantic_link: r.get(4)?,
                value_kind: r.get(5)?,
                v_float: r.get(6)?,
                v_int: r.get(7)?,
                v_bool: r.get(8)?,
                v_str: r.get(9)?,
                version: r.get(10)?,
            })
        },
    )?)
}

fn insert_member_row(conn: &Connection, c: i64, row: &MemberRow) -> Result<(), DbError> {
    conn.execute(
        "INSERT INTO list_value \
           (id, parameter_value_list_id, ordinal, description, semantic_link, value_kind, \
            v_float, v_int, v_bool, v_str, valid_from_commit, version) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        params![
            row.id,
            row.list_id,
            row.ordinal,
            row.description,
            row.semantic_link,
            row.value_kind,
            // A row the writer binds from client-held floats is canonical.
            row.v_float.map(crate::encoding::canonical_value_f64),
            row.v_int,
            row.v_bool,
            row.v_str,
            c,
            row.version + 1
        ],
    )?;
    Ok(())
}

fn insert_new_member(
    conn: &Connection,
    c: i64,
    list_id: i64,
    m: &PlannedListMember,
) -> Result<(), DbError> {
    // One scalar-column encoding site (history::VCols, review item 17).
    let vc = literal_cols(&m.value)?;
    conn.execute(
        "INSERT INTO list_value \
           (parameter_value_list_id, ordinal, description, value_kind, \
            v_float, v_int, v_bool, v_str, valid_from_commit) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        params![
            list_id,
            m.ordinal,
            m.description,
            vc.kind,
            vc.f,
            vc.i,
            vc.b,
            vc.s,
            c
        ],
    )?;
    Ok(())
}

/// Resolve the rank-0 declared member matching a default's kind (the D11
/// binding for `definition_value_scalar.parameter_type_id`).
fn rank0_member_id(conn: &Connection, pd_id: i64, kind: &str) -> Result<Option<i64>, DbError> {
    let r = conn.query_row(
        "SELECT id FROM parameter_type WHERE parameter_definition_id = ? \
         AND valid_to_commit IS NULL AND value_kind = ? AND rank = 0",
        params![pd_id, kind],
        |r| r.get::<_, i64>(0),
    );
    match r {
        Ok(id) => Ok(Some(id)),
        Err(duckdb::Error::QueryReturnedNoRows) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

// --- the per-table CREATE sites, shared by the reconcile executor and the
//     G8 verbs (`verbs.rs`) so "wraps the loader's create path" is literal:
//     one INSERT per table, two callers, zero drift ---

/// The one `entity_class` create site (loader `CreateClass` + G8
/// `ensure_class`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn insert_class_row(
    conn: &Connection,
    c: i64,
    name: &str,
    description: Option<&str>,
    active_by_default: bool,
    required: bool,
    display_order: Option<i64>,
    role: ClassRole,
) -> Result<i64, DbError> {
    Ok(conn.query_row(
        "INSERT INTO entity_class \
           (name, description, active_by_default, required, display_order, role, \
            valid_from_commit) \
         VALUES (?, ?, ?, ?, ?, ?, ?) RETURNING id",
        params![
            name,
            stored_description(description),
            active_by_default,
            required,
            display_order,
            role.tag(),
            c
        ],
        |r| r.get(0),
    )?)
}

/// The one `entity_class_dimension` create site (loader `CreateClassDims` +
/// G8 `ensure_class`).
pub(crate) fn insert_class_dim_row(
    conn: &Connection,
    c: i64,
    class_id: i64,
    position: i64,
    dim_class: Option<i64>,
    dim_set: Option<i64>,
) -> Result<(), DbError> {
    conn.execute(
        "INSERT INTO entity_class_dimension \
           (entity_class_id, position, dimension_class_id, \
            dimension_class_set_id, valid_from_commit) \
         VALUES (?, ?, ?, ?, ?)",
        params![class_id, position, dim_class, dim_set, c],
    )?;
    Ok(())
}

/// The one `parameter_definition` CREATE site (loader `CreateParameter` +
/// G8 `ensure_parameter`; revisions go through `revise_pd_row`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn insert_definition_row(
    conn: &Connection,
    c: i64,
    class_id: i64,
    name: &str,
    description: Option<&str>,
    list_id: Option<i64>,
    unit_id: Option<i64>,
    required: bool,
    display_order: Option<i64>,
) -> Result<i64, DbError> {
    crate::structural::refuse_definition_on_membership(conn, class_id)?;
    Ok(conn.query_row(
        "INSERT INTO parameter_definition \
           (entity_class_id, name, description, parameter_value_list_id, unit_id, \
            required, display_order, valid_from_commit) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?) RETURNING id",
        params![
            class_id,
            name,
            stored_description(description),
            list_id,
            unit_id,
            required,
            display_order,
            c
        ],
        |r| r.get(0),
    )?)
}

/// The one explicit `entity` create site (loader `CreateSeedEntity` + G8
/// `ensure_entity`; the write path's 0-D auto-create in `api.rs` stays its
/// own decision-B door).
pub(crate) fn insert_entity_row(
    conn: &Connection,
    c: i64,
    class_id: i64,
    name: &str,
    description: Option<&str>,
) -> Result<i64, DbError> {
    Ok(conn.query_row(
        "INSERT INTO entity (entity_class_id, name, description, valid_from_commit) \
         VALUES (?, ?, ?, ?) RETURNING id",
        params![class_id, name, stored_description(description), c],
        |r| r.get(0),
    )?)
}

/// The one `entity` revision site: close the current row and insert the same-id successor at
/// `version + 1`; or, for a row this commit created or already revised
/// (`valid_from == c`), edit it in place. The close addresses the
/// row by the `rowid` its fenced read returned, guarded by its id, span and
/// current-row filter; never through the name index (an `UPDATE` cannot be
/// fenced). P0 spike (10^6 entities, 10^5 prior revisions): ~2.6 ms per
/// close vs ~4.5 ms by `id`, whose zone maps widen as successors land at
/// the table's tail with old ids. Guard: `tests/entity_name_index_scan.rs`
/// (`the_rename_close_by_rowid_reads_few_row_groups`; keep its copy of the
/// statement in step).
/// Every entity revision goes through here, or through the batch writes of
/// `entity_rename_set::apply_rename_run`.
pub(crate) fn revise_entity_row(
    conn: &Connection,
    c: i64,
    row: &crate::api::EntityRow,
) -> Result<(), DbError> {
    let description = stored_description(row.description.as_deref());
    if row.valid_from == c {
        let n = conn
            .prepare_cached(
                "UPDATE entity SET name = ?, description = ? \
                 WHERE id = ? AND valid_from_commit = ? AND valid_to_commit IS NULL",
            )?
            .execute(params![row.name, description, row.id, c])?;
        if n != 1 {
            return Err(DbError::Internal(format!(
                "revision of entity id {}: expected one row of this commit, edited {n}",
                row.id
            )));
        }
        return Ok(());
    }
    let n = conn
        .prepare_cached(
            "UPDATE entity SET valid_to_commit = ?1 WHERE rowid = ?2 AND id = ?3 \
             AND valid_from_commit < ?1 AND valid_to_commit IS NULL",
        )?
        .execute(params![c, row.rowid, row.id])?;
    if n != 1 {
        return Err(DbError::Internal(format!(
            "revision of entity id {}: expected exactly one current row, closed {n}",
            row.id
        )));
    }
    conn.prepare_cached(
        "INSERT INTO entity \
           (id, entity_class_id, name, description, valid_from_commit, version) \
         VALUES (?, ?, ?, ?, ?, ?)",
    )?
    .execute(params![
        row.id,
        row.entity_class_id,
        row.name,
        description,
        c,
        row.version + 1
    ])?;
    Ok(())
}

/// The one `entity_element` create site (loader `CreateSeedEntity` + G8
/// `ensure_entity`).
pub(crate) fn insert_entity_element_row(
    conn: &Connection,
    c: i64,
    entity_id: i64,
    position: i64,
    element_id: i64,
) -> Result<(), DbError> {
    conn.execute(
        "INSERT INTO entity_element \
           (entity_id, position, element_entity_id, valid_from_commit) \
         VALUES (?, ?, ?, ?)",
        params![entity_id, position, element_id, c],
    )?;
    Ok(())
}

/// Execute a `SetClassShape`, `SetClassSize` or `SetClassBadge` (`key`
/// `shape`, `size` or `badge`): set or clear that one field of the class's
/// row in the display mode `default` through the one writer, keeping the
/// others.
fn set_class_word(
    conn: &Connection,
    c: i64,
    class: &str,
    v: &Option<String>,
    key: &str,
) -> Result<(), DbError> {
    use crate::types::Patch;
    let field = |k: &str| match v {
        _ if k != key => Patch::Keep,
        Some(w) => Patch::Set(w.clone()),
        None => Patch::Clear,
    };
    let (shape, size, badge) = (field("shape"), field("size"), field("badge"));
    crate::class_display::apply_set_class_display(
        conn,
        c,
        "default",
        class,
        &crate::class_display::DisplayPatch {
            display_status: None,
            display_order: &Patch::Keep,
            font_color: &Patch::Keep,
            background_color: &Patch::Keep,
            outline_color: &Patch::Keep,
            shape: &shape,
            size: &size,
            badge: &badge,
        },
        &mut crate::text::NameFolds::default(),
    )?;
    Ok(())
}

fn execute_action(
    conn: &Connection,
    c: i64,
    a: &Action,
    ctx: &mut ExecCtx<'_>,
) -> Result<(), DbError> {
    match a {
        Action::CreateUnit {
            name,
            description,
            quantity_kind,
        } => {
            conn.execute(
                "INSERT INTO units_of_measure \
                   (name, description, quantity_kind_link, valid_from_commit) \
                 VALUES (?, ?, ?, ?)",
                params![name, description, quantity_kind, c],
            )?;
        }
        Action::UpdateUnit {
            name,
            description,
            quantity_kind,
        } => {
            let id = ctx.ids.unit(conn, name)?;
            let (semantic_link, version): (Option<String>, i64) = conn.query_row(
                "SELECT semantic_link, version FROM units_of_measure WHERE cur_id = ?",
                params![id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            close_row(conn, c, "units_of_measure", id)?;
            conn.execute(
                "INSERT INTO units_of_measure \
                   (id, name, description, semantic_link, quantity_kind_link, \
                    valid_from_commit, version) \
                 VALUES (?, ?, ?, ?, ?, ?, ?)",
                params![
                    id,
                    name,
                    description,
                    semantic_link,
                    quantity_kind,
                    c,
                    version + 1
                ],
            )?;
        }
        Action::CreateValueList {
            name,
            description,
            members,
        } => {
            let id: i64 = conn.query_row(
                "INSERT INTO parameter_value_list (name, description, valid_from_commit) \
                 VALUES (?, ?, ?) RETURNING id",
                params![name, description, c],
                |r| r.get(0),
            )?;
            ctx.ids.list.insert(fold(name), id);
            for m in members {
                insert_new_member(conn, c, id, m)?;
            }
        }
        Action::UpdateValueList { name, description } => {
            let id = ctx.ids.list(conn, name)?;
            let mut row = read_list_row(conn, id)?;
            row.description = description.clone();
            revise_list_row(conn, c, &row)?;
        }
        Action::SyncListMembers { list, revise, add } => {
            let lid = ctx.ids.list(conn, list)?;
            // Reads first (pre-images), then ALL closes, then ALL inserts —
            // the (list, ordinal) unique index never sees a transient state.
            let mut rows: Vec<MemberRow> = Vec::with_capacity(revise.len());
            for r in revise {
                let mut row = read_member_row(conn, r.id)?;
                row.ordinal = r.ordinal;
                row.description = r.description.clone();
                rows.push(row);
            }
            for row in &rows {
                close_row(conn, c, "list_value", row.id)?;
            }
            for row in &rows {
                insert_member_row(conn, c, row)?;
            }
            for m in add {
                insert_new_member(conn, c, lid, m)?;
            }
        }
        Action::CreateClass {
            name,
            description,
            active_by_default,
            required,
            display_order,
            role,
        } => {
            // The template check ties the role to the declared dimensions,
            // which are written by `CreateClassDims` later in this commit.
            let id = insert_class_row(
                conn,
                c,
                name,
                description.as_deref(),
                *active_by_default,
                *required,
                *display_order,
                *role,
            )?;
            ctx.ids.class.insert(fold(name), id);
        }
        Action::UpdateClass {
            name,
            description,
            active_by_default,
            required,
            display_order,
            role,
        } => {
            let id = ctx.ids.class(conn, name)?;
            let mut row = read_ec_row(conn, id)?;
            // The role-change check runs on the state after the migration
            // steps (this commit), with no allowance on the template path.
            crate::structural::check_role_change(conn, id, name, row.role, *role, false)?;
            row.description = description.clone();
            row.active_by_default = *active_by_default;
            row.required = *required;
            row.display_order = *display_order;
            row.role = *role;
            revise_ec_row(conn, c, &row)?;
        }
        Action::CreateClassDims { class, dims } => {
            let cid = ctx.ids.class(conn, class)?;
            for d in dims {
                let (dc, ds) = if d.is_set {
                    (None, Some(ctx.ids.set(conn, &d.referent)?))
                } else {
                    (Some(ctx.ids.class(conn, &d.referent)?), None)
                };
                insert_class_dim_row(conn, c, cid, d.position, dc, ds)?;
            }
        }
        Action::CreateClassSet { name, description } => {
            let id: i64 = conn.query_row(
                "INSERT INTO class_set (name, description, valid_from_commit) \
                 VALUES (?, ?, ?) RETURNING id",
                params![name, description, c],
                |r| r.get(0),
            )?;
            ctx.ids.set.insert(fold(name), id);
        }
        Action::UpdateClassSet { name, description } => {
            let id = ctx.ids.set(conn, name)?;
            let version: i64 = conn.query_row(
                "SELECT version FROM class_set WHERE cur_id = ?",
                params![id],
                |r| r.get(0),
            )?;
            close_row(conn, c, "class_set", id)?;
            conn.execute(
                "INSERT INTO class_set (id, name, description, valid_from_commit, version) \
                 VALUES (?, ?, ?, ?, ?)",
                params![id, name, description, c, version + 1],
            )?;
        }
        Action::AddClassSetMember { set, member } => {
            let sid = ctx.ids.set(conn, set)?;
            let mid = ctx.ids.class(conn, member)?;
            conn.execute(
                "INSERT INTO class_set_member (class_set_id, member_class_id, \
                    valid_from_commit) VALUES (?, ?, ?)",
                params![sid, mid, c],
            )?;
        }
        Action::CreateParameter {
            class,
            name,
            description,
            value_list,
            unit,
            required,
            display_order,
            types,
        } => {
            let cid = ctx.ids.class(conn, class)?;
            let lid = match value_list {
                Some(l) => Some(ctx.ids.list(conn, l)?),
                None => None,
            };
            let uid = match unit {
                Some(u) => Some(ctx.ids.unit(conn, u)?),
                None => None,
            };
            let pd_id = insert_definition_row(
                conn,
                c,
                cid,
                name,
                description.as_deref(),
                lid,
                uid,
                *required,
                *display_order,
            )?;
            ctx.ids.param.insert((fold(class), fold(name)), pd_id);
            for m in types {
                insert_type_member(conn, c, pd_id, m)?;
            }
        }
        Action::UpdateParameter {
            class,
            name,
            description,
            value_list,
            unit,
            required,
            display_order,
        } => {
            let pd_id = ctx.ids.param(conn, class, name)?;
            let lid = match value_list {
                Some(l) => Some(ctx.ids.list(conn, l)?),
                None => None,
            };
            let uid = match unit {
                Some(u) => Some(ctx.ids.unit(conn, u)?),
                None => None,
            };
            let mut row = read_pd_row(conn, pd_id)?;
            row.description = description.clone();
            row.parameter_value_list_id = lid;
            row.unit_id = uid;
            row.required = *required;
            row.display_order = *display_order;
            revise_pd_row(conn, c, &row)?;
        }
        Action::AddParameterType {
            class,
            parameter,
            member,
        } => {
            let pd_id = ctx.ids.param(conn, class, parameter)?;
            insert_type_member(conn, c, pd_id, member)?;
        }
        Action::NarrowParameterType {
            class,
            parameter,
            pt_id,
            describe,
        } => {
            // §4.2: narrowing is flagged when current data instantiates the
            // removed member. Conservative: any current value bound to the
            // member — or any current value of the definition with a NULL
            // binding (pre-D11 rows whose member we cannot know) — keeps the
            // member, recorded as a SKIP (convergence withheld). Plain COUNT
            // aggregates, no side-effect guards (module docs).
            let pd_id = ctx.ids.param(conn, class, parameter)?;
            let bound: i64 = conn.query_row(
                "SELECT \
                   (SELECT count(*) FROM value_scalar WHERE parameter_type_id = ?1 \
                      AND valid_to_commit IS NULL) + \
                   (SELECT count(*) FROM value_long WHERE parameter_type_id = ?1 \
                      AND valid_to_commit IS NULL) + \
                   (SELECT count(*) FROM value_array WHERE parameter_type_id = ?1) + \
                   (SELECT count(*) FROM definition_value_scalar WHERE parameter_type_id = ?1 \
                      AND valid_to_commit IS NULL) + \
                   (SELECT count(*) FROM definition_value_long WHERE parameter_type_id = ?1 \
                      AND valid_to_commit IS NULL) + \
                   (SELECT count(*) FROM definition_value_array WHERE parameter_type_id = ?1 \
                      AND valid_to_commit IS NULL)",
                params![pt_id],
                |r| r.get(0),
            )?;
            // A cleared value binds no member by design: not a pre-D11 row.
            let unbound: i64 = conn.query_row(
                "SELECT \
                   (SELECT count(*) FROM value_scalar WHERE parameter_definition_id = ?1 \
                      AND parameter_type_id IS NULL AND valid_to_commit IS NULL \
                      AND value_kind <> 'cleared') + \
                   (SELECT count(*) FROM value_long WHERE parameter_definition_id = ?1 \
                      AND parameter_type_id IS NULL AND valid_to_commit IS NULL) + \
                   (SELECT count(*) FROM value_array WHERE parameter_definition_id = ?1 \
                      AND parameter_type_id IS NULL)",
                params![pd_id],
                |r| r.get(0),
            )?;
            if bound > 0 || unbound > 0 {
                ctx.skipped.push(format!(
                    "narrowing {class}.{parameter}: {describe} kept — {bound} current \
                     value row(s) bind it{}",
                    if unbound > 0 {
                        format!(" (+{unbound} unbound rows whose member is unknown)")
                    } else {
                        String::new()
                    }
                ));
            } else {
                conn.execute(
                    "UPDATE parameter_type SET valid_to_commit = ? WHERE id = ? \
                     AND valid_to_commit IS NULL",
                    params![c, pt_id],
                )?;
                conn.execute(
                    "UPDATE parameter_type_dimension SET valid_to_commit = ? \
                     WHERE parameter_type_id = ? AND valid_to_commit IS NULL",
                    params![c, pt_id],
                )?;
            }
        }
        Action::SetDefault {
            class,
            parameter,
            kind,
            value,
        } => {
            let pd_id = ctx.ids.param(conn, class, parameter)?;
            let pt_id = rank0_member_id(conn, pd_id, kind)?;
            write_definition_default(conn, c, pd_id, value, pt_id)?;
        }
        Action::ClearDefault { class, parameter } => {
            let pd_id = ctx.ids.param(conn, class, parameter)?;
            close_definition_default(conn, c, pd_id)?;
        }
        Action::CreateSeedEntity {
            class,
            name,
            description,
            elements,
        } => {
            let cid = ctx.ids.class(conn, class)?;
            let mut el_ids: Vec<i64> = Vec::with_capacity(elements.len());
            for (i, el) in elements.iter().enumerate() {
                el_ids.push(resolve_seed_element(conn, cid, i as i64 + 1, el)?);
            }
            // The element-tuple rule's backstop (entity_rename_PLAN §6.2):
            // the plan skips a seed whose tuple is held, so a holder here
            // means the plan and the executor disagree.
            if !el_ids.is_empty() {
                let shape = crate::structural::entity_class_shape(conn, class)?;
                let holders = ctx.tuples.holders(conn, cid, &shape.dims, &el_ids)?;
                if !holders.is_empty() {
                    return Err(DbError::Internal(format!(
                        "template apply: seed entity {class}:{name}: its elements [{}] are \
                         already held by {}; the plan and the executor disagree",
                        elements.join(", "),
                        holders
                            .iter()
                            .map(|h| format!("{:?}", h.name))
                            .collect::<Vec<_>>()
                            .join(", ")
                    )));
                }
            }
            let eid = insert_entity_row(conn, c, cid, name, description.as_deref())?;
            for (i, el_id) in el_ids.iter().enumerate() {
                insert_entity_element_row(conn, c, eid, i as i64 + 1, *el_id)?;
            }
            if !el_ids.is_empty() {
                ctx.tuples.add(cid, eid, name, el_ids);
            }
        }
        Action::SetPresentation { doc } => {
            property::set_core(conn, c, "presentation", doc)?;
        }
        Action::SetRelevanceRule {
            class,
            positions,
            within,
        } => {
            let within: Vec<crate::types::RelevanceSource> = within
                .iter()
                .map(|(cls, q)| crate::types::RelevanceSource {
                    class: cls.clone(),
                    positions: q.clone(),
                })
                .collect();
            crate::relevance::apply_set_relevance_rule(
                conn,
                c,
                class,
                positions,
                &within,
                &mut crate::text::NameFolds::default(),
                &mut ctx.rule_drops,
            )?;
        }
        Action::CreateDisplayMode { name } => {
            crate::class_display::apply_create_display_mode(
                conn,
                c,
                name,
                None,
                &mut crate::text::NameFolds::default(),
            )?;
        }
        Action::SetClassColors {
            class,
            text,
            fill,
            outline,
        } => {
            let patch = |v: &Option<String>| match v {
                Some(s) => crate::types::Patch::Set(s.clone()),
                None => crate::types::Patch::Clear,
            };
            let (font, background, outline) = (patch(text), patch(fill), patch(outline));
            crate::class_display::apply_set_class_display(
                conn,
                c,
                "default",
                class,
                &crate::class_display::DisplayPatch {
                    display_status: None,
                    display_order: &crate::types::Patch::Keep,
                    font_color: &font,
                    background_color: &background,
                    outline_color: &outline,
                    shape: &crate::types::Patch::Keep,
                    size: &crate::types::Patch::Keep,
                    badge: &crate::types::Patch::Keep,
                },
                &mut crate::text::NameFolds::default(),
            )?;
        }
        Action::SetClassShape { class, shape } => {
            set_class_word(conn, c, class, shape, "shape")?;
        }
        Action::SetClassSize { class, size } => {
            set_class_word(conn, c, class, size, "size")?;
        }
        Action::SetClassBadge { class, badge } => {
            set_class_word(conn, c, class, badge, "badge")?;
        }
        Action::SetClassDirection { class, direction } => {
            crate::class_direction::apply_set_class_direction(
                conn,
                c,
                class,
                direction.as_ref(),
                &mut crate::text::NameFolds::default(),
            )?;
        }
        Action::SetAuditRules { doc } => match doc {
            Some(d) => property::set_core(conn, c, "audit_rules", d)?,
            None => property::clear_core(conn, c, "audit_rules")?,
        },
        Action::StampIdentity {
            name,
            version,
            content_hash,
        } => {
            property::set_core(conn, c, "template_name", name)?;
            property::set_core(conn, c, "template_version", version)?;
            if ctx.skipped.is_empty() {
                property::set_core(conn, c, "template_content_hash", content_hash)?;
            } else {
                // Partial apply: withhold certification (module docs). A
                // stale hash from an earlier converged apply is closed so the
                // short-circuit cannot believe it.
                property::clear_core(conn, c, "template_content_hash")?;
                ctx.warnings.push(format!(
                    "identity stamped WITHOUT template_content_hash ({} skip(s)); the \
                     template will replan until it converges",
                    ctx.skipped.len()
                ));
            }
        }
    }
    Ok(())
}

/// Resolve one seed element name against the dimension's declared referent,
/// through object_delete's shared [`resolve_element_in_dim`] (one resolution
/// semantics for elements everywhere; ambiguity across a set's members is a
/// clean error mirroring `audit_class_set_entity_name_dup`).
fn resolve_seed_element(
    conn: &Connection,
    class_id: i64,
    position: i64,
    element: &str,
) -> Result<i64, DbError> {
    let (dc, ds): (Option<i64>, Option<i64>) = conn.query_row(
        "SELECT dimension_class_id, dimension_class_set_id FROM entity_class_dimension \
         WHERE cur_c = ? AND cur_p = ?",
        params![class_id, position],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    require(
        resolve_element_in_dim(conn, dc, ds, element)?,
        "seed element",
        &format!("{element} (position {position})"),
    )
}

/// Insert one declared type member through the api's one insert path.
pub(crate) fn insert_type_member(
    conn: &Connection,
    c: i64,
    pd_id: i64,
    m: &TypeDecl,
) -> Result<(), DbError> {
    let dims: Vec<(String, IndexKind)> = m
        .dims
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .map(|d| Ok((d.name.clone(), parse_index_kind(&d.kind)?)))
        .collect::<Result<_, DbError>>()?;
    let vk = match m.kind.as_str() {
        "float" => ValueKind::Float,
        "int" => ValueKind::Int,
        "bool" => ValueKind::Bool,
        "string" => ValueKind::String,
        "date_time" => ValueKind::DateTime,
        "duration" => ValueKind::Duration,
        // "indexed": the value_kind argument is ignored when dims is
        // non-empty (create_parameter_type stores 'indexed').
        _ => ValueKind::Float,
    };
    create_parameter_type(conn, c, pd_id, &dims, vk)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Layer-2 hint execution (one commit per step; apply side)
// ---------------------------------------------------------------------------

/// Name hygiene floor for rename/merge targets (was the `#2373` charset CHECK).
/// Delegates to the canonical predicate in [`crate::types::charset_ok`] so the
/// writer's name rule cannot drift.
fn charset_ok(s: &str) -> bool {
    crate::types::charset_ok(s)
}

fn hint_class_id(conn: &Connection, step: &str, name: &str) -> Result<i64, DbError> {
    lookup_entity_class(conn, name)?
        .ok_or_else(|| DbError::Api(format!("{step}: class {name:?} not found")))
}

/// Per-step side reports. `skips` withhold convergence exactly like
/// reconcile skips; `notes` are informational (cascade counts, no-op notes).
#[derive(Default)]
pub(crate) struct StepEffects {
    pub(crate) skips: Vec<String>,
    pub(crate) notes: Vec<String>,
}

impl StepEffects {
    fn absorb(&mut self, other: StepEffects, span: &str) {
        self.skips.extend(
            other
                .skips
                .into_iter()
                .map(|s| format!("migration {span}: {s}")),
        );
        self.notes.extend(
            other
                .notes
                .into_iter()
                .map(|s| format!("migration {span}: {s}")),
        );
    }
}

/// Execute one explicit drop through the ONE object-delete cascade
/// (`object_delete.rs` — same preparation, resolution, closure walk, and
/// guarded close-outs as `api::delete_objects`).
/// `NotFound` — absent, already closed, or a stale name — is a no-op note:
/// the close-out's intent is already satisfied (the chain's steps stay
/// re-runnable over partially-applied state, the FlexTool house style).
fn cascade_close(
    conn: &Connection,
    c: i64,
    step_name: &str,
    key: ObjectDeleteKey,
    fx: &mut StepEffects,
) -> Result<(), DbError> {
    let prepared = prepare_object_deletes(&[(key, ObjectDeleteOpts { cascade: true })])?;
    let mut report = WriteReport::default();
    // The template chain names its own objects; it reports no warnings.
    let mut folds = crate::text::NameFolds::default();
    apply_object_delete(conn, c, &prepared[0], &mut report, &mut folds)?;
    match &report.object_deletes[0].result {
        ObjectDeleteResult::Deleted { closed_out } => {
            fx.notes.push(format!(
                "{step_name}: closed {} row(s) ({} object row(s); {})",
                closed_out.total_rows,
                closed_out.object_rows,
                per_table_summary(&closed_out.per_table)
            ));
        }
        ObjectDeleteResult::NotFound => fx.notes.push(format!(
            "{step_name}: target not found — nothing to close (intent already satisfied)"
        )),
        ObjectDeleteResult::Restricted { .. } => {
            unreachable!("cascade:true never restricts")
        }
    }
    Ok(())
}

/// The one list-member value rewrite (shared by `rename_list_member`,
/// `merge_list_member`): rewrite matching CURRENT stored strings and defaults
/// of every definition bound to the list, through the history protocol
/// (retention honored per definition). Returns values rewritten.
fn rewrite_list_bound_values(
    conn: &Connection,
    c: i64,
    lid: i64,
    from: &str,
    to: &str,
    fx: &mut StepEffects,
) -> Result<usize, DbError> {
    let mut stmt = conn.prepare(
        "SELECT id, retain_content FROM parameter_definition \
         WHERE valid_to_commit IS NULL AND parameter_value_list_id = ?",
    )?;
    let defs: Vec<(i64, bool)> = stmt
        .query_map(params![lid], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<_, _>>()?;
    let mut rewritten = 0usize;
    let mut kept = 0usize;
    for (pd_id, retain) in defs {
        let (n, k) = rewrite_scalar_string_values(conn, c, pd_id, from, to, retain)?;
        rewritten += n;
        kept += k;
        rewrite_definition_string_values(conn, c, pd_id, from, to)?;
    }
    if kept > 0 {
        fx.notes.push(format!(
            "{from:?} -> {to:?}: the rewritten values kept {kept} metadata link(s)"
        ));
    }
    Ok(rewritten)
}

/// The direction-rule side of `rename_list_member` (with its value
/// rewrite): every rule mapping `from` through a parameter bound to the
/// list maps `to` instead (versioned, by the rule writer), one note per
/// class.
fn remap_direction_rules(
    conn: &Connection,
    c: i64,
    lid: i64,
    list: &str,
    from: &str,
    to: &str,
    fx: &mut StepEffects,
) -> Result<(), DbError> {
    for r in crate::class_direction::rename_mapped_string(conn, c, lid, from, to)? {
        fx.notes.push(if r.collided {
            format!(
                "rename_list_member {list}: {from:?} -> {to:?}: closed the {from:?} mapping \
                 of the direction rule of {} (it already maps {to:?})",
                r.class
            )
        } else {
            format!(
                "rename_list_member {list}: {from:?} -> {to:?}: remapped the direction rule \
                 of {}",
                r.class
            )
        });
    }
    Ok(())
}

/// Current NON-SCALAR value rows (long + array tiers) of one definition —
/// the guard both `map_values` and the merge copy share: scalar-only hints,
/// indexed values go through a `run:` program.
fn nonscalar_value_count(conn: &Connection, pd_id: i64) -> Result<i64, DbError> {
    Ok(conn.query_row(
        "SELECT \
           (SELECT count(*) FROM value_long WHERE parameter_definition_id = ?1 \
              AND valid_to_commit IS NULL) + \
           (SELECT count(*) FROM value_array WHERE parameter_definition_id = ?1)",
        params![pd_id],
        |r| r.get(0),
    )?)
}

/// Render per-table cascade counts for notes/plans ("value_scalar 2, …").
fn per_table_summary(per: &[crate::types::TableCount]) -> String {
    if per.is_empty() {
        "no dependent rows".into()
    } else {
        per.iter()
            .map(|t| format!("{} {}", t.table, t.rows))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

/// The live string-member row of `lid` with value `v`, if any.
fn list_member_id(conn: &Connection, lid: i64, v: &str) -> Result<Option<i64>, DbError> {
    match conn.query_row(
        "SELECT id FROM list_value WHERE cur_l = ? AND value_kind = 'string' \
         AND v_str = ? AND valid_to_commit IS NULL",
        params![lid, v],
        |r| r.get(0),
    ) {
        Ok(id) => Ok(Some(id)),
        Err(duckdb::Error::QueryReturnedNoRows) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Apply a G6 `map_values` translation table to one definition's current
/// values (and defaults): scalar-only guard, the `unmapped_values` policy
/// first (over the pre-rewrite state), then each old→new rewrite through the
/// history protocol.
#[allow(clippy::too_many_arguments)]
fn apply_value_map(
    conn: &Connection,
    c: i64,
    step: &str,
    pd_id: i64,
    retain: bool,
    map: &ir::UniqueMap<String>,
    unmapped: UnmappedValues,
    fx: &mut StepEffects,
) -> Result<(), DbError> {
    // Scalar-only guard: a translation table over indexed values is not a
    // hint (write a run: program).
    let nonscalar = nonscalar_value_count(conn, pd_id)?;
    if nonscalar > 0 {
        return Err(DbError::Api(format!(
            "{step}: map_values only translates SCALAR values, but the definition holds \
             {nonscalar} current indexed value row(s) — migrate them via a run: program"
        )));
    }
    let keys: Vec<&str> = map.keys().map(|k| k.as_str()).collect();
    match unmapped {
        UnmappedValues::Keep => {}
        // A cleared value has no string to map: never "unmapped".
        UnmappedValues::Error => {
            let placeholders = vec!["?"; keys.len()].join(", ");
            let mut binds: Vec<duckdb::types::Value> = vec![pd_id.into()];
            binds.extend(
                keys.iter()
                    .map(|k| duckdb::types::Value::Text((*k).to_string())),
            );
            let unmatched: i64 = conn.query_row(
                &format!(
                    "SELECT count(*) FROM value_scalar \
                     WHERE valid_to_commit IS NULL AND parameter_definition_id = ? \
                       AND value_kind <> 'cleared' \
                       AND NOT (value_kind = 'string' AND v_str IN ({placeholders}))"
                ),
                duckdb::params_from_iter(binds.iter()),
                |r| r.get(0),
            )?;
            if unmatched > 0 {
                return Err(DbError::Api(format!(
                    "{step}: {unmatched} current value(s) match no map_values key \
                     (unmapped_values: error)"
                )));
            }
        }
        UnmappedValues::Drop => {
            let dropped = drop_scalar_values_not_matching(conn, c, pd_id, &keys, retain)?;
            if dropped > 0 {
                fx.notes.push(format!(
                    "{step}: dropped {dropped} unmapped value(s) (lower-ranked alternatives now apply)"
                ));
            }
        }
    }
    let mut rewritten = 0usize;
    let mut kept = 0usize;
    for (old, new) in map.iter() {
        let (n, k) = rewrite_scalar_string_values(conn, c, pd_id, old, new, retain)?;
        rewritten += n;
        kept += k;
        rewrite_definition_string_values(conn, c, pd_id, old, new)?;
    }
    if rewritten > 0 {
        fx.notes
            .push(format!("{step}: translated {rewritten} stored value(s)"));
    }
    if kept > 0 {
        fx.notes.push(format!(
            "{step}: the translated values kept {kept} metadata link(s)"
        ));
    }
    Ok(())
}

fn execute_step(
    conn: &Connection,
    c: i64,
    step: &MigrationStep,
    fx: &mut StepEffects,
) -> Result<(), DbError> {
    match step {
        MigrationStep::RenameClass {
            from,
            to,
            missing_source,
        } => {
            if !charset_ok(to) {
                return Err(DbError::Api(format!(
                    "rename_class: target {to:?} must be non-empty, trimmed, and free of control characters"
                )));
            }
            // Absent-source tolerance, as on `rename_parameter`: the rename
            // may already be applied (by an earlier partial chain, or by a
            // user rename of the database the hint now catches up with) or
            // the class may never have materialized; the final reconcile
            // owns the end state. `missing_source: error` opts out.
            let Some(id) = lookup_entity_class(conn, from)? else {
                if *missing_source == MissingSource::Error {
                    return Err(DbError::Api(format!(
                        "rename_class: {from:?} not found (missing_source: error)"
                    )));
                }
                fx.notes.push(format!(
                    "rename_class {from} -> {to}: source absent — {}; nothing to rename",
                    if lookup_entity_class(conn, to)?.is_some() {
                        "target live, already applied"
                    } else {
                        "never materialized or already superseded"
                    }
                ));
                return Ok(());
            };
            // Exclude-by-id, not by Rust fold (R4 critique K6,
            // name_fold_identity_PLAN §10; the same ruling as structural
            // renames' `rename_identity`): a Rust-fold pre-filter here would
            // skip the DB lookup for a case-only `from -> to` and ALSO miss
            // a true collision where Rust's fold and DuckDB's `lower()`
            // disagree (T11 drift), either silently letting a real
            // collision through or — the direction that actually bit this
            // code — resolving `to` to `from`'s own row under DuckDB's
            // `lower()` and refusing the rename as "already exists" against
            // itself. Looking `to` up unconditionally and comparing the
            // resolved id against `id` is correct either way.
            if let Some(other) = lookup_entity_class(conn, to)? {
                if other != id {
                    return Err(DbError::Api(format!(
                        "rename_class: target name {to:?} already exists"
                    )));
                }
            }
            let mut row = read_ec_row(conn, id)?;
            row.name = to.clone();
            revise_ec_row(conn, c, &row)?;
        }
        MigrationStep::RenameParameter {
            class,
            from,
            to,
            on_collision,
            map_values,
            unmapped_values,
            missing_source,
        } => {
            if !charset_ok(to) {
                return Err(DbError::Api(format!(
                    "rename_parameter: target {to:?} must be non-empty, trimmed, and free of control characters"
                )));
            }
            let cid = hint_class_id(conn, "rename_parameter", class)?;
            let src = lookup_parameter(conn, cid, from)?;
            // Exclude-by-id, not by Rust fold (R4 critique K6; same ruling
            // as `rename_class` above and structural renames):
            // `lookup_parameter(conn, cid, to)` is the DB's own identity
            // resolution, so comparing its result against `src`'s id is
            // the correct "is this really a different, already-live
            // target" test. A Rust-fold pre-filter would wrongly treat a
            // T11-drift rename (Rust and DuckDB's `lower()` disagree) as a
            // collision with itself.
            let tgt = lookup_parameter(conn, cid, to)?.filter(|&tid| Some(tid) != src);
            // Absent-source tolerance (finale plan F-C, chain-ladder reality):
            // a per-version ladder's rename may target a definition that was
            // introduced by an earlier RECONCILE-ONLY version — which, under
            // the one-final-reconcile execution model, never materializes
            // mid-chain (adds are deferred to the end). It may also already
            // be applied (FlexTool's own chain stamps `model.version` only at
            // the very end, so partially-applied field DBs exist — the v28
            // reality). Either way there is nothing to rename HERE and the
            // final reconcile owns the end state: note + no-op, never an
            // error. A typo'd CLASS still fails loudly (`hint_class_id`),
            // and `missing_source: error` is the step-level opt-out back
            // into strictness.
            if src.is_none() {
                if *missing_source == MissingSource::Error {
                    return Err(DbError::Api(format!(
                        "rename_parameter: {class}.{from} not found (missing_source: error)"
                    )));
                }
                fx.notes.push(format!(
                    "rename_parameter {class}.{from} -> {to}: source absent — {}; \
                     nothing to rename (the final reconcile owns the end state)",
                    if tgt.is_some() {
                        "target live, already applied"
                    } else {
                        "never materialized mid-chain (reconcile-only add) or already \
                         superseded"
                    }
                ));
                return Ok(());
            }
            if let Some(_tgt) = tgt {
                // Target already live — the G2 collision (v28/v66's
                // partial-prior-migration state).
                match on_collision {
                    OnCollision::Error => {
                        return Err(DbError::Api(format!(
                            "rename_parameter: {class}.{to} already exists (set \
                             on_collision: drop_source to close the stale source \
                             instead)"
                        )))
                    }
                    OnCollision::DropSource => {
                        // The stale source (present — the absent case returned
                        // above) closes WITH its values, through the one
                        // object-delete cascade (D14).
                        cascade_close(
                            conn,
                            c,
                            &format!(
                                "rename_parameter {class}.{from} (collision: \
                                 dropping stale source)"
                            ),
                            ObjectDeleteKey {
                                kind: ObjectKind::Parameter,
                                class: Some(class.clone()),
                                target: ObjectRef::Name(from.clone()),
                            },
                            fx,
                        )?;
                        if map_values.is_some() {
                            fx.notes.push(format!(
                                "rename_parameter {class}.{from} -> {to}: map_values \
                                 not applied on the drop-source path (the source's \
                                 values closed with it)"
                            ));
                        }
                        return Ok(());
                    }
                }
            }
            let pd_id = src.expect("absent source returned above");
            let mut row = read_pd_row(conn, pd_id)?;
            let retain = row.retain_content;
            row.name = to.clone();
            revise_pd_row(conn, c, &row)?;
            if let Some(map) = map_values {
                apply_value_map(
                    conn,
                    c,
                    &format!("rename_parameter {class}.{from} -> {to}"),
                    pd_id,
                    retain,
                    map,
                    *unmapped_values,
                    fx,
                )?;
            }
        }
        MigrationStep::RenameValueList {
            from,
            to,
            missing_source,
        } => {
            let src = lookup_value_list(conn, from)?;
            // Already-applied tolerance (finale plan F-C): source gone AND
            // target live is the applied state — partially-applied field DBs
            // (FlexTool stamps its version only at the end of the whole
            // chain) re-enter here; `missing_source: error` opts out. Source
            // and target BOTH absent stays a loud error under either
            // setting: that is an authoring mistake, not chain reality.
            let Some(id) = src else {
                if lookup_value_list(conn, to)?.is_some()
                    && *missing_source == MissingSource::Tolerate
                {
                    fx.notes.push(format!(
                        "rename_value_list {from} -> {to}: source absent and target \
                         live — already applied"
                    ));
                    return Ok(());
                }
                return Err(DbError::Api(format!(
                    "rename_value_list: {from:?} not found"
                )));
            };
            // Exclude-by-id, not by Rust fold (R4 critique K6; same ruling
            // as `rename_class`/`rename_parameter` above).
            if let Some(other) = lookup_value_list(conn, to)? {
                if other != id {
                    return Err(DbError::Api(format!(
                        "rename_value_list: target name {to:?} already exists"
                    )));
                }
            }
            let mut row = read_list_row(conn, id)?;
            row.name = to.clone();
            revise_list_row(conn, c, &row)?;
        }
        MigrationStep::RenameListMember {
            list,
            from,
            to,
            rewrite_values,
            missing_source,
        } => {
            // Mid-chain tolerance (finale plan F-C): a per-version ladder's
            // member rename may name a list — or a member — that an earlier
            // RECONCILE-ONLY version introduced, which never materializes
            // mid-chain (adds are deferred to the one final reconcile). An
            // absent list has neither members nor bound definitions: nothing
            // to do. An absent SOURCE member still gets the value rewrite —
            // stray stored strings can outlive the member row (the v25/v55
            // FlexTool reality that motivated D15's rewrite-by-default), and
            // the rewrite is the hint's data semantics.
            let Some(lid) = lookup_value_list(conn, list)? else {
                if *missing_source == MissingSource::Error {
                    return Err(DbError::Api(format!(
                        "rename_list_member: list {list:?} not found (missing_source: error)"
                    )));
                }
                fx.notes.push(format!(
                    "rename_list_member {list}: {from:?} -> {to:?}: list absent — \
                     never materialized mid-chain (reconcile-only add) or already \
                     superseded; nothing to do"
                ));
                return Ok(());
            };
            match list_member_id(conn, lid, from)? {
                None => {
                    if *missing_source == MissingSource::Error {
                        return Err(DbError::Api(format!(
                            "rename_list_member: {list} has no string member {from:?} \
                             (missing_source: error)"
                        )));
                    }
                    let rewritten = if *rewrite_values {
                        remap_direction_rules(conn, c, lid, list, from, to, fx)?;
                        rewrite_list_bound_values(conn, c, lid, from, to, fx)?
                    } else {
                        0
                    };
                    fx.notes.push(format!(
                        "rename_list_member {list}: {from:?} -> {to:?}: source member \
                         absent (already renamed, or never materialized mid-chain); \
                         rewrote {rewritten} stray stored value(s)"
                    ));
                }
                Some(member_id) => {
                    // Source AND target both live is a merge shape, not a
                    // rename — stays a loud error (merge_list_member exists).
                    if list_member_id(conn, lid, to)?.is_some() {
                        return Err(DbError::Api(format!(
                            "rename_list_member: {list} already has a member {to:?}"
                        )));
                    }
                    let mut row = read_member_row(conn, member_id)?;
                    row.v_str = Some(to.clone());
                    close_row(conn, c, "list_value", member_id)?;
                    insert_member_row(conn, c, &row)?;
                    if *rewrite_values {
                        // The data-touching hint semantics (§4.2 Layer 2,
                        // DEFAULT ON per D15): rewrite matching CURRENT stored
                        // strings of every definition bound to this list — per
                        // definition, through the history protocol, which
                        // honors the definition's retain_content (VMP Part 5
                        // stub contract; review item 5). A direction rule
                        // mapping the member follows it, so it keeps matching
                        // the rewritten values.
                        remap_direction_rules(conn, c, lid, list, from, to, fx)?;
                        rewrite_list_bound_values(conn, c, lid, from, to, fx)?;
                    }
                }
            }
        }
        MigrationStep::MoveParameter {
            name,
            from_class,
            to_class,
        } => {
            let from_cid = hint_class_id(conn, "move_parameter", from_class)?;
            let to_cid = hint_class_id(conn, "move_parameter", to_class)?;
            crate::structural::refuse_definition_on_membership(conn, to_cid)?;
            let pd_id = lookup_parameter(conn, from_cid, name)?
                .ok_or_else(|| DbError::Api(format!("move_parameter: {name:?} not found")))?;
            if lookup_parameter(conn, to_cid, name)?.is_some() {
                return Err(DbError::Api(format!(
                    "move_parameter: {to_class}.{name} already exists"
                )));
            }
            // v1 guard (§4.2): values do not carry — a value's entity belongs
            // to the OLD class, so a move with live values would strand them
            // (audit_value_class_mismatch). The carry case is the reshape door.
            let values: i64 = conn.query_row(
                "SELECT \
                   (SELECT count(*) FROM value_scalar WHERE parameter_definition_id = ?1 \
                      AND valid_to_commit IS NULL) + \
                   (SELECT count(*) FROM value_long WHERE parameter_definition_id = ?1 \
                      AND valid_to_commit IS NULL) + \
                   (SELECT count(*) FROM value_array WHERE parameter_definition_id = ?1)",
                params![pd_id],
                |r| r.get(0),
            )?;
            if values > 0 {
                return Err(DbError::Api(format!(
                    "move_parameter: {from_class}.{name} holds {values} current value \
                     row(s); moving values between classes is the deferred reshape door \
                     (delete or migrate them first via a run: program)"
                )));
            }
            let mut row = read_pd_row(conn, pd_id)?;
            row.entity_class_id = to_cid;
            revise_pd_row(conn, c, &row)?;
            // A direction rule naming the parameter (of the old class, or
            // of a class reading it at a dimension) would name a parameter
            // its class no longer reaches: it closes with the move.
            let mut stmt = conn.prepare(
                "SELECT DISTINCT k.name FROM direction_rule r \
                 JOIN entity_class k ON k.id = r.entity_class_id AND k.valid_to_commit IS NULL \
                 WHERE r.parameter_definition_id = ? AND r.valid_to_commit IS NULL \
                 ORDER BY 1",
            )?;
            let naming: Vec<String> = stmt
                .query_map(params![pd_id], |r| r.get(0))?
                .collect::<Result<_, _>>()?;
            for class in naming {
                crate::class_direction::apply_set_class_direction(
                    conn,
                    c,
                    &class,
                    None,
                    &mut crate::text::NameFolds::default(),
                )?;
                fx.notes.push(format!(
                    "move_parameter {from_class}.{name}: closed the direction rule of \
                     {class}, which named it"
                ));
            }
        }
        MigrationStep::MergeParameter {
            class,
            from,
            to,
            missing_source,
        } => {
            let step_name = format!("merge_parameter {class}.{from} -> {to}");
            let cid = hint_class_id(conn, "merge_parameter", class)?;
            let src = lookup_parameter(conn, cid, from)?;
            let tgt = lookup_parameter(conn, cid, to)?;
            match (src, tgt) {
                // Neither exists: mid-chain, both sides may be later
                // reconcile-only adds this entrant never materialized (the
                // re-entry reasoning of the absent-source family) — note +
                // no-op unless the author opted back into strictness.
                (None, None) => {
                    if *missing_source == MissingSource::Error {
                        return Err(DbError::Api(format!(
                            "merge_parameter: neither {class}.{from} nor {class}.{to} \
                             exists (missing_source: error)"
                        )));
                    }
                    fx.notes.push(format!(
                        "{step_name}: neither side exists — never materialized \
                         mid-chain; nothing to merge (the final reconcile owns the \
                         end state)"
                    ));
                }
                (None, Some(_)) => fx.notes.push(format!(
                    "{step_name}: source absent and target live — already merged"
                )),
                (Some(pd_id), None) => {
                    // Target absent ⇒ create-by-rename (the chain runs before
                    // the final reconcile, which may be what introduces the
                    // target definition — G3 ordering).
                    if !charset_ok(to) {
                        return Err(DbError::Api(format!(
                            "merge_parameter: target {to:?} must be non-empty, trimmed, and free of control characters"
                        )));
                    }
                    let mut row = read_pd_row(conn, pd_id)?;
                    row.name = to.clone();
                    revise_pd_row(conn, c, &row)?;
                    fx.notes
                        .push(format!("{step_name}: target absent — renamed the source"));
                }
                (Some(src_id), Some(tgt_id)) => {
                    // Cross-list guard (review 2026-09-22): carrying values
                    // between definitions bound to DIFFERENT value lists
                    // would land off-list values on the target — refuse; a
                    // cross-list migration is a run: program.
                    let src_row = read_pd_row(conn, src_id)?;
                    let tgt_row = read_pd_row(conn, tgt_id)?;
                    if src_row.parameter_value_list_id != tgt_row.parameter_value_list_id {
                        let list_name = |id: Option<i64>| -> Result<String, DbError> {
                            match id {
                                None => Ok("none".into()),
                                Some(id) => Ok(conn.query_row(
                                    "SELECT name FROM parameter_value_list WHERE id = ? \
                                     AND valid_to_commit IS NULL",
                                    params![id],
                                    |r| r.get::<_, String>(0),
                                )?),
                            }
                        };
                        return Err(DbError::Api(format!(
                            "merge_parameter: {class}.{from} binds value list {:?} but \
                             {class}.{to} binds {:?} — carrying values across lists \
                             would strand off-list strings; rebind them to one list \
                             first, or migrate via a run: program",
                            list_name(src_row.parameter_value_list_id)?,
                            list_name(tgt_row.parameter_value_list_id)?,
                        )));
                    }
                    // Scalar-only v1 merge: an indexed-value carry is a run:
                    // program (same stance as map_values).
                    let nonscalar = nonscalar_value_count(conn, src_id)?;
                    if nonscalar > 0 {
                        return Err(DbError::Api(format!(
                            "merge_parameter: {class}.{from} holds {nonscalar} current \
                             indexed value row(s) — the v1 merge carries scalars only \
                             (migrate indexed values via a run: program first)"
                        )));
                    }
                    // Kind-coverage guard (review 2026-09-22): every distinct
                    // kind among the source's current scalars must have a
                    // live rank-0 member on the TARGET — a carried value must
                    // instantiate a member the write path itself would
                    // accept, never the NULL-binding fallback. A cleared
                    // value binds no member by design, so it needs none (it
                    // is carried like any scalar below).
                    let mut stmt = conn.prepare(
                        "SELECT DISTINCT s.value_kind FROM value_scalar s \
                         WHERE s.parameter_definition_id = ?1 \
                           AND s.valid_to_commit IS NULL \
                           AND s.value_kind <> 'cleared' \
                           AND NOT EXISTS (SELECT 1 FROM parameter_type pt \
                                 WHERE pt.parameter_definition_id = ?2 \
                                   AND pt.valid_to_commit IS NULL \
                                   AND pt.value_kind = s.value_kind AND pt.rank = 0) \
                         ORDER BY s.value_kind",
                    )?;
                    let uncovered: Vec<String> = stmt
                        .query_map(params![src_id, tgt_id], |r| r.get(0))?
                        .collect::<Result<_, _>>()?;
                    if !uncovered.is_empty() {
                        return Err(DbError::Api(format!(
                            "merge_parameter: {class}.{to} declares no rank-0 type \
                             member for source value kind(s) [{}] — widen the target's \
                             types first, or migrate via a run: program",
                            uncovered.join(", ")
                        )));
                    }
                    // Fill-if-absent (the v41 semantics): copy each current
                    // scalar of the source to the target where the target's
                    // (entity, alternative) slot is empty across ALL tiers.
                    // The D11 member binding is REMAPPED to the target's own
                    // rank-0 member of the same kind (a binding must reference
                    // a parameter_type of its own definition), NULL when none.
                    let mut stmt = conn.prepare(
                        "INSERT INTO value_scalar \
                           (entity_id, parameter_definition_id, alternative_id, \
                            parameter_type_id, valid_from_commit, version, \
                            content_retained, value_kind, v_float, v_int, v_bool, \
                            v_str, v_datetime, v_dur_months, v_dur_micros) \
                         SELECT s.entity_id, ?1, s.alternative_id, \
                                (SELECT pt.id FROM parameter_type pt \
                                  WHERE pt.parameter_definition_id = ?1 \
                                    AND pt.valid_to_commit IS NULL \
                                    AND pt.value_kind = s.value_kind AND pt.rank = 0), \
                                ?2, \
                                COALESCE((SELECT max(t.version) FROM value_scalar t \
                                           WHERE t.entity_id = s.entity_id \
                                             AND t.parameter_definition_id = ?1 \
                                             AND t.alternative_id = s.alternative_id), 0) \
                                  + 1, \
                                TRUE, s.value_kind, s.v_float, s.v_int, s.v_bool, \
                                s.v_str, s.v_datetime, s.v_dur_months, s.v_dur_micros \
                         FROM value_scalar s \
                         WHERE s.parameter_definition_id = ?3 \
                           AND s.valid_to_commit IS NULL \
                           AND NOT EXISTS (SELECT 1 FROM value_scalar t \
                                 WHERE t.entity_id = s.entity_id \
                                   AND t.parameter_definition_id = ?1 \
                                   AND t.alternative_id = s.alternative_id \
                                   AND t.valid_to_commit IS NULL) \
                           AND NOT EXISTS (SELECT 1 FROM value_long t \
                                 WHERE t.entity_id = s.entity_id \
                                   AND t.parameter_definition_id = ?1 \
                                   AND t.alternative_id = s.alternative_id \
                                   AND t.valid_to_commit IS NULL) \
                           AND NOT EXISTS (SELECT 1 FROM value_array t \
                                 WHERE t.entity_id = s.entity_id \
                                   AND t.parameter_definition_id = ?1 \
                                   AND t.alternative_id = s.alternative_id) \
                         RETURNING entity_id, alternative_id",
                    )?;
                    let filled: Vec<(i64, i64)> = stmt
                        .query_map(params![tgt_id, c, src_id], |r| Ok((r.get(0)?, r.get(1)?)))?
                        .collect::<Result<_, _>>()?;
                    let copied = filled.len();
                    fx.notes.push(format!(
                        "{step_name}: carried {copied} value(s) into empty target slots"
                    ));
                    // The carried values keep their metadata links, and the
                    // source definition's own links move to the target,
                    // before the source cascade closes them.
                    let carried =
                        crate::metadata::carry_merged_links(conn, c, src_id, tgt_id, &filled)?;
                    if carried.value_links + carried.object_links > 0 {
                        fx.notes.push(format!(
                            "{step_name}: carried {} value metadata link(s) and {} \
                             parameter metadata link(s)",
                            carried.value_links, carried.object_links
                        ));
                    }
                    // The source (with its remaining, superseded-by-target
                    // values) closes through the one object-delete cascade.
                    cascade_close(
                        conn,
                        c,
                        &format!("{step_name}: closing source"),
                        ObjectDeleteKey {
                            kind: ObjectKind::Parameter,
                            class: Some(class.clone()),
                            target: ObjectRef::Name(from.clone()),
                        },
                        fx,
                    )?;
                }
            }
        }
        MigrationStep::MergeListMember {
            list,
            from,
            to,
            missing_source,
        } => {
            let step_name = format!("merge_list_member {list}: {from:?} -> {to:?}");
            // Absent-list tolerance (the stamped-51-mid-v52 re-entry case:
            // the legacy list was already renamed away, so the member merge
            // has no home and no values can hold the source string through
            // a binding) — note + no-op unless opted out.
            let Some(lid) = lookup_value_list(conn, list)? else {
                if *missing_source == MissingSource::Error {
                    return Err(DbError::Api(format!(
                        "merge_list_member: list {list:?} not found (missing_source: error)"
                    )));
                }
                fx.notes.push(format!(
                    "{step_name}: list absent — never materialized mid-chain or \
                     already superseded; nothing to do"
                ));
                return Ok(());
            };
            let from_id = list_member_id(conn, lid, from)?;
            let to_id = list_member_id(conn, lid, to)?;
            match (from_id, to_id) {
                (None, None) => {
                    return Err(DbError::Api(format!(
                        "merge_list_member: {list} has neither member {from:?} nor {to:?}"
                    )))
                }
                (None, Some(_)) => fx.notes.push(format!(
                    "{step_name}: source member absent and target live — already merged"
                )),
                (Some(fid), None) => {
                    // Target member absent ⇒ rename the member (G4 ordering:
                    // the final reconcile may be what adds the target).
                    let mut row = read_member_row(conn, fid)?;
                    row.v_str = Some(to.clone());
                    close_row(conn, c, "list_value", fid)?;
                    insert_member_row(conn, c, &row)?;
                    let n = rewrite_list_bound_values(conn, c, lid, from, to, fx)?;
                    fx.notes.push(format!(
                        "{step_name}: target member absent — renamed the member, \
                         rewrote {n} stored value(s)"
                    ));
                }
                (Some(fid), Some(_)) => {
                    // Both live (the v52 glpsol→highs shape): rewrite stored
                    // values onto the surviving member, close the source row.
                    let n = rewrite_list_bound_values(conn, c, lid, from, to, fx)?;
                    close_row(conn, c, "list_value", fid)?;
                    fx.notes.push(format!(
                        "{step_name}: rewrote {n} stored value(s), closed member {from:?}"
                    ));
                }
            }
        }
        MigrationStep::DropParameter { class, parameter } => {
            cascade_close(
                conn,
                c,
                &format!("drop_parameter {class}.{parameter}"),
                ObjectDeleteKey {
                    kind: ObjectKind::Parameter,
                    class: Some(class.clone()),
                    target: ObjectRef::Name(parameter.clone()),
                },
                fx,
            )?;
        }
        MigrationStep::DropClass { class } => {
            cascade_close(
                conn,
                c,
                &format!("drop_class {class}"),
                ObjectDeleteKey {
                    kind: ObjectKind::Class,
                    class: None,
                    target: ObjectRef::Name(class.clone()),
                },
                fx,
            )?;
        }
        MigrationStep::DropValueList { list } => {
            let step_name = format!("drop_value_list {list}");
            let Some(lid) = lookup_value_list(conn, list)? else {
                fx.notes.push(format!(
                    "{step_name}: list not found — nothing to close (intent already \
                     satisfied)"
                ));
                return Ok(());
            };
            // Orphan lists only: a bound list has a live binding this drop
            // would strand — refuse (drop the definitions first, or rebind).
            let bound = value_list_binding_count(conn, lid)?;
            if bound > 0 {
                return Err(DbError::Api(format!(
                    "drop_value_list: {bound} current definition(s) still bind {list:?} \
                     — drop them first (drop_parameter) or rebind them via reconcile"
                )));
            }
            let members = close_value_list(conn, c, lid)?;
            fx.notes.push(format!(
                "{step_name}: closed the list and {members} member row(s)"
            ));
        }
        MigrationStep::DropListMember { list, value } => {
            let step_name = format!("drop_list_member {list}: {value:?}");
            let Some(lid) = lookup_value_list(conn, list)? else {
                fx.notes.push(format!(
                    "{step_name}: list not found — nothing to close (intent already \
                     satisfied)"
                ));
                return Ok(());
            };
            let Some(mid) = list_member_id(conn, lid, value)? else {
                fx.notes.push(format!(
                    "{step_name}: member not found — nothing to close (intent already \
                     satisfied)"
                ));
                return Ok(());
            };
            // A drop never strands data (D14, the D12 ethos): while current
            // values or defaults of the bound definitions still hold the
            // string, the member is KEPT and the step SKIPS — which PAUSES
            // the chain (no substamp, no version stamp; apply reports why
            // and a re-apply retries this step). Rewrite first
            // (merge_list_member / rename_list_member) or delete the values.
            let stranded: i64 = conn.query_row(
                "SELECT \
                   (SELECT count(*) FROM value_scalar v \
                      JOIN parameter_definition pd ON pd.id = v.parameter_definition_id \
                       AND pd.valid_to_commit IS NULL \
                       AND pd.parameter_value_list_id = ?1 \
                      WHERE v.valid_to_commit IS NULL \
                        AND v.value_kind = 'string' AND v.v_str = ?2) + \
                   (SELECT count(*) FROM definition_value_scalar d \
                      JOIN parameter_definition pd ON pd.id = d.parameter_definition_id \
                       AND pd.valid_to_commit IS NULL \
                       AND pd.parameter_value_list_id = ?1 \
                      WHERE d.valid_to_commit IS NULL \
                        AND d.value_kind = 'string' AND d.v_str = ?2)",
                params![lid, value],
                |r| r.get(0),
            )?;
            if stranded > 0 {
                fx.skips.push(format!(
                    "drop_list_member {list}: {value:?} kept — {stranded} current \
                     value/default row(s) still hold it; unblock by rewriting them \
                     (merge_list_member / rename_list_member) or deleting the values"
                ));
            } else {
                close_row(conn, c, "list_value", mid)?;
                fx.notes.push(format!("{step_name}: member closed"));
            }
        }
        MigrationStep::Run(_) => unreachable!("run steps execute through the registry"),
    }
    Ok(())
}
