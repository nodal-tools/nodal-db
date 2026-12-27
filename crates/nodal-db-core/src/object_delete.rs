//! Object deletion — the structural close-out path.
//!
//! An *object* delete closes out a whole object row (an alternative, entity,
//! parameter, class or scenario) plus its dependents, inside the SAME atomic
//! commit as any value writes/deletes ([`crate::api::commit`]). Everything here
//! is driven by ONE **leg registry** so the forward COUNTs the preview runs and
//! the forward UPDATEs the commit runs can never drift (one dependency finder).
//!
//! ## The same-commit guard
//! Every close-out here — the object row, each dependent, and the array
//! move-to-hist arm — is guarded by `valid_from_commit < commit_id AND
//! valid_to_commit IS NULL`. A row CREATED in this same commit
//! (`valid_from = commit_id`) is therefore never closed: closing it would set
//! `valid_to = valid_from` and trip the span CHECK, rolling the whole txn back
//! with a raw DuckDB error. A target that the guard matches nothing for is
//! reported [`ObjectDeleteResult::NotFound`],
//! never an error.
//!
//! ## `run` provenance is intentionally out of scope
//! `run.result_alternative_id` (and, for entities, `run.tool_entity_id`) is an
//! immutable append-only leg. A `run` pointing at a *closed-out* alternative is
//! coherent as-of, so it is NOT a dependent here: cascade never touches it, it
//! never blocks a `cascade:false` delete, and it is not a residual on the
//! report. `audit_dangling_ref` (schema/120) keeps such a `run` off the
//! dangling-ref list.

use std::collections::HashSet;

use duckdb::{params, Connection};

use crate::api::{
    find_alternative, find_entity, find_entity_class, find_parameter, find_scenario, Found,
};
use crate::error::DbError;
use crate::text::NameFolds;
use crate::types::fold;
use crate::types::{
    Blocker, CascadeCounts, ObjectDeleteKey, ObjectDeleteOpts, ObjectDeleteOutcome,
    ObjectDeletePreview, ObjectDeleteResult, ObjectKind, ObjectRef, TableCount,
};

// ---------------------------------------------------------------------------
// Leg registry (§4) — the single source of truth for every consumer.
// ---------------------------------------------------------------------------

/// How a leg's rows reference the target object: a key column matched
/// against the target id, optionally through an indirect table, optionally
/// filtered.
///
/// Rendered by [`LegKey::render`]:
///   - **per-id** ([`IdSet::One`], exactly one `?` bound to the target id):
///     `alternative_id = ?`, the form the object delete, its preview and
///     erasure have always run;
///   - **set** ([`IdSet::Table`] / [`IdSet::List`]): `alternative_id IN
///     (SELECT id FROM purge_close_alternative)` (no bind) or `alternative_id
///     IN (SELECT unnest(?::BIGINT[]))` (one bind), the purge's form.
///
/// The shapes the registry needs:
///   - **direct** ([`LegKey::col`]): `entity_id = ?`;
///   - **indirect** ([`LegKey::via`]): `parameter_type_dimension` keys on
///     `parameter_type_id`, rendered `parameter_type_id IN (SELECT id FROM
///     parameter_type WHERE parameter_definition_id = ?)`;
///   - **peers** ([`LegKey::peers`]): a set of rows that goes as a whole,
///     `entity_class_id IN (SELECT entity_class_id FROM direction_rule WHERE
///     parameter_definition_id = ? AND valid_to_commit IS NULL)`;
///   - **filtered** ([`LegKey::filtered`]): a polymorphic table where only some
///     rows count, `object_id = ? AND object_type = 'parameter_definition'`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct LegKey {
    column: &'static str,
    via: Option<(&'static str, &'static str)>,
    /// Peers ([`LegKey::peers`]): `(table, key)`, every row whose `column`
    /// equals that of a current row of `table` matching on `key`.
    peers: Option<(&'static str, &'static str)>,
    filter: Option<&'static str>,
}

/// The id form a [`LegKey`] (or a [`CascadeEdge`]) is rendered against.
#[derive(Clone, Copy, Debug)]
pub(crate) enum IdSet<'a> {
    /// One target id, bound as the single `?`.
    One,
    /// Every `id` of a txn-local table (no bind).
    Table(&'a str),
    /// A bound `BIGINT[]` list (one bind).
    #[allow(dead_code)] // the render guard test's second set form
    List,
    /// The ids a one-column `SELECT` returns (no bind), e.g. a set minus
    /// another.
    Query(&'a str),
}

impl IdSet<'_> {
    /// `= ?`, `IN (SELECT id FROM t)`, `IN (SELECT unnest(?::BIGINT[]))` or
    /// `IN (<query>)`.
    pub(crate) fn render(&self) -> String {
        match self {
            IdSet::One => "= ?".to_string(),
            IdSet::Table(t) => format!("IN (SELECT id FROM {t})"),
            IdSet::List => "IN (SELECT unnest(?::BIGINT[]))".to_string(),
            IdSet::Query(q) => format!("IN ({q})"),
        }
    }
}

impl LegKey {
    const fn col(column: &'static str) -> Self {
        LegKey {
            column,
            via: None,
            peers: None,
            filter: None,
        }
    }
    const fn via(column: &'static str, table: &'static str, key: &'static str) -> Self {
        LegKey {
            column,
            via: Some((table, key)),
            peers: None,
            filter: None,
        }
    }
    const fn filtered(column: &'static str, filter: &'static str) -> Self {
        LegKey {
            column,
            via: None,
            peers: None,
            filter: Some(filter),
        }
    }
    /// The rows of `table` that share `column` with a current row whose
    /// `key` matches: `direction_rule`'s parameter leg selects the WHOLE
    /// rule of every class whose current rule names the parameter, rows
    /// without the parameter id included.
    const fn peers(column: &'static str, table: &'static str, key: &'static str) -> Self {
        LegKey {
            column,
            via: None,
            peers: Some((table, key)),
            filter: None,
        }
    }

    /// The match predicate against `ids`.
    pub(crate) fn render(&self, ids: IdSet<'_>) -> String {
        let ids = ids.render();
        let mut out = match (self.via, self.peers) {
            (Some((table, key)), _) => {
                format!(
                    "{} IN (SELECT id FROM {table} WHERE {key} {ids})",
                    self.column
                )
            }
            (None, Some((table, key))) => {
                format!(
                    "{c} IN (SELECT {c} FROM {table} WHERE {key} {ids} \
                     AND valid_to_commit IS NULL)",
                    c = self.column
                )
            }
            (None, None) => format!("{} {ids}", self.column),
        };
        if let Some(f) = self.filter {
            out.push_str(" AND ");
            out.push_str(f);
        }
        out
    }
}

/// What, in a purge, can spare a dependent leg's rows: the survivor grain of its table. A leg with a
/// grain runs over the scope's dependent set with its own survivor
/// anti-join; a [`Grain::Attached`] leg runs over the close set (a spared
/// object keeps its descriptors and attachments, §3.7); a [`Grain::Plain`] leg
/// closes over the whole dependent set. The object delete ignores grains.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Grain {
    /// A value tier: the purge closes it through the value close-out path
    /// (retention per definition, arrays by `array_id`), never `close_leg`.
    Value,
    /// `entity_alternative`: `(entity, alternative)` pairs the call sets.
    Activation,
    /// `scenario_alternative`: every ranking row of a scenario the call
    /// ranks.
    Ranking,
    /// `value_metadata_link`: the value keys the call writes.
    ValueMeta,
    /// Describes or is attached to an object and no op of a call re-states
    /// it: kept for a spared object, closed with a closing one (runs over
    /// the close set). Vocabulary descriptors (display modes, class-set
    /// membership, annotations of classes, parameters and lists) and an
    /// entity's attachments
    /// (locations, units, metadata links, annotations), which the core
    /// cannot write back for all of them.
    Attached,
    /// Closes over the dependent set; also the identity legs' grain (they
    /// always run over the close set).
    Plain,
}

/// One dependent/identity leg: a table + the match-predicate template that
/// selects the rows referencing the target object's id. The SAME leg drives
/// a forward COUNT (preview / blocker), a guarded close-out UPDATE
/// (cascade), a blocker `sample` SELECT, erasure's DELETE and the purge's
/// set-form close-out — one [`LegKey`], so they can never drift. `column` is kept purely as the human-facing label for
/// [`Blocker::column`]; it does not drive SQL.
#[derive(Clone, Copy)]
pub(crate) struct DepLeg {
    /// Owning table, e.g. `"value_scalar"`.
    pub(crate) table: &'static str,
    /// FK-intent column label for [`Blocker::column`] (reporting only — the SQL
    /// is driven by `key`), e.g. `"alternative_id"`.
    column: &'static str,
    /// The match-predicate template (per-id: exactly one `?` bound to the
    /// target id). Drives COUNT, sample, and close-out identically.
    pub(crate) key: LegKey,
    /// The array tier (`value_array`) has no `valid_to_commit` column — its
    /// current table holds only live rows and it closes by move-to-`_hist` +
    /// DELETE (mirroring `history::close_out_tier`). Everything else closes with
    /// `SET valid_to_commit = ?`.
    pub(crate) array: bool,
    /// A SQL expression producing a human-readable identifier per referencing
    /// row, for the bounded blocker `sample`.
    sample_expr: &'static str,
    /// Erase participation: `true` ⇒ the erase
    /// execution arm ([`erase_scope_legs`]) physically DELETEs this leg's rows
    /// — same `key`, ANY validity, plain DELETE, no hist-move, no
    /// live-guard. The SHARED predicate is what keeps delete's close-outs,
    /// erase's preview COUNTs, and erase's DELETEs from ever drifting.
    /// `true` on the whole Alternative set; `false`
    /// on other kinds' legs (their erase grains are future designs — the core
    /// refuses to erase them in v1).
    erase: bool,
    /// The purge's survivor grain for this leg ([`Grain`]).
    pub(crate) grain: Grain,
    /// Does a live row of this leg block a `cascade:false` delete
    /// ([`DepLeg::blocks`])? A property of the leg, not of its table: one
    /// table can be a blocking leg of one kind and a non-blocking one of
    /// another (`direction_rule`). Read for dependent legs only; identity
    /// and erase-only legs say `false` (they never block).
    blocks: bool,
}

impl DepLeg {
    /// The live-row predicate for this leg (array has no validity span; its mere
    /// presence is "live").
    fn live_predicate(&self) -> &'static str {
        if self.array {
            ""
        } else {
            " AND valid_to_commit IS NULL"
        }
    }

    /// Does a live row of this leg block a `cascade:false` delete? A
    /// non-blocking leg's rows close with their object, counted in the
    /// outcome's `closed_out.per_table` and the preview's
    /// `cascade.per_table`, never in `blockers`: the metadata links, and
    /// the presentation an object carries (an entity's location and layout,
    /// a class's display-mode rows and direction rule;
    /// specs/editor_core_requests R7). Every other leg blocks. The one
    /// rule for the object delete, its preview and `delete_dependents`;
    /// erasure still removes non-blocking rows through the same legs.
    pub(crate) fn blocks(&self) -> bool {
        self.blocks
    }

    /// The per-id match predicate (one `?`).
    fn predicate(&self) -> String {
        self.key.render(IdSet::One)
    }

    /// The column the key matches against the target id (the indirect
    /// leg's own column).
    pub(crate) fn key_column(&self) -> &'static str {
        self.key.column
    }
}

/// The full close-out plan for one object kind: the target's own table (whose
/// `id` row is the object row) plus its identity and dependent legs.
///   - `identity` legs close out WITH the object, count in `object_rows`, and
///     are NEVER blockers (the object's own definition rows — e.g. an N-D
///     entity's `entity_element` tuple, a parameter's `parameter_type`). Empty
///     for an alternative.
///   - `dependent` legs are external references: cascade closes them, and a
///     `cascade:false` delete blocks on any live row of a blocking leg
///     ([`DepLeg::blocks`]) and closes the non-blocking ones.
///   - `erase_extra` legs exist ONLY
///     for the erase execution arm — for an alternative, exactly the
///     `value_array_hist` twin, whose rows are already closed (hist rows have
///     no live state to block on or close out, so delete's blocker/preview/
///     close-out paths never see these legs). They live HERE, in the one
///     registry, so erase's dependency definition stays a single source of
///     truth with delete's.
pub(crate) struct ObjectLegSet {
    pub(crate) object_table: &'static str,
    pub(crate) identity: Vec<DepLeg>,
    pub(crate) dependents: Vec<DepLeg>,
    erase_extra: Vec<DepLeg>,
}

/// Build the leg set for `kind`. VERIFIED against the live schema on 2026-08-31
/// (see the module docs and the return of the P1 handoff). P1 returns the
/// alternative + parameter sets; entity/class are not wired yet (P3/P4) and surface a
/// clear "not implemented" error at [`apply_object_delete`] rather than here, so
/// the registry stays a pure data description.
pub(crate) fn object_legs(kind: ObjectKind) -> Option<ObjectLegSet> {
    match kind {
        // §4a — alternative, target `alternative` row by id.
        ObjectKind::Alternative => Some(ObjectLegSet {
            object_table: "alternative",
            identity: Vec::new(), // an alternative owns no identity rows
            dependents: vec![
                DepLeg {
                    table: "value_scalar",
                    column: "alternative_id",
                    key: LegKey::col("alternative_id"),
                    array: false,
                    sample_expr: "'entity=' || entity_id || ',pd=' || parameter_definition_id",
                    erase: true,
                    grain: Grain::Value,
                    blocks: true,
                },
                DepLeg {
                    table: "value_long",
                    column: "alternative_id",
                    key: LegKey::col("alternative_id"),
                    array: false,
                    sample_expr: "'entity=' || entity_id || ',pd=' || parameter_definition_id",
                    erase: true,
                    grain: Grain::Value,
                    blocks: true,
                },
                DepLeg {
                    table: "value_array",
                    column: "alternative_id",
                    key: LegKey::col("alternative_id"),
                    array: true,
                    sample_expr: "'entity=' || entity_id || ',pd=' || parameter_definition_id",
                    erase: true,
                    grain: Grain::Value,
                    blocks: true,
                },
                DepLeg {
                    table: "entity_alternative",
                    column: "alternative_id",
                    key: LegKey::col("alternative_id"),
                    array: false,
                    sample_expr: "'entity=' || entity_id",
                    erase: true,
                    grain: Grain::Activation,
                    blocks: true,
                },
                DepLeg {
                    table: "scenario_alternative",
                    column: "alternative_id",
                    key: LegKey::col("alternative_id"),
                    array: false,
                    sample_expr: "'scenario=' || scenario_id || ',rank=' || rank",
                    erase: true,
                    grain: Grain::Ranking,
                    blocks: true,
                },
                DepLeg {
                    table: "value_metadata_link",
                    column: "alternative_id",
                    key: LegKey::col("alternative_id"),
                    array: false,
                    sample_expr: "'entity=' || entity_id || ',pd=' || parameter_definition_id",
                    erase: true,
                    grain: Grain::ValueMeta,
                    blocks: false,
                },
                // Metadata links of the alternative (never a blocker, OD2).
                DepLeg {
                    table: "object_metadata_link",
                    column: "object_id",
                    key: LegKey::filtered("object_id", "object_type = 'alternative'"),
                    array: false,
                    sample_expr: "target_kind || '=' || target_id",
                    erase: true,
                    grain: Grain::Attached,
                    blocks: false,
                },
            ],
            // The one leg erase adds beyond the delete dependents (critique
            // m1): the array tier's history twin. Its rows are all closed
            // (hist) — invisible to delete's live-guarded paths — but erase
            // removes any-validity rows, so the twin must be in its scope.
            erase_extra: vec![DepLeg {
                table: "value_array_hist",
                column: "alternative_id",
                key: LegKey::col("alternative_id"),
                array: true, // no live close-out semantics; erase-only anyway
                sample_expr: "'entity=' || entity_id || ',pd=' || parameter_definition_id",
                erase: true,
                grain: Grain::Value,
                blocks: false,
            }],
        }),
        // §4d — parameter, target `parameter_definition` row by id.
        ObjectKind::Parameter => Some(ObjectLegSet {
            object_table: "parameter_definition",
            // Identity: the definition's OWN structural rows — closed out WITH
            // the definition, counted in `object_rows`, never blockers.
            identity: vec![
                // The type declaration(s) for this definition.
                DepLeg {
                    table: "parameter_type",
                    column: "parameter_definition_id",
                    key: LegKey::col("parameter_definition_id"),
                    array: false,
                    sample_expr: "'type=' || id",
                    erase: false,
                    grain: Grain::Plain,
                    blocks: false,
                },
                // Named index dimensions — keyed INDIRECTLY via the definition's
                // parameter_type rows (§4d amended: this is an identity leg with
                // an indirect key; there is no direct parameter_definition_id).
                DepLeg {
                    table: "parameter_type_dimension",
                    column: "parameter_type_id",
                    key: LegKey::via(
                        "parameter_type_id",
                        "parameter_type",
                        "parameter_definition_id",
                    ),
                    array: false,
                    sample_expr: "'dim=' || dimension_name",
                    erase: false,
                    grain: Grain::Plain,
                    blocks: false,
                },
                // The definition's OWN default/prefill content (mirrors). §4d
                // amended: these are IDENTITY, not dependents — a param whose
                // only content is its own default must not RESTRICT-block on it.
                // definition_value_array has NO `_hist` twin (050:198) ⇒ it
                // closes with a plain SET valid_to_commit (`array: false`).
                DepLeg {
                    table: "definition_value_scalar",
                    column: "parameter_definition_id",
                    key: LegKey::col("parameter_definition_id"),
                    array: false,
                    sample_expr: "'slot=' || slot",
                    erase: false,
                    grain: Grain::Plain,
                    blocks: false,
                },
                DepLeg {
                    table: "definition_value_long",
                    column: "parameter_definition_id",
                    key: LegKey::col("parameter_definition_id"),
                    array: false,
                    sample_expr: "'slot=' || slot",
                    erase: false,
                    grain: Grain::Plain,
                    blocks: false,
                },
                DepLeg {
                    table: "definition_value_array",
                    column: "parameter_definition_id",
                    key: LegKey::col("parameter_definition_id"),
                    array: false, // no `_hist` twin ⇒ plain UPDATE, NOT move-to-hist
                    sample_expr: "'slot=' || slot",
                    erase: false,
                    grain: Grain::Plain,
                    blocks: false,
                },
            ],
            dependents: vec![
                DepLeg {
                    table: "value_scalar",
                    column: "parameter_definition_id",
                    key: LegKey::col("parameter_definition_id"),
                    array: false,
                    sample_expr: "'entity=' || entity_id || ',alt=' || alternative_id",
                    erase: false,
                    grain: Grain::Value,
                    blocks: true,
                },
                DepLeg {
                    table: "value_long",
                    column: "parameter_definition_id",
                    key: LegKey::col("parameter_definition_id"),
                    array: false,
                    sample_expr: "'entity=' || entity_id || ',alt=' || alternative_id",
                    erase: false,
                    grain: Grain::Value,
                    blocks: true,
                },
                DepLeg {
                    table: "value_array",
                    column: "parameter_definition_id",
                    key: LegKey::col("parameter_definition_id"),
                    array: true,
                    sample_expr: "'entity=' || entity_id || ',alt=' || alternative_id",
                    erase: false,
                    grain: Grain::Value,
                    blocks: true,
                },
                DepLeg {
                    table: "entity_parameter_unit",
                    column: "parameter_definition_id",
                    key: LegKey::col("parameter_definition_id"),
                    array: false,
                    sample_expr: "'entity=' || entity_id || ',unit=' || unit_id",
                    erase: false,
                    grain: Grain::Attached,
                    blocks: true,
                },
                // The direction rule that maps this parameter's values: the
                // WHOLE rule (every current row, its default row too) of every
                // class whose current rule names the parameter closes with
                // it, whether or not each row carries the parameter id. A
                // real reference: it blocks a cascade: false delete (owner,
                // Q2 of specs/editor_core_requests, 2026-12-27; flip `blocks`
                // here to change it).
                DepLeg {
                    table: "direction_rule",
                    column: "parameter_definition_id",
                    key: LegKey::peers(
                        "entity_class_id",
                        "direction_rule",
                        "parameter_definition_id",
                    ),
                    array: false,
                    sample_expr:
                        "'class=' || entity_class_id || ',' || value_kind || '=' || value_text",
                    erase: false,
                    grain: Grain::Attached,
                    blocks: true,
                },
                DepLeg {
                    table: "value_metadata_link",
                    column: "parameter_definition_id",
                    key: LegKey::col("parameter_definition_id"),
                    array: false,
                    sample_expr: "'entity=' || entity_id || ',alt=' || alternative_id",
                    erase: false,
                    grain: Grain::ValueMeta,
                    blocks: false,
                },
                // Metadata links of the parameter definition (never a blocker, OD2).
                DepLeg {
                    table: "object_metadata_link",
                    column: "object_id",
                    key: LegKey::filtered("object_id", "object_type = 'parameter_definition'"),
                    array: false,
                    sample_expr: "target_kind || '=' || target_id",
                    erase: false,
                    grain: Grain::Attached,
                    blocks: false,
                },
                // Polymorphic annotation table — FILTERED to the
                // parameter_definition rows (object_type discriminator).
                DepLeg {
                    table: "semantic_annotation",
                    column: "object_id",
                    key: LegKey::filtered("object_id", "object_type = 'parameter_definition'"),
                    array: false,
                    sample_expr: "'term=' || term_iri",
                    erase: false,
                    grain: Grain::Attached,
                    blocks: true,
                },
            ],
            erase_extra: Vec::new(),
        }),
        // §4b/§4c — entity, target `entity` row by id. Identity: the entity's
        // OWN element tuple (`entity_element WHERE entity_id = ?`) — empty for
        // 0-D, the defining tuple for N-D; closed WITH the entity, counted in
        // `object_rows`, never a blocker. The reverse edge (`element_entity_id`,
        // E-as-element-of-a-container) is NOT a plain dependent — it is the B1
        // recursive cascade edge (see [`cascade_closure`]).
        ObjectKind::Entity => Some(ObjectLegSet {
            object_table: "entity",
            identity: vec![DepLeg {
                table: "entity_element",
                column: "entity_id",
                key: LegKey::col("entity_id"),
                array: false,
                sample_expr: "'pos=' || position || ',elem=' || element_entity_id",
                erase: false,
                grain: Grain::Plain,
                blocks: false,
            }],
            dependents: vec![
                DepLeg {
                    table: "value_scalar",
                    column: "entity_id",
                    key: LegKey::col("entity_id"),
                    array: false,
                    sample_expr: "'pd=' || parameter_definition_id || ',alt=' || alternative_id",
                    erase: false,
                    grain: Grain::Value,
                    blocks: true,
                },
                DepLeg {
                    table: "value_long",
                    column: "entity_id",
                    key: LegKey::col("entity_id"),
                    array: false,
                    sample_expr: "'pd=' || parameter_definition_id || ',alt=' || alternative_id",
                    erase: false,
                    grain: Grain::Value,
                    blocks: true,
                },
                DepLeg {
                    table: "value_array",
                    column: "entity_id",
                    key: LegKey::col("entity_id"),
                    array: true,
                    sample_expr: "'pd=' || parameter_definition_id || ',alt=' || alternative_id",
                    erase: false,
                    grain: Grain::Value,
                    blocks: true,
                },
                // Presentation the entity carries: closes with it, never
                // blocks (R7).
                DepLeg {
                    table: "entity_location",
                    column: "entity_id",
                    key: LegKey::col("entity_id"),
                    array: false,
                    sample_expr: "'loc=' || entity_id",
                    erase: false,
                    grain: Grain::Attached,
                    blocks: false,
                },
                DepLeg {
                    table: "entity_layout",
                    column: "entity_id",
                    key: LegKey::col("entity_id"),
                    array: false,
                    sample_expr: "'layout=' || entity_id",
                    erase: false,
                    grain: Grain::Attached,
                    blocks: false,
                },
                DepLeg {
                    table: "entity_alternative",
                    column: "entity_id",
                    key: LegKey::col("entity_id"),
                    array: false,
                    sample_expr: "'alt=' || alternative_id",
                    erase: false,
                    grain: Grain::Activation,
                    blocks: true,
                },
                DepLeg {
                    table: "entity_parameter_unit",
                    column: "entity_id",
                    key: LegKey::col("entity_id"),
                    array: false,
                    sample_expr: "'pd=' || parameter_definition_id || ',unit=' || unit_id",
                    erase: false,
                    grain: Grain::Attached,
                    blocks: true,
                },
                DepLeg {
                    table: "object_metadata_link",
                    column: "object_id",
                    key: LegKey::filtered("object_id", "object_type = 'entity'"),
                    array: false,
                    sample_expr: "target_kind || '=' || target_id",
                    erase: false,
                    grain: Grain::Attached,
                    blocks: false,
                },
                DepLeg {
                    table: "value_metadata_link",
                    column: "entity_id",
                    key: LegKey::col("entity_id"),
                    array: false,
                    sample_expr: "'pd=' || parameter_definition_id || ',alt=' || alternative_id",
                    erase: false,
                    grain: Grain::ValueMeta,
                    blocks: false,
                },
                // Polymorphic annotation table — FILTERED to entity rows.
                DepLeg {
                    table: "semantic_annotation",
                    column: "object_id",
                    key: LegKey::filtered("object_id", "object_type = 'entity'"),
                    array: false,
                    sample_expr: "'term=' || term_iri",
                    erase: false,
                    grain: Grain::Attached,
                    blocks: true,
                },
                // EXCLUDED: run.tool_entity_id — immutable append-only leg (§10
                // ruling 2), like run.result_alternative_id for alternatives.
            ],
            erase_extra: Vec::new(),
        }),
        // §4e/C7 — class, target `entity_class` row by id. This is the highest
        // blast radius: besides the flat legs below it has three CROSS-KIND
        // cascade edges (child entities, child parameters, and the B2 dependent
        // classes that type a dimension on it) handled by [`cascade_edges`], NOT
        // as flat DepLegs. Identity: the class's OWN dimension declarations.
        ObjectKind::Class => Some(ObjectLegSet {
            object_table: "entity_class",
            identity: vec![DepLeg {
                table: "entity_class_dimension",
                column: "entity_class_id",
                key: LegKey::col("entity_class_id"),
                array: false,
                sample_expr: "'pos=' || position",
                erase: false,
                grain: Grain::Plain,
                blocks: false,
            }],
            dependents: vec![
                // The class as a member of a named class-set.
                DepLeg {
                    table: "class_set_member",
                    column: "member_class_id",
                    key: LegKey::col("member_class_id"),
                    array: false,
                    sample_expr: "'set=' || class_set_id",
                    erase: false,
                    grain: Grain::Attached,
                    blocks: true,
                },
                // Presentation the class carries (its colours per display
                // mode, its direction rule): closes with it, never blocks
                // (R7).
                DepLeg {
                    table: "entity_class_display_mode",
                    column: "entity_class_id",
                    key: LegKey::col("entity_class_id"),
                    array: false,
                    sample_expr: "'mode=' || display_mode_id",
                    erase: false,
                    grain: Grain::Attached,
                    blocks: false,
                },
                DepLeg {
                    table: "direction_rule",
                    column: "entity_class_id",
                    key: LegKey::col("entity_class_id"),
                    array: false,
                    sample_expr: "value_kind || '=' || value_text || ':' || direction",
                    erase: false,
                    grain: Grain::Attached,
                    blocks: false,
                },
                // The relevance rules of the class (specs/membership_roles
                // §5.3: they go with it) and the sources that name it as a
                // target (a rule left with no source is gone).
                DepLeg {
                    table: "relevance_rule",
                    column: "entity_class_id",
                    key: LegKey::col("entity_class_id"),
                    array: false,
                    sample_expr: "'positions=' || positions || ',target=' || target_class_id",
                    erase: false,
                    grain: Grain::Attached,
                    blocks: true,
                },
                DepLeg {
                    table: "relevance_rule",
                    column: "target_class_id",
                    key: LegKey::col("target_class_id"),
                    array: false,
                    sample_expr: "'class=' || entity_class_id || ',positions=' || positions",
                    erase: false,
                    grain: Grain::Attached,
                    blocks: true,
                },
                // Metadata links of the entity class (never a blocker, OD2).
                DepLeg {
                    table: "object_metadata_link",
                    column: "object_id",
                    key: LegKey::filtered("object_id", "object_type = 'entity_class'"),
                    array: false,
                    sample_expr: "target_kind || '=' || target_id",
                    erase: false,
                    grain: Grain::Attached,
                    blocks: false,
                },
                // Polymorphic annotation table — FILTERED to entity_class rows.
                DepLeg {
                    table: "semantic_annotation",
                    column: "object_id",
                    key: LegKey::filtered("object_id", "object_type = 'entity_class'"),
                    array: false,
                    sample_expr: "'term=' || term_iri",
                    erase: false,
                    grain: Grain::Attached,
                    blocks: true,
                },
                // C7 — class-dimension annotations (object_id = the class id,
                // object_subkey = position). Deliberately EXCLUDED from
                // `audit_dangling_semantic_ref` (`120:203-204`), so a class
                // delete must close them here or they orphan silently.
                DepLeg {
                    table: "semantic_annotation",
                    column: "object_id",
                    key: LegKey::filtered("object_id", "object_type = 'class_dimension'"),
                    array: false,
                    sample_expr: "'term=' || term_iri",
                    erase: false,
                    grain: Grain::Attached,
                    blocks: true,
                },
            ],
            erase_extra: Vec::new(),
        }),
        // §3 (structural_write_api_plan) — scenario, target `scenario` row by id.
        // VERIFIED against the live schema (2026-09-23): `scenario_alternative.
        // scenario_id` is the ONLY FK-intent referent of `scenario` (grep of
        // schema/*.sql — no run / semantic_annotation / other table keys it). If
        // scenarios ever become semantic_annotation targets, add a filtered leg
        // here — the registry is the one place that decision lands.
        ObjectKind::Scenario => Some(ObjectLegSet {
            object_table: "scenario",
            identity: Vec::new(), // a scenario owns no identity rows
            dependents: vec![
                DepLeg {
                    table: "scenario_alternative",
                    column: "scenario_id",
                    key: LegKey::col("scenario_id"),
                    array: false,
                    sample_expr: "'alternative=' || alternative_id || ',rank=' || rank",
                    erase: false,
                    grain: Grain::Ranking, // scenario erase grain is undesigned
                    blocks: true,
                },
                // Metadata links of the scenario (never a blocker, OD2).
                DepLeg {
                    table: "object_metadata_link",
                    column: "object_id",
                    key: LegKey::filtered("object_id", "object_type = 'scenario'"),
                    array: false,
                    sample_expr: "target_kind || '=' || target_id",
                    erase: false,
                    grain: Grain::Attached,
                    blocks: false,
                },
            ],
            erase_extra: Vec::new(),
        }),
    }
}

// ---------------------------------------------------------------------------
// The erase execution scope (erasure_compaction_plan §3, critique M3). Shared
// PREDICATES, separate execution ARMS: the registry above is the ONE dependency
// definition, but the delete executors' hist-move (`close_leg`'s array arm) and
// live-guard (`live_predicate`) deliberately do NOT apply to erase — run
// verbatim, the hist-move would copy the discarded run's array payloads into
// `value_array_hist` only for the erase to delete them, write-amplifying the
// transaction by roughly the run's size. Erase is: registry predicate +
// any-validity + plain DELETE. The `crate::erasure` module consumes this.
// ---------------------------------------------------------------------------

/// One leg of the erase execution arm: the table and the registry's shared
/// match-predicate (exactly one `?` bound to the target id, covering ALL
/// validity — no liveness applied).
pub(crate) struct EraseLeg {
    pub(crate) table: &'static str,
    pub(crate) predicate: String,
}

/// The tables (with predicates) `erase` physically DELETEs from for `kind`:
/// every registry dependent flagged `erase` plus the erase-only extras
/// (`value_array_hist`). `None` ⇒ no leg set exists for the kind at all;
/// a kind whose legs are not erase-flagged yields an EMPTY vec — the caller
/// (`crate::erasure`) refuses non-alternative kinds before ever asking.
///
/// The per-leg `erase` flag is deliberately kept on every registry entry
/// (rather than dispatching on kind here) so that when a future grain lands
/// (entity-scoped erasure, object-delete P3/P4), the erase-participation
/// decision is made LEG BY LEG at the one place a new leg is reviewed — the
/// registry literal — not rediscovered in a dispatch table. Until such a
/// grain is designed, only the Alternative set may be flagged; the
/// debug_assert below trips if a stray `erase: true` appears on an
/// undesigned kind.
pub(crate) fn erase_scope_legs(kind: ObjectKind) -> Option<Vec<EraseLeg>> {
    let legs = object_legs(kind)?;
    let scope: Vec<EraseLeg> = legs
        .dependents
        .iter()
        .chain(legs.erase_extra.iter())
        .filter(|l| l.erase)
        .map(|l| EraseLeg {
            table: l.table,
            predicate: l.predicate(),
        })
        .collect();
    debug_assert!(
        kind == ObjectKind::Alternative || scope.is_empty(),
        "erase flags set on a kind ({kind:?}): erase flags are only supported for \
         alternatives"
    );
    Some(scope)
}

// ---------------------------------------------------------------------------
// Cross-kind cascade edges (§10 ruling 1, §4e). A structural delete that would
// punch a hole in a LIVE N-D container recurses into that container; a class
// delete additionally cascades its CHILD objects (entities + parameters), each
// of a DIFFERENT kind and each running its OWN full cascade. Every edge is
// expressed as data so the closure walk (cascade) and the blocker report
// (cascade:false) share one definition (invariant 2 — no drift).
//
// The edges by source kind:
//   - Entity — B1: reverse `entity_element.element_entity_id` into container
//     entities (deleting element E cascades every live container C listing E).
//   - Class  — child `entity WHERE entity_class_id=?` (each → an Entity cascade),
//     child `parameter_definition WHERE entity_class_id=?` (each → a Parameter
//     cascade), and B2 `entity_class_dimension.dimension_class_id=?` into every
//     class that types a dimension on this one (each → its OWN Class cascade).
//   - Alternative / Parameter — none (closure is just `[self]`).
// ---------------------------------------------------------------------------

/// One cross-kind cascade edge: from an object of the source kind, the SQL that
/// finds the neighboring objects (possibly of a DIFFERENT kind) a `cascade:true`
/// delete also closes, plus the reporting metadata a `cascade:false` blocker
/// needs.
pub(crate) struct CascadeEdge {
    /// The kind of the neighbor objects this edge reaches.
    pub(crate) neighbor_kind: ObjectKind,
    /// Blocker table label — the real dependent table — for [`Blocker::table`].
    pub(crate) table: &'static str,
    /// Blocker column label for [`Blocker::column`].
    pub(crate) column: &'static str,
    /// The neighbor-id query, as a predicate template like [`LegKey`]:
    /// `SELECT … FROM …` (`select`) returning a single id column, the
    /// source-id column (`key`) matched against an [`IdSet`] (`= ?` with
    /// EXACTLY ONE `?` bound to the source id, or a set form), and the
    /// live guards (`live`). Drives the closure walk, the purge's set
    /// frontier AND (wrapped) the blocker COUNT + sample, so they can never
    /// drift.
    select: &'static str,
    key: &'static str,
    live: &'static str,
    /// The table carrying `(id, name)` for the neighbor kind, for the bounded
    /// blocker `sample`.
    pub(crate) name_table: &'static str,
}

/// The cross-kind cascade edges out of `kind`. Entity has the
/// single B1 edge; a class has three (child entities, child parameters, and the
/// B2 dependent classes). Alternative and Parameter have none, so their closure
/// reduces to `[self]` and the P1/P2 behavior is unchanged.
pub(crate) fn cascade_edges(kind: ObjectKind) -> Vec<CascadeEdge> {
    match kind {
        ObjectKind::Entity => vec![CascadeEdge {
            neighbor_kind: ObjectKind::Entity,
            table: "entity",
            column: "element_entity_id",
            select: "SELECT DISTINCT ee.entity_id FROM entity_element ee \
                     JOIN entity e ON e.id = ee.entity_id AND e.valid_to_commit IS NULL",
            key: "ee.element_entity_id",
            live: "ee.valid_to_commit IS NULL",
            name_table: "entity",
        }],
        ObjectKind::Class => vec![
            // Child entities — each runs its own §4b/§4c entity cascade.
            CascadeEdge {
                neighbor_kind: ObjectKind::Entity,
                table: "entity",
                column: "entity_class_id",
                select: "SELECT id FROM entity",
                key: "entity_class_id",
                live: "valid_to_commit IS NULL",
                name_table: "entity",
            },
            // Child parameter definitions — each runs its own §4d cascade.
            CascadeEdge {
                neighbor_kind: ObjectKind::Parameter,
                table: "parameter_definition",
                column: "entity_class_id",
                select: "SELECT id FROM parameter_definition",
                key: "entity_class_id",
                live: "valid_to_commit IS NULL",
                name_table: "parameter_definition",
            },
            // B2 — classes that declare THIS class as a dimension type; each such
            // class then runs its own §4e cascade (recurses, cycle-guarded).
            CascadeEdge {
                neighbor_kind: ObjectKind::Class,
                table: "entity_class",
                column: "dimension_class_id",
                select: "SELECT DISTINCT ecd.entity_class_id FROM entity_class_dimension ecd \
                         JOIN entity_class ec ON ec.id = ecd.entity_class_id \
                           AND ec.valid_to_commit IS NULL",
                key: "ecd.dimension_class_id",
                live: "ecd.valid_to_commit IS NULL",
                name_table: "entity_class",
            },
        ],
        _ => Vec::new(),
    }
}

impl CascadeEdge {
    /// The neighbor-id SELECT against `ids`.
    pub(crate) fn select_ids(&self, ids: IdSet<'_>) -> String {
        format!(
            "{} WHERE {} {} AND {}",
            self.select,
            self.key,
            ids.render(),
            self.live
        )
    }
}

/// The neighbor ids one edge reaches from `id`.
fn edge_neighbors(conn: &Connection, edge: &CascadeEdge, id: i64) -> Result<Vec<i64>, DbError> {
    let mut stmt = conn.prepare(&edge.select_ids(IdSet::One))?;
    let ids = stmt
        .query_map(params![id], |r| r.get::<_, i64>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ids)
}

/// The full cross-kind work-list a `cascade:true` delete closes: the target plus
/// every object reachable through the kind's cascade edges, each carried as a
/// `(kind, id)` item and cycle-guarded by a visited-set on `(kind, id)`. Each
/// item is later closed using ITS OWN kind's leg set, so a child entity closes
/// its values/tuple and a child parameter its type+values. For kinds with no edge
/// this is `[(kind, root)]`, so alternative/parameter/entity closures reduce to
/// exactly what P1–P3 produced. Computed once, up front, over the pre-close live
/// state.
fn cascade_closure(
    conn: &Connection,
    kind: ObjectKind,
    root: i64,
) -> Result<Vec<(ObjectKind, i64)>, DbError> {
    use std::collections::HashSet;
    let mut visited: HashSet<(ObjectKind, i64)> = HashSet::new();
    let mut order: Vec<(ObjectKind, i64)> = Vec::new();
    let mut stack = vec![(kind, root)];
    while let Some((k, id)) = stack.pop() {
        if !visited.insert((k, id)) {
            continue; // cycle / already-scheduled guard
        }
        order.push((k, id));
        for edge in cascade_edges(k) {
            for nid in edge_neighbors(conn, &edge, id)? {
                if !visited.contains(&(edge.neighbor_kind, nid)) {
                    stack.push((edge.neighbor_kind, nid));
                }
            }
        }
    }
    Ok(order)
}

/// The cross-kind cascade edges out of the target, each rendered as ONE blocker
/// on its real dependent table (`entity` / `parameter_definition` /
/// `entity_class`) with a bounded name sample — what a `cascade:false` delete
/// reports instead of recursing. Empty for kinds with no edge, so the
/// alternative/parameter RESTRICT reports are unchanged; for an entity it is the
/// single B1 container blocker (behavior-identical to P3).
fn collect_container_blockers(
    conn: &Connection,
    kind: ObjectKind,
    target_id: i64,
) -> Result<Vec<Blocker>, DbError> {
    let mut blockers = Vec::new();
    for edge in cascade_edges(kind) {
        let count: i64 = conn.query_row(
            &format!("SELECT count(*) FROM ({}) t", edge.select_ids(IdSet::One)),
            params![target_id],
            |r| r.get(0),
        )?;
        if count == 0 {
            continue;
        }
        let mut stmt = conn.prepare(&format!(
            "SELECT name FROM {} WHERE id IN ({}) AND valid_to_commit IS NULL LIMIT {}",
            edge.name_table,
            edge.select_ids(IdSet::One),
            SAMPLE_LIMIT
        ))?;
        let sample = stmt
            .query_map(params![target_id], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        blockers.push(Blocker {
            table: edge.table.to_string(),
            column: edge.column.to_string(),
            count: count as usize,
            sample,
        });
    }
    Ok(blockers)
}

/// Max blocker-sample rows rendered per leg.
pub(crate) const SAMPLE_LIMIT: usize = 5;

// ---------------------------------------------------------------------------
// Preparation (pure over the request; §2).
// ---------------------------------------------------------------------------

/// One prepared object-delete request, carrying its original caller index.
pub(crate) struct PreparedObjectDelete {
    pub key_index: usize,
    pub key: ObjectDeleteKey,
    pub opts: ObjectDeleteOpts,
}

/// Validate + dedupe the staged object deletes purely (no DB), mirroring
/// `api::prepare_deletes`: `class` present iff kind ∈ {Entity, Parameter};
/// `Elements` only for `Entity`; names non-blank; fold-colliding distinct
/// spellings rejected, exact duplicates deduped, original index preserved.
pub(crate) fn prepare_object_deletes(
    reqs: &[(ObjectDeleteKey, ObjectDeleteOpts)],
) -> Result<Vec<PreparedObjectDelete>, DbError> {
    use std::collections::HashMap;
    let mut seen: HashMap<(ObjectKind, Option<String>, String), (usize, ObjectDeleteKey)> =
        HashMap::new();
    let mut out: Vec<PreparedObjectDelete> = Vec::new();
    for (i, (key, opts)) in reqs.iter().enumerate() {
        validate_object_key(i, key)?;
        let fold = (key.kind, class_fold(&key.class), target_fold(&key.target));
        match seen.get(&fold) {
            Some((j, prev)) => {
                if prev != key {
                    return Err(DbError::Api(format!(
                        "object-delete keys {j} and {i} resolve to the same target \
                         (name resolution is case-insensitive); use one spelling"
                    )));
                }
                // identical spelling ⇒ harmless duplicate, dropped.
            }
            None => {
                seen.insert(fold, (i, key.clone()));
                out.push(PreparedObjectDelete {
                    key_index: i,
                    key: key.clone(),
                    opts: *opts,
                });
            }
        }
    }
    Ok(out)
}

fn class_fold(class: &Option<String>) -> Option<String> {
    class.as_deref().map(fold)
}

fn target_fold(target: &ObjectRef) -> String {
    match target {
        ObjectRef::Name(n) => format!("name:{}", fold(n)),
        ObjectRef::Elements(es) => {
            let parts: Vec<String> = es.iter().map(|e| fold(e)).collect();
            format!("elems:{}", parts.join("\u{1f}"))
        }
    }
}

fn validate_object_key(i: usize, key: &ObjectDeleteKey) -> Result<(), DbError> {
    let per_class = matches!(key.kind, ObjectKind::Entity | ObjectKind::Parameter);
    match (&key.class, per_class) {
        (Some(c), true) => {
            if c.trim().is_empty() {
                return Err(DbError::Api(format!(
                    "object-delete key {i}: class name must be non-empty"
                )));
            }
        }
        (None, false) => {}
        (Some(_), false) => {
            return Err(DbError::Api(format!(
                "object-delete key {i}: {} is addressed by its own name; class must be None",
                key.kind.tag()
            )))
        }
        (None, true) => {
            return Err(DbError::Api(format!(
                "object-delete key {i}: {} is per-class; class is required",
                key.kind.tag()
            )))
        }
    }
    match &key.target {
        ObjectRef::Name(n) => {
            if n.trim().is_empty() {
                return Err(DbError::Api(format!(
                    "object-delete key {i}: target name must be non-empty"
                )));
            }
        }
        ObjectRef::Elements(es) => {
            if key.kind != ObjectKind::Entity {
                return Err(DbError::Api(format!(
                    "object-delete key {i}: an element tuple only addresses an entity"
                )));
            }
            if es.is_empty() || es.iter().any(|e| e.trim().is_empty()) {
                return Err(DbError::Api(format!(
                    "object-delete key {i}: element names must all be non-empty"
                )));
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Target resolution (lookup-only, never auto-create).
// ---------------------------------------------------------------------------

/// A resolved target: its object id and a rendered name for reporting.
struct ResolvedTarget {
    id: i64,
}

/// Resolve one object key to its live object id. `Ok(None)` ⇒ the target has no
/// current row (already closed or never existed) ⇒ `NotFound`. Every name that
/// resolved (the class, the target, the elements of a tuple) is noted in
/// `folds` (`NameFolded`).
fn resolve_target(
    conn: &Connection,
    key: &ObjectDeleteKey,
    folds: &mut NameFolds,
) -> Result<Option<ResolvedTarget>, DbError> {
    let target =
        |f: Found, folds: &mut NameFolds, referent: &'static str, written: &str| ResolvedTarget {
            id: f.noted(folds, referent, written),
        };
    match key.kind {
        ObjectKind::Alternative => {
            let name = match &key.target {
                ObjectRef::Name(n) => n,
                ObjectRef::Elements(_) => {
                    return Err(DbError::Api(
                        "an alternative is addressed by name, not an element tuple".into(),
                    ))
                }
            };
            Ok(find_alternative(conn, name)?.map(|f| target(f, folds, "alternative", name)))
        }
        ObjectKind::Parameter => {
            // A parameter is per-class and name-addressed: resolve its class,
            // then the definition within it. An element tuple never addresses a
            // parameter (validated in prepare, defended here).
            let name = match &key.target {
                ObjectRef::Name(n) => n,
                ObjectRef::Elements(_) => {
                    return Err(DbError::Api(
                        "a parameter is addressed by name, not an element tuple".into(),
                    ))
                }
            };
            let class = key
                .class
                .as_deref()
                .ok_or_else(|| DbError::Api("a parameter delete requires its class".into()))?;
            // Miss at EITHER step ⇒ None ⇒ NotFound (never auto-create).
            let class_id = match find_entity_class(conn, class)? {
                Some(f) => f.noted(folds, "entity_class", class),
                None => return Ok(None),
            };
            Ok(find_parameter(conn, class_id, name)?
                .map(|f| target(f, folds, "parameter_definition", name)))
        }
        ObjectKind::Entity => {
            // Entity is per-class; resolve the class first. Miss ⇒ None.
            let class = key
                .class
                .as_deref()
                .ok_or_else(|| DbError::Api("an entity delete requires its class".into()))?;
            let class_id = match find_entity_class(conn, class)? {
                Some(f) => f.noted(folds, "entity_class", class),
                None => return Ok(None),
            };
            match &key.target {
                // 0-D or the (per-class-unique) N-D name.
                ObjectRef::Name(n) => {
                    Ok(find_entity(conn, class_id, n)?.map(|f| target(f, folds, "entity", n)))
                }
                // N-D element tuple (§4c, critique C6).
                ObjectRef::Elements(es) => resolve_entity_tuple(conn, class_id, class, es, folds)
                    .map(|o| o.map(|id| ResolvedTarget { id })),
            }
        }
        ObjectKind::Class => {
            // A class is globally name-addressed (class is None, validated in
            // prepare); an element tuple never addresses a class.
            let name = match &key.target {
                ObjectRef::Name(n) => n,
                ObjectRef::Elements(_) => {
                    return Err(DbError::Api(
                        "a class is addressed by name, not an element tuple".into(),
                    ))
                }
            };
            Ok(find_entity_class(conn, name)?.map(|f| target(f, folds, "entity_class", name)))
        }
        ObjectKind::Scenario => {
            // A scenario is globally name-addressed (class is None, validated in
            // prepare); an element tuple never addresses a scenario.
            let name = match &key.target {
                ObjectRef::Name(n) => n,
                ObjectRef::Elements(_) => {
                    return Err(DbError::Api(
                        "a scenario is addressed by name, not an element tuple".into(),
                    ))
                }
            };
            Ok(find_scenario(conn, name)?.map(|f| target(f, folds, "scenario", name)))
        }
    }
}

/// Resolve an N-D entity by its element tuple within `class_id`. Reads
/// the class's declared dimensions (ordered by position), resolves each provided
/// element name within its position's dimension type (a class, or any member
/// class of a class-set dimension), then finds the single entity in `class_id`
/// whose live tuple matches ALL positions with EXACTLY the declared arity.
///
///   - a class with no declared dimensions, or an arity mismatch, is a caller
///     error (clean [`DbError`]);
///   - a missing element name, or no matching entity, ⇒ `Ok(None)` ⇒ NotFound;
///   - `> 1` matching entity (no schema constraint guarantees tuple-uniqueness —
///     `one_current_entity_element` is on `(entity_id, position)`) ⇒ a clean
///     ambiguity error, never a silent pick.
fn resolve_entity_tuple(
    conn: &Connection,
    class_id: i64,
    class: &str,
    es: &[String],
    folds: &mut NameFolds,
) -> Result<Option<i64>, DbError> {
    // Declared dimensions of the class, in position order. The REAL `position`
    // is carried through: the schema only guarantees `position >= 1` with
    // per-class uniqueness, NOT contiguity 1..n, so a gapped tuple (e.g. [1,3])
    // must bind its actual positions into the HAVING, never `i+1`.
    let mut stmt = conn.prepare(
        "SELECT dimension_class_id, dimension_class_set_id, position \
         FROM entity_class_dimension \
         WHERE entity_class_id = ? AND valid_to_commit IS NULL \
         ORDER BY position",
    )?;
    let dims = stmt
        .query_map(params![class_id], |r| {
            Ok((
                r.get::<_, Option<i64>>(0)?,
                r.get::<_, Option<i64>>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    if dims.is_empty() {
        return Err(DbError::Api(format!(
            "class '{class}' is 0-D; address its entity by name, not an element tuple"
        )));
    }
    if dims.len() != es.len() {
        return Err(DbError::Api(format!(
            "class '{class}' has arity {} but {} element name(s) were given",
            dims.len(),
            es.len()
        )));
    }

    // Resolve each element name within its position's dimension type. Any miss
    // ⇒ NotFound (the tuple cannot exist).
    let mut element_ids: Vec<i64> = Vec::with_capacity(es.len());
    for ((dim_class, dim_set, _pos), name) in dims.iter().zip(es.iter()) {
        match find_element(conn, *dim_class, *dim_set, name)? {
            Some(f) => element_ids.push(f.noted(folds, "entity", name)),
            None => return Ok(None),
        }
    }

    // Find the entity in `class_id` whose live tuple matches ALL positions and
    // has EXACTLY the declared arity (so a longer tuple sharing this prefix is
    // not matched). One GROUP BY … HAVING over the live element rows.
    let n = element_ids.len();
    let mut having = String::new();
    // Bind each element to its REAL declared position (dims kept in the same
    // order as element_ids), so a non-contiguous position set resolves correctly.
    for (dim, _id) in dims.iter().zip(element_ids.iter()) {
        having.push_str(&format!(
            " AND sum(CASE WHEN ee.position = {} AND ee.element_entity_id = ? THEN 1 ELSE 0 END) = 1",
            dim.2
        ));
    }
    let sql = format!(
        "SELECT ee.entity_id \
         FROM entity_element ee \
         JOIN entity e ON e.id = ee.entity_id AND e.valid_to_commit IS NULL \
                      AND e.entity_class_id = ? \
         WHERE ee.valid_to_commit IS NULL \
         GROUP BY ee.entity_id \
         HAVING count(*) = {n}{having}"
    );
    let mut stmt = conn.prepare(&sql)?;
    // Bind class_id, then the element id per position.
    let mut binds: Vec<i64> = Vec::with_capacity(n + 1);
    binds.push(class_id);
    binds.extend_from_slice(&element_ids);
    let params_iter = duckdb::params_from_iter(binds.iter());
    let matches = stmt
        .query_map(params_iter, |r| r.get::<_, i64>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    match matches.as_slice() {
        [] => Ok(None),
        [id] => Ok(Some(*id)),
        many => Err(DbError::Api(format!(
            "element tuple in class '{class}' is ambiguous: it matches {} entities \
             (ids {:?}); no schema constraint guarantees tuple-uniqueness, so this \
             must be addressed by name",
            many.len(),
            many
        ))),
    }
}

/// Resolve one element NAME to an entity id within a dimension type: a single
/// class (`dim_class`), or ANY member class of a class-set (`dim_set`). Within a
/// single class the per-class name uniqueness gives ≤1 hit; across a set's
/// members a name collision (only audit-guarded, #2364) ⇒ a clean ambiguity
/// error. Miss ⇒ `Ok(None)`. `pub(crate)`: the template loader resolves seed
/// entity elements through this same helper (one resolution semantics).
pub(crate) fn resolve_element(
    conn: &Connection,
    dim_class: Option<i64>,
    dim_set: Option<i64>,
    name: &str,
) -> Result<Option<i64>, DbError> {
    Ok(find_element(conn, dim_class, dim_set, name)?.map(|f| f.id))
}

/// [`resolve_element`] with the element's stored name (for `NameFolded`).
pub(crate) fn find_element(
    conn: &Connection,
    dim_class: Option<i64>,
    dim_set: Option<i64>,
    name: &str,
) -> Result<Option<Found>, DbError> {
    // Candidate dimension classes for this position.
    let candidates: Vec<i64> = match (dim_class, dim_set) {
        (Some(c), None) => vec![c],
        (None, Some(set_id)) => {
            let mut stmt = conn.prepare(
                "SELECT member_class_id FROM class_set_member \
                 WHERE class_set_id = ? AND valid_to_commit IS NULL",
            )?;
            stmt.query_map(params![set_id], |r| r.get::<_, i64>(0))?
                .collect::<Result<Vec<_>, _>>()?
        }
        // The dimension typing CHECK guarantees exactly one is set; defend anyway.
        _ => {
            return Err(DbError::Api(
                "malformed entity_class_dimension: neither a class nor a class-set type".into(),
            ))
        }
    };
    let mut hits: Vec<Found> = Vec::new();
    for c in candidates {
        if let Some(f) = find_entity(conn, c, name)? {
            hits.push(f);
        }
    }
    if hits.len() > 1 {
        let ids: Vec<i64> = hits.iter().map(|f| f.id).collect();
        return Err(DbError::Api(format!(
            "element name '{name}' is ambiguous across the class-set dimension: \
             it matches {} entities {ids:?}",
            ids.len()
        )));
    }
    Ok(hits.pop())
}

// ---------------------------------------------------------------------------
// Forward COUNTs (shared by preview + the cascade:false blocker decision).
// ---------------------------------------------------------------------------

/// Count live rows a single leg contributes for `target_id`.
fn count_leg(conn: &Connection, leg: &DepLeg, target_id: i64) -> Result<usize, DbError> {
    let sql = format!(
        "SELECT count(*) FROM {} WHERE {}{}",
        leg.table,
        leg.predicate(),
        leg.live_predicate()
    );
    let n: i64 = conn.query_row(&sql, params![target_id], |r| r.get(0))?;
    Ok(n as usize)
}

/// A bounded sample of rendered identifiers for one leg's referencing rows.
fn sample_leg(conn: &Connection, leg: &DepLeg, target_id: i64) -> Result<Vec<String>, DbError> {
    let sql = format!(
        "SELECT {} FROM {} WHERE {}{} LIMIT {}",
        leg.sample_expr,
        leg.table,
        leg.predicate(),
        leg.live_predicate(),
        SAMPLE_LIMIT
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map(params![target_id], |r| r.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

/// Count the DISTINCT live dependent rows a whole cross-kind closure would close,
/// per table. A single physical row can be reached from more than
/// one work item — e.g. a `value_scalar` row is keyed by BOTH its child entity
/// (`entity_id`) and its child parameter (`parameter_definition_id`) — so a
/// naive per-leg SUM would
/// over-count relative to the commit path, whose live-guard closes each row once.
/// Grouping all of a table's leg predicates across the closure into ONE
/// `count(*) WHERE (p1) OR (p2) OR …` counts each row once, so preview matches
/// commit even across kinds. For a single-item, non-overlapping closure this
/// reduces to the per-leg counts P1–P3 produced.
fn preview_dependent_counts(
    conn: &Connection,
    closure: &[(ObjectKind, i64)],
) -> Result<Vec<TableCount>, DbError> {
    // table -> (array flag, [(predicate, bound id)]). One entry per physical
    // table; every leg on a given table shares its tier (array vs versioned).
    type TableGroup = (&'static str, bool, Vec<(String, i64)>);
    let mut groups: Vec<TableGroup> = Vec::new();
    for (k, id) in closure {
        let legs = object_legs(*k).expect("cascade-closure item kind has a leg set");
        for leg in &legs.dependents {
            if let Some(g) = groups.iter_mut().find(|g| g.0 == leg.table) {
                g.2.push((leg.predicate(), *id));
            } else {
                groups.push((leg.table, leg.array, vec![(leg.predicate(), *id)]));
            }
        }
    }
    let mut out = Vec::new();
    for (table, array, preds) in groups {
        let live = if array {
            ""
        } else {
            " AND valid_to_commit IS NULL"
        };
        let clause = preds
            .iter()
            .map(|(p, _)| format!("({p})"))
            .collect::<Vec<_>>()
            .join(" OR ");
        let sql = format!("SELECT count(*) FROM {table} WHERE ({clause}){live}");
        let binds: Vec<i64> = preds.iter().map(|(_, id)| *id).collect();
        let n: i64 = conn.query_row(&sql, duckdb::params_from_iter(binds.iter()), |r| r.get(0))?;
        if n > 0 {
            out.push(TableCount {
                table: table.to_string(),
                rows: n as usize,
            });
        }
    }
    Ok(out)
}

/// Assemble the blocker list for the dependent legs with ≥1 live row.
fn collect_blockers(
    conn: &Connection,
    legs: &ObjectLegSet,
    target_id: i64,
) -> Result<Vec<Blocker>, DbError> {
    let mut blockers = Vec::new();
    for leg in legs.dependents.iter().filter(|l| l.blocks()) {
        let count = count_leg(conn, leg, target_id)?;
        if count > 0 {
            blockers.push(Blocker {
                table: leg.table.to_string(),
                column: leg.column.to_string(),
                count,
                sample: sample_leg(conn, leg, target_id)?,
            });
        }
    }
    Ok(blockers)
}

// ---------------------------------------------------------------------------
// Guarded close-out (cascade; §2 same-commit guard on every arm).
// ---------------------------------------------------------------------------

/// Close one dependent/identity leg, guarded by `valid_from_commit < commit_id`.
/// Returns the number of rows actually closed (the `execute()` rowcount — a
/// same-commit-created row is skipped and not counted, D5).
fn close_leg(
    conn: &Connection,
    leg: &DepLeg,
    commit_id: i64,
    target_id: i64,
) -> Result<usize, DbError> {
    if leg.array {
        // Array tier: move the guarded pre-image to `_hist` (always retained —
        // a structural object delete keeps history; single path per C8), then
        // DELETE the same guarded rows. The guard also keeps a same-commit
        // array row out of `_hist`, whose CHECK has no NULL branch (C9).
        conn.execute(
            &format!(
                "INSERT INTO value_array_hist SELECT *, ?, TRUE FROM {} \
                 WHERE {} AND valid_from_commit < ?",
                leg.table,
                leg.predicate()
            ),
            params![commit_id, target_id, commit_id],
        )?;
        let deleted = conn.execute(
            &format!(
                "DELETE FROM {} WHERE {} AND valid_from_commit < ?",
                leg.table,
                leg.predicate()
            ),
            params![target_id, commit_id],
        )?;
        Ok(deleted)
    } else {
        let closed = conn.execute(
            &format!(
                "UPDATE {} {CLOSE_SET} WHERE {} AND {LIVE_GUARD}",
                leg.table,
                leg.predicate()
            ),
            params![commit_id, target_id, commit_id],
        )?;
        Ok(closed)
    }
}

/// Close the target object row itself (and, for future kinds, its identity
/// legs), guarded by `valid_from_commit < commit_id`. Returns the object-row
/// count (0 ⇒ same-commit-created or already closed ⇒ NotFound).
fn close_object_and_identity(
    conn: &Connection,
    legs: &ObjectLegSet,
    commit_id: i64,
    target_id: i64,
) -> Result<usize, DbError> {
    let mut object_rows = close_current_row(conn, legs.object_table, commit_id, target_id)?;
    for leg in &legs.identity {
        object_rows += close_leg(conn, leg, commit_id, target_id)?;
    }
    Ok(object_rows)
}

/// Close the CURRENT version row of an id-keyed table under the same-commit
/// guard (`valid_from_commit < commit_id AND valid_to_commit IS NULL`) — the
/// ONE home of the guarded identity close-out: the object-delete cascade
/// (above) and the erase primitive's step 2 (`crate::erasure`) both close
/// through here, so the guard semantics can never fork. Returns the number of
/// rows closed (0 = already closed / created this same commit).
pub(crate) fn close_current_row(
    conn: &Connection,
    table: &str,
    commit_id: i64,
    id: i64,
) -> Result<usize, DbError> {
    Ok(conn.execute(
        &format!("UPDATE {table} {CLOSE_SET} WHERE id = ? AND {LIVE_GUARD}"),
        params![commit_id, id, commit_id],
    )?)
}

/// The SET list of every guarded structural close-out (one bind: the
/// commit id), shared by the per-id and set forms.
const CLOSE_SET: &str = "SET valid_to_commit = ?";

/// The same-commit guard of every structural close-out (one bind: the commit
/// id): a row this commit wrote is never closed.
const LIVE_GUARD: &str = "valid_from_commit < ? AND valid_to_commit IS NULL";

// ---------------------------------------------------------------------------
// Set-form twins (purge plan §3.6): the same legs, SET list and guard, keyed
// by a txn-local id set instead of one id. Array legs never close here: the
// purge closes the value tiers through the history path (engine rule 2).
// ---------------------------------------------------------------------------

/// [`close_leg`] over every id of `set` (a txn-local `id` table), with an
/// optional extra conjunct (a purge survivor anti-join). Non-array legs only.
pub(crate) fn close_leg_set(
    conn: &Connection,
    leg: &DepLeg,
    commit_id: i64,
    set: &str,
    extra: Option<&str>,
) -> Result<usize, DbError> {
    if leg.array {
        return Err(DbError::Internal(format!(
            "set-form close of the array leg {}.{}: arrays close by array_id",
            leg.table, leg.column
        )));
    }
    Ok(crate::purge::exec(
        conn,
        &close_leg_set_sql(leg, set, extra),
        params![commit_id, commit_id],
    )?)
}

/// The statement of [`close_leg_set`] (two binds: the commit id, twice).
pub(crate) fn close_leg_set_sql(leg: &DepLeg, set: &str, extra: Option<&str>) -> String {
    let extra = extra.map(|e| format!(" AND {e}")).unwrap_or_default();
    format!(
        "UPDATE {} {CLOSE_SET} WHERE {} AND {LIVE_GUARD}{extra}",
        leg.table,
        leg.key.render(IdSet::Table(set))
    )
}

/// [`count_leg`] over every id of `set` (live rows, the purge preview and
/// the purge's spared counts), with an optional extra conjunct.
pub(crate) fn count_leg_set(
    conn: &Connection,
    leg: &DepLeg,
    set: &str,
    extra: Option<&str>,
) -> Result<usize, DbError> {
    let extra = extra.map(|e| format!(" AND {e}")).unwrap_or_default();
    let n: i64 = crate::purge::query_count(
        conn,
        &format!(
            "SELECT count(*) FROM {} WHERE {}{}{extra}",
            leg.table,
            leg.key.render(IdSet::Table(set)),
            leg.live_predicate()
        ),
    )?;
    Ok(n as usize)
}

/// [`close_current_row`] over every id of `set`.
pub(crate) fn close_current_rows_set(
    conn: &Connection,
    table: &str,
    commit_id: i64,
    set: &str,
) -> Result<usize, DbError> {
    Ok(crate::purge::exec(
        conn,
        &format!("UPDATE {table} {CLOSE_SET} WHERE id IN (SELECT id FROM {set}) AND {LIVE_GUARD}"),
        params![commit_id, commit_id],
    )?)
}

/// Accumulates a cascade's counts across the target AND every recursively-
/// cascaded object. `per_table` is merged by table name so a leg
/// that fires on several cascaded objects (e.g. `value_scalar` on the target and
/// each container entity) reports one summed row, matching the flat single-object
/// framing for kinds with no recursive edge.
#[derive(Default)]
struct CascadeAccum {
    object_rows: usize,
    per_table: Vec<TableCount>,
}

impl CascadeAccum {
    fn add_table(&mut self, table: &str, rows: usize) {
        if rows == 0 {
            return;
        }
        if let Some(tc) = self.per_table.iter_mut().find(|t| t.table == table) {
            tc.rows += rows;
        } else {
            self.per_table.push(TableCount {
                table: table.to_string(),
                rows,
            });
        }
    }

    fn dep_total(&self) -> usize {
        self.per_table.iter().map(|t| t.rows).sum()
    }

    fn into_counts(self) -> CascadeCounts {
        let dep = self.dep_total();
        CascadeCounts {
            object_rows: self.object_rows,
            total_rows: self.object_rows + dep,
            per_table: self.per_table,
        }
    }
}

// ---------------------------------------------------------------------------
// Commit-time apply (§2). One call per prepared request, after value writes +
// value deletes, under the same commit_id.
// ---------------------------------------------------------------------------

/// Resolve + close out one object-delete request, appending its
/// [`ObjectDeleteOutcome`] to `report.object_deletes`.
pub(crate) fn apply_object_delete(
    conn: &Connection,
    commit_id: i64,
    prepared: &PreparedObjectDelete,
    report: &mut crate::types::WriteReport,
    folds: &mut NameFolds,
) -> Result<(), DbError> {
    let key_index = prepared.key_index;
    let kind = prepared.key.kind;
    let result = apply_one(conn, commit_id, &prepared.key, prepared.opts, folds)?;
    report.object_deletes.push(ObjectDeleteOutcome {
        key_index,
        kind,
        result,
    });
    Ok(())
}

fn apply_one(
    conn: &Connection,
    commit_id: i64,
    key: &ObjectDeleteKey,
    opts: ObjectDeleteOpts,
    folds: &mut NameFolds,
) -> Result<ObjectDeleteResult, DbError> {
    let legs = object_legs(key.kind).ok_or_else(|| {
        DbError::Api(format!(
            "object delete for {} is not implemented yet (P3/P4)",
            key.kind.tag()
        ))
    })?;
    let target = match resolve_target(conn, key, folds)? {
        Some(t) => t,
        None => return Ok(ObjectDeleteResult::NotFound), // absent / already closed (D4)
    };

    if !opts.cascade {
        // cascade:false — RESTRICT contract. Any live dependent OR live
        // recursive container (B1, §10 ruling 1) ⇒ close NOTHING.
        let mut blockers = collect_blockers(conn, &legs, target.id)?;
        blockers.extend(collect_container_blockers(conn, key.kind, target.id)?);
        if !blockers.is_empty() {
            return Ok(ObjectDeleteResult::Restricted { blockers });
        }
        // No blocking dependents / containers ⇒ delete of the object row,
        // its own identity rows and its non-blocking dependents (metadata
        // links, OD2; an entity's location and layout, a class's display
        // and direction rows, R7), all guarded. RESTRICT never recurses.
        let object_rows = close_object_and_identity(conn, &legs, commit_id, target.id)?;
        if object_rows == 0 {
            // Same-commit-created target (guard matched nothing) ⇒ NotFound (§2).
            return Ok(ObjectDeleteResult::NotFound);
        }
        let mut acc = CascadeAccum {
            object_rows,
            ..CascadeAccum::default()
        };
        for leg in legs.dependents.iter().filter(|l| !l.blocks()) {
            let rows = close_leg(conn, leg, commit_id, target.id)?;
            acc.add_table(leg.table, rows);
        }
        return Ok(ObjectDeleteResult::Deleted {
            closed_out: acc.into_counts(),
        });
    }

    // cascade:true — close the target AND every recursively-reachable container
    // (B1: entity-as-element of a live N-D container, §10 ruling 1), all guarded.
    // For kinds with no recursive edge the closure is just `[target]`, so the
    // alternative/parameter behavior is unchanged. Counts come from the execute()
    // rowcounts (D5: a row already closed by a staged value delete, or created
    // this same commit, is not touched and not counted), merged per table.
    let counts = close_cascade(conn, commit_id, key.kind, target.id)?;
    if counts.object_rows == 0 && counts.per_table.is_empty() {
        // Nothing closable (same-commit-created target + only same-commit deps).
        return Ok(ObjectDeleteResult::NotFound);
    }
    Ok(ObjectDeleteResult::Deleted { closed_out: counts })
}

/// Close object `id` of `kind` and its whole cascade closure (a
/// `cascade: true` delete of a resolved target), returning the counts.
pub(crate) fn close_cascade(
    conn: &Connection,
    commit_id: i64,
    kind: ObjectKind,
    id: i64,
) -> Result<CascadeCounts, DbError> {
    let closure = cascade_closure(conn, kind, id)?;
    let mut acc = CascadeAccum::default();
    for (k, id) in &closure {
        // Each work item closes with ITS OWN kind's leg set (cross-kind: a class
        // closure holds Class/Entity/Parameter items). The live-guard on every
        // close-out means a row reachable from two items — e.g. a value keyed by
        // both a child entity and a child parameter — is closed (and counted)
        // exactly once by whichever item reaches it first (D5, structurally).
        let item_legs = object_legs(*k).expect("cascade-closure item kind has a leg set");
        for leg in &item_legs.dependents {
            let rows = close_leg(conn, leg, commit_id, *id)?;
            acc.add_table(leg.table, rows);
        }
        acc.object_rows += close_object_and_identity(conn, &item_legs, commit_id, *id)?;
    }
    Ok(acc.into_counts())
}

/// The first value key in `written` that this object delete would cascade
/// over, or `None`. The scope is the target's FULL
/// cascade closure — every entity, parameter definition and alternative it
/// reaches — whatever `cascade` says: a value written and its object
/// deleted in one call is refused whatever the request's options. A target
/// that does not resolve covers nothing (it would be `NotFound`).
pub(crate) fn written_value_covered(
    conn: &Connection,
    key: &ObjectDeleteKey,
    written: &WrittenIds<'_>,
) -> Result<Option<(i64, i64, i64)>, DbError> {
    if written.keys.is_empty() {
        return Ok(None);
    }
    // Probe the closure against the written ids (O(closure), not
    // O(written) per object delete); the covered key is looked up only on
    // a hit, for the refusal message.
    let mut hit = (HashSet::new(), HashSet::new(), HashSet::new());
    for (k, id) in cascade_scope(conn, key)?.unwrap_or_default() {
        match k {
            ObjectKind::Entity if written.entities.contains(&id) => hit.0.insert(id),
            ObjectKind::Parameter if written.params.contains(&id) => hit.1.insert(id),
            ObjectKind::Alternative if written.alts.contains(&id) => hit.2.insert(id),
            // A class reaches its values only through its child entities
            // and parameters (both in the closure); a scenario has none.
            _ => false,
        };
    }
    if hit.0.is_empty() && hit.1.is_empty() && hit.2.is_empty() {
        return Ok(None);
    }
    Ok(written
        .keys
        .iter()
        .find(|(e, p, a)| hit.0.contains(e) || hit.1.contains(p) || hit.2.contains(a))
        .copied())
}

/// Every object an object delete would reach through its FULL cascade
/// closure, whatever its `cascade` option: the resolved target plus its
/// recursively reachable containers and children, as `(kind, id)` items
/// (just the target for a kind with no leg set, which reaches no value).
/// `None` when the target does not resolve (it would be `NotFound`). The
/// scope of the D10 checks ([`written_value_covered`]), of the
/// `CoveredWrites::DeleteWins` pre-filter (`api::DropPlan`) and of the
/// create-and-delete guard ([`reaches_created`]).
pub(crate) fn cascade_scope(
    conn: &Connection,
    key: &ObjectDeleteKey,
) -> Result<Option<Vec<(ObjectKind, i64)>>, DbError> {
    // A scope probe, not the delete's own resolution: nothing is noted.
    let Some(target) = resolve_target(conn, key, &mut NameFolds::default())? else {
        return Ok(None);
    };
    if object_legs(key.kind).is_none() {
        return Ok(Some(vec![(key.kind, target.id)]));
    }
    cascade_closure(conn, key.kind, target.id).map(Some)
}

/// The parameter id a `Parameter` object delete targets (`None` for another
/// kind, or a target that does not resolve). A scope probe: nothing is noted.
pub(crate) fn deleted_parameter_id(
    conn: &Connection,
    key: &ObjectDeleteKey,
) -> Result<Option<i64>, DbError> {
    if key.kind != ObjectKind::Parameter {
        return Ok(None);
    }
    Ok(resolve_target(conn, key, &mut NameFolds::default())?.map(|t| t.id))
}

/// The first object in `created` (objects a structural change of this
/// commit created) that this object delete would reach: its target or an
/// object in its full cascade closure. The same-commit guard never closes a
/// row this commit created, so such a delete would leave the created object
/// (or a child of the deleted one) live; `api::commit` refuses it.
pub(crate) fn reaches_created(
    conn: &Connection,
    key: &ObjectDeleteKey,
    created: &HashSet<(ObjectKind, i64)>,
) -> Result<Option<(ObjectKind, i64)>, DbError> {
    if created.is_empty() {
        return Ok(None);
    }
    Ok(cascade_scope(conn, key)?
        .unwrap_or_default()
        .into_iter()
        .find(|x| created.contains(x)))
}

// ---------------------------------------------------------------------------
// `delete_dependents` (specs/membership_roles §5.4, Q4 / O4): the set-based
// close of the entities a save leaves without relevance support, under the
// guards and options an explicit object delete has.
// ---------------------------------------------------------------------------

/// What a widened delete must respect: the same-save guards of an explicit
/// object delete (D10 [`written_value_covered`], [`reaches_created`]) and
/// the save's strictest options.
pub(crate) struct DependentGuard<'a> {
    /// The value keys the save wrote.
    pub(crate) written: &'a WrittenIds<'a>,
    /// The objects a structural change of the save created or revised, or
    /// set an activation or ranking on (`api::commit`'s `revised`).
    pub(crate) revised: &'a HashSet<(ObjectKind, i64)>,
    /// Every object delete of the save cascades.
    pub(crate) cascade: bool,
    /// Every purge of the save allows a reach outside its scope.
    pub(crate) outside_scope: bool,
}

/// The txn-local work table of [`close_dependents`]: `(root, id)`, every
/// entity it closes with the dependent (`root`) it closes for.
const DEP_CLOSE: &str = "rv_close";
/// The `array_id`s of [`DEP_CLOSE`]'s arrays, with their roots.
const DEP_ARRAYS: &str = "rv_arrays";

/// Close the entities `roots` (id, label for messages) with their entity
/// cascade (the N-D entities that use them, transitively), set-based: one
/// statement per leg and per container round, whatever the number of
/// entities. Refused, with nothing closed, when an explicit delete of
/// them would be refused ([`DependentGuard`]). Returns each root's counts
/// (its containers' rows included).
pub(crate) fn close_dependents(
    conn: &Connection,
    c: i64,
    roots: &[(i64, String)],
    guard: &DependentGuard<'_>,
) -> Result<std::collections::HashMap<i64, CascadeCounts>, DbError> {
    use crate::purge::{exec, exec_batch};
    use std::collections::HashMap;
    let count = crate::purge::test_hooks::count;
    exec_batch(
        conn,
        &format!("CREATE OR REPLACE TEMP TABLE {DEP_CLOSE} (root BIGINT, id BIGINT)"),
    )?;
    let ids: Vec<i64> = roots.iter().map(|r| r.0).collect();
    exec(
        conn,
        &format!("INSERT INTO {DEP_CLOSE} SELECT x, x FROM (SELECT unnest(?::BIGINT[]) AS x)"),
        [duckdb::types::Value::List(
            ids.iter().map(|&i| i.into()).collect(),
        )],
    )?;
    // The entity cascade edge (B1, [`cascade_edges`]) as a frontier, each
    // container attributed to one dependent that reaches it.
    while exec(
        conn,
        &format!(
            "INSERT INTO {DEP_CLOSE} SELECT min(w.root), ee.entity_id FROM entity_element ee \
             JOIN {DEP_CLOSE} w ON w.id = ee.element_entity_id \
             JOIN entity e ON e.id = ee.entity_id AND e.valid_to_commit IS NULL \
             WHERE ee.valid_to_commit IS NULL \
               AND ee.entity_id NOT IN (SELECT id FROM {DEP_CLOSE}) \
             GROUP BY ee.entity_id"
        ),
        [],
    )? > 0
    {}
    // Everything it would close, for the guards and the messages.
    count();
    let mut stmt = conn.prepare(&format!(
        "SELECT w.root, w.id, coalesce(ec.name, '?'), e.name FROM {DEP_CLOSE} w \
         JOIN entity e ON e.id = w.id AND e.valid_to_commit IS NULL \
         LEFT JOIN entity_class ec ON ec.id = e.entity_class_id AND ec.valid_to_commit IS NULL \
         ORDER BY ec.name, e.name"
    ))?;
    let closure: Vec<(i64, i64, String, String)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
        .collect::<Result<_, _>>()?;
    let label: HashMap<i64, &str> = roots.iter().map(|(i, l)| (*i, l.as_str())).collect();
    let root_of = |r: i64| label.get(&r).copied().unwrap_or("?");
    // The same-save guards: a value this save writes, an object it creates,
    // revises or sets an activation on (the same-commit guard would leave
    // that row live over a closed entity).
    for (root, id, cls, name) in &closure {
        let why = if guard.written.entities.contains(id) {
            "has a value this save writes"
        } else if guard.revised.contains(&(ObjectKind::Entity, *id)) {
            "is created or revised by this save, or given an activation in it"
        } else {
            continue;
        };
        let what = if id == root {
            String::new()
        } else {
            format!(", through {cls} {name:?},")
        };
        return Err(DbError::Api(format!(
            "delete_dependents: the dependent {}{what} {why}, so it cannot be deleted in \
             this save (an explicit delete would be refused too); write, create or set it \
             and delete it in separate saves, or keep its support",
            root_of(*root)
        )));
    }
    let sample = |items: &[String]| -> String {
        let mut s = items
            .iter()
            .take(SAMPLE_LIMIT)
            .cloned()
            .collect::<Vec<_>>()
            .join(", ");
        if items.len() > SAMPLE_LIMIT {
            s.push_str(", …");
        }
        s
    };
    // The save's options: the containers are outside every purge's scope,
    // and a restricted (`cascade: false`) delete closes none.
    let containers: Vec<String> = closure
        .iter()
        .filter(|(root, id, ..)| root != id)
        .map(|(root, _, cls, name)| format!("{cls} {name:?} (uses {})", root_of(*root)))
        .collect();
    if !containers.is_empty() && !guard.outside_scope {
        return Err(DbError::Api(format!(
            "delete_dependents: the dependents of this save are used by {} N-D entit(y/ies) \
             outside the purge's scope: {}; delete them in the save too, or set \
             allow_outside_scope on the purge",
            containers.len(),
            sample(&containers)
        )));
    }
    if !containers.is_empty() && !guard.cascade {
        return Err(DbError::Api(format!(
            "delete_dependents: an object delete of this save has cascade: false, and the \
             dependents are used by {} N-D entit(y/ies): {}; delete them in the save too, \
             or use cascade: true",
            containers.len(),
            sample(&containers)
        )));
    }
    let legs = object_legs(ObjectKind::Entity).expect("the entity leg set");
    if !guard.cascade {
        let mut rows = Vec::new();
        for leg in legs.dependents.iter().filter(|l| l.blocks()) {
            let n = count_leg_set(conn, leg, DEP_CLOSE, None)?;
            if n > 0 {
                rows.push(format!("{} ({n})", leg.table));
            }
        }
        if !rows.is_empty() {
            let names: Vec<String> = roots.iter().map(|r| r.1.clone()).collect();
            return Err(DbError::Api(format!(
                "delete_dependents: an object delete of this save has cascade: false, and \
                 the dependents ({}) have dependent rows: {}; delete them explicitly, or use \
                 cascade: true",
                sample(&names),
                rows.join(", ")
            )));
        }
    }
    // Close, per leg over the whole set, counting per root first (the same
    // predicate and same-commit guard as the close).
    let mut acc: HashMap<i64, CascadeAccum> = HashMap::new();
    let grouped = |sql: &str| -> Result<Vec<(i64, usize)>, DbError> {
        count();
        let mut stmt = conn.prepare(sql)?;
        let rows = stmt
            .query_map([], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)? as usize))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    };
    let per_root = |leg: &DepLeg| -> String {
        format!(
            "SELECT w.root, count(*) FROM {t} JOIN {DEP_CLOSE} w ON w.id = {t}.{col} \
             WHERE {pred} AND {t}.valid_from_commit < {c} AND {t}.valid_to_commit IS NULL \
             GROUP BY w.root",
            t = leg.table,
            col = leg.key_column(),
            pred = leg.key.render(IdSet::Table(DEP_CLOSE)),
        )
    };
    let check = |leg: &str, want: usize, got: usize| -> Result<(), DbError> {
        if want == got {
            Ok(())
        } else {
            Err(DbError::Internal(format!(
                "delete_dependents: {leg}: counted {want} rows to close, closed {got}"
            )))
        }
    };
    for leg in &legs.dependents {
        if leg.array {
            // Engine rule 2: resolve the `array_id`s on narrow columns, then
            // copy the pre-images and delete by `array_id` (an object delete
            // keeps the content, as `close_leg` does).
            exec_batch(
                conn,
                &format!(
                    "CREATE OR REPLACE TEMP TABLE {DEP_ARRAYS} AS \
                     SELECT v.array_id, w.root FROM \
                       (SELECT array_id, entity_id FROM value_array \
                        WHERE entity_id IN (SELECT id FROM {DEP_CLOSE}) \
                          AND valid_from_commit < {c}) v \
                     JOIN {DEP_CLOSE} w ON w.id = v.entity_id"
                ),
            )?;
            let counts = grouped(&format!(
                "SELECT root, count(*) FROM {DEP_ARRAYS} GROUP BY root"
            ))?;
            let copied = exec(
                conn,
                &format!(
                    "{}array_id IN (SELECT array_id FROM {DEP_ARRAYS})",
                    crate::history::ARRAY_PREIMAGE
                ),
                params![c],
            )?;
            let deleted = exec(
                conn,
                &format!(
                    "DELETE FROM value_array WHERE array_id IN (SELECT array_id FROM {DEP_ARRAYS})"
                ),
                [],
            )?;
            let want: usize = counts.iter().map(|x| x.1).sum();
            check("value_array copy", want, copied)?;
            check("value_array", want, deleted)?;
            for (root, n) in counts {
                acc.entry(root).or_default().add_table(leg.table, n);
            }
            continue;
        }
        let counts = grouped(&per_root(leg))?;
        let closed = close_leg_set(conn, leg, c, DEP_CLOSE, None)?;
        check(leg.table, counts.iter().map(|x| x.1).sum(), closed)?;
        for (root, n) in counts {
            acc.entry(root).or_default().add_table(leg.table, n);
        }
    }
    for leg in &legs.identity {
        let counts = grouped(&per_root(leg))?;
        let closed = close_leg_set(conn, leg, c, DEP_CLOSE, None)?;
        check(leg.table, counts.iter().map(|x| x.1).sum(), closed)?;
        for (root, n) in counts {
            acc.entry(root).or_default().object_rows += n;
        }
    }
    let counts = grouped(&format!(
        "SELECT w.root, count(*) FROM entity JOIN {DEP_CLOSE} w ON w.id = entity.id \
         WHERE entity.valid_from_commit < {c} AND entity.valid_to_commit IS NULL \
         GROUP BY w.root"
    ))?;
    let closed = close_current_rows_set(conn, legs.object_table, c, DEP_CLOSE)?;
    check("entity", counts.iter().map(|x| x.1).sum(), closed)?;
    for (root, n) in counts {
        acc.entry(root).or_default().object_rows += n;
    }
    exec_batch(
        conn,
        &format!("DROP TABLE IF EXISTS {DEP_CLOSE}; DROP TABLE IF EXISTS {DEP_ARRAYS}"),
    )?;
    Ok(acc.into_iter().map(|(k, v)| (k, v.into_counts())).collect())
}

/// The value keys a call wrote, indexed by each id column, for the D10
/// commit-time check ([`written_value_covered`]).
pub(crate) struct WrittenIds<'a> {
    keys: &'a HashSet<(i64, i64, i64)>,
    entities: HashSet<i64>,
    params: HashSet<i64>,
    alts: HashSet<i64>,
}

impl<'a> WrittenIds<'a> {
    pub(crate) fn new(keys: &'a HashSet<(i64, i64, i64)>) -> Self {
        WrittenIds {
            keys,
            entities: keys.iter().map(|k| k.0).collect(),
            params: keys.iter().map(|k| k.1).collect(),
            alts: keys.iter().map(|k| k.2).collect(),
        }
    }
}

// ---------------------------------------------------------------------------
// Preview (§3, decision D6). Read-only; drives the SAME leg registry as forward
// COUNTs. Best-effort snapshot — the commit-time outcome is authoritative
// (critique C5); a concurrent writer between preview and commit can still move
// the counts. No same-commit guard exists here (there is no commit).
// ---------------------------------------------------------------------------

pub(crate) fn preview_one(
    conn: &Connection,
    key_index: usize,
    key: &ObjectDeleteKey,
) -> Result<ObjectDeletePreview, DbError> {
    // Validate the key exactly as the commit path does (via
    // `prepare_object_deletes`), so a malformed key commit rejects (e.g. an
    // Alternative/Class key carrying `class: Some(..)`) is rejected by preview
    // too, rather than silently resolving.
    validate_object_key(key_index, key)?;
    let kind = key.kind;
    let legs = match object_legs(kind) {
        Some(l) => l,
        None => {
            return Err(DbError::Api(format!(
                "object-delete preview for {} is not implemented yet (P3/P4)",
                kind.tag()
            )))
        }
    };
    // A preview writes nothing and reports no warnings.
    let target = match resolve_target(conn, key, &mut NameFolds::default())? {
        Some(t) => t,
        None => {
            return Ok(ObjectDeletePreview {
                key_index,
                kind,
                found: false,
                cascade: CascadeCounts::default(),
                blockers: Vec::new(),
            })
        }
    };

    // Cascade framing spans the FULL cross-kind blast radius (§10 ruling 1: the
    // preview must surface every object a cascade would also close): the target
    // plus every reachable work item. For kinds with no cascade edge the closure
    // is `[target]`, so alt/parameter previews are unchanged. Each item's own
    // row + its identity legs → object_rows (identity legs never overlap across
    // items — they key on the item's own id); dependents → per_table, counted
    // DISTINCT across the closure so a value keyed by both a child entity and a
    // child parameter is counted ONCE, matching the commit path's live-guarded
    // rowcount (D5) exactly.
    let closure = cascade_closure(conn, kind, target.id)?;
    let mut object_rows = 0usize;
    for (k, id) in &closure {
        let item_legs = object_legs(*k).expect("cascade-closure item kind has a leg set");
        object_rows += 1; // this object's own live row
        for leg in &item_legs.identity {
            object_rows += count_leg(conn, leg, *id)?;
        }
    }
    let per_table = preview_dependent_counts(conn, &closure)?;
    let dep_total: usize = per_table.iter().map(|t| t.rows).sum();
    let cascade = CascadeCounts {
        object_rows,
        total_rows: object_rows + dep_total,
        per_table,
    };

    // Blocker framing: the IMMEDIATE dependents of the target plus the immediate
    // containers (one level — what a cascade:false RESTRICT would report).
    let mut blockers = collect_blockers(conn, &legs, target.id)?;
    blockers.extend(collect_container_blockers(conn, kind, target.id)?);

    Ok(ObjectDeletePreview {
        key_index,
        kind,
        found: true,
        cascade,
        blockers,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const KINDS: [ObjectKind; 5] = [
        ObjectKind::Entity,
        ObjectKind::Parameter,
        ObjectKind::Alternative,
        ObjectKind::Class,
        ObjectKind::Scenario,
    ];

    fn binds(sql: &str) -> usize {
        sql.matches('?').count()
    }

    /// The non-blocking dependent legs, exactly: the metadata links and the
    /// presentation an object carries (editor R7). The direction rule's
    /// parameter leg blocks (owner, Q2); its class leg does not.
    #[test]
    fn only_links_and_presentation_do_not_block() {
        let mut open: Vec<(ObjectKind, &'static str, &'static str)> = Vec::new();
        for kind in KINDS {
            let set = object_legs(kind).unwrap();
            for l in set.dependents.iter().filter(|l| !l.blocks()) {
                open.push((kind, l.table, l.key_column()));
            }
        }
        let mut want = vec![
            (ObjectKind::Entity, "entity_location", "entity_id"),
            (ObjectKind::Entity, "entity_layout", "entity_id"),
            (
                ObjectKind::Class,
                "entity_class_display_mode",
                "entity_class_id",
            ),
            (ObjectKind::Class, "direction_rule", "entity_class_id"),
        ];
        for kind in KINDS {
            want.push((kind, "object_metadata_link", "object_id"));
        }
        for kind in [
            ObjectKind::Entity,
            ObjectKind::Parameter,
            ObjectKind::Alternative,
        ] {
            let col = match kind {
                ObjectKind::Entity => "entity_id",
                ObjectKind::Parameter => "parameter_definition_id",
                _ => "alternative_id",
            };
            want.push((kind, "value_metadata_link", col));
        }
        fn key(
            x: &(ObjectKind, &'static str, &'static str),
        ) -> (&'static str, &'static str, &'static str) {
            (x.0.tag(), x.1, x.2)
        }
        open.sort_by_key(key);
        want.sort_by_key(key);
        assert_eq!(open, want);
        let pd = object_legs(ObjectKind::Parameter).unwrap();
        let rule = pd
            .dependents
            .iter()
            .find(|l| l.table == "direction_rule")
            .unwrap();
        assert!(rule.blocks());
    }

    /// Every leg and cascade edge renders in the per-id form with exactly
    /// one bind, in the bound-list set form with exactly one bind and in the
    /// table set form with none, and every form
    /// is valid SQL against the schema.
    #[test]
    fn every_leg_renders_both_forms_with_one_bind() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("t.duckdb");
        crate::schema_init::init_schema(&db).unwrap();
        let conn = Connection::open(&db).unwrap();
        conn.execute_batch("CREATE TEMP TABLE ids (id BIGINT)")
            .unwrap();
        let mut legs = 0;
        for kind in KINDS {
            let set = object_legs(kind).expect("every kind has a leg set");
            for leg in set
                .identity
                .iter()
                .chain(&set.dependents)
                .chain(&set.erase_extra)
            {
                legs += 1;
                let one = leg.key.render(IdSet::One);
                let list = leg.key.render(IdSet::List);
                let table = leg.key.render(IdSet::Table("ids"));
                assert_eq!(binds(&one), 1, "{}: {one}", leg.table);
                assert_eq!(binds(&list), 1, "{}: {list}", leg.table);
                assert_eq!(binds(&table), 0, "{}: {table}", leg.table);
                for (sql, n) in [(&one, 1), (&list, 1), (&table, 0)] {
                    let q = format!("SELECT count(*) FROM {} WHERE {sql}", leg.table);
                    let mut stmt = conn.prepare(&q).unwrap_or_else(|e| panic!("{q}: {e}"));
                    let c: i64 = match n {
                        0 => stmt.query_row([], |r| r.get(0)),
                        _ if sql.contains("unnest") => stmt
                            .query_row([duckdb::types::Value::List(vec![1i64.into()])], |r| {
                                r.get(0)
                            }),
                        _ => stmt.query_row([1i64], |r| r.get(0)),
                    }
                    .unwrap_or_else(|e| panic!("{q}: {e}"));
                    assert_eq!(c, 0);
                }
            }
            for edge in cascade_edges(kind) {
                assert_eq!(binds(&edge.select_ids(IdSet::One)), 1);
                assert_eq!(binds(&edge.select_ids(IdSet::Table("ids"))), 0);
                conn.prepare(&edge.select_ids(IdSet::Table("ids"))).unwrap();
            }
        }
        assert!(legs >= 42, "{legs} legs");
        // The per-id forms are the predicates the object delete has always
        // run (indirect and filtered legs included).
        let pd = object_legs(ObjectKind::Parameter).unwrap();
        let ptd = pd
            .identity
            .iter()
            .find(|l| l.table == "parameter_type_dimension")
            .unwrap();
        assert_eq!(
            ptd.key.render(IdSet::One),
            "parameter_type_id IN (SELECT id FROM parameter_type WHERE parameter_definition_id = ?)"
        );
        let ann = pd
            .dependents
            .iter()
            .find(|l| l.table == "semantic_annotation")
            .unwrap();
        assert_eq!(
            ann.key.render(IdSet::One),
            "object_id = ? AND object_type = 'parameter_definition'"
        );
        assert_eq!(
            ann.key.render(IdSet::Table("s")),
            "object_id IN (SELECT id FROM s) AND object_type = 'parameter_definition'"
        );
    }
}
