//! The template IR object model:
//! YAML 1.2 authoring surface over a JSON-compatible object model, parsed here
//! into plain serde structs, plus the pure load-time validation and the
//! normalized-object-model content hash.
//!
//! ## Serialization choices
//! - Parser/emitter: **`serde_norway`** (the maintained `serde_yaml` fork).
//!   Chosen because its plain-scalar resolution follows the **YAML 1.2 core
//!   schema in every context**: only `true`/`false` resolve as booleans, so
//!   `yes`/`no`/`on`/`off` stay strings even under `deserialize_any` (untagged
//!   enums like [`Lit`]) — the Norway problem is closed
//!   at the parser. The alternative `serde-saphyr` 1.3.0 was spike-tested and
//!   **rejected**: its `deserialize_any` resolves `yes`/`no`/`on`/`off`/`y`/`n`
//!   as YAML 1.1 booleans, which reopens exactly that footgun.
//! - Strict typing: every struct below uses
//!   `deny_unknown_fields`, so a typo'd key fails at parse, before any write.
//!   One deliberate deviation: `serde_norway` **coerces** a YAML integer into
//!   a `String` field (`template_version: 69` loads as `"69"` rather than
//!   erroring). This *unifies* the `69` vs `"69"` type-flap instead of
//!   rejecting it — both spellings load identically — so the two spellings
//!   cannot silently diverge.
//! - JSON input: JSON is a YAML 1.2
//!   subset, so [`parse_str`] handles both through the single YAML parser.
//! - Emission: `serde_norway::to_string` quotes any scalar its own parser
//!   would not read back as a string (`'69'`, `'true'`, `'1.5'`); it leaves
//!   `yes` unquoted because under YAML 1.2 that IS a string. Round-trips
//!   through this loader are exact; a third-party YAML **1.1** consumer would
//!   misread an unquoted `yes` — a documented caveat, not a loader bug.
//!
//! ## Normalization
//! [`normalized_model`] produces the canonical JSON object the content hash is
//! minted over and the round-trip comparator compares. It is *semantic*:
//! anchors are already gone (parse-time), map keys are emitted through
//! `serde_json`'s sorted map, sibling lists whose order carries no meaning
//! (classes, parameters, units, sets, type members…) are sorted by folded
//! name/key, value-list members keep their order (ordinal is semantic), and
//! literals are unified under their declared kind (`1` and `1.0` normalize
//! identically under `kind: float`). Fields with no persisted store carrier —
//! the identity block's `description`/`engine_schema`/`role`, unit registry
//! extras, and the whole `migrations:` block (chain
//! transport, not vocabulary state) — are **excluded**, so the hash is stable
//! across chain-history edits and `template export` can reproduce it from the
//! database alone.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::marker::PhantomData;
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::encoding::canonical_value_f64;
use crate::encoding::content_hash as xxh3_hash;
use crate::error::DbError;
use crate::types::{fold, ScalarValue};

/// A duplicate-rejecting string-keyed map (review item: YAML mappings
/// deserialized into a plain `BTreeMap` silently last-win on duplicate keys —
/// an authoring footgun for `when:` branches, migration-step maps, and unit
/// registry extras). The visitor errors, NAMING the duplicated key. Order is
/// canonical (BTreeMap) as everywhere else in the normalized model.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct UniqueMap<V>(pub BTreeMap<String, V>);

impl<V> UniqueMap<V> {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl<V> std::ops::Deref for UniqueMap<V> {
    type Target = BTreeMap<String, V>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<V> std::ops::DerefMut for UniqueMap<V> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl<V: Serialize> Serialize for UniqueMap<V> {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(s)
    }
}

impl<'de, V: Deserialize<'de>> Deserialize<'de> for UniqueMap<V> {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Vis<V>(PhantomData<V>);
        impl<'de, V: Deserialize<'de>> serde::de::Visitor<'de> for Vis<V> {
            type Value = UniqueMap<V>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a mapping with unique keys")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut m: A,
            ) -> Result<Self::Value, A::Error> {
                use serde::de::Error;
                let mut out = BTreeMap::new();
                while let Some(k) = m.next_key::<String>()? {
                    let v = m.next_value::<V>()?;
                    if out.insert(k.clone(), v).is_some() {
                        return Err(A::Error::custom(format!(
                            "duplicate key {k:?} (each key may appear once)"
                        )));
                    }
                }
                Ok(UniqueMap(out))
            }
        }
        d.deserialize_map(Vis(PhantomData))
    }
}

/// Scalar `value_kind` tags legal in a `types:` member (the store's
/// `parameter_type.value_kind` vocabulary minus `indexed`, `api.rs`
/// `KNOWN_TAGS`).
pub const SCALAR_KINDS: [&str; 6] = ["float", "int", "bool", "string", "date_time", "duration"];

/// Scalar kinds a v1 template may use for *literals* (defaults, value-list
/// members). `date_time`/`duration` literals have no IR literal syntax yet
/// (would need an ISO-8601 grammar) — a loud load-time error, flagged in the
/// phase report; no acceptance source needs them (FlexTool/INES literals are
/// floats and strings).
pub const LITERAL_KINDS: [&str; 4] = ["float", "int", "bool", "string"];

/// Index-dimension kinds.
pub const DIM_KINDS: [&str; 5] = ["datetime", "period", "label", "integer", "time_pattern"];

/// The store's name hygiene floor (was the `#2373` charset CHECK): classes,
/// entities, parameters. Delegates to the canonical predicate in
/// [`crate::types::charset_ok`] so the writer's name rule cannot drift.
fn name_charset_ok(s: &str) -> bool {
    crate::types::charset_ok(s)
}

fn default_true() -> bool {
    true
}

fn is_plain(r: &crate::types::ClassRole) -> bool {
    *r == crate::types::ClassRole::Plain
}

// ---------------------------------------------------------------------------
// Object model (template_ir_plan §2.2)
// ---------------------------------------------------------------------------

/// One template document. Top-level keys are all optional except
/// `template` and `classes`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Template {
    pub template: Identity,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub units: Vec<Unit>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub value_lists: Vec<ValueList>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parameter_groups: Vec<ParameterGroup>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub class_sets: Vec<ClassSet>,
    pub classes: Vec<Class>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audit_rules: Option<AuditRules>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed: Option<Seed>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub migrations: Vec<Migration>,
}

/// The identity block. `version` is a string by design (stored as a
/// string; `69` coerces to `"69"` — see the module docs).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Identity {
    pub name: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Engine-schema compatibility note. Carried, compared against the
    /// DB's `schema_version` at apply (warning on mismatch, never a block).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine_schema: Option<String>,
    /// `input` | `results`. No store carrier — excluded from the
    /// normalized model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
}

/// A unit declaration: name + quantity-kind IRI + description are what
/// the store persists (`units_of_measure`). Any *other* key is registry
/// authoring/audit metadata — tolerated, surfaced as a load warning, and
/// dropped.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Unit {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantity_kind: Option<String>,
    #[serde(flatten, skip_serializing_if = "UniqueMap::is_empty", default)]
    pub registry_extras: UniqueMap<Value>,
}

/// A value list: named, ordered, typed members. Member order IS the
/// ordinal (1-based) — semantic, kept by normalization.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ValueList {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub members: Vec<ListMember>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListMember {
    pub value: Lit,
    /// Optional explicit kind; inferred from the literal when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// A presentation group: persisted inside the Decision-7 `presentation`
/// metadata document, zero schema change.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParameterGroup {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub color: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<i64>,
}

/// A class-set (Decision 5): a named closed union of classes, usable as a
/// dimension type. Members may be N-D classes of any shape (finding 1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClassSet {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    pub members: Vec<String>,
}

/// An entity class, 0-D (no `dimensions`) or N-D.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Class {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Resolution semantics (`entity_class.active_by_default`); FlexTool
    /// fidelity: false on node/unit/connection only.
    #[serde(default = "default_true")]
    pub active_by_default: bool,
    /// Completeness marker (`audit_required_class_empty`).
    #[serde(default)]
    pub required: bool,
    /// The class's role (`plain` when absent): `group` (0-D; its entities
    /// are groups), `requires` or `excludes` (2-D; links), `membership` or
    /// `membership_param` (2 or more dimensions, dimension 1 a class this
    /// template declares with `role: group`; `membership` declares no
    /// parameters).
    /// The template owns it for the classes it declares.
    #[serde(default, skip_serializing_if = "is_plain")]
    pub role: crate::types::ClassRole,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_order: Option<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dimensions: Vec<DimRef>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parameters: Vec<Parameter>,
    /// The class's relevance rules (specs/membership_roles §5, §9): each an
    /// AND-ed rule over `positions` whose `within` sources are OR'ed. The
    /// sources must be classes this template declares. The template owns
    /// the rules of the classes it declares: an apply sets each declared
    /// class's rules to exactly these.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub relevance: Vec<RelevanceRule>,
    /// The class's colours in the display mode `default` (`colors:`).
    /// Absent = no opinion: an apply leaves the class's colours alone. Present
    /// = exactly these: a colour left out of the map is cleared, so
    /// `colors: {}` removes them. A null (a bare `colors:` included) is
    /// refused. Normalized to `#rrggbb` on load.
    #[serde(
        default,
        deserialize_with = "de_colors",
        skip_serializing_if = "Option::is_none"
    )]
    pub colors: Option<ClassColors>,
    /// The class's arc direction rule (`direction:`). Absent = no opinion;
    /// present = exactly this rule; `direction: {default: none}` drops it.
    /// A null (a bare `direction:` included) is refused.
    #[serde(
        default,
        deserialize_with = "de_direction",
        skip_serializing_if = "Option::is_none"
    )]
    pub direction: Option<DirectionDecl>,
    /// How a graph draws the class's entities in the display mode
    /// `default` (`shape:`): a word of [`crate::types::CLASS_SHAPES`] in any
    /// case, normalized to lower case on load. Absent = no opinion; present
    /// = exactly this; `shape: none` removes it. A null (a bare `shape:`
    /// included) is refused.
    #[serde(
        default,
        deserialize_with = "de_shape",
        skip_serializing_if = "Option::is_none"
    )]
    pub shape: Option<String>,
    /// How large a graph draws them (`size:`): a word of
    /// [`crate::types::CLASS_SIZES`], with the rules of `shape`
    /// (`size: none` removes it).
    #[serde(
        default,
        deserialize_with = "de_size",
        skip_serializing_if = "Option::is_none"
    )]
    pub size: Option<String>,
    /// Whether a graph marks them with a badge (`badge:`): a word of
    /// [`crate::types::CLASS_BADGES`], with the rules of `shape`
    /// (`badge: none` removes it).
    #[serde(
        default,
        deserialize_with = "de_badge",
        skip_serializing_if = "Option::is_none"
    )]
    pub badge: Option<String>,
}

/// The template word that removes a class's `shape`, `size` or `badge`
/// (reserved: never one of their words).
pub const REMOVE_WORD: &str = "none";

/// A present key's value. A null is refused, so it cannot be mistaken for
/// the absent "no opinion" key: `key: ~`, `key: null` and a bare `key:`
/// (an empty YAML scalar, which a struct would otherwise read as `{}`).
/// `remove` names the explicit removal for the message.
fn de_present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
    key: &str,
    remove: &str,
) -> Result<Option<T>, D::Error> {
    match Option::<T>::deserialize(d)? {
        Some(v) => Ok(Some(v)),
        None => Err(serde::de::Error::custom(format!(
            "{key}: null is not allowed; use {remove} to remove"
        ))),
    }
}

fn de_colors<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<ClassColors>, D::Error> {
    de_present(d, "colors", "{}")
}

fn de_direction<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<DirectionDecl>, D::Error> {
    de_present(d, "direction", "{default: none}")
}

fn de_shape<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    de_present(d, "shape", REMOVE_WORD)
}

fn de_size<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    de_present(d, "size", REMOVE_WORD)
}

fn de_badge<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    de_present(d, "badge", REMOVE_WORD)
}

/// The `shape`, `size` and `badge` keys of a class: (key, value, the word
/// list).
pub(crate) fn class_words(
    c: &Class,
) -> [(&'static str, &Option<String>, &'static [&'static str]); 3] {
    [
        ("shape", &c.shape, crate::types::CLASS_SHAPES),
        ("size", &c.size, crate::types::CLASS_SIZES),
        ("badge", &c.badge, crate::types::CLASS_BADGES),
    ]
}

/// The value a declared `shape` / `size` / `badge` asks for: `None` for the removal
/// `none`, else the word in its stored form (as written when it is not a
/// word of `words`; `validate` refuses that).
pub(crate) fn wanted_word(v: &str, words: &[&'static str]) -> Option<String> {
    if crate::types::fold(v) == REMOVE_WORD {
        None
    } else {
        Some(
            crate::class_display::canonical_word(words, v)
                .map_or_else(|| v.to_string(), str::to_string),
        )
    }
}

/// A class's colours in the display mode `default`: `text`
/// (`font_color`), `fill` (`background_color`) and `outline`
/// (`outline_color`), each `RRGGBB` or `#RRGGBB`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClassColors {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fill: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outline: Option<String>,
}

/// A class's arc direction rule in a template: the `default` direction and
/// the directions mapped to `values` of `parameter` (a parameter the
/// template declares on the class, or with `dimension: k` on the class at
/// dimension k); no parameter = a fixed direction.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DirectionDecl {
    pub default: crate::types::Direction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parameter: Option<String>,
    /// The dimension (1-based) whose class owns `parameter`; absent = the
    /// class's own parameter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dimension: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub values: Vec<DirectionValue>,
}

/// One mapped value of a [`DirectionDecl`]: a string, bool or int literal.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DirectionValue {
    pub value: Lit,
    pub direction: crate::types::Direction,
}

impl DirectionDecl {
    /// The rule as the write path takes it (a float literal stays a float,
    /// for the shape check to refuse).
    pub fn to_class_direction(&self) -> crate::types::ClassDirection {
        crate::types::ClassDirection {
            default: self.default,
            parameter: self.parameter.clone(),
            parameter_dimension: self.dimension,
            values: self
                .values
                .iter()
                .map(|v| {
                    let sv = match &v.value {
                        Lit::Bool(b) => ScalarValue::Bool(*b),
                        Lit::Int(i) => ScalarValue::Int(*i),
                        Lit::Float(f) => ScalarValue::Float(*f),
                        Lit::Str(s) => ScalarValue::Str(s.clone()),
                    };
                    (sv, v.direction)
                })
                .collect(),
        }
    }
}

/// One relevance rule of a class (`relevance:`): the entity's elements at
/// `positions` must be the elements at the positions of some source of
/// `within` in some current entity of the source's class.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RelevanceRule {
    pub positions: Vec<u32>,
    pub within: Vec<crate::types::RelevanceSource>,
}

/// A dimension referent: a bare name ALWAYS resolves as a class; a
/// class-set is always explicit `{class_set: name}` (shadowing rule).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum DimRef {
    Class(String),
    Set { class_set: String },
}

impl DimRef {
    pub fn referent_name(&self) -> &str {
        match self {
            DimRef::Class(n) => n,
            DimRef::Set { class_set } => class_set,
        }
    }
    pub fn is_set(&self) -> bool {
        matches!(self, DimRef::Set { .. })
    }
}

/// A parameter definition. `types` MAY be omitted with `value_list`
/// or with neither (loads typeless, materializes on
/// first write).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Parameter {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub types: Option<Vec<TypeDecl>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_list: Option<String>,
    /// Three-state default declaration: field
    /// ABSENT = no opinion (the database keeps whatever default it has —
    /// omission never destroys); explicit `default: null` (or `~`, or JSON
    /// null) = a CLEAR instruction; a value = set. The absent-vs-null
    /// distinction is carried by [`DefaultSpec`]'s field-presence-aware serde
    /// (deserialize_with fires only when the key is present — pinned by a
    /// parse test, since this is exactly where deserializers conflate).
    #[serde(
        default,
        deserialize_with = "de_default_spec",
        skip_serializing_if = "DefaultSpec::is_unspecified"
    )]
    pub default: DefaultSpec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(default)]
    pub required: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_order: Option<i64>,
}

/// One member of the declared allowed-type set: a scalar kind, or
/// `indexed` with explicitly named-and-kinded dims. `rank` is never written —
/// derived as `dims.len()`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TypeDecl {
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dims: Option<Vec<DimSpec>>,
}

impl TypeDecl {
    /// The (value_kind tag, folded (name, kind) vector) the write path matches
    /// and distinguishes on.
    /// Folding is the crate-wide name [`fold`] (engine rule 8), the same
    /// fold the write path's matcher applies, so the two agree exactly.
    pub fn match_key(&self) -> (String, Vec<(String, String)>) {
        (
            self.kind.clone(),
            self.dims
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .map(|d| (fold(&d.name), d.kind.clone()))
                .collect(),
        )
    }

    /// Human-readable one-liner for plans/errors.
    pub fn describe(&self) -> String {
        match self.dims.as_deref() {
            None | Some([]) => format!("{} rank 0", self.kind),
            Some(dims) => {
                let d: Vec<String> = dims
                    .iter()
                    .map(|d| format!("{}: {}", d.name, d.kind))
                    .collect();
                format!("indexed rank {} ({})", dims.len(), d.join(", "))
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DimSpec {
    pub name: String,
    pub kind: String,
}

/// A typed default literal, e.g. `{kind: float, value: 1.0}`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DefaultValue {
    pub kind: String,
    pub value: Lit,
}

/// The three-state default declaration.
///
/// - `Unspecified` — the `default:` key is ABSENT: no opinion; a reconcile
///   leaves whatever default the database holds (omission never destroys).
/// - `Clear` — the explicit `default: null` spelling: a clear INSTRUCTION.
///   Instructions are not state: `Clear` does NOT appear in the normalized
///   object model (a template carrying `default: null` and one omitting the
///   field hash identically — after the clear applies, both describe the
///   same converged database), and `template export` never emits it (an
///   absent default exports as an absent field).
/// - `Value(v)` — set the default to `v`.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum DefaultSpec {
    #[default]
    Unspecified,
    Clear,
    Value(DefaultValue),
}

impl DefaultSpec {
    pub fn is_unspecified(&self) -> bool {
        matches!(self, DefaultSpec::Unspecified)
    }

    /// The declared value, if any (most call sites only care about `Value`).
    pub fn value(&self) -> Option<&DefaultValue> {
        match self {
            DefaultSpec::Value(v) => Some(v),
            _ => None,
        }
    }
}

/// Field-presence-aware deserialization: serde invokes `deserialize_with`
/// ONLY when the key is present, so a present-but-null value lands here as
/// `Option::None` → [`DefaultSpec::Clear`], while an absent key never reaches
/// this function and stays [`DefaultSpec::Unspecified`] via `serde(default)`.
/// (Verified against serde_norway for `null`, `~`, and JSON `null` — see the
/// IR parse tests.)
fn de_default_spec<'de, D: serde::Deserializer<'de>>(d: D) -> Result<DefaultSpec, D::Error> {
    Ok(match Option::<DefaultValue>::deserialize(d)? {
        None => DefaultSpec::Clear,
        Some(v) => DefaultSpec::Value(v),
    })
}

impl Serialize for DefaultSpec {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            // Skipped by skip_serializing_if; a unit fallback keeps the impl
            // total for any direct use.
            DefaultSpec::Unspecified => s.serialize_unit(),
            DefaultSpec::Clear => s.serialize_none(),
            DefaultSpec::Value(v) => v.serialize(s),
        }
    }
}

/// A scalar literal as parsed. Variant order matters for serde's untagged
/// resolution: bool, then int, then float, then string — under the YAML 1.2
/// core schema `yes` reaches `Str` (verified; see module docs).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Lit {
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
}

impl Lit {
    /// The kind this literal infers when none is declared.
    pub fn inferred_kind(&self) -> &'static str {
        match self {
            Lit::Bool(_) => "bool",
            Lit::Int(_) => "int",
            Lit::Float(_) => "float",
            Lit::Str(_) => "string",
        }
    }

    /// Resolve against a declared kind (int coerces to float; everything else
    /// must match exactly). Returns the typed [`ScalarValue`] the write path
    /// consumes, or an error string.
    pub fn resolve(&self, kind: &str) -> Result<ScalarValue, String> {
        match (kind, self) {
            // Every float the template produces is canonical (-0.0 -> +0.0).
            ("float", Lit::Float(f)) => Ok(ScalarValue::Float(canonical_value_f64(*f))),
            ("float", Lit::Int(i)) => Ok(ScalarValue::Float(canonical_value_f64(*i as f64))),
            ("int", Lit::Int(i)) => Ok(ScalarValue::Int(*i)),
            ("bool", Lit::Bool(b)) => Ok(ScalarValue::Bool(*b)),
            ("string", Lit::Str(s)) => Ok(ScalarValue::Str(s.clone())),
            (k, l) => Err(format!(
                "literal {l:?} does not instantiate declared kind {k:?} \
                 (quote string literals; YAML 1.2 resolves unquoted yes/no as strings already)"
            )),
        }
    }
}

/// Explicit conditional-requirement rules: carried as data,
/// client-enforced in v1, persisted as a JSON document under the reserved
/// `audit_rules` metadata key.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuditRules {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditional_requirements: Vec<ConditionalRequirement>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConditionalRequirement {
    pub class: String,
    /// A value-list parameter on the class whose value selects the branch.
    pub selector: String,
    /// method value -> required parameters (key order canonical; duplicate
    /// branch keys are a parse error, [`UniqueMap`]).
    pub when: UniqueMap<WhenClause>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WhenClause {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub require: Vec<String>,
}

/// Vocabulary-completing seed scaffolding: entities ONLY (group members are
/// seed entities of membership classes). Bounded by intent — model
/// content never belongs here (a review rule, not a mechanism).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Seed {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub entities: Vec<SeedEntity>,
}

/// A seed entity. 0-D: `name` required. N-D: `elements` (entity names in
/// declared-dimension order) required; `name` optional (defaults to the
/// elements joined with `__`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SeedEntity {
    pub class: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elements: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

impl SeedEntity {
    /// The effective entity name: explicit, else the joined element tuple.
    pub fn effective_name(&self) -> String {
        match (&self.name, &self.elements) {
            (Some(n), _) => n.clone(),
            (None, Some(els)) => els.join("__"),
            (None, None) => String::new(),
        }
    }
}

/// One migration span: identity-changing steps between two template
/// versions, applied in `steps` order. `steps` MAY be empty: an empty
/// span declares the transition reconcile-only — the runner stamps the
/// version and moves on.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Migration {
    pub from: String,
    pub to: String,
    pub steps: Vec<MigrationStep>,
}

/// Rename-collision policy: what `rename_parameter`
/// does when the TARGET name already exists.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnCollision {
    /// Refuse (the default): a pre-existing target is an authoring error
    /// unless the chain explicitly says otherwise.
    #[default]
    Error,
    /// Drop the STALE SOURCE instead of renaming — a versioned close-out
    /// through the object-delete cascade. For the case where a partial
    /// prior migration or a template re-apply left both names live, and the
    /// target is the survivor.
    DropSource,
}

/// What `rename_parameter` + `map_values` does with current values that match
/// NO translation key.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnmappedValues {
    /// Leave them in place (the default — omission never destroys).
    #[default]
    Keep,
    /// Close them out (versioned, retention honored) so the entity falls to
    /// the definition's default.
    Drop,
    /// Refuse the step while any unmapped current value exists.
    Error,
}

/// Absent-SOURCE policy for the rename/merge step family. Under the one-final-reconcile
/// execution model, a reconcile-only version's adds never materialize
/// mid-chain, and an end-stamped upstream chain (one that stamps its
/// version once, at the very end) leaves partially-applied field
/// databases — so a per-version ladder's step may name a source a given
/// entrant never had, or already migrated. The default TOLERATES that
/// (note + no-op, never silent; `rename_list_member` still rewrites stray
/// stored values); `missing_source: error` is the step-level opt-out back
/// into strictness for authors who know the source must exist.
///
/// Scope: the policy governs exactly the tolerance paths — an absent rename
/// source, an absent list/member on `rename_list_member`, an absent source
/// list with a live target on `rename_value_list`, and the neither-exists
/// case of the merges. The merges' source-absent-AND-target-live case
/// ("already merged") predates the policy and stays a note under either
/// setting; a `rename_value_list` with BOTH sides absent stays a hard error
/// under either setting (that is an authoring mistake, not chain reality).
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MissingSource {
    /// Note + no-op (the default): the construct never materialized
    /// mid-chain or the step is already applied; the final reconcile owns
    /// the end state.
    #[default]
    Tolerate,
    /// Refuse the step while the source is absent.
    Error,
}

impl MissingSource {
    fn is_default(&self) -> bool {
        *self == MissingSource::Tolerate
    }
}

impl OnCollision {
    fn is_default(&self) -> bool {
        *self == OnCollision::Error
    }
}

impl UnmappedValues {
    fn is_default(&self) -> bool {
        *self == UnmappedValues::Keep
    }
}

/// The closed vocabulary of declarative migration steps (rename / merge /
/// drop hints) plus the `run:` escape hatch to a registered program.
/// Serialized as a ONE-KEY MAP per step (`- rename_class: {from, to}` /
/// `- run: prog`), the authoring syntax. Hand-written serde impls below: the serde_yaml-0.9
/// family represents derived enums as YAML `!tags`, which is not the decided
/// authoring surface.
///
/// **Drops.** Omission still never destroys; migration steps may
/// destroy EXPLICITLY. Drops are versioned CLOSE-OUTS, never physical
/// erasure, and execute through the one object-delete cascade.
/// The
/// plan output shows the blast radius before apply (delete preview).
#[derive(Clone, Debug, PartialEq)]
pub enum MigrationStep {
    /// Rename a class. `missing_source` (default tolerate) as on
    /// `RenameParameter`: an absent source is a note and a no-op (the
    /// rename already applied, or the class never materialized).
    RenameClass {
        from: String,
        to: String,
        missing_source: MissingSource,
    },
    /// Rename a definition within its class. v2 extensions: `on_collision`,
    /// and `map_values` (an old→new stored-string translation table, with `unmapped_values`
    /// policy for strings outside the table).
    RenameParameter {
        class: String,
        from: String,
        to: String,
        on_collision: OnCollision,
        map_values: Option<UniqueMap<String>>,
        unmapped_values: UnmappedValues,
        missing_source: MissingSource,
    },
    RenameValueList {
        from: String,
        to: String,
        missing_source: MissingSource,
    },
    /// Renames a (string) list member and, with `rewrite_values` (DEFAULT ON:
    /// the rewrite IS the hint's semantics; a rename without it strands the
    /// stored strings), rewrites matching current scalar
    /// values and defaults of definitions bound to the list (mechanical,
    /// value-list-scoped, through the history protocol).
    RenameListMember {
        list: String,
        from: String,
        to: String,
        rewrite_values: bool,
        missing_source: MissingSource,
    },
    /// Re-home a definition between classes. v1 guard: legal only while the
    /// definition holds no current values (the "carry 1:1" case is deferred
    /// for now).
    MoveParameter {
        name: String,
        from_class: String,
        to_class: String,
    },
    /// Merge `from` into `to` WITHIN one class. Target absent ⇒ a
    /// plain rename (create-by-rename — chains run before the final
    /// reconcile, so a template-introduced target may not exist yet). Target
    /// present ⇒ copy current SCALAR values fill-if-absent per (entity,
    /// alternative), then close the source through the object-delete cascade.
    MergeParameter {
        class: String,
        from: String,
        to: String,
        missing_source: MissingSource,
    },
    /// Make string member `from` become
    /// `to`. Target member present ⇒ rewrite stored values/defaults and
    /// close the `from` member; absent ⇒ rename the member (rewrite always
    /// on — the rewrite is the merge).
    MergeListMember {
        list: String,
        from: String,
        to: String,
        missing_source: MissingSource,
    },
    /// Explicit versioned close-out of a definition + its values
    /// (object-delete Parameter cascade). Target absent ⇒ no-op with a note
    /// (close-out intent already satisfied).
    DropParameter { class: String, parameter: String },
    /// Explicit versioned close-out of a class + its entities,
    /// definitions, values, and dependent dimension classes (object-delete
    /// Class cascade, cross-kind closure).
    DropClass { class: String },
    /// Close out an ORPHAN value list (+ its member rows). Refuses
    /// while any current definition binds it — there is no cascade here to
    /// share, and dropping a bound list would strand the binding (drop the
    /// definitions first, or rebind them via reconcile).
    DropValueList { list: String },
    /// Close out one string list member. While current values or
    /// defaults still hold the string the step SKIPS, which PAUSES the chain
    /// (no step progress or version stamp is recorded; a re-apply retries) — a drop
    /// never strands data; rewrite first (`merge_list_member` /
    /// `rename_list_member`) or delete the values.
    DropListMember { list: String, value: String },
    /// A named tool-side program executed through the ordinary write
    /// API (`MigrationRegistry`). The IR records identity/ordering only.
    Run(String),
}

/// The serde mirror of [`MigrationStep`] (remote derive). The derived
/// externally-tagged representation IS the one-key map — under `serde_json`;
/// the serde_yaml-0.9 family would render it as a YAML `!tag`, so both impls
/// below detour through `serde_json::Value` (the object model is
/// JSON-compatible by design, D1). Deserialization goes through [`UniqueMap`]
/// first for the duplicate-key rejection and the one-key contract.
#[derive(Serialize, Deserialize)]
#[serde(
    remote = "MigrationStep",
    rename_all = "snake_case",
    deny_unknown_fields
)]
enum StepDef {
    RenameClass {
        from: String,
        to: String,
        #[serde(default, skip_serializing_if = "MissingSource::is_default")]
        missing_source: MissingSource,
    },
    RenameParameter {
        class: String,
        from: String,
        to: String,
        #[serde(default, skip_serializing_if = "OnCollision::is_default")]
        on_collision: OnCollision,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        map_values: Option<UniqueMap<String>>,
        #[serde(default, skip_serializing_if = "UnmappedValues::is_default")]
        unmapped_values: UnmappedValues,
        #[serde(default, skip_serializing_if = "MissingSource::is_default")]
        missing_source: MissingSource,
    },
    RenameValueList {
        from: String,
        to: String,
        #[serde(default, skip_serializing_if = "MissingSource::is_default")]
        missing_source: MissingSource,
    },
    RenameListMember {
        list: String,
        from: String,
        to: String,
        // D15 (jkiviluo, 2026-09-22): rewrite defaults ON; `rewrite_values:
        // false` is the explicit opt-out.
        #[serde(default = "default_true")]
        rewrite_values: bool,
        #[serde(default, skip_serializing_if = "MissingSource::is_default")]
        missing_source: MissingSource,
    },
    MoveParameter {
        name: String,
        from_class: String,
        to_class: String,
    },
    MergeParameter {
        class: String,
        from: String,
        to: String,
        #[serde(default, skip_serializing_if = "MissingSource::is_default")]
        missing_source: MissingSource,
    },
    MergeListMember {
        list: String,
        from: String,
        to: String,
        #[serde(default, skip_serializing_if = "MissingSource::is_default")]
        missing_source: MissingSource,
    },
    DropParameter {
        class: String,
        parameter: String,
    },
    DropClass {
        class: String,
    },
    DropValueList {
        list: String,
    },
    DropListMember {
        list: String,
        value: String,
    },
    Run(String),
}

impl Serialize for MigrationStep {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Helper<'a>(#[serde(with = "StepDef")] &'a MigrationStep);
        let v = serde_json::to_value(Helper(self)).map_err(serde::ser::Error::custom)?;
        v.serialize(s)
    }
}

/// A JSON-compatible value whose MAP layers reject duplicate keys during
/// deserialization, at every depth. `serde_json::Value` silently last-wins on
/// duplicates, so a step body detouring through it would
/// lose the UniqueMap guarantee for its fields and any nested map
/// (`map_values`). This carrier keeps the rejection all the way down.
struct StrictJson(Value);

impl<'de> Deserialize<'de> for StrictJson {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Vis;
        impl<'de> serde::de::Visitor<'de> for Vis {
            type Value = StrictJson;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON-compatible value (maps with unique keys)")
            }
            fn visit_bool<E>(self, v: bool) -> Result<StrictJson, E> {
                Ok(StrictJson(json!(v)))
            }
            fn visit_i64<E>(self, v: i64) -> Result<StrictJson, E> {
                Ok(StrictJson(json!(v)))
            }
            fn visit_u64<E>(self, v: u64) -> Result<StrictJson, E> {
                Ok(StrictJson(json!(v)))
            }
            fn visit_f64<E>(self, v: f64) -> Result<StrictJson, E> {
                Ok(StrictJson(json!(v)))
            }
            fn visit_str<E>(self, v: &str) -> Result<StrictJson, E> {
                Ok(StrictJson(json!(v)))
            }
            fn visit_unit<E>(self) -> Result<StrictJson, E> {
                Ok(StrictJson(Value::Null))
            }
            fn visit_none<E>(self) -> Result<StrictJson, E> {
                Ok(StrictJson(Value::Null))
            }
            fn visit_some<D2: serde::Deserializer<'de>>(
                self,
                d: D2,
            ) -> Result<StrictJson, D2::Error> {
                StrictJson::deserialize(d)
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<StrictJson, A::Error> {
                let mut out = Vec::new();
                while let Some(StrictJson(v)) = seq.next_element::<StrictJson>()? {
                    out.push(v);
                }
                Ok(StrictJson(Value::Array(out)))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut m: A,
            ) -> Result<StrictJson, A::Error> {
                use serde::de::Error;
                let mut out = Map::new();
                while let Some(k) = m.next_key::<String>()? {
                    let StrictJson(v) = m.next_value::<StrictJson>()?;
                    if out.insert(k.clone(), v).is_some() {
                        return Err(A::Error::custom(format!(
                            "duplicate key {k:?} (each key may appear once)"
                        )));
                    }
                }
                Ok(StrictJson(Value::Object(out)))
            }
        }
        d.deserialize_any(Vis)
    }
}

impl<'de> Deserialize<'de> for MigrationStep {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let m = UniqueMap::<StrictJson>::deserialize(d)?;
        if m.0.len() != 1 {
            return Err(D::Error::custom(format!(
                "a migration step is a ONE-key map (rename_class / rename_parameter / \
                 rename_value_list / rename_list_member / move_parameter / \
                 merge_parameter / merge_list_member / drop_parameter / drop_class / \
                 drop_value_list / drop_list_member / run), got {} keys",
                m.0.len()
            )));
        }
        let obj: Map<String, Value> = m.0.into_iter().map(|(k, StrictJson(v))| (k, v)).collect();
        StepDef::deserialize(Value::Object(obj)).map_err(D::Error::custom)
    }
}

impl MigrationStep {
    /// One-line rendering for plans and commit messages.
    pub fn describe(&self) -> String {
        match self {
            MigrationStep::RenameClass {
                from,
                to,
                missing_source,
            } => format!(
                "rename_class {from} -> {to}{}",
                if *missing_source == MissingSource::Error {
                    " (missing_source: error)"
                } else {
                    ""
                }
            ),
            MigrationStep::RenameParameter {
                class,
                from,
                to,
                on_collision,
                map_values,
                unmapped_values,
                missing_source,
            } => {
                let mut s = format!("rename_parameter {class}.{from} -> {to}");
                if *missing_source == MissingSource::Error {
                    s.push_str(" (missing_source: error)");
                }
                if *on_collision == OnCollision::DropSource {
                    s.push_str(" (on collision: drop stale source, cascade)");
                }
                if let Some(map) = map_values {
                    let pairs: Vec<String> =
                        map.iter().map(|(k, v)| format!("{k:?} -> {v:?}")).collect();
                    s.push_str(&format!(" translating values [{}]", pairs.join(", ")));
                    match unmapped_values {
                        UnmappedValues::Keep => {}
                        UnmappedValues::Drop => s.push_str(" (unmapped values dropped)"),
                        UnmappedValues::Error => s.push_str(" (unmapped values refuse)"),
                    }
                }
                s
            }
            MigrationStep::RenameValueList { from, to, missing_source } => format!(
                "rename_value_list {from} -> {to}{}",
                if *missing_source == MissingSource::Error { " (missing_source: error)" } else { "" }
            ),
            MigrationStep::RenameListMember { list, from, to, rewrite_values, missing_source } => format!(
                "rename_list_member {list}: {from:?} -> {to:?}{}{}",
                if *rewrite_values {
                    " (rewriting stored values)"
                } else {
                    " (NOT rewriting stored values — explicit opt-out)"
                },
                if *missing_source == MissingSource::Error { " (missing_source: error)" } else { "" }
            ),
            MigrationStep::MoveParameter { name, from_class, to_class } => {
                format!("move_parameter {from_class}.{name} -> {to_class}.{name}")
            }
            MigrationStep::MergeParameter { class, from, to, missing_source } => format!(
                "merge_parameter {class}.{from} -> {class}.{to} (fill-if-absent, then close source){}",
                if *missing_source == MissingSource::Error { " (missing_source: error)" } else { "" }
            ),
            MigrationStep::MergeListMember { list, from, to, missing_source } => format!(
                "merge_list_member {list}: {from:?} -> {to:?} (rewriting stored values){}",
                if *missing_source == MissingSource::Error { " (missing_source: error)" } else { "" }
            ),
            MigrationStep::DropParameter { class, parameter } => {
                format!("drop_parameter {class}.{parameter} (versioned close-out, cascade)")
            }
            MigrationStep::DropClass { class } => {
                format!("drop_class {class} (versioned close-out, cascade)")
            }
            MigrationStep::DropValueList { list } => {
                format!("drop_value_list {list} (orphan lists only)")
            }
            MigrationStep::DropListMember { list, value } => {
                format!("drop_list_member {list}: {value:?} (skipped while values hold it)")
            }
            MigrationStep::Run(p) => format!("run {p} (imperative escape hatch)"),
        }
    }
}

// ---------------------------------------------------------------------------
// The text rule for names
// ---------------------------------------------------------------------------

/// `t` with every name in NFC (the text rule, `crate::text`): the template
/// name, unit, value-list, parameter-group, class-set, class and parameter
/// names, every reference to them (dimensions, set members, bindings, audit
/// rules, seed entities, migration steps), and seed entity
/// names and elements. Data text stays as written: list members, defaults,
/// audit-rule branch values, `map_values`, the member values of member
/// steps, descriptions, versions and `run:` program names. The dimension
/// names of type declarations are names ([`nfc_dim_names`]). Parsing applies it, and so do
/// [`super::plan`], [`super::apply`] and [`normalized_model`] (hence
/// [`template_content_hash`]), so a template written with NFD names loads
/// and hashes as its NFC spelling. A class's colours take their stored
/// form (`#rrggbb`) here too, so `FFE0B0` hashes like `#ffe0b0`.
///
/// Apply `n` (an NFC normalizer) to every dimension name of `types`: they
/// are names (stored in `parameter_type_dimension`, matched against a
/// batch's NFC column names), so every declaration path (the template
/// loader, the structural `CreateParameter`, `ensure_parameter`)
/// stores them in NFC.
pub(crate) fn nfc_dim_names(types: &mut [TypeDecl], mut n: impl FnMut(&mut String)) {
    for d in types.iter_mut().flat_map(|t| t.dims.iter_mut().flatten()) {
        n(&mut d.name);
    }
}

pub(crate) fn nfc_names(t: &Template) -> Template {
    fn n(s: &mut String) {
        if let std::borrow::Cow::Owned(x) = crate::text::nfc(s) {
            *s = x;
        }
    }
    fn on(s: &mut Option<String>) {
        if let Some(s) = s {
            n(s);
        }
    }
    let mut t = t.clone();
    n(&mut t.template.name);
    t.units.iter_mut().for_each(|u| n(&mut u.name));
    t.value_lists.iter_mut().for_each(|l| n(&mut l.name));
    t.parameter_groups.iter_mut().for_each(|g| n(&mut g.name));
    for s in &mut t.class_sets {
        n(&mut s.name);
        s.members.iter_mut().for_each(n);
    }
    for c in &mut t.classes {
        n(&mut c.name);
        for d in &mut c.dimensions {
            match d {
                DimRef::Class(name) => n(name),
                DimRef::Set { class_set } => n(class_set),
            }
        }
        for r in &mut c.relevance {
            r.within.iter_mut().for_each(|w| n(&mut w.class));
        }
        if let Some(d) = &mut c.direction {
            on(&mut d.parameter);
        }
        if let Some(col) = &mut c.colors {
            // Colours take their stored form (`#rrggbb`), so spellings hash
            // alike; a malformed one stays as written for `validate`.
            for v in [&mut col.text, &mut col.fill, &mut col.outline]
                .into_iter()
                .flatten()
            {
                if let Some(canon) = crate::class_display::canonical_color(v) {
                    *v = canon;
                }
            }
        }
        // Shape, size and badge words (and `none`) in lower case, so
        // spellings hash alike; any other word stays as written for
        // `validate`.
        for (v, words) in [
            (&mut c.shape, crate::types::CLASS_SHAPES),
            (&mut c.size, crate::types::CLASS_SIZES),
            (&mut c.badge, crate::types::CLASS_BADGES),
        ] {
            if let Some(v) = v {
                *v = wanted_word(v, words).unwrap_or_else(|| REMOVE_WORD.to_string());
            }
        }
        for p in &mut c.parameters {
            n(&mut p.name);
            if let Some(types) = &mut p.types {
                nfc_dim_names(types, n);
            }
            on(&mut p.value_list);
            on(&mut p.unit);
            on(&mut p.group);
        }
    }
    if let Some(a) = &mut t.audit_rules {
        for r in &mut a.conditional_requirements {
            n(&mut r.class);
            n(&mut r.selector);
            for w in r.when.0.values_mut() {
                w.require.iter_mut().for_each(n);
            }
        }
    }
    if let Some(seed) = &mut t.seed {
        for e in &mut seed.entities {
            n(&mut e.class);
            on(&mut e.name);
            if let Some(els) = &mut e.elements {
                els.iter_mut().for_each(n);
            }
        }
    }
    for m in &mut t.migrations {
        for s in &mut m.steps {
            match s {
                MigrationStep::RenameClass { from, to, .. } => {
                    n(from);
                    n(to);
                }
                MigrationStep::RenameParameter {
                    class, from, to, ..
                }
                | MigrationStep::MergeParameter {
                    class, from, to, ..
                } => {
                    n(class);
                    n(from);
                    n(to);
                }
                MigrationStep::RenameValueList { from, to, .. } => {
                    n(from);
                    n(to);
                }
                // `from` / `to` / `value` are list members: data.
                MigrationStep::RenameListMember { list, .. }
                | MigrationStep::MergeListMember { list, .. }
                | MigrationStep::DropValueList { list }
                | MigrationStep::DropListMember { list, .. } => n(list),
                MigrationStep::MoveParameter {
                    name,
                    from_class,
                    to_class,
                } => {
                    n(name);
                    n(from_class);
                    n(to_class);
                }
                MigrationStep::DropParameter { class, parameter } => {
                    n(class);
                    n(parameter);
                }
                MigrationStep::DropClass { class } => n(class),
                MigrationStep::Run(_) => {}
            }
        }
    }
    empty_descriptions_absent(&mut t);
    t
}

/// The core's description rule (`text::stored_description`): a stored
/// description is never the empty string, so a template's `description:
/// ""` is no description. Applied with [`nfc_names`] (on parse, in plan and
/// apply, and in the content hash), so a template declaring `""` and a
/// database whose description was cleared compare equal and the reconcile
/// never revises one into the other.
fn empty_descriptions_absent(t: &mut Template) {
    fn d(s: &mut Option<String>) {
        if s.as_deref() == Some("") {
            *s = None;
        }
    }
    d(&mut t.template.description);
    t.units.iter_mut().for_each(|u| d(&mut u.description));
    for l in &mut t.value_lists {
        d(&mut l.description);
        l.members.iter_mut().for_each(|m| d(&mut m.description));
    }
    t.class_sets.iter_mut().for_each(|s| d(&mut s.description));
    for c in &mut t.classes {
        d(&mut c.description);
        c.parameters.iter_mut().for_each(|p| d(&mut p.description));
    }
    if let Some(seed) = &mut t.seed {
        seed.entities.iter_mut().for_each(|e| d(&mut e.description));
    }
}

// ---------------------------------------------------------------------------
// Parsing
// ---------------------------------------------------------------------------

/// Parse a template from YAML 1.2 text. JSON is a YAML subset, so JSON input
/// parses through the same call. Names come
/// back in NFC (`nfc_names`).
pub fn parse_str(text: &str) -> Result<Template, DbError> {
    check_yaml_shape(text)?;
    let t: Template = serde_norway::from_str(text).map_err(|e| {
        let msg = e.to_string();
        if msg.starts_with("seed") && msg.contains("unknown field `memberships`") {
            DbError::Api(format!(
                "template parse error: {SEED_MEMBERSHIPS_REMOVED} ({msg})"
            ))
        } else {
            DbError::Api(format!("template parse error: {msg}"))
        }
    })?;
    Ok(nfc_names(&t))
}

/// The refusal of a template that still has `seed.memberships`.
const SEED_MEMBERSHIPS_REMOVED: &str = "seed memberships were removed in 0.2.0: seed \
     entities of a membership-role class instead";

/// The largest template text [`parse_str`] accepts.
pub const MAX_TEMPLATE_BYTES: usize = 16 << 20;
/// The deepest flow-collection nesting (`[`/`{`) [`parse_str`] accepts. The
/// YAML parser's cost grows with the number of tokens times the open flow
/// levels, so a file of 200 KB nested 100 000 deep took 17 s to reject;
/// a template needs a handful of levels.
pub const MAX_FLOW_DEPTH: usize = 64;

/// Refuse a template text larger than [`MAX_TEMPLATE_BYTES`] or nested
/// deeper than [`MAX_FLOW_DEPTH`] flow levels, before the YAML parser sees
/// it. A linear scan that follows YAML's own rules for where a flow
/// collection or a quoted scalar can start (at a node position: after
/// `[`, `{`, `,`, an indicator `- `, `? `, `: `, a JSON-style `:` after a
/// quoted key or closed collection, a node property, or the start of a
/// block-context line), skips quoted scalars, comments and block scalars,
/// and treats anything else as plain text. Where the scan and the parser
/// could disagree it errs toward counting a level the parser would not see
/// (a refusal, never a missed level), and text the parser rejects as
/// malformed stops it early anyway.
fn check_yaml_shape(text: &str) -> Result<(), DbError> {
    if text.len() > MAX_TEMPLATE_BYTES {
        return Err(DbError::Api(format!(
            "template parse error: the template is {} bytes, more than the {} MiB a \
             template may be",
            text.len(),
            MAX_TEMPLATE_BYTES >> 20
        )));
    }
    let b = text.as_bytes();
    let ws = |c: u8| matches!(c, b' ' | b'\t' | b'\r' | b'\n');
    let mut depth = 0usize;
    let mut node_start = true;
    // The previous token was a quoted scalar or a closed flow collection: a
    // directly following `:` is a JSON-style value indicator.
    let mut json_key = false;
    // Block context, the current line: where it starts, and the indentation
    // a block scalar on it must exceed (its parent node's): the column of a
    // `- ` entry indicator for `- |`, else the column of the mapping key
    // (the line's indent, or the first column after the last `- `).
    let mut line_start = 0usize;
    let mut key_col = 0usize;
    let mut last_dash: Option<usize> = None;
    let mut after_dash = false;
    let mut i = 0usize;
    while i < b.len() {
        let c = b[i];
        let next = b.get(i + 1).copied();
        let at_line_start = i == 0 || b[i - 1] == b'\n';
        if at_line_start {
            line_start = i;
            key_col = b[i..].iter().take_while(|&&x| x == b' ').count();
            last_dash = None;
            after_dash = false;
            if depth == 0 {
                node_start = true;
                json_key = false;
            }
        }
        if !ws(c) && c != b'|' && c != b'>' {
            after_dash = false;
        }
        match c {
            b' ' | b'\t' | b'\r' | b'\n' => {}
            b'#' if i == 0 || ws(b[i - 1]) => {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
                continue;
            }
            b'\'' | b'"' if node_start => {
                i += 1;
                while i < b.len() {
                    match (c, b[i]) {
                        (b'"', b'\\') => i += 1,
                        (b'\'', b'\'') if b.get(i + 1) == Some(&b'\'') => i += 1,
                        (q, x) if q == x => break,
                        _ => {}
                    }
                    i += 1;
                }
                node_start = false;
                json_key = true;
            }
            b'[' | b'{' if node_start => {
                depth += 1;
                if depth > MAX_FLOW_DEPTH {
                    return Err(DbError::Api(format!(
                        "template parse error: flow collections ([...] or {{...}}) nested \
                         more than {MAX_FLOW_DEPTH} deep"
                    )));
                }
                json_key = false;
            }
            b']' | b'}' if depth > 0 => {
                depth -= 1;
                node_start = false;
                json_key = true;
            }
            b',' if depth > 0 => {
                node_start = true;
                json_key = false;
            }
            b':' | b'?' | b'-' if next.is_none_or(ws) || (c == b':' && depth > 0 && json_key) => {
                if c == b'-' && depth == 0 {
                    let col = i - line_start;
                    last_dash = Some(col);
                    key_col = col + 1 + b[i + 1..].iter().take_while(|&&x| x == b' ').count();
                    after_dash = true;
                    node_start = true;
                    json_key = false;
                    i += 1;
                    continue;
                }
                node_start = true;
                json_key = false;
            }
            b'!' | b'&' if node_start => {
                // A node property: the node itself follows.
                while i < b.len() && !ws(b[i]) && !(depth > 0 && b",[]{}".contains(&b[i])) {
                    i += 1;
                }
                continue;
            }
            b'|' | b'>' if node_start && depth == 0 => {
                // A block scalar: its header line, then its content, YAML's
                // way: the content indentation `m` is the first non-blank
                // line's, and must exceed the parent's (`parent`); content
                // runs while lines are blank or indented at least `m`. A
                // first line not past `parent` means an empty scalar.
                let parent = match (after_dash, last_dash) {
                    (true, Some(d)) => d,
                    _ => key_col,
                };
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
                let mut m: Option<usize> = None;
                while i + 1 < b.len() {
                    let line = &b[i + 1..];
                    let end = line.iter().position(|&x| x == b'\n').unwrap_or(line.len());
                    let body = &line[..end];
                    let indent = body.iter().take_while(|&&x| x == b' ').count();
                    let blank = body.iter().all(|&x| ws(x));
                    if !blank {
                        let need = *m.get_or_insert(indent);
                        if need <= parent || indent < need {
                            break;
                        }
                    }
                    i += 1 + end;
                }
                node_start = false;
                json_key = false;
            }
            _ => {
                node_start = false;
                json_key = false;
            }
        }
        i += 1;
    }
    Ok(())
}

/// Parse a template file.
pub fn parse_file(path: &Path) -> Result<Template, DbError> {
    if let Ok(m) = std::fs::metadata(path) {
        if m.len() > MAX_TEMPLATE_BYTES as u64 {
            return Err(DbError::Api(format!(
                "template parse error: {} is {} bytes, more than the {} MiB a template \
                 may be",
                path.display(),
                m.len(),
                MAX_TEMPLATE_BYTES >> 20
            )));
        }
    }
    let text = std::fs::read_to_string(path)
        .map_err(|e| DbError::Api(format!("cannot read {}: {e}", path.display())))?;
    parse_str(&text)
}

/// Emit YAML (authoring surface). See the module docs for quoting semantics.
pub fn to_yaml(t: &Template) -> Result<String, DbError> {
    serde_norway::to_string(t).map_err(|e| DbError::Api(format!("template emit error: {e}")))
}

/// Emit pretty JSON (the machine serialization / compiler target).
pub fn to_json(t: &Template) -> Result<String, DbError> {
    serde_json::to_string_pretty(t).map_err(|e| DbError::Api(format!("template emit error: {e}")))
}

// ---------------------------------------------------------------------------
// Load-time validation (pure; §2.2 "load-time error, caught before any write")
// ---------------------------------------------------------------------------

/// The validated template plus derived data the loader/reconciler reuse.
pub struct Checked<'a> {
    pub template: &'a Template,
    /// Load-time warnings (shadowing, dropped unit registry fields, …).
    pub warnings: Vec<String>,
    /// folded class name -> index into `template.classes`.
    pub class_ix: HashMap<String, usize>,
    /// folded set name -> index into `template.class_sets`.
    pub set_ix: HashMap<String, usize>,
    /// Per parameter (class_ix, param_ix): the effective declared type set —
    /// explicit `types`, else the value-list-inferred rank-0 member, else
    /// empty (typeless).
    pub effective_types: HashMap<(usize, usize), Vec<TypeDecl>>,
    /// The `template_content_hash`, computed ONCE here and carried so
    /// plan/apply never recompute it.
    pub hash: String,
}

/// A declared class's shape for the relevance static check: its
/// dimensions as the template declares them (a class set with its declared
/// members).
fn declared_desc(t: &Template, c: &Class) -> crate::relevance::ClassDesc {
    use crate::relevance::DimDesc;
    let dims = c
        .dimensions
        .iter()
        .map(|d| match d {
            DimRef::Class(n) => DimDesc::Class {
                fold: fold(n),
                label: n.clone(),
            },
            DimRef::Set { class_set } => DimDesc::Set {
                label: class_set.clone(),
                members: t
                    .class_sets
                    .iter()
                    .find(|s| fold(&s.name) == fold(class_set))
                    .map(|s| s.members.iter().map(|m| fold(m)).collect())
                    .unwrap_or_default(),
            },
        })
        .collect();
    crate::relevance::ClassDesc {
        name: c.name.clone(),
        dims,
    }
}

/// The canonical relevance rules of a declared class: per canonical
/// positions, the sources (declared class name, canonical positions),
/// sorted by folded class name and positions. Unchecked input yields what
/// `relevance::canonical` makes of it.
pub fn canonical_relevance(
    c: &Class,
) -> std::collections::BTreeMap<Vec<u32>, Vec<(String, Vec<u32>)>> {
    let mut out = std::collections::BTreeMap::new();
    for r in &c.relevance {
        let qs: Vec<&[u32]> = r.within.iter().map(|w| w.positions.as_slice()).collect();
        let canon = crate::relevance::canonical(&r.positions, &qs);
        let mut sources: Vec<(String, Vec<u32>)> = r
            .within
            .iter()
            .zip(canon.sources)
            .map(|(w, q)| (w.class.clone(), q))
            .collect();
        sources.sort_by(|a, b| (fold(&a.0), &a.1).cmp(&(fold(&b.0), &b.1)));
        out.insert(canon.positions, sources);
    }
    out
}

/// The first failed check of a declared class's direction rule (R5.2 on
/// the template): the shape checks of every path, at least two dimensions
/// for a real rule, the parameter declared on the class (or on the class
/// at `dimension`, which must be a class, not a class set), each value of a
/// kind the parameter declares as a scalar type and a member of its value
/// list.
fn direction_error(
    t: &Template,
    ci: usize,
    d: &DirectionDecl,
    effective_types: &HashMap<(usize, usize), Vec<TypeDecl>>,
) -> Option<String> {
    use crate::class_direction::{direction_shape_error, is_none_only, value_key, value_label};
    let c = &t.classes[ci];
    let cd = d.to_class_direction();
    if let Some(e) = direction_shape_error(&cd) {
        return Some(e);
    }
    if is_none_only(&cd) {
        return None;
    }
    if c.dimensions.len() < 2 {
        return Some(format!(
            "has {} dimension(s); a direction needs at least two dimensions",
            c.dimensions.len()
        ));
    }
    let Some(pname) = &d.parameter else {
        return None;
    };
    // The class whose parameter it is: this one, or the one at `dimension`.
    let (oi, owner) = match d.dimension {
        None => (ci, None),
        Some(k) => {
            let Some(dim) = c.dimensions.get(k as usize - 1) else {
                return Some(crate::class_direction::dimension_past_last(
                    k,
                    c.dimensions.len(),
                ));
            };
            let name = match dim {
                DimRef::Class(name) => name,
                DimRef::Set { class_set } => {
                    return Some(crate::class_direction::dimension_is_a_set(k, class_set))
                }
            };
            // An undeclared dimension class is reported by the dimension
            // checks.
            let oi = t.classes.iter().position(|x| fold(&x.name) == fold(name))?;
            (oi, Some((k, name)))
        }
    };
    let Some(pi) = t.classes[oi]
        .parameters
        .iter()
        .position(|p| fold(&p.name) == fold(pname))
    else {
        return Some(match owner {
            None => {
                format!("parameter {pname:?} is not a parameter the template declares on the class")
            }
            Some((k, name)) => format!(
                "parameter {pname:?} is not a parameter the template declares on class \
                 {name:?} (dimension {k})"
            ),
        });
    };
    let param = &t.classes[oi].parameters[pi];
    let kinds: HashSet<&str> = effective_types
        .get(&(oi, pi))
        .into_iter()
        .flatten()
        .filter(|ty| ty.dims.as_deref().unwrap_or(&[]).is_empty())
        .map(|ty| ty.kind.as_str())
        .collect();
    let list = param
        .value_list
        .as_deref()
        .and_then(|l| t.value_lists.iter().find(|x| fold(&x.name) == fold(l)));
    for (v, _) in &cd.values {
        let Ok((kind, text)) = value_key(v) else {
            continue; // refused by the shape check
        };
        let label = value_label(kind, &text);
        if !kinds.contains(kind) {
            return Some(format!(
                "the {kind} value {label}: parameter {pname:?} does not declare {kind} as a \
                 scalar type"
            ));
        }
        if let Some(l) = list {
            let member = l.members.iter().any(|m| {
                effective_member_kind(m).is_ok_and(|k| k == kind)
                    && m.value.resolve(kind).is_ok_and(|mv| &mv == v)
            });
            if !member {
                return Some(format!(
                    "the {kind} value {label} is not in the value list {:?} of parameter \
                     {pname:?}",
                    l.name
                ));
            }
        }
    }
    None
}

/// Validate a parsed template: name rules and per-kind uniqueness,
/// dangling in-template references, type-set distinguishability, the
/// dimension rules, literal kinds, default-vs-list membership, seed
/// shape/arity/element checks and the cross-member name-dup rule, and
/// audit-rule references. All errors are collected and reported
/// together; warnings ride the returned [`Checked`].
pub fn validate(t: &Template) -> Result<Checked<'_>, DbError> {
    let mut errs: Vec<String> = Vec::new();
    let mut warns: Vec<String> = Vec::new();

    if t.template.name.trim().is_empty() {
        errs.push("template.name must be non-empty".into());
    }
    if t.template.version.trim().is_empty() {
        errs.push("template.version must be non-empty".into());
    }
    if let Some(role) = &t.template.role {
        if role != "input" && role != "results" {
            errs.push(format!(
                "template.role must be \"input\" or \"results\", got {role:?}"
            ));
        }
    }

    // --- per-kind name indexes + uniqueness (store scoping, §2.2) ---
    let mut class_ix: HashMap<String, usize> = HashMap::new();
    for (i, c) in t.classes.iter().enumerate() {
        if !name_charset_ok(&c.name) {
            errs.push(format!(
                "class {:?}: name must be non-empty, trimmed, and free of control characters",
                c.name
            ));
        }
        if class_ix.insert(fold(&c.name), i).is_some() {
            errs.push(format!(
                "duplicate class name {:?} (case-insensitive)",
                c.name
            ));
        }
    }
    let mut set_ix: HashMap<String, usize> = HashMap::new();
    for (i, s) in t.class_sets.iter().enumerate() {
        if !name_charset_ok(&s.name) {
            errs.push(format!(
                "class_set {:?}: name must be non-empty, trimmed, and free of control characters",
                s.name
            ));
        }
        if set_ix.insert(fold(&s.name), i).is_some() {
            errs.push(format!(
                "duplicate class_set name {:?} (case-insensitive)",
                s.name
            ));
        }
        if s.members.is_empty() {
            errs.push(format!("class_set {:?}: members must be non-empty", s.name));
        }
        let mut seen = HashSet::new();
        for m in &s.members {
            if !class_ix.contains_key(&fold(m)) {
                errs.push(format!(
                    "class_set {:?}: member {m:?} is not a declared class",
                    s.name
                ));
            }
            if !seen.insert(fold(m)) {
                errs.push(format!("class_set {:?}: duplicate member {m:?}", s.name));
            }
        }
        // A set MAY shadow a class name (separate tables) — loader warns (§2.2).
        if class_ix.contains_key(&fold(&s.name)) {
            warns.push(format!(
                "class_set {:?} shadows a class of the same name; in dimensions a bare \
                 name resolves as the CLASS — write {{class_set: {}}} to mean the set",
                s.name, s.name
            ));
        }
    }
    let mut list_ix: HashMap<String, usize> = HashMap::new();
    for (i, l) in t.value_lists.iter().enumerate() {
        if l.name.trim().is_empty() {
            errs.push("value_list with empty name".into());
        }
        if list_ix.insert(fold(&l.name), i).is_some() {
            errs.push(format!(
                "duplicate value_list name {:?} (case-insensitive)",
                l.name
            ));
        }
        let mut seen: HashSet<(String, String)> = HashSet::new();
        for (mi, m) in l.members.iter().enumerate() {
            let kind = match effective_member_kind(m) {
                Ok(k) => k,
                Err(e) => {
                    errs.push(format!("value_list {:?} member {}: {e}", l.name, mi + 1));
                    continue;
                }
            };
            if let Err(e) = m.value.resolve(&kind) {
                errs.push(format!("value_list {:?} member {}: {e}", l.name, mi + 1));
            }
            if let Lit::Float(f) = &m.value {
                if !f.is_finite() {
                    errs.push(format!(
                        "value_list {:?} member {}: non-finite float literal",
                        l.name,
                        mi + 1
                    ));
                }
            }
            let key = (kind.clone(), canonical_literal_string(&m.value, &kind));
            if !seen.insert(key) {
                errs.push(format!(
                    "value_list {:?}: duplicate member value {:?}",
                    l.name, m.value
                ));
            }
        }
    }
    let mut unit_ix: HashMap<String, usize> = HashMap::new();
    for (i, u) in t.units.iter().enumerate() {
        if u.name.trim().is_empty() {
            errs.push("unit with empty name".into());
        }
        if unit_ix.insert(fold(&u.name), i).is_some() {
            errs.push(format!(
                "duplicate unit name {:?} (case-insensitive)",
                u.name
            ));
        }
        if !u.registry_extras.is_empty() {
            let keys: Vec<&str> = u.registry_extras.keys().map(|k| k.as_str()).collect();
            warns.push(format!(
                "unit {:?}: registry fields [{}] are authoring/audit metadata — \
                 not persisted, dropped at load",
                u.name,
                keys.join(", ")
            ));
        }
    }
    let mut group_names: HashSet<String> = HashSet::new();
    for g in &t.parameter_groups {
        if g.name.trim().is_empty() {
            errs.push("parameter_group with empty name".into());
        }
        if !group_names.insert(fold(&g.name)) {
            errs.push(format!(
                "duplicate parameter_group name {:?} (case-insensitive)",
                g.name
            ));
        }
    }

    // --- classes: dimensions, parameters, types, defaults ---
    let mut effective_types: HashMap<(usize, usize), Vec<TypeDecl>> = HashMap::new();
    for (ci, c) in t.classes.iter().enumerate() {
        if let Some(n) = c.role.required_dims() {
            if c.dimensions.len() != n {
                errs.push(format!(
                    "class {:?}: role {} needs a class with {n} dimension(s) (it has {})",
                    c.name,
                    c.role,
                    c.dimensions.len()
                ));
            }
        } else if c.role.is_membership() {
            // The shape rule of every path (`structural::role_shape_error`):
            // dimension 1 a class the template declares with `role: group`.
            use crate::structural::FirstDim;
            let dim1 = c.dimensions.first().and_then(|d| match d {
                DimRef::Set { class_set } => Some(FirstDim::Set(class_set)),
                DimRef::Class(n) => class_ix.get(&fold(n)).map(|&i| FirstDim::Class {
                    name: n,
                    role: t.classes[i].role,
                }),
            });
            if let Some(e) = crate::structural::role_shape_error(
                &c.name,
                c.role,
                c.dimensions.len(),
                dim1,
                "declare {} with role: group",
            ) {
                errs.push(e);
            }
            if c.role == crate::types::ClassRole::Membership && !c.parameters.is_empty() {
                errs.push(crate::structural::membership_definition_error(&c.name));
            }
        }
        if c.dimensions.len() > 4 {
            errs.push(format!(
                "class {:?}: {} dimensions exceeds the rank cap of 4",
                c.name,
                c.dimensions.len()
            ));
        }
        for (di, d) in c.dimensions.iter().enumerate() {
            match d {
                DimRef::Class(n) => {
                    if !class_ix.contains_key(&fold(n)) {
                        errs.push(format!(
                            "class {:?} dimension {}: {n:?} is not a declared class \
                             (a bare name resolves as a class; write {{class_set: {n}}} for a set)",
                            c.name,
                            di + 1
                        ));
                    } else if set_ix.contains_key(&fold(n)) {
                        warns.push(format!(
                            "class {:?} dimension {}: bare name {n:?} also matches a class_set; \
                             it resolves as the CLASS (a class name shadows a class_set name)",
                            c.name,
                            di + 1
                        ));
                    }
                }
                DimRef::Set { class_set } => {
                    if !set_ix.contains_key(&fold(class_set)) {
                        errs.push(format!(
                            "class {:?} dimension {}: {class_set:?} is not a declared class_set",
                            c.name,
                            di + 1
                        ));
                    }
                }
            }
        }

        let mut pnames: HashSet<String> = HashSet::new();
        for (pi, p) in c.parameters.iter().enumerate() {
            let loc = format!("class {:?} parameter {:?}", c.name, p.name);
            if !name_charset_ok(&p.name) {
                errs.push(format!(
                    "{loc}: name must be non-empty, trimmed, and free of control characters"
                ));
            }
            if !pnames.insert(fold(&p.name)) {
                errs.push(format!(
                    "{loc}: duplicate parameter name (case-insensitive)"
                ));
            }
            if let Some(g) = &p.group {
                if !group_names.contains(&fold(g)) {
                    errs.push(format!(
                        "{loc}: group {g:?} is not a declared parameter_group"
                    ));
                }
            }
            if let Some(u) = &p.unit {
                if !unit_ix.contains_key(&fold(u)) {
                    errs.push(format!("{loc}: unit {u:?} is not a declared unit"));
                }
            }
            let list = match &p.value_list {
                Some(l) => match list_ix.get(&fold(l)) {
                    Some(li) => Some(&t.value_lists[*li]),
                    None => {
                        errs.push(format!("{loc}: value_list {l:?} is not declared"));
                        None
                    }
                },
                None => None,
            };

            // Effective type set: explicit types, else inferred from the list.
            let mut eff: Vec<TypeDecl> = Vec::new();
            match &p.types {
                Some(types) => {
                    for (ti, ty) in types.iter().enumerate() {
                        let tloc = format!("{loc} types[{ti}]");
                        match ty.kind.as_str() {
                            "indexed" => match ty.dims.as_deref() {
                                None | Some([]) => errs.push(format!(
                                    "{tloc}: kind \"indexed\" requires a non-empty dims list"
                                )),
                                Some(dims) => {
                                    if dims.len() > 4 {
                                        errs.push(format!(
                                            "{tloc}: {} dims exceeds the rank cap of 4",
                                            dims.len()
                                        ));
                                    }
                                    let mut dn: HashSet<String> = HashSet::new();
                                    for d in dims {
                                        if d.name.trim().is_empty() {
                                            errs.push(format!("{tloc}: empty dimension name"));
                                        }
                                        if !DIM_KINDS.contains(&d.kind.as_str()) {
                                            errs.push(format!(
                                                "{tloc}: unknown dimension kind {:?} \
                                                 (expected one of {DIM_KINDS:?})",
                                                d.kind
                                            ));
                                        }
                                        if !dn.insert(fold(&d.name)) {
                                            errs.push(format!(
                                                "{tloc}: duplicate dimension name {:?}",
                                                d.name
                                            ));
                                        }
                                    }
                                }
                            },
                            k if SCALAR_KINDS.contains(&k) => {
                                if ty.dims.as_deref().map(|d| !d.is_empty()).unwrap_or(false) {
                                    errs.push(format!(
                                        "{tloc}: scalar kind {k:?} must not declare dims \
                                         (use kind: indexed)"
                                    ));
                                }
                            }
                            other => errs.push(format!(
                                "{tloc}: unknown kind {other:?} (expected {SCALAR_KINDS:?} \
                                 or \"indexed\")"
                            )),
                        }
                        eff.push(ty.clone());
                    }
                }
                None => {
                    if let Some(l) = list {
                        // §3.5: infer the scalar kind from the list members.
                        match uniform_list_kind(l) {
                            Ok(k) => eff.push(TypeDecl {
                                kind: k,
                                dims: None,
                            }),
                            Err(e) => errs.push(format!("{loc}: {e}")),
                        }
                    }
                    // Neither types nor list: legal, loads typeless (§2.2).
                }
            }

            // Explicit types + value_list must be mutually consistent (review
            // item 8 — the check the inference branch gets by construction):
            // every rank-0 member's kind must be a kind the list's members can
            // instantiate, else list-bound scalar values could never satisfy
            // both constraints at once.
            if p.types.is_some() {
                if let Some(l) = list {
                    let list_kinds: HashSet<String> = l
                        .members
                        .iter()
                        .filter_map(|m| effective_member_kind(m).ok())
                        .collect();
                    for m in &eff {
                        let rank0 = m.dims.as_deref().map(|d| d.is_empty()).unwrap_or(true);
                        if rank0 && !list_kinds.contains(&m.kind) {
                            errs.push(format!(
                                "{loc}: declared rank-0 type kind {:?} has no member of \
                                 that kind in value_list {:?} (kinds present: {:?})",
                                m.kind,
                                l.name,
                                {
                                    let mut ks: Vec<&String> = list_kinds.iter().collect();
                                    ks.sort();
                                    ks
                                }
                            ));
                        }
                    }
                }
            }

            // Pairwise distinguishability (§3.3: refused at load; core re-checks).
            let keys: Vec<_> = eff.iter().map(|d| d.match_key()).collect();
            for a in 0..keys.len() {
                for b in (a + 1)..keys.len() {
                    if keys[a] == keys[b] {
                        errs.push(format!(
                            "{loc}: declared type members {} and {} are indistinguishable \
                             ({}) — exactly-one-member matching would be impossible",
                            a,
                            b,
                            eff[a].describe()
                        ));
                    }
                }
            }

            // Default literal checks (kind, member instantiation, list
            // membership). `Unspecified` and the explicit `Clear` instruction
            // carry no literal to check (D12).
            if let Some(dv) = p.default.value() {
                if !LITERAL_KINDS.contains(&dv.kind.as_str()) {
                    errs.push(format!(
                        "{loc}: default kind {:?} is not supported as a v1 literal \
                         (supported: {LITERAL_KINDS:?})",
                        dv.kind
                    ));
                } else {
                    if let Lit::Float(f) = &dv.value {
                        if !f.is_finite() {
                            errs.push(format!("{loc}: non-finite float default"));
                        }
                    }
                    match dv.value.resolve(&dv.kind) {
                        Err(e) => errs.push(format!("{loc}: default {e}")),
                        Ok(_) => {
                            // The default must instantiate a declared rank-0 member
                            // (a value the write path itself would accept).
                            if !eff.is_empty()
                                && !eff.iter().any(|m| {
                                    m.kind == dv.kind
                                        && m.dims.as_deref().map(|d| d.is_empty()).unwrap_or(true)
                                })
                            {
                                errs.push(format!(
                                    "{loc}: default kind {:?} instantiates no declared rank-0 \
                                     type member",
                                    dv.kind
                                ));
                            }
                            if eff.is_empty() {
                                errs.push(format!(
                                    "{loc}: a default on a typeless parameter is not \
                                     representable (declare types or a value_list first)"
                                ));
                            }
                            // Default-vs-list (§3.3.4: fail fast at load).
                            if let Some(l) = list {
                                let dvs = canonical_literal_string(&dv.value, &dv.kind);
                                let found = l.members.iter().any(|m| {
                                    effective_member_kind(m)
                                        .map(|k| {
                                            k == dv.kind
                                                && canonical_literal_string(&m.value, &k) == dvs
                                        })
                                        .unwrap_or(false)
                                });
                                if !found {
                                    errs.push(format!(
                                        "{loc}: default {:?} is not a member of value_list {:?}",
                                        dv.value, l.name
                                    ));
                                }
                            }
                        }
                    }
                }
            }
            effective_types.insert((ci, pi), eff);
        }
    }

    // --- relevance rules (specs/membership_roles §5.2, §9): the static
    // checks of every path (`relevance::static_check`) on the declared
    // shapes; the sources must be declared classes. ---
    for c in &t.classes {
        let mut seen_rules: HashSet<Vec<u32>> = HashSet::new();
        for r in &c.relevance {
            if r.within.is_empty() {
                errs.push(format!(
                    "class {:?}: a relevance rule needs at least one source in within",
                    c.name
                ));
                continue;
            }
            let mut sources = Vec::with_capacity(r.within.len());
            let mut missing = false;
            for w in &r.within {
                match class_ix.get(&fold(&w.class)) {
                    Some(&i) => sources.push(declared_desc(t, &t.classes[i])),
                    None => {
                        errs.push(format!(
                            "class {:?}: relevance source {:?} is not a declared class",
                            c.name, w.class
                        ));
                        missing = true;
                    }
                }
            }
            if missing {
                continue;
            }
            let pairs: Vec<(&crate::relevance::ClassDesc, &[u32])> = sources
                .iter()
                .zip(&r.within)
                .map(|(d, w)| (d, w.positions.as_slice()))
                .collect();
            match crate::relevance::static_check(&declared_desc(t, c), &r.positions, &pairs) {
                Ok(canon) => {
                    if !seen_rules.insert(canon.positions.clone()) {
                        errs.push(format!(
                            "class {:?}: relevance rule {} declared twice (one rule per \
                             positions; list its sources in one within)",
                            c.name,
                            crate::relevance::positions_label(&canon.positions)
                        ));
                    }
                }
                Err(e) => errs.push(e),
            }
        }
    }

    // --- colours and direction (the checks of `SetClassDisplay` and
    // `SetClassDirection`, with the parameter one the template declares on
    // the class) ---
    for (ci, c) in t.classes.iter().enumerate() {
        if let Some(col) = &c.colors {
            for (key, v) in [
                ("text", &col.text),
                ("fill", &col.fill),
                ("outline", &col.outline),
            ] {
                if let Some(v) = v {
                    if crate::class_display::canonical_color(v).is_none() {
                        errs.push(format!(
                            "class {:?}: colors.{key} {v:?} is not a colour (expected RRGGBB \
                             or #RRGGBB, hex digits)",
                            c.name
                        ));
                    }
                }
            }
        }
        for (key, v, words) in class_words(c) {
            if let Some(v) = v {
                if crate::types::fold(v) != REMOVE_WORD
                    && crate::class_display::canonical_word(words, v).is_none()
                {
                    errs.push(format!(
                        "class {:?}: {key} {v:?} is not a {key} (expected {}, or \
                         {REMOVE_WORD} to remove)",
                        c.name,
                        crate::class_display::expected_words(words)
                    ));
                }
            }
        }
        if let Some(d) = &c.direction {
            if let Some(e) = direction_error(t, ci, d, &effective_types) {
                errs.push(format!("class {:?}: direction: {e}", c.name));
            }
        }
    }

    // --- audit rules (§5.2) ---
    if let Some(rules) = &t.audit_rules {
        for (ri, r) in rules.conditional_requirements.iter().enumerate() {
            let loc = format!("audit_rules.conditional_requirements[{ri}]");
            match class_ix.get(&fold(&r.class)) {
                None => errs.push(format!("{loc}: class {:?} is not declared", r.class)),
                Some(&ci) => {
                    let c = &t.classes[ci];
                    let sel = c
                        .parameters
                        .iter()
                        .position(|p| fold(&p.name) == fold(&r.selector));
                    match sel {
                        None => errs.push(format!(
                            "{loc}: selector {:?} is not a parameter of class {:?}",
                            r.selector, r.class
                        )),
                        Some(pi) => {
                            let p = &c.parameters[pi];
                            match &p.value_list {
                                None => errs.push(format!(
                                    "{loc}: selector {:?} must be a value-list parameter",
                                    r.selector
                                )),
                                Some(ln) => {
                                    if let Some(&li) = list_ix.get(&fold(ln)) {
                                        let l = &t.value_lists[li];
                                        for k in r.when.keys() {
                                            let hit = l
                                                .members
                                                .iter()
                                                .any(|m| matches!(&m.value, Lit::Str(s) if s == k));
                                            if !hit {
                                                errs.push(format!(
                                                    "{loc}: when-branch {k:?} is not a member \
                                                     of value_list {ln:?}"
                                                ));
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    for (k, w) in r.when.iter() {
                        for req in &w.require {
                            if !c.parameters.iter().any(|p| fold(&p.name) == fold(req)) {
                                errs.push(format!(
                                    "{loc}: when {k:?} requires {req:?}, which is not a \
                                     parameter of class {:?}",
                                    r.class
                                ));
                            }
                        }
                    }
                }
            }
        }
    }

    // --- seed scaffolding (D6) ---
    if let Some(seed) = &t.seed {
        // (folded class, folded name) -> declared, for element refs.
        let mut seeded: HashSet<(String, String)> = HashSet::new();
        // (folded class, folded element names) -> the first seed's name:
        // an N-D entity's identity is its tuple, and the database holds at
        // most one live entity per tuple of a class.
        let mut tuples: HashMap<(String, Vec<String>), String> = HashMap::new();
        for (si, e) in seed.entities.iter().enumerate() {
            let loc = format!("seed.entities[{si}] (class {:?})", e.class);
            let Some(&ci) = class_ix.get(&fold(&e.class)) else {
                errs.push(format!("{loc}: class is not declared"));
                continue;
            };
            let c = &t.classes[ci];
            let name = e.effective_name();
            if name.is_empty() {
                errs.push(format!("{loc}: a 0-D seed entity needs a name"));
                continue;
            }
            if !name_charset_ok(&name) {
                errs.push(format!(
                    "{loc}: entity name {name:?} must be non-empty, trimmed, and free of control characters"
                ));
            }
            if !seeded.insert((fold(&e.class), fold(&name))) {
                errs.push(format!(
                    "{loc}: duplicate seed entity {name:?} (case-insensitive)"
                ));
            }
            match (&e.elements, c.dimensions.is_empty()) {
                (Some(_), true) => errs.push(format!("{loc}: elements given but class is 0-D")),
                (None, false) => errs.push(format!(
                    "{loc}: class is {}-D; seed entity needs an elements tuple",
                    c.dimensions.len()
                )),
                (Some(els), false) => {
                    if els.len() != c.dimensions.len() {
                        errs.push(format!(
                            "{loc}: {} elements for a {}-D class",
                            els.len(),
                            c.dimensions.len()
                        ));
                    }
                    let key = (fold(&e.class), els.iter().map(|x| fold(x)).collect());
                    match tuples.get(&key) {
                        Some(first) => errs.push(format!(
                            "{loc}: seeds {first:?} and {name:?} have the same elements [{}] \
                             (an N-D entity's elements identify it: one entity per element \
                             tuple)",
                            els.join(", ")
                        )),
                        None => {
                            tuples.insert(key, name.clone());
                        }
                    }
                }
                (None, true) => {}
            }
        }
        // Element references: each must name a declared seed entity of a class
        // acceptable at its dimension position (D6 closure: templates cannot
        // reference user data).
        for (si, e) in seed.entities.iter().enumerate() {
            let (Some(els), Some(&ci)) = (&e.elements, class_ix.get(&fold(&e.class))) else {
                continue;
            };
            let c = &t.classes[ci];
            for (di, el) in els.iter().enumerate() {
                let Some(dim) = c.dimensions.get(di) else {
                    continue;
                };
                let ok = match dim {
                    DimRef::Class(cls) => seeded.contains(&(fold(cls), fold(el))),
                    DimRef::Set { class_set } => set_ix
                        .get(&fold(class_set))
                        .map(|&sx| {
                            t.class_sets[sx]
                                .members
                                .iter()
                                .any(|m| seeded.contains(&(fold(m), fold(el))))
                        })
                        .unwrap_or(false),
                };
                if !ok {
                    errs.push(format!(
                        "seed.entities[{si}] (class {:?}): element {el:?} at position {} does \
                         not name a declared seed entity of the dimension's class{}",
                        e.class,
                        di + 1,
                        if dim.is_set() { "-set members" } else { "" }
                    ));
                }
            }
        }
        // Cross-member entity-name uniqueness within each set
        // (audit_class_set_entity_name_dup, checked at load — §8.1.2).
        for s in &t.class_sets {
            let mut names: HashMap<String, String> = HashMap::new();
            for e in seed.entities.iter() {
                if s.members.iter().any(|m| fold(m) == fold(&e.class)) {
                    let n = fold(&e.effective_name());
                    if let Some(prev) = names.insert(n.clone(), e.class.clone()) {
                        errs.push(format!(
                            "class_set {:?}: seed entity name {n:?} appears in members \
                             {prev:?} and {:?} (set-scoped names must be unique)",
                            s.name, e.class
                        ));
                    }
                }
            }
        }
    }

    // --- migrations: shape checks only (targets are names in OLDER template
    // versions, unresolvable against this document) ---
    for (mi, m) in t.migrations.iter().enumerate() {
        if m.from == m.to {
            errs.push(format!("migrations[{mi}]: from == to ({:?})", m.from));
        }
        // `steps: []` is LEGAL (D-F1, flextool_port_finale_plan §2/B1): an
        // empty span DECLARES that a version transition carries no
        // identity-changing steps (a reconcile-only version bump). The runner
        // already handles it (iterates zero steps, stamps the version,
        // participates in `pending_spans`); complete per-version ladders are
        // built from such spans, because every version in the range must be a
        // legal *starting point* for a field database.
        for (si, s) in m.steps.iter().enumerate() {
            let loc = format!("migrations[{mi}] step {si}");
            let nonempty = |errs: &mut Vec<String>, what: &str, v: &str| {
                if v.trim().is_empty() {
                    errs.push(format!("{loc}: {what} must be non-empty"));
                }
            };
            match s {
                MigrationStep::Run(p) => {
                    if p.trim().is_empty() {
                        errs.push(format!(
                            "migrations[{mi}]: run step with empty program name"
                        ));
                    }
                }
                MigrationStep::RenameParameter {
                    class,
                    from,
                    to,
                    map_values,
                    unmapped_values,
                    ..
                } => {
                    nonempty(&mut errs, "class", class);
                    nonempty(&mut errs, "from", from);
                    nonempty(&mut errs, "to", to);
                    match map_values {
                        None => {
                            if *unmapped_values != UnmappedValues::Keep {
                                errs.push(format!(
                                    "{loc}: unmapped_values requires a map_values table"
                                ));
                            }
                        }
                        Some(map) => {
                            if map.is_empty() {
                                errs.push(format!("{loc}: map_values must be non-empty"));
                            }
                            // A value that is also a key would make the
                            // translation order-dependent (a→b, b→c): refuse.
                            // The identity entry (a→a) trips the same net —
                            // name why explicitly.
                            for (key, v) in map.iter() {
                                if v == key {
                                    errs.push(format!(
                                        "{loc}: map_values entry {key:?} maps to itself \
                                         — a no-op the table must not carry (remove it)"
                                    ));
                                } else if map.contains_key(v) {
                                    errs.push(format!(
                                        "{loc}: map_values value {v:?} is also a key — \
                                         chained translations are ambiguous"
                                    ));
                                }
                            }
                        }
                    }
                }
                MigrationStep::MergeParameter {
                    class, from, to, ..
                } => {
                    nonempty(&mut errs, "class", class);
                    nonempty(&mut errs, "from", from);
                    nonempty(&mut errs, "to", to);
                    if fold(from) == fold(to) {
                        errs.push(format!("{loc}: merge_parameter from == to ({from:?})"));
                    }
                }
                MigrationStep::MergeListMember { list, from, to, .. } => {
                    nonempty(&mut errs, "list", list);
                    nonempty(&mut errs, "from", from);
                    nonempty(&mut errs, "to", to);
                    if from == to {
                        errs.push(format!("{loc}: merge_list_member from == to ({from:?})"));
                    }
                }
                MigrationStep::DropParameter { class, parameter } => {
                    nonempty(&mut errs, "class", class);
                    nonempty(&mut errs, "parameter", parameter);
                }
                MigrationStep::DropClass { class } => nonempty(&mut errs, "class", class),
                MigrationStep::DropValueList { list } => nonempty(&mut errs, "list", list),
                MigrationStep::DropListMember { list, value } => {
                    nonempty(&mut errs, "list", list);
                    nonempty(&mut errs, "value", value);
                }
                _ => {}
            }
        }
    }
    let mut froms: HashSet<&str> = HashSet::new();
    for m in &t.migrations {
        if !froms.insert(m.from.as_str()) {
            errs.push(format!(
                "migrations: two spans start from version {:?} (the chain must be linear)",
                m.from
            ));
        }
    }

    if !errs.is_empty() {
        return Err(DbError::Api(format!(
            "template {:?} failed load-time validation:\n  - {}",
            t.template.name,
            errs.join("\n  - ")
        )));
    }
    Ok(Checked {
        template: t,
        warnings: warns,
        class_ix,
        set_ix,
        effective_types,
        hash: template_content_hash(t),
    })
}

/// The effective kind of a list member: explicit `kind` (v1 literal kinds
/// only; must match the literal) else inferred.
pub fn effective_member_kind(m: &ListMember) -> Result<String, String> {
    match &m.kind {
        Some(k) => {
            if !LITERAL_KINDS.contains(&k.as_str()) {
                return Err(format!(
                    "kind {k:?} is not supported as a v1 literal (supported: {LITERAL_KINDS:?})"
                ));
            }
            Ok(k.clone())
        }
        None => Ok(m.value.inferred_kind().to_string()),
    }
}

/// §3.5 inference: a value-list-typed parameter with no explicit `types` takes
/// the single scalar kind shared by every list member.
fn uniform_list_kind(l: &ValueList) -> Result<String, String> {
    let mut kind: Option<String> = None;
    for m in &l.members {
        let k = effective_member_kind(m)?;
        match &kind {
            None => kind = Some(k),
            Some(prev) if *prev != k => {
                return Err(format!(
                    "cannot infer a kind from value_list {:?}: members mix kinds \
                     {prev:?} and {k:?} (declare types: explicitly)",
                    l.name
                ))
            }
            _ => {}
        }
    }
    kind.ok_or_else(|| {
        format!(
            "cannot infer a kind from empty value_list {:?} (declare types:)",
            l.name
        )
    })
}

/// A canonical string for literal equality (kind-aware: `1` == `1.0` under
/// float; used for duplicate detection and default-vs-list membership).
/// Delegates to the crate-wide `ScalarValue::identity_string` — ONE scalar
/// identity encoding shared with the reconcile diff and list matching.
pub(crate) fn canonical_literal_string(l: &Lit, kind: &str) -> String {
    match l.resolve(kind) {
        Ok(v) => v.identity_string(),
        Err(_) => format!("?:{l:?}"),
    }
}

// ---------------------------------------------------------------------------
// Normalized object model + content hash (§4.1)
// ---------------------------------------------------------------------------

fn lit_value_json(l: &Lit, kind: &str) -> Value {
    match l.resolve(kind) {
        Ok(ScalarValue::Float(f)) => json!(f),
        Ok(ScalarValue::Int(i)) => json!(i),
        Ok(ScalarValue::Bool(b)) => json!(b),
        Ok(ScalarValue::Str(s)) => json!(s),
        _ => Value::Null, // unreachable post-validation
    }
}

fn opt(map: &mut Map<String, Value>, key: &str, v: &Option<String>) {
    if let Some(s) = v {
        map.insert(key.into(), json!(s));
    }
}

/// THE type-elision rule, shared by normalization and `template export`
/// (one rule, two users, so an explicit override that inference would reproduce hashes identically whether written or
/// elided): a `types:` block is elidable iff the parameter binds a value
/// list, the block is a single rank-0 member, and its kind equals the list's
/// uniform member kind.
pub(crate) fn types_elidable(types: &[TypeDecl], list: Option<&ValueList>) -> bool {
    let Some(l) = list else { return false };
    types.len() == 1
        && types[0]
            .dims
            .as_deref()
            .map(|d| d.is_empty())
            .unwrap_or(true)
        && uniform_list_kind(l)
            .map(|k| k == types[0].kind)
            .unwrap_or(false)
}

fn type_member_json(ty: &TypeDecl) -> Value {
    let mut m = Map::new();
    m.insert("kind".into(), json!(ty.kind));
    if let Some(dims) = ty.dims.as_deref() {
        if !dims.is_empty() {
            let dv: Vec<Value> = dims
                .iter()
                .map(|d| json!({"name": d.name, "kind": d.kind}))
                .collect();
            m.insert("dims".into(), Value::Array(dv));
        }
    }
    Value::Object(m)
}

/// A direction rule in canonical form: the mapped values sorted by
/// (kind, text) (their order carries no meaning).
fn direction_json(d: &DirectionDecl) -> Value {
    let mut values: Vec<(&'static str, String, Value, &'static str)> = d
        .values
        .iter()
        .map(|v| {
            let kind = v.value.inferred_kind();
            let key = canonical_literal_string(&v.value, kind);
            (kind, key, lit_value_json(&v.value, kind), v.direction.tag())
        })
        .collect();
    values.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    let mut m = Map::new();
    m.insert("default".into(), json!(d.default.tag()));
    opt(&mut m, "parameter", &d.parameter);
    if let Some(k) = d.dimension {
        m.insert("dimension".into(), json!(k));
    }
    if !values.is_empty() {
        let arr: Vec<Value> = values
            .into_iter()
            .map(|(_, _, v, dir)| json!({"value": v, "direction": dir}))
            .collect();
        m.insert("values".into(), Value::Array(arr));
    }
    Value::Object(m)
}

/// The canonical, JSON-valued normalized object model (module docs). This is
/// the hash input AND the round-trip comparator: parse both sides,
/// compare `normalized_model` outputs.
#[doc(hidden)]
pub fn normalized_model(t: &Template) -> Value {
    let t = &nfc_names(t);
    let mut root = Map::new();
    let lists_by_name: HashMap<String, &ValueList> =
        t.value_lists.iter().map(|l| (fold(&l.name), l)).collect();
    root.insert(
        "template".into(),
        json!({"name": t.template.name, "version": t.template.version}),
    );

    // units, sorted by folded name; registry extras excluded (D7).
    let mut units: Vec<&Unit> = t.units.iter().collect();
    units.sort_by_key(|u| fold(&u.name));
    if !units.is_empty() {
        let arr: Vec<Value> = units
            .iter()
            .map(|u| {
                let mut m = Map::new();
                m.insert("name".into(), json!(u.name));
                opt(&mut m, "description", &u.description);
                opt(&mut m, "quantity_kind", &u.quantity_kind);
                Value::Object(m)
            })
            .collect();
        root.insert("units".into(), Value::Array(arr));
    }

    // value lists sorted by name; members in ordinal order.
    let mut lists: Vec<&ValueList> = t.value_lists.iter().collect();
    lists.sort_by_key(|l| fold(&l.name));
    if !lists.is_empty() {
        let arr: Vec<Value> = lists
            .iter()
            .map(|l| {
                let members: Vec<Value> = l
                    .members
                    .iter()
                    .map(|m| {
                        let kind = effective_member_kind(m).unwrap_or_else(|_| "?".into());
                        let mut mm = Map::new();
                        mm.insert("kind".into(), json!(kind));
                        mm.insert("value".into(), lit_value_json(&m.value, &kind));
                        opt(&mut mm, "description", &m.description);
                        Value::Object(mm)
                    })
                    .collect();
                let mut m = Map::new();
                m.insert("name".into(), json!(l.name));
                opt(&mut m, "description", &l.description);
                m.insert("members".into(), Value::Array(members));
                Value::Object(m)
            })
            .collect();
        root.insert("value_lists".into(), Value::Array(arr));
    }

    // parameter groups sorted by folded name.
    let mut groups: Vec<&ParameterGroup> = t.parameter_groups.iter().collect();
    groups.sort_by_key(|g| fold(&g.name));
    if !groups.is_empty() {
        let arr: Vec<Value> = groups
            .iter()
            .map(|g| {
                let mut m = Map::new();
                m.insert("name".into(), json!(g.name));
                opt(&mut m, "color", &g.color);
                if let Some(o) = g.order {
                    m.insert("order".into(), json!(o));
                }
                Value::Object(m)
            })
            .collect();
        root.insert("parameter_groups".into(), Value::Array(arr));
    }

    // class sets sorted by name, members sorted.
    let mut sets: Vec<&ClassSet> = t.class_sets.iter().collect();
    sets.sort_by_key(|s| fold(&s.name));
    if !sets.is_empty() {
        let arr: Vec<Value> = sets
            .iter()
            .map(|s| {
                let mut members = s.members.clone();
                members.sort_by_key(|m| fold(m));
                let mut m = Map::new();
                m.insert("name".into(), json!(s.name));
                opt(&mut m, "description", &s.description);
                m.insert("members".into(), json!(members));
                Value::Object(m)
            })
            .collect();
        root.insert("class_sets".into(), Value::Array(arr));
    }

    // classes sorted by name; parameters sorted by name; type members sorted
    // by match key (the types: list order carries no semantics, §3.1).
    let mut classes: Vec<&Class> = t.classes.iter().collect();
    classes.sort_by_key(|c| fold(&c.name));
    let carr: Vec<Value> = classes
        .iter()
        .map(|c| {
            let mut m = Map::new();
            m.insert("name".into(), json!(c.name));
            opt(&mut m, "description", &c.description);
            m.insert("active_by_default".into(), json!(c.active_by_default));
            m.insert("required".into(), json!(c.required));
            // Only when not plain: templates without roles keep their hash.
            if c.role != crate::types::ClassRole::Plain {
                m.insert("role".into(), json!(c.role.tag()));
            }
            if let Some(o) = c.display_order {
                m.insert("display_order".into(), json!(o));
            }
            if !c.dimensions.is_empty() {
                let dims: Vec<Value> = c
                    .dimensions
                    .iter()
                    .map(|d| match d {
                        DimRef::Class(n) => json!(n),
                        DimRef::Set { class_set } => json!({ "class_set": class_set }),
                    })
                    .collect();
                m.insert("dimensions".into(), Value::Array(dims));
            }
            // Relevance rules in canonical form (only when present:
            // templates without rules keep their hash).
            let rel = canonical_relevance(c);
            if !rel.is_empty() {
                let arr: Vec<Value> = rel
                    .iter()
                    .map(|(p, sources)| {
                        let within: Vec<Value> = sources
                            .iter()
                            .map(|(c, q)| json!({"class": c, "positions": q}))
                            .collect();
                        json!({"positions": p, "within": within})
                    })
                    .collect();
                m.insert("relevance".into(), Value::Array(arr));
            }
            // Colours and direction only when declared (templates without
            // them keep their hash); a declared empty map is kept: it is
            // the explicit removal, not the absent "no opinion".
            if let Some(col) = &c.colors {
                let mut cm = Map::new();
                opt(&mut cm, "text", &col.text);
                opt(&mut cm, "fill", &col.fill);
                opt(&mut cm, "outline", &col.outline);
                m.insert("colors".into(), Value::Object(cm));
            }
            if let Some(d) = &c.direction {
                m.insert("direction".into(), direction_json(d));
            }
            // Shape, size and badge only when declared (`none` included:
            // it is the explicit removal).
            for (key, v, _) in class_words(c) {
                opt(&mut m, key, v);
            }
            let mut params: Vec<&Parameter> = c.parameters.iter().collect();
            params.sort_by_key(|p| fold(&p.name));
            if !params.is_empty() {
                let parr: Vec<Value> = params
                    .iter()
                    .map(|p| {
                        let mut pm = Map::new();
                        pm.insert("name".into(), json!(p.name));
                        opt(&mut pm, "description", &p.description);
                        // Explicit types normalize through the SAME elision
                        // rule export applies (types_elidable): an explicit
                        // block inference would reproduce is omitted, so
                        // source and export hash identically either way.
                        let bound_list = p
                            .value_list
                            .as_deref()
                            .and_then(|n| lists_by_name.get(&fold(n)).copied());
                        if let Some(types) = &p.types {
                            if !types_elidable(types, bound_list) {
                                let mut sorted: Vec<&TypeDecl> = types.iter().collect();
                                sorted.sort_by_key(|ty| ty.match_key());
                                pm.insert(
                                    "types".into(),
                                    Value::Array(
                                        sorted.iter().map(|ty| type_member_json(ty)).collect(),
                                    ),
                                );
                            }
                        }
                        opt(&mut pm, "value_list", &p.value_list);
                        // Only a VALUE is state; `default: null` is a pure
                        // clear INSTRUCTION and never enters the normalized
                        // model (D12 — a clearing template and an omitting
                        // one hash identically, matching the post-clear DB).
                        if let Some(dv) = p.default.value() {
                            pm.insert(
                                "default".into(),
                                json!({"kind": dv.kind,
                                       "value": lit_value_json(&dv.value, &dv.kind)}),
                            );
                        }
                        opt(&mut pm, "unit", &p.unit);
                        opt(&mut pm, "group", &p.group);
                        pm.insert("required".into(), json!(p.required));
                        if let Some(o) = p.display_order {
                            pm.insert("display_order".into(), json!(o));
                        }
                        Value::Object(pm)
                    })
                    .collect();
                m.insert("parameters".into(), Value::Array(parr));
            }
            Value::Object(m)
        })
        .collect();
    root.insert("classes".into(), Value::Array(carr));

    // audit rules (shared with the reconcile diff and the persisted D4 doc).
    if let Some(rules) = normalized_audit_rules(t) {
        root.insert("audit_rules".into(), rules);
    }

    // seed: entities sorted by (class, effective name).
    if let Some(seed) = &t.seed {
        let mut sm = Map::new();
        if !seed.entities.is_empty() {
            let mut es: Vec<&SeedEntity> = seed.entities.iter().collect();
            es.sort_by_key(|e| (fold(&e.class), fold(&e.effective_name())));
            let arr: Vec<Value> = es
                .iter()
                .map(|e| {
                    let mut m = Map::new();
                    m.insert("class".into(), json!(e.class));
                    m.insert("name".into(), json!(e.effective_name()));
                    if let Some(els) = &e.elements {
                        m.insert("elements".into(), json!(els));
                    }
                    opt(&mut m, "description", &e.description);
                    Value::Object(m)
                })
                .collect();
            sm.insert("entities".into(), Value::Array(arr));
        }
        if !sm.is_empty() {
            root.insert("seed".into(), Value::Object(sm));
        }
    }
    // migrations: EXCLUDED (module docs).
    Value::Object(root)
}

/// The canonical JSON form of the `audit_rules:` block: rules sorted by
/// (class, selector), `when` keys canonical (BTreeMap), `require` lists
/// sorted. This exact value is persisted under the reserved `audit_rules`
/// metadata key and compared by the reconcile diff — one normalization, three
/// uses (hash, storage, diff), so they cannot drift.
pub fn normalized_audit_rules(t: &Template) -> Option<Value> {
    normalize_audit_rules(t.audit_rules.as_ref()?)
}

/// [`normalized_audit_rules`] over the block itself: the one canonical form
/// of an `audit_rules` document, also used when a class or parameter rename
/// rewrites the stored document, so a
/// rewritten document is exactly what a template with those names stores.
pub fn normalize_audit_rules(rules: &AuditRules) -> Option<Value> {
    if rules.conditional_requirements.is_empty() {
        return None;
    }
    let mut rs: Vec<&ConditionalRequirement> = rules.conditional_requirements.iter().collect();
    rs.sort_by_key(|r| (fold(&r.class), fold(&r.selector)));
    let arr: Vec<Value> = rs
        .iter()
        .map(|r| {
            let when: Map<String, Value> = r
                .when
                .iter()
                .map(|(k, w)| {
                    let mut req = w.require.clone();
                    req.sort_by_key(|s| fold(s));
                    (k.clone(), json!({ "require": req }))
                })
                .collect();
            json!({"class": r.class, "selector": r.selector, "when": Value::Object(when)})
        })
        .collect();
    Some(json!({
        "version": DOCUMENT_VERSION,
        "conditional_requirements": Value::Array(arr),
    }))
}

/// The `version` member of the core's stored JSON documents (`audit_rules`,
/// `presentation`): the shape version of the document. Both documents are
/// internal to nodal-db and its editor; the member lets a reader tell a
/// later shape apart.
pub const DOCUMENT_VERSION: u64 = 1;

/// Parse a stored `audit_rules` document as the IR block: its `version`
/// member is the stored document's, not part of the IR, so it is dropped
/// first.
pub fn parse_audit_rules_doc(doc: &str) -> Result<AuditRules, serde_json::Error> {
    let mut v: Value = serde_json::from_str(doc)?;
    if let Value::Object(m) = &mut v {
        m.remove("version");
    }
    serde_json::from_value(v)
}

/// The `template_content_hash` value: XXH3-64 (the project's one
/// content-hash function, `encoding::content_hash`) over the serialized
/// normalized object model, as 16 lowercase hex digits.
pub fn template_content_hash(t: &Template) -> String {
    let json = serde_json::to_string(&normalized_model(t))
        .expect("normalized model is always serializable");
    format!("{:016x}", xxh3_hash(json.as_bytes()))
}
