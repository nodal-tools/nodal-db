//! `template export`: re-emit the IR from a loaded database. The
//! exported document and the source template must be **semantically equal
//! after normalization** — parse both, compare [`super::ir::normalized_model`]
//! outputs (the same normalization that feeds `template_content_hash`).
//! Textual equality is NOT the contract (anchors are parse-time, ordering is
//! normalized).
//!
//! Scope notes (v1, flagged in the phase report):
//! - **Seed block = every current entity.** The store does
//!   not mark which entities were vocabulary seed vs user data, so export of
//!   a *populated* DB pulls user entities into the `seed:` block; on a
//!   freshly loaded DB (the round-trip acceptance case) the two coincide
//!   exactly. A dedicated seed marker is a possible later door.
//! - `migrations:` is not persisted (chain transport, not vocabulary state) —
//!   it is absent from exports and excluded from normalization.
//! - Non-scalar defaults and `date_time`/`duration` literals have no v1 IR
//!   form; they surface as export warnings, never silent drops.

use std::collections::BTreeMap;
use std::path::Path;

use serde_json::Value;

use crate::conn::with_read_plain;
use crate::error::DbError;
use crate::types::{fold, ScalarValue};

use super::dbvocab::{read_vocab, DbClass, DbVocab};
use super::ir::{
    AuditRules, Class, ClassColors, ClassSet, DefaultSpec, DefaultValue, DimRef, DimSpec,
    DirectionDecl, DirectionValue, Identity, ListMember, Lit, Parameter, ParameterGroup, Seed,
    SeedEntity, Template, TypeDecl, Unit, ValueList,
};

/// A class's stored shape, size or badge for the export: the word in its stored
/// form; a word this build does not know (a newer build's, or raw SQL) is
/// left out with a warning, so that the exported template applies.
fn export_word(
    c: &super::dbvocab::DbClass,
    key: &str,
    stored: &Option<String>,
    words: &[&'static str],
    warnings: &mut Vec<String>,
) -> Option<String> {
    let w = stored.as_deref()?;
    match crate::class_display::canonical_word(words, w) {
        Some(known) => Some(known.to_string()),
        None => {
            warnings.push(format!(
                "class {}: {key} {w:?} is not a {key} this build knows (expected {}) — \
                 omitted from the export",
                c.name,
                crate::class_display::expected_words(words)
            ));
            None
        }
    }
}

/// The direction rule of a database class as a template declares it. A
/// mapping the template could not declare (a kind the parameter no longer
/// declares, a value no longer in its list) is left out with a warning, so
/// the export loads; a rule naming no parameter of the class (or of the
/// class at its parameter dimension) is left out whole.
fn export_direction(
    v: &DbVocab,
    c: &DbClass,
    value_lists: &[ValueList],
    warnings: &mut Vec<String>,
) -> Option<DirectionDecl> {
    let d = c.direction.as_ref()?;
    // The class whose parameter it is: this one, or the class at the
    // rule's dimension.
    let owner = match d.parameter_dimension {
        None => Some(c),
        Some(k) => match c.dims.get((k as usize).wrapping_sub(1)) {
            Some(super::dbvocab::DbDimRef::Class(n)) => v.classes.get(&fold(n)),
            _ => None,
        },
    };
    let param = match d.parameter_id {
        None => None,
        Some(pid) => match owner.and_then(|o| o.params.values().find(|p| p.id == pid)) {
            Some(p) => Some(p),
            None => {
                warnings.push(format!(
                    "class {}: its direction rule names parameter id {pid}, not a parameter \
                     of the class it reads — omitted from the export",
                    c.name
                ));
                return None;
            }
        },
    };
    let mut values = Vec::new();
    if let Some(p) = param {
        let list = p
            .value_list
            .as_deref()
            .and_then(|l| value_lists.iter().find(|x| fold(&x.name) == fold(l)));
        for ((kind, text), dir) in &d.values {
            let lit = match kind.as_str() {
                "string" => Some(Lit::Str(text.clone())),
                "bool" => Some(Lit::Bool(text == "true")),
                "int" => text.parse().ok().map(Lit::Int),
                _ => None,
            };
            let declared = p
                .types
                .iter()
                .any(|t| t.dims.is_empty() && &t.value_kind == kind);
            let listed = |lit: &Lit| {
                list.is_none_or(|l| {
                    l.members.iter().any(|m| {
                        super::ir::effective_member_kind(m).is_ok_and(|k| &k == kind)
                            && m.value == *lit
                    })
                })
            };
            match lit {
                Some(lit) if declared && listed(&lit) => values.push(DirectionValue {
                    value: lit,
                    direction: *dir,
                }),
                _ => warnings.push(format!(
                    "class {}: direction mapping of {} {text:?} is not a declared value of \
                     parameter {} — omitted from the export",
                    c.name, kind, p.name
                )),
            }
        }
    }
    // A rule whose every mapping was left out keeps its default only.
    let parameter = (!values.is_empty())
        .then(|| param.map(|p| p.name.clone()))
        .flatten();
    Some(DirectionDecl {
        default: d.default,
        dimension: parameter.as_ref().and(d.parameter_dimension),
        parameter,
        values,
    })
}

fn lit_of(v: &ScalarValue) -> Option<(Lit, &'static str)> {
    match v {
        ScalarValue::Float(f) => Some((Lit::Float(*f), "float")),
        ScalarValue::Int(i) => Some((Lit::Int(*i), "int")),
        ScalarValue::Bool(b) => Some((Lit::Bool(*b), "bool")),
        ScalarValue::Str(s) => Some((Lit::Str(s.clone()), "string")),
        _ => None,
    }
}

/// Refuse an export of a database whose live entities of one class share an
/// element tuple (written before the element-tuple rule, or by direct SQL),
/// listing every duplicated tuple and its holders.
fn refuse_duplicate_tuples(v: &DbVocab) -> Result<(), DbError> {
    let mut by_tuple: BTreeMap<(String, Vec<i64>), Vec<&str>> = BTreeMap::new();
    for e in v.entities.values() {
        if !e.element_ids.is_empty() {
            by_tuple
                .entry((fold(&e.class), e.element_ids.clone()))
                .or_default()
                .push(&e.name);
        }
    }
    let dups: Vec<String> = v
        .entities
        .values()
        .filter(|e| !e.element_ids.is_empty())
        .filter_map(|e| {
            let holders = &by_tuple[&(fold(&e.class), e.element_ids.clone())];
            // One line per tuple: at its first holder (by name order).
            (holders.len() > 1 && holders.iter().min() == Some(&e.name.as_str())).then(|| {
                let mut hs: Vec<String> = holders.iter().map(|h| format!("{h:?}")).collect();
                hs.sort();
                format!(
                    "{}: elements [{}] held by {}",
                    e.class,
                    e.elements.join(", "),
                    hs.join(", ")
                )
            })
        })
        .collect();
    if dups.is_empty() {
        return Ok(());
    }
    Err(DbError::Api(format!(
        "template export refused: {} element tuple(s) are held by more than one entity of a \
         class, and the template would not load (one entity per element tuple); rename or \
         delete the duplicates first (the audit_entity_tuple_dup view lists them):\n  - {}",
        dups.len(),
        dups.join("\n  - ")
    )))
}

/// Export the database's current vocabulary as a [`Template`], plus warnings
/// for anything the v1 IR cannot represent. One per-operation RO connection.
pub fn export(db: &Path) -> Result<(Template, Vec<String>), DbError> {
    let mut warnings = Vec::new();
    let vocab = with_read_plain(db, |conn| {
        // An old-layout file is named by its version, never refused with a
        // raw catalog error from a table it lacks.
        crate::property::require_current(conn)?;
        read_vocab(conn, &mut warnings)
    })?;
    let t = template_of(&vocab, &mut warnings)?;
    Ok((t, warnings))
}

/// The stored audit rules restricted to what the exported vocabulary
/// declares: a rule whose class is not exported or whose selector is not a
/// parameter of it is dropped, and so is a `require` entry that is not a
/// parameter of the class, each with a warning, so the exported template
/// loads (the loader refuses such rules). A stale document can arise from
/// direct SQL or a history-free extract; renames rewrite the document.
fn declared_audit_rules(
    mut rules: AuditRules,
    classes: &[Class],
    warnings: &mut Vec<String>,
) -> Option<AuditRules> {
    rules.conditional_requirements.retain_mut(|r| {
        let Some(c) = classes.iter().find(|c| fold(&c.name) == fold(&r.class)) else {
            warnings.push(format!(
                "audit_rules: rule for class {:?} omitted from the export (no such class)",
                r.class
            ));
            return false;
        };
        let has = |p: &str| c.parameters.iter().any(|x| fold(&x.name) == fold(p));
        if !has(&r.selector) {
            warnings.push(format!(
                "audit_rules: rule for class {:?} omitted from the export (selector {:?} is \
                 not a parameter of it)",
                r.class, r.selector
            ));
            return false;
        }
        for w in r.when.0.values_mut() {
            w.require.retain(|p| {
                let ok = has(p);
                if !ok {
                    warnings.push(format!(
                        "audit_rules: class {:?} requires {p:?}, which is not a parameter \
                         of it; omitted from the export",
                        r.class
                    ));
                }
                ok
            });
        }
        true
    });
    if rules.conditional_requirements.is_empty() {
        None
    } else {
        Some(rules)
    }
}

fn template_of(v: &DbVocab, warnings: &mut Vec<String>) -> Result<Template, DbError> {
    let name = v.template_name.clone().unwrap_or_else(|| {
        warnings
            .push("database has no template_name stamped; exporting as \"unnamed\"".to_string());
        "unnamed".to_string()
    });
    let version = v.template_version.clone().unwrap_or_else(|| {
        warnings.push("database has no template_version stamped; exporting as \"0\"".to_string());
        "0".to_string()
    });

    // Presentation document -> groups + per-definition group refs (D8).
    let mut parameter_groups: Vec<ParameterGroup> = Vec::new();
    let mut group_of: std::collections::HashMap<String, String> = Default::default();
    if let Some(Value::Object(doc)) = &v.presentation {
        if let Some(Value::Array(gs)) = doc.get("parameter_groups") {
            for g in gs {
                let (Some(name), color, order) = (
                    g.get("name").and_then(|x| x.as_str()),
                    g.get("color").and_then(|x| x.as_str()),
                    g.get("order").and_then(|x| x.as_i64()),
                ) else {
                    warnings.push(format!("presentation: malformed parameter_group entry {g}"));
                    continue;
                };
                parameter_groups.push(ParameterGroup {
                    name: name.to_string(),
                    color: color.map(|s| s.to_string()),
                    order,
                });
            }
        }
        if let Some(Value::Object(m)) = doc.get("parameter_group_membership") {
            for (k, val) in m {
                if let Some(g) = val.as_str() {
                    group_of.insert(fold(k), g.to_string());
                }
            }
        }
    }

    // Units.
    let mut units: Vec<Unit> = v
        .units
        .values()
        .map(|u| Unit {
            name: u.name.clone(),
            description: u.description.clone(),
            quantity_kind: u.quantity_kind.clone(),
            registry_extras: Default::default(),
        })
        .collect();
    units.sort_by_key(|u| fold(&u.name));

    // Value lists (members in ordinal order; DbVocab already warned about
    // unrepresentable members).
    let mut value_lists: Vec<ValueList> = v
        .value_lists
        .values()
        .map(|l| ValueList {
            name: l.name.clone(),
            description: l.description.clone(),
            members: l
                .members
                .iter()
                .filter_map(|m| {
                    let (lit, kind) = lit_of(&m.value)?;
                    Some(ListMember {
                        value: lit,
                        // Emit the kind only where inference would differ
                        // (int members would infer int; float stays implicit
                        // only when the literal is a float — normalization
                        // reconciles either spelling, so keep it minimal
                        // and always explicit when kinds could ambiguate).
                        kind: if m.value_kind != kind {
                            Some(m.value_kind.clone())
                        } else {
                            None
                        },
                        description: m.description.clone(),
                    })
                })
                .collect(),
        })
        .collect();
    value_lists.sort_by_key(|l| fold(&l.name));

    // Class sets.
    let mut class_sets: Vec<ClassSet> = v
        .class_sets
        .values()
        .map(|s| {
            let mut members = s.members.clone();
            members.sort_by_key(|m| fold(m));
            ClassSet {
                name: s.name.clone(),
                description: s.description.clone(),
                members,
            }
        })
        .collect();
    class_sets.sort_by_key(|s| fold(&s.name));

    // Classes + parameters.
    let mut classes: Vec<Class> = Vec::new();
    for c in v.classes.values() {
        let mut parameters: Vec<Parameter> = Vec::new();
        for p in c.params.values() {
            // Type set: emit explicit `types:` unless the declaration is
            // exactly what value-list inference would reproduce — decided by
            // THE shared elision rule (`ir::types_elidable`), the same rule
            // normalization applies, so an elided export and an explicit
            // source hash identically (review item 11). The check runs
            // against the EXPORTED list; a list with unrepresentable members
            // never elides (its exported members under-represent it).
            let mut types: Option<Vec<TypeDecl>> = if p.types.is_empty() {
                None
            } else {
                Some(
                    p.types
                        .iter()
                        .map(|m| TypeDecl {
                            kind: m.value_kind.clone(),
                            dims: if m.dims.is_empty() {
                                None
                            } else {
                                Some(
                                    m.dims
                                        .iter()
                                        .map(|(n, k)| DimSpec {
                                            name: n.clone(),
                                            kind: k.clone(),
                                        })
                                        .collect(),
                                )
                            },
                        })
                        .collect(),
                )
            };
            if let (Some(list_name), Some(ts)) = (&p.value_list, &types) {
                let fully_represented = v
                    .value_lists
                    .get(&fold(list_name))
                    .map(|l| l.unrepresentable_members == 0)
                    .unwrap_or(false);
                let exported_list = value_lists
                    .iter()
                    .find(|l| fold(&l.name) == fold(list_name));
                if fully_represented && super::ir::types_elidable(ts, exported_list) {
                    types = None; // inference reproduces it (§3.5)
                }
            }
            // D12: export emits a default VALUE or an absent field, never the
            // `default: null` clear instruction (instructions are not state).
            let default = match &p.default {
                None => DefaultSpec::Unspecified,
                Some(d) => match lit_of(&d.value) {
                    Some((lit, _)) => DefaultSpec::Value(DefaultValue {
                        kind: d.value_kind.clone(),
                        value: lit,
                    }),
                    None => {
                        warnings.push(format!(
                            "parameter {}.{}: default kind {:?} has no v1 IR literal form — \
                             omitted from the export",
                            c.name, p.name, d.value_kind
                        ));
                        DefaultSpec::Unspecified
                    }
                },
            };
            parameters.push(Parameter {
                name: p.name.clone(),
                description: p.description.clone(),
                types,
                value_list: p.value_list.clone(),
                default,
                unit: p.unit.clone(),
                group: group_of
                    .get(&fold(&format!("{}.{}", c.name, p.name)))
                    .cloned(),
                required: p.required,
                display_order: p.display_order,
            });
        }
        parameters.sort_by_key(|p| fold(&p.name));
        classes.push(Class {
            name: c.name.clone(),
            description: c.description.clone(),
            active_by_default: c.active_by_default,
            required: c.required,
            role: c.role,
            display_order: c.display_order,
            dimensions: c
                .dims
                .iter()
                .map(|d| {
                    if d.is_set() {
                        DimRef::Set {
                            class_set: d.referent_name().to_string(),
                        }
                    } else {
                        DimRef::Class(d.referent_name().to_string())
                    }
                })
                .collect(),
            parameters,
            relevance: c
                .relevance
                .iter()
                .map(|(p, sources)| crate::template::ir::RelevanceRule {
                    positions: p.clone(),
                    within: sources
                        .iter()
                        .filter_map(|(t, q)| {
                            v.class_name_by_id(*t)
                                .map(|cls| crate::types::RelevanceSource {
                                    class: cls.to_string(),
                                    positions: q.clone(),
                                })
                        })
                        .collect(),
                })
                .collect(),
            colors: c.colors.iter().any(Option::is_some).then(|| ClassColors {
                text: c.colors[0].clone(),
                fill: c.colors[1].clone(),
                outline: c.colors[2].clone(),
            }),
            direction: export_direction(v, c, &value_lists, warnings),
            shape: export_word(c, "shape", &c.shape, crate::types::CLASS_SHAPES, warnings),
            size: export_word(c, "size", &c.size, crate::types::CLASS_SIZES, warnings),
            badge: export_word(c, "badge", &c.badge, crate::types::CLASS_BADGES, warnings),
        });
    }
    classes.sort_by_key(|c| fold(&c.name));

    // Audit rules document.
    let audit_rules: Option<AuditRules> = match &v.audit_rules {
        None => None,
        Some(doc) => match super::ir::parse_audit_rules_doc(doc) {
            Ok(r) => declared_audit_rules(r, &classes, warnings),
            Err(e) => {
                warnings.push(format!(
                    "audit_rules metadata document does not parse as the IR block ({e}); \
                     omitted from the export"
                ));
                None
            }
        },
    };

    // Seed: every current entity (module docs). Two live
    // entities of one class over one element tuple would export two seeds
    // the loader refuses (an N-D entity's identity is its tuple): refuse
    // the export, listing them.
    refuse_duplicate_tuples(v)?;
    let mut entities: Vec<SeedEntity> = v
        .entities
        .values()
        .map(|e| SeedEntity {
            class: e.class.clone(),
            name: Some(e.name.clone()),
            elements: if e.elements.is_empty() {
                None
            } else {
                Some(e.elements.clone())
            },
            description: e.description.clone(),
        })
        .collect();
    entities.sort_by_key(|e| (fold(&e.class), fold(&e.effective_name())));
    let seed = if entities.is_empty() {
        None
    } else {
        // Runtime-visible honesty (review item 15): the store cannot tell
        // vocabulary seed from user data, so this is loud, not a doc footnote.
        warnings.push(format!(
            "seed block carries ALL {} current entities — the \
             store has no vocabulary-seed marker, so exporting a POPULATED database \
             pulls user entities into the template (on a freshly loaded DB the two \
             coincide exactly; a seed marker is a deferred door)",
            entities.len()
        ));
        Some(Seed { entities })
    };

    Ok(Template {
        template: Identity {
            name,
            version,
            description: None,
            engine_schema: None,
            role: None,
        },
        units,
        value_lists,
        parameter_groups,
        class_sets,
        classes,
        audit_rules,
        seed,
        migrations: Vec::new(),
    })
}
