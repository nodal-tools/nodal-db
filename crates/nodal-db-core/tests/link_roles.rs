//! Link classes (`specs/link_roles_PLAN.md`; schema 9, read surface 2.10):
//! a class is a link class only when its role is `requires` or `excludes`
//! (`entity_class.role`, set by `verbs::set_class_role`, a `CreateClass` /
//! `SetClassRole` structural change or a template's `role:`), never because
//! of its name. A link is a 2-D entity (a, b):
//!
//! - `requires`: "a requires b". In a scenario where the link applies, an
//!   explicit deactivation of b (own row, or propagated to b) makes a
//!   inactive unless a has its own row (`requires_edge`,
//!   `entity_activation_resolved`, `audit_requires_cycle`).
//! - `excludes`: "a excludes b": advisory only (`excludes_edge`,
//!   `audit_excludes_violation`); no effect on resolution.
//! - A link applies per its own activation rows only (else its class
//!   default): links are never switched off by propagation or by the
//!   element rule, so a link's parameters stay readable while an endpoint
//!   is inactive, and a scenario can switch a link off.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use duckdb::arrow::array::{ArrayRef, Float64Array, StringArray};
use duckdb::arrow::datatypes::{DataType, Field, Schema};
use duckdb::arrow::record_batch::RecordBatch;
use duckdb::Connection;

use nodal_db_core::api::{
    commit, commit_structural, delete_objects, head_commit, ChangeSet, Segment,
};
use nodal_db_core::error::DbError;
use nodal_db_core::schema_init::init_schema_with_default;
use nodal_db_core::template::{apply, export, parse_str, plan, ApplyOptions, MigrationRegistry};
use nodal_db_core::types::{
    ClassRole, ObjectDeleteKey, ObjectDeleteOpts, ObjectKind, ObjectRef, StructuralChange as SC,
    WriteOptions,
};
use nodal_db_core::verbs::{
    ensure_alternative, ensure_class, ensure_entity, set_class_active_by_default, set_class_role,
    set_entity_activation, set_scenario_alternatives,
};

const U: &str = "tester";
const REQ: ClassRole = ClassRole::Requires;
const EXC: ClassRole = ClassRole::Excludes;

/// Plants p1, p2, gens g1, g2 and a 2-D class `gen_plant` (gen, plant),
/// plain. The link g1__p1 exists. Alternatives Base (the default), `off`
/// (p1 switched off), `nolink`; scenarios `on` [Base], `off` [Base, off].
fn fixture(dir: &Path) -> PathBuf {
    let db = dir.join("l.duckdb");
    init_schema_with_default(&db, Some("Base")).unwrap();
    ensure_class(&db, "plant", &[], U).unwrap();
    ensure_class(&db, "gen", &[], U).unwrap();
    ensure_class(&db, "gen_plant", &["gen".into(), "plant".into()], U).unwrap();
    for p in ["p1", "p2"] {
        ensure_entity(&db, "plant", Some(p), &[], U).unwrap();
    }
    for g in ["g1", "g2"] {
        ensure_entity(&db, "gen", Some(g), &[], U).unwrap();
    }
    ensure_entity(&db, "gen_plant", None, &["g1".into(), "p1".into()], U).unwrap();
    ensure_alternative(&db, "off", None, U).unwrap();
    ensure_alternative(&db, "nolink", None, U).unwrap();
    set_scenario_alternatives(&db, "on", &["Base".into()], U).unwrap();
    set_scenario_alternatives(&db, "off", &["Base".into(), "off".into()], U).unwrap();
    set_entity_activation(&db, "plant", "p1", "off", Some(false), U).unwrap();
    db
}

/// "on/own", "off/propagated", ... of `entity` in `scenario`.
fn act(db: &Path, scenario: &str, entity: &str) -> String {
    let conn = Connection::open(db).unwrap();
    let v = conn
        .query_row(
            "SELECT CASE WHEN a.active THEN 'on/' ELSE 'off/' END || a.active_source \
             FROM entity_activation_in(?) a JOIN entity e ON e.id = a.entity_id \
             WHERE e.name = ?",
            [scenario, entity],
            |r| r.get(0),
        )
        .unwrap_or_else(|e| panic!("{scenario} {entity}: {e}"));
    conn.close().unwrap();
    v
}

fn q_i64(db: &Path, sql: &str) -> i64 {
    let conn = Connection::open(db).unwrap();
    let v = conn.query_row(sql, [], |r| r.get(0)).unwrap();
    conn.close().unwrap();
    v
}

fn strings(db: &Path, sql: &str) -> Vec<String> {
    let conn = Connection::open(db).unwrap();
    let mut st = conn.prepare(sql).unwrap();
    let v = st
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    drop(st);
    conn.close().unwrap();
    v
}

/// `scenario:link:a:b` rows of the excludes audit, sorted.
fn violations(db: &Path) -> Vec<String> {
    strings(
        db,
        "SELECT s.name || ':' || l.name || ':' || a.name || ':' || b.name \
         FROM audit_excludes_violation x \
         JOIN scenario s ON s.id = x.scenario_id \
         JOIN entity l ON l.id = x.link_id \
         JOIN entity a ON a.id = x.entity_id \
         JOIN entity b ON b.id = x.excluded_id ORDER BY 1",
    )
}

fn with_role(db: &Path, role: &str) -> Vec<String> {
    strings(
        db,
        &format!("SELECT name FROM entity_class_current WHERE role = '{role}' ORDER BY name"),
    )
}

fn write_p(db: &Path, class: &str, alternative: &str, entities: &[&str]) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("entity", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
    ]));
    let vals: Vec<f64> = (1..=entities.len()).map(|i| i as f64).collect();
    commit(
        db,
        ChangeSet {
            segments: vec![Segment {
                class: class.into(),
                parameter: "share".into(),
                alternative: alternative.into(),
                batches: vec![RecordBatch::try_new(
                    schema,
                    vec![
                        Arc::new(StringArray::from(entities.to_vec())) as ArrayRef,
                        Arc::new(Float64Array::from(vals)) as ArrayRef,
                    ],
                )
                .unwrap()],
                domains: vec![],
            }],
            ..Default::default()
        },
        U,
        "values",
        WriteOptions::default(),
    )
    .unwrap();
}

fn save(db: &Path, changes: Vec<SC>) {
    commit_structural(db, changes, U, "save", WriteOptions::default()).unwrap();
}

#[test]
fn a_class_name_means_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    ensure_class(&db, "requires_plant", &["gen".into(), "plant".into()], U).unwrap();
    ensure_entity(&db, "requires_plant", None, &["g2".into(), "p1".into()], U).unwrap();
    assert_eq!(act(&db, "off", "g1"), "on/default");
    assert_eq!(act(&db, "off", "g2"), "on/default");
    assert_eq!(q_i64(&db, "SELECT count(*) FROM requires_edge"), 0);
    // links of a plain class are ordinary 2-D entities: the element rule
    assert_eq!(act(&db, "off", "g1__p1"), "off/element");
}

#[test]
fn a_requires_link_reads_a_requires_b() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    set_class_role(&db, "GEN_PLANT", REQ, false, U).unwrap();
    assert_eq!(
        strings(
            &db,
            "SELECT l.name || ':' || a.name || ':' || b.name FROM requires_edge r \
             JOIN entity l ON l.id = r.link_id JOIN entity a ON a.id = r.entity_id \
             JOIN entity b ON b.id = r.required_id"
        ),
        vec!["g1__p1:g1:p1".to_string()]
    );
    // p1 (b) off => g1 (a) off; the link itself stays active
    assert_eq!(act(&db, "off", "p1"), "off/own");
    assert_eq!(act(&db, "off", "g1"), "off/propagated");
    assert_eq!(act(&db, "off", "g1__p1"), "on/default");
    assert_eq!(act(&db, "on", "g1"), "on/default");

    // never the other way: g1 off leaves p1 alone
    ensure_alternative(&db, "g_off", None, U).unwrap();
    set_scenario_alternatives(&db, "g_off", &["Base".into(), "g_off".into()], U).unwrap();
    set_entity_activation(&db, "gen", "g1", "g_off", Some(false), U).unwrap();
    assert_eq!(act(&db, "g_off", "g1"), "off/own");
    assert_eq!(act(&db, "g_off", "p1"), "on/default");

    // own row on a wins (a barrier)
    set_entity_activation(&db, "gen", "g1", "off", Some(true), U).unwrap();
    assert_eq!(act(&db, "off", "g1"), "on/own");

    // idempotent: no commit for no change
    let head = head_commit(&db).unwrap();
    set_class_role(&db, "gen_plant", REQ, false, U).unwrap();
    assert_eq!(head_commit(&db).unwrap(), head);
}

#[test]
fn a_scenario_switches_a_requires_link_off_by_its_own_row() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    set_class_role(&db, "gen_plant", REQ, false, U).unwrap();
    set_entity_activation(&db, "gen_plant", "g1__p1", "nolink", Some(false), U).unwrap();
    set_scenario_alternatives(
        &db,
        "off_nolink",
        &["Base".into(), "off".into(), "nolink".into()],
        U,
    )
    .unwrap();
    assert_eq!(act(&db, "off_nolink", "g1__p1"), "off/own");
    assert_eq!(act(&db, "off_nolink", "p1"), "off/own");
    assert_eq!(
        act(&db, "off_nolink", "g1"),
        "on/default",
        "the link does not apply"
    );
    assert_eq!(
        act(&db, "off", "g1"),
        "off/propagated",
        "other scenarios unchanged"
    );
    // a higher-ranked alternative switches it back on
    ensure_alternative(&db, "relink", None, U).unwrap();
    set_entity_activation(&db, "gen_plant", "g1__p1", "relink", Some(true), U).unwrap();
    set_scenario_alternatives(
        &db,
        "off_nolink",
        &[
            "Base".into(),
            "off".into(),
            "nolink".into(),
            "relink".into(),
        ],
        U,
    )
    .unwrap();
    assert_eq!(act(&db, "off_nolink", "g1"), "off/propagated");
}

#[test]
fn a_default_inactive_link_class_applies_only_where_switched_on() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    set_class_role(&db, "gen_plant", REQ, false, U).unwrap();
    set_class_active_by_default(&db, "gen_plant", false, U).unwrap();
    assert_eq!(act(&db, "off", "g1__p1"), "off/default");
    assert_eq!(act(&db, "off", "g1"), "on/default");
    set_entity_activation(&db, "gen_plant", "g1__p1", "off", Some(true), U).unwrap();
    assert_eq!(act(&db, "off", "g1__p1"), "on/own");
    assert_eq!(act(&db, "off", "g1"), "off/propagated");
}

#[test]
fn link_parameters_stay_readable_while_an_endpoint_is_inactive() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    set_class_role(&db, "gen_plant", EXC, false, U).unwrap();
    write_p(&db, "gen_plant", "Base", &["g1__p1"]);
    let rows = |sql: &str| strings(&db, sql);
    assert_eq!(
        rows("SELECT entity FROM resolved_value_rows('off')"),
        vec!["g1__p1".to_string()],
        "p1 is off, the link is not (links are exempt from the element rule)"
    );
    // switched off by its own row, the link's values go
    set_entity_activation(&db, "gen_plant", "g1__p1", "off", Some(false), U).unwrap();
    assert!(rows("SELECT entity FROM resolved_value_rows('off')").is_empty());
    assert_eq!(
        rows("SELECT entity FROM resolved_value_rows('off', include_inactive := TRUE)"),
        vec!["g1__p1".to_string()]
    );
}

/// Link entities take their activation from their own rows only: a group
/// switched off does not switch off a link that is its member (only the
/// membership entity over the link goes, by the element rule), nor does a
/// requires link
/// whose `a` is a link. An entity with a link as an element looks at the
/// link's activation, not at the link's endpoints.
#[test]
fn links_are_never_switched_off_by_propagation_or_through_their_endpoints() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    set_class_role(&db, "gen_plant", REQ, false, U).unwrap();
    // a group of links, switched off in `off`
    save(
        &db,
        vec![SC::CreateClass {
            name: "links".into(),
            dims: vec![],
            description: None,
            role: Some(ClassRole::Group),
        }],
    );
    ensure_entity(&db, "links", Some("L"), &[], U).unwrap();
    ensure_class(
        &db,
        "links__gen_plant",
        &["links".into(), "gen_plant".into()],
        U,
    )
    .unwrap();
    ensure_entity(
        &db,
        "links__gen_plant",
        None,
        &["L".into(), "g1__p1".into()],
        U,
    )
    .unwrap();
    set_entity_activation(&db, "links", "L", "off", Some(false), U).unwrap();
    // a link class whose `a` is a gen_plant link: (gen_plant, plant)
    ensure_class(&db, "meta", &["gen_plant".into(), "plant".into()], U).unwrap();
    set_class_role(&db, "meta", REQ, false, U).unwrap();
    ensure_entity(&db, "meta", None, &["g1__p1".into(), "p1".into()], U).unwrap();
    // a plain 2-D class over the link class
    ensure_class(&db, "tag", &["gen_plant".into(), "gen".into()], U).unwrap();
    ensure_entity(&db, "tag", None, &["g1__p1".into(), "g2".into()], U).unwrap();

    assert_eq!(act(&db, "off", "L"), "off/own");
    assert_eq!(act(&db, "off", "L__g1__p1"), "off/element");
    assert_eq!(act(&db, "off", "g1__p1"), "on/default");
    assert_eq!(act(&db, "off", "g1"), "off/propagated");
    assert_eq!(
        act(&db, "off", "g1__p1__g2"),
        "on/default",
        "the link is active, though its endpoint p1 is not"
    );
    // the link switched off: the entity over it follows (element rule)
    set_entity_activation(&db, "gen_plant", "g1__p1", "nolink", Some(false), U).unwrap();
    set_scenario_alternatives(&db, "nl", &["Base".into(), "nolink".into()], U).unwrap();
    assert_eq!(act(&db, "nl", "g1__p1__g2"), "off/element");
    // an explicitly deactivated link seeds propagation like any entity:
    // nothing requires it here, so only itself and the entity over it
    assert_eq!(act(&db, "nl", "g1"), "on/default");
}

#[test]
fn excludes_is_advisory_and_audited_where_the_link_applies() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    ensure_class(&db, "gen_not_plant", &["gen".into(), "plant".into()], U).unwrap();
    set_class_role(&db, "gen_not_plant", EXC, false, U).unwrap();
    ensure_entity(&db, "gen_not_plant", None, &["g2".into(), "p1".into()], U).unwrap();
    ensure_entity(&db, "gen_not_plant", None, &["g2".into(), "p2".into()], U).unwrap();
    assert_eq!(q_i64(&db, "SELECT count(*) FROM excludes_edge"), 2);
    // `on`: both pairs active; `off`: p1 off, so only g2/p2
    assert_eq!(
        violations(&db),
        vec![
            "off:g2__p2:g2:p2".to_string(),
            "on:g2__p1:g2:p1".into(),
            "on:g2__p2:g2:p2".into(),
        ]
    );
    // no resolution effect
    assert_eq!(act(&db, "on", "g2"), "on/default");
    assert_eq!(act(&db, "on", "p2"), "on/default");
    // a link switched off in a scenario is not audited there
    set_entity_activation(&db, "gen_not_plant", "g2__p2", "off", Some(false), U).unwrap();
    assert_eq!(
        violations(&db),
        vec!["on:g2__p1:g2:p1".to_string(), "on:g2__p2:g2:p2".into()]
    );
    // an endpoint switched off by propagation clears the violation
    set_class_role(&db, "gen_plant", REQ, false, U).unwrap();
    ensure_entity(&db, "gen_plant", None, &["g2".into(), "p1".into()], U).unwrap();
    // g2 requires p1; p1 off in `off` => g2 off; `on` unchanged
    assert_eq!(act(&db, "off", "g2"), "off/propagated");
    // the same filter on scenario_id gives the same rows
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM audit_excludes_violation \
             WHERE scenario_id = (SELECT id FROM scenario WHERE name = 'on')"
        ),
        2
    );
    // a file without excludes links has no rows
    set_class_role(&db, "gen_not_plant", ClassRole::Plain, true, U).unwrap();
    assert!(violations(&db).is_empty());
}

/// "a requires b" propagates only an EXPLICIT deactivation of b (own row,
/// or propagated from one). b off by its class default or by the element
/// rule, or a kept on by its own row, leaves a active:
/// `audit_requires_violation` lists exactly those cases.
#[test]
fn requires_propagates_explicit_switch_offs_and_the_audit_lists_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    set_class_role(&db, "gen_plant", REQ, false, U).unwrap();
    let rv = |db: &Path| {
        strings(
            db,
            "SELECT s.name || ':' || l.name || ':' || a.name || ':' || b.name \
             FROM audit_requires_violation x \
             JOIN scenario s ON s.id = x.scenario_id \
             JOIN entity l ON l.id = x.link_id \
             JOIN entity a ON a.id = x.entity_id \
             JOIN entity b ON b.id = x.required_id ORDER BY 1",
        )
    };
    // explicit: p1 off in `off` => g1 off, no violation
    assert_eq!(act(&db, "off", "g1"), "off/propagated");
    assert!(rv(&db).is_empty());
    // a's own row keeps it on: a violation
    set_entity_activation(&db, "gen", "g1", "off", Some(true), U).unwrap();
    assert_eq!(rv(&db), vec!["off:g1__p1:g1:p1".to_string()]);
    set_entity_activation(&db, "gen", "g1", "off", None, U).unwrap();
    // b off by the element rule: g2 requires the 2-D p2__p1 (plant_pair),
    // p1 off in `off` => p2__p1 off by the element rule, g2 stays on
    ensure_class(&db, "plant_pair", &["plant".into(), "plant".into()], U).unwrap();
    ensure_entity(&db, "plant_pair", None, &["p2".into(), "p1".into()], U).unwrap();
    ensure_class(&db, "gen_pair", &["gen".into(), "plant_pair".into()], U).unwrap();
    set_class_role(&db, "gen_pair", REQ, false, U).unwrap();
    ensure_entity(&db, "gen_pair", None, &["g2".into(), "p2__p1".into()], U).unwrap();
    assert_eq!(act(&db, "off", "p2__p1"), "off/element");
    assert_eq!(act(&db, "off", "g2"), "on/default");
    assert_eq!(rv(&db), vec!["off:g2__p2__p1:g2:p2__p1".to_string()]);
    // b off by its class default: not a seed (#3010), reported
    set_class_active_by_default(&db, "plant", false, U).unwrap();
    assert_eq!(act(&db, "on", "p1"), "off/default");
    assert_eq!(act(&db, "on", "g1"), "on/default");
    assert!(
        rv(&db).contains(&"on:g1__p1:g1:p1".to_string()),
        "{:?}",
        rv(&db)
    );
    // a link that does not apply is not audited
    set_entity_activation(&db, "gen_plant", "g1__p1", "Base", Some(false), U).unwrap();
    assert!(
        !rv(&db).iter().any(|v| v.contains(":g1__p1:")),
        "{:?}",
        rv(&db)
    );
    // the scenario filter gives the same rows as the whole view
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM audit_requires_violation \
             WHERE scenario_id = (SELECT id FROM scenario WHERE name = 'off')"
        ),
        rv(&db).iter().filter(|v| v.starts_with("off:")).count() as i64
    );
}

#[test]
fn requires_cycles_terminate_and_are_reported() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    ensure_class(&db, "gen_gen", &["gen".into(), "gen".into()], U).unwrap();
    set_class_role(&db, "gen_gen", REQ, false, U).unwrap();
    ensure_entity(&db, "gen_gen", None, &["g1".into(), "g2".into()], U).unwrap();
    ensure_entity(&db, "gen_gen", None, &["g2".into(), "g1".into()], U).unwrap();
    assert_eq!(
        strings(
            &db,
            "SELECT e.name FROM audit_requires_cycle c JOIN entity e ON e.id = c.entity_id ORDER BY 1"
        ),
        vec!["g1".to_string(), "g2".into()]
    );
    ensure_alternative(&db, "g1off", None, U).unwrap();
    set_entity_activation(&db, "gen", "g1", "g1off", Some(false), U).unwrap();
    set_scenario_alternatives(&db, "s", &["Base".into(), "g1off".into()], U).unwrap();
    assert_eq!(act(&db, "s", "g1"), "off/own");
    assert_eq!(act(&db, "s", "g2"), "off/propagated");
    // a cycle is structural: switching a link off does not hide it
    set_entity_activation(&db, "gen_gen", "g2__g1", "Base", Some(false), U).unwrap();
    assert_eq!(q_i64(&db, "SELECT count(*) FROM audit_requires_cycle"), 2);
    // a "cycle" through a link-as-a edge never propagates, so it is not
    // reported: the link g1__p1 requires g1, and g1 requires g1__p1
    set_class_role(&db, "gen_plant", REQ, false, U).unwrap();
    ensure_class(&db, "link_gen", &["gen_plant".into(), "gen".into()], U).unwrap();
    set_class_role(&db, "link_gen", REQ, false, U).unwrap();
    ensure_entity(&db, "link_gen", None, &["g1__p1".into(), "g1".into()], U).unwrap();
    ensure_class(&db, "gen_link", &["gen".into(), "gen_plant".into()], U).unwrap();
    set_class_role(&db, "gen_link", REQ, false, U).unwrap();
    ensure_entity(&db, "gen_link", None, &["g1".into(), "g1__p1".into()], U).unwrap();
    assert_eq!(q_i64(&db, "SELECT count(*) FROM audit_requires_cycle"), 2);
    assert_eq!(q_i64(&db, "SELECT count(*) FROM requires_edge"), 5);
}

/// A group's deactivation does not propagate to its members (a member is
/// an N-D entity over the group, inactive by the element rule); requires
/// links still propagate an explicit deactivation.
#[test]
fn a_group_does_not_propagate_but_requires_does() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(
        &db,
        vec![
            SC::CreateClass {
                name: "region".into(),
                dims: vec![],
                description: None,
                role: Some(ClassRole::Group),
            },
            SC::CreateClass {
                name: "region__plant".into(),
                dims: vec!["region".into(), "plant".into()],
                description: None,
                role: Some(ClassRole::Membership),
            },
            SC::CreateClass {
                name: "region_plant".into(),
                dims: vec!["region".into(), "plant".into()],
                description: None,
                role: Some(REQ),
            },
        ],
    );
    for r in ["R1", "R2"] {
        ensure_entity(&db, "region", Some(r), &[], U).unwrap();
    }
    // R1 ⊃ p2 (a member link); R2 requires p2
    ensure_entity(&db, "region__plant", None, &["R1".into(), "p2".into()], U).unwrap();
    ensure_entity(
        &db,
        "region_plant",
        Some("R2 needs p2"),
        &["R2".into(), "p2".into()],
        U,
    )
    .unwrap();
    ensure_alternative(&db, "r1off", None, U).unwrap();
    set_entity_activation(&db, "region", "R1", "r1off", Some(false), U).unwrap();
    set_scenario_alternatives(&db, "s", &["Base".into(), "r1off".into()], U).unwrap();
    assert_eq!(act(&db, "s", "R1"), "off/own");
    assert_eq!(act(&db, "s", "R1__p2"), "off/element");
    assert_eq!(
        act(&db, "s", "p2"),
        "on/default",
        "no propagation to members"
    );
    assert_eq!(act(&db, "s", "R2"), "on/default");
    // p2 switched off explicitly: the requires link carries it to R2
    set_entity_activation(&db, "plant", "p2", "r1off", Some(false), U).unwrap();
    assert_eq!(act(&db, "s", "R2"), "off/propagated");
    assert_eq!(act(&db, "s", "R2 needs p2"), "on/default");
}

#[test]
fn leaving_a_link_role_with_links_needs_the_flag() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    set_class_role(&db, "gen_plant", REQ, false, U).unwrap();
    for (to, flag) in [
        (ClassRole::Plain, false),
        (EXC, false),
        (ClassRole::Group, false),
    ] {
        let err = set_class_role(&db, "gen_plant", to, flag, U).unwrap_err();
        let want = if to == ClassRole::Group {
            "role group needs 0"
        } else {
            "requires class with 1"
        };
        assert!(
            matches!(&err, DbError::Api(m) if m.contains(want)),
            "{to}: {err}"
        );
    }
    // with the flag: excludes; the link no longer propagates
    set_class_role(&db, "gen_plant", EXC, true, U).unwrap();
    assert_eq!(with_role(&db, "excludes"), vec!["gen_plant".to_string()]);
    assert_eq!(act(&db, "off", "g1"), "on/default");
    let err = set_class_role(&db, "gen_plant", ClassRole::Plain, false, U).unwrap_err();
    assert!(
        matches!(&err, DbError::Api(m) if m.contains("excludes class with 1")),
        "{err}"
    );
    // as a plain class the link is an ordinary 2-D entity again
    set_class_role(&db, "gen_plant", ClassRole::Plain, true, U).unwrap();
    assert_eq!(act(&db, "off", "g1__p1"), "off/element");
    // an empty link class changes role freely
    ensure_class(&db, "spare", &["gen".into(), "plant".into()], U).unwrap();
    set_class_role(&db, "spare", REQ, false, U).unwrap();
    set_class_role(&db, "spare", EXC, false, U).unwrap();
    set_class_role(&db, "spare", ClassRole::Plain, false, U).unwrap();
}

#[test]
fn a_link_class_has_two_dimensions() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    ensure_class(
        &db,
        "trip",
        &["gen".into(), "plant".into(), "gen".into()],
        U,
    )
    .unwrap();
    for role in [REQ, EXC] {
        for class in ["plant", "trip"] {
            let err = set_class_role(&db, class, role, false, U).unwrap_err();
            assert!(
                matches!(&err, DbError::Api(m) if m.contains(&format!("role {role} needs 2"))),
                "{err}"
            );
        }
        let err = set_class_role(&db, "nope", role, false, U).unwrap_err();
        assert!(
            matches!(&err, DbError::Api(m) if m.contains("not found")),
            "{err}"
        );
    }
    let err = commit_structural(
        &db,
        vec![SC::CreateClass {
            name: "lone".into(),
            dims: vec![],
            description: None,
            role: Some(EXC),
        }],
        U,
        "create",
        WriteOptions::default(),
    )
    .unwrap_err();
    assert!(
        matches!(&err, DbError::Api(m) if m.contains("role excludes needs 2")),
        "{err}"
    );
}

/// The `refinement_classes` core key of schema 8 is gone: the DDL no longer
/// lists it, so it is an ordinary user key. The `refinement` role is gone too.
#[test]
fn refinement_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute(
        "INSERT INTO database_property (key, value, owner, valid_from_commit) \
         VALUES ('refinement_classes', '[1]', 'core', 1)",
        [],
    )
    .expect_err("refinement_classes is not a core key any more");
    conn.execute(
        "UPDATE entity_class SET role = 'refinement' WHERE name = 'gen_plant'",
        [],
    )
    .expect_err("the role CHECK refuses refinement");
    conn.close().unwrap();
    assert!(!nodal_db_core::property::CORE_KEYS.contains(&"refinement_classes"));
    assert_eq!(ClassRole::parse("refinement"), None);
}

/// The role is a column of the class row: a rename keeps it, and the links
/// keep propagating; deleting an endpoint closes its links; deleting the
/// class takes the role along.
#[test]
fn the_role_survives_a_rename_and_links_go_with_their_endpoints() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    set_class_role(&db, "gen_plant", REQ, false, U).unwrap();
    commit_structural(
        &db,
        vec![SC::RenameClass {
            current: "gen_plant".into(),
            new_name: "generator_needs_plant".into(),
            description: None,
            allow_on_template: false,
        }],
        U,
        "rename",
        WriteOptions::default(),
    )
    .unwrap();
    assert_eq!(
        with_role(&db, "requires"),
        vec!["generator_needs_plant".to_string()]
    );
    assert_eq!(act(&db, "off", "g1"), "off/propagated");

    let del = |kind: ObjectKind, class: Option<&str>, name: &str| {
        delete_objects(
            &db,
            vec![(
                ObjectDeleteKey {
                    kind,
                    class: class.map(Into::into),
                    target: ObjectRef::Name(name.into()),
                },
                ObjectDeleteOpts {
                    cascade: true,
                    ..Default::default()
                },
            )],
            U,
            "delete",
            WriteOptions::default(),
        )
        .unwrap()
    };
    ensure_entity(
        &db,
        "generator_needs_plant",
        None,
        &["g2".into(), "p2".into()],
        U,
    )
    .unwrap();
    assert_eq!(q_i64(&db, "SELECT count(*) FROM requires_edge"), 2);
    del(ObjectKind::Entity, Some("plant"), "p2");
    assert_eq!(q_i64(&db, "SELECT count(*) FROM requires_edge"), 1);
    del(ObjectKind::Class, None, "generator_needs_plant");
    assert!(with_role(&db, "requires").is_empty());
    assert_eq!(q_i64(&db, "SELECT count(*) FROM requires_edge"), 0);
    assert_eq!(act(&db, "off", "g1"), "on/default");
}

fn apply_text(db: &Path, text: &str) -> Result<nodal_db_core::template::ApplyOutcome, DbError> {
    apply(
        db,
        &parse_str(text).unwrap(),
        &MigrationRegistry::new(),
        U,
        "apply",
        &ApplyOptions::default(),
    )
}

/// Templates declare both link roles, export writes them, and leaving
/// `excludes` with links is a plan blocker (as leaving `requires` is,
/// `tests/membership_roles.rs`).
#[test]
fn templates_declare_export_and_guard_link_roles() {
    const V1: &str = r#"
template: {name: links, version: "1"}
classes:
  - name: plant
  - name: unit
  - name: unit_needs_plant
    dimensions: [unit, plant]
    role: requires
  - name: unit_not_plant
    dimensions: [unit, plant]
    role: excludes
seed:
  entities:
    - {class: plant, name: p1}
    - {class: unit, name: u1}
    - {class: unit_not_plant, elements: [u1, p1]}
"#;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("t.duckdb");
    init_schema_with_default(&db, Some("Base")).unwrap();
    assert!(apply_text(&db, V1).unwrap().converged);
    assert_eq!(
        with_role(&db, "requires"),
        vec!["unit_needs_plant".to_string()]
    );
    assert_eq!(
        with_role(&db, "excludes"),
        vec!["unit_not_plant".to_string()]
    );
    let (t, _) = export(&db).unwrap();
    assert!(plan(&db, &t).unwrap().no_op, "export round-trips the roles");

    let v2 = V1.replace(r#"version: "1""#, r#"version: "2""#).replace(
        "    dimensions: [unit, plant]\n    role: excludes\n",
        "    dimensions: [unit, plant]\n    role: requires\n",
    );
    let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
    assert!(
        p.blocked
            .iter()
            .any(|b| b.contains("unit_not_plant") && b.contains("excludes class with 1")),
        "{p}"
    );
    let head = head_commit(&db).unwrap();
    assert!(apply_text(&db, &v2).is_err());
    assert_eq!(head_commit(&db).unwrap(), head);

    // the static shape check
    let bad = V1.replace(
        "  - name: unit\n",
        "  - name: unit\n  - name: lone\n    role: excludes\n",
    );
    let err = nodal_db_core::template::ir::validate(&parse_str(&bad).unwrap())
        .err()
        .expect("role shapes are checked");
    assert!(
        err.to_string().contains("\"lone\": role excludes needs"),
        "{err}"
    );
}
