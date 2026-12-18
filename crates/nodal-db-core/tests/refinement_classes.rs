//! Refinement classes (pre-release review 2, OD-1; class roles, schema 9): a
//! class is a refinement class only when its role is `refinement`
//! (`entity_class.role`, set by `verbs::set_class_role`, a `CreateClass` /
//! `SetClassRole` structural change or a template's `role:`), never because
//! of its name. A refinement link entity (element 1 coarse, element 2 fine)
//! makes an explicit deactivation of the coarse entity propagate to the fine
//! one in every scenario (`realizes_edge`, `entity_activation_resolved`).

use std::path::Path;

use duckdb::Connection;

use nodal_db_core::error::DbError;
use nodal_db_core::types::ClassRole;
use nodal_db_core::verbs::{
    ensure_alternative, ensure_class, ensure_entity, set_class_role, set_entity_activation,
    set_scenario_alternatives,
};
use nodal_db_core::{api::head_commit, schema_init::init_schema};

const U: &str = "tester";

/// plant p1 and gen g1, linked by a 2-D class named `realizes_plant` (the
/// old magic prefix), p1 switched off in scenario s1.
fn fixture(dir: &Path) -> std::path::PathBuf {
    let db = dir.join("r.duckdb");
    init_schema(&db).unwrap();
    ensure_class(&db, "plant", &[], U).unwrap();
    ensure_class(&db, "gen", &[], U).unwrap();
    ensure_class(&db, "realizes_plant", &["plant".into(), "gen".into()], U).unwrap();
    ensure_entity(&db, "plant", Some("p1"), &[], U).unwrap();
    ensure_entity(&db, "gen", Some("g1"), &[], U).unwrap();
    ensure_entity(&db, "realizes_plant", None, &["p1".into(), "g1".into()], U).unwrap();
    ensure_alternative(&db, "Base", None, U).unwrap();
    ensure_alternative(&db, "off", None, U).unwrap();
    set_scenario_alternatives(&db, "s1", &["Base".into(), "off".into()], U).unwrap();
    set_entity_activation(&db, "plant", "p1", "off", Some(false), U).unwrap();
    db
}

/// (active, active_source) of `entity` in scenario s1, and the edge count.
fn g1_state(db: &Path) -> ((bool, String), i64) {
    let conn = Connection::open(db).unwrap();
    let state = conn
        .query_row(
            "SELECT r.active, r.active_source FROM entity_activation_resolved r \
             JOIN entity e ON e.id = r.entity_id AND e.valid_to_commit IS NULL \
             JOIN scenario s ON s.id = r.scenario_id AND s.valid_to_commit IS NULL \
             WHERE e.name = 'g1' AND s.name = 's1'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let edges = conn
        .query_row("SELECT count(*) FROM realizes_edge", [], |r| r.get(0))
        .unwrap();
    conn.close().unwrap();
    (state, edges)
}

/// The current role of every refinement class, by name.
fn refinement_classes(db: &Path) -> Vec<String> {
    let conn = Connection::open(db).unwrap();
    let mut stmt = conn
        .prepare("SELECT name FROM entity_class_current WHERE role = 'refinement' ORDER BY 1")
        .unwrap();
    let v = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    drop(stmt);
    conn.close().unwrap();
    v
}

#[test]
fn a_class_named_realizes_is_not_a_refinement_class() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    assert_eq!(
        g1_state(&db),
        ((true, "default".to_string()), 0),
        "the name prefix `realizes` has no meaning"
    );
}

#[test]
fn a_refinement_class_propagates_deactivation_and_plain_stops_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    set_class_role(&db, "REALIZES_PLANT", ClassRole::Refinement, false, U).unwrap();
    assert_eq!(g1_state(&db), ((false, "propagated".to_string()), 1));
    assert_eq!(refinement_classes(&db), vec!["realizes_plant".to_string()]);

    // Idempotent: no commit for no change.
    let head = head_commit(&db).unwrap();
    set_class_role(&db, "realizes_plant", ClassRole::Refinement, false, U).unwrap();
    assert_eq!(head_commit(&db).unwrap(), head);

    // Any name works.
    ensure_class(&db, "refines", &["plant".into(), "gen".into()], U).unwrap();
    set_class_role(&db, "refines", ClassRole::Refinement, false, U).unwrap();
    assert_eq!(refinement_classes(&db).len(), 2);

    // Leaving the role with links needs the override (the links stay as
    // plain 2-D entities); an empty refinement class leaves it freely.
    let err = set_class_role(&db, "realizes_plant", ClassRole::Plain, false, U).unwrap_err();
    assert!(
        matches!(&err, DbError::Api(m) if m.contains("allow_role_mismatch")),
        "{err}"
    );
    set_class_role(&db, "realizes_plant", ClassRole::Plain, true, U).unwrap();
    set_class_role(&db, "refines", ClassRole::Plain, false, U).unwrap();
    assert!(refinement_classes(&db).is_empty());
    assert_eq!(g1_state(&db), ((true, "default".to_string()), 0));
}

#[test]
fn a_refinement_class_has_two_dimensions() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let err = set_class_role(&db, "plant", ClassRole::Refinement, false, U).unwrap_err();
    assert!(
        matches!(&err, DbError::Api(m) if m.contains("role refinement needs 2")),
        "{err}"
    );
    let err = set_class_role(&db, "nope", ClassRole::Refinement, false, U).unwrap_err();
    assert!(
        matches!(&err, DbError::Api(m) if m.contains("not found")),
        "{err}"
    );
}

/// The `refinement_classes` core key of schema 8 is gone: the DDL no longer
/// lists it, so it is an ordinary user key.
#[test]
fn refinement_classes_is_no_longer_a_core_key() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute(
        "INSERT INTO database_property (key, value, owner, valid_from_commit) \
         VALUES ('refinement_classes', '[1]', 'core', 1)",
        [],
    )
    .expect_err("refinement_classes is not a core key any more");
    conn.close().unwrap();
    assert!(!nodal_db_core::property::CORE_KEYS.contains(&"refinement_classes"));
}

/// The role is a column of the class row: a rename keeps it, and the links
/// keep propagating; deleting the class takes it along.
#[test]
fn the_role_survives_a_class_rename_and_goes_with_a_delete() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    set_class_role(&db, "realizes_plant", ClassRole::Refinement, false, U).unwrap();
    nodal_db_core::api::commit_structural(
        &db,
        vec![nodal_db_core::types::StructuralChange::RenameClass {
            current: "realizes_plant".into(),
            new_name: "plant_generator".into(),
            description: None,
            allow_on_template: false,
        }],
        U,
        "rename",
        nodal_db_core::types::WriteOptions::default(),
    )
    .unwrap();
    assert_eq!(refinement_classes(&db), vec!["plant_generator".to_string()]);
    assert_eq!(g1_state(&db), ((false, "propagated".to_string()), 1));

    nodal_db_core::api::delete_objects(
        &db,
        vec![(
            nodal_db_core::types::ObjectDeleteKey {
                kind: nodal_db_core::types::ObjectKind::Class,
                class: None,
                target: nodal_db_core::types::ObjectRef::Name("plant_generator".into()),
            },
            nodal_db_core::types::ObjectDeleteOpts { cascade: true },
        )],
        U,
        "drop a class",
        nodal_db_core::types::WriteOptions::default(),
    )
    .unwrap();
    assert!(refinement_classes(&db).is_empty());
    assert_eq!(g1_state(&db), ((true, "default".to_string()), 0));
}
