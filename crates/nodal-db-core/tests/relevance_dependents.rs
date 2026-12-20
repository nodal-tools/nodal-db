//! `delete_dependents` (specs/membership_roles_2026-12-20.md §18 Q4): an
//! opt-in on object deletes and purges that widens the save to the entities
//! its deletes leave without relevance support, transitively. RESTRICT
//! (refuse the save) stays the default.

use std::path::{Path, PathBuf};

use duckdb::Connection;

use nodal_db_core::api::{commit, commit_structural, delete_objects, purge, ChangeSet};
use nodal_db_core::error::DbError;
use nodal_db_core::schema_init::init_schema;
use nodal_db_core::types::{
    ClassRole, ObjectDeleteKey, ObjectDeleteOpts, ObjectKind, ObjectRef, PurgeRequest, PurgeScope,
    RelevanceSource, StructuralChange as SC, WriteOptions,
};

const U: &str = "tester";
const FG: &str = "flowGroup__unit__node";

fn save(db: &Path, changes: Vec<SC>) {
    commit_structural(db, changes, U, "s", WriteOptions::default()).unwrap();
}

fn class(name: &str, dims: &[&str], role: ClassRole) -> SC {
    SC::CreateClass {
        name: name.into(),
        dims: dims.iter().map(|d| d.to_string()).collect(),
        description: None,
        role: Some(role),
    }
}

fn entity(class: &str, name: &str) -> SC {
    SC::CreateEntity {
        class: class.into(),
        name: Some(name.into()),
        elements: Vec::new(),
        description: None,
    }
}

fn link(class: &str, elements: &[&str]) -> SC {
    SC::CreateEntity {
        class: class.into(),
        name: None,
        elements: elements.iter().map(|e| e.to_string()).collect(),
        description: None,
    }
}

fn rule(class: &str, positions: &[u32], within: &[(&str, &[u32])]) -> SC {
    SC::SetRelevanceRule {
        class: class.into(),
        positions: positions.to_vec(),
        within: within
            .iter()
            .map(|(c, q)| RelevanceSource {
                class: c.to_string(),
                positions: q.to_vec(),
            })
            .collect(),
    }
}

fn del_entity(
    class: &str,
    name: &str,
    delete_dependents: bool,
) -> (ObjectDeleteKey, ObjectDeleteOpts) {
    (
        ObjectDeleteKey {
            kind: ObjectKind::Entity,
            class: Some(class.into()),
            target: ObjectRef::Name(name.into()),
        },
        ObjectDeleteOpts {
            cascade: true,
            delete_dependents,
        },
    )
}

/// The hand fixture with a member fg__u1__n1 over the arc u1__n1, and a
/// second ruled class `fg_note [flowGroup, unit, node]` whose entities must
/// be flowGroup__unit__node members (1, 2, 3): note__u1 over fg__u1__n1.
fn fixture(dir: &Path) -> PathBuf {
    let db = dir.join("d.duckdb");
    init_schema(&db).unwrap();
    save(
        &db,
        vec![
            class("unit", &[], ClassRole::Plain),
            class("node", &[], ClassRole::Plain),
            class("flowGroup", &[], ClassRole::Group),
            class("unit__inputNode", &["unit", "node"], ClassRole::Plain),
            class(FG, &["flowGroup", "unit", "node"], ClassRole::Membership),
            class("fg_note", &["flowGroup", "unit", "node"], ClassRole::Plain),
            entity("unit", "u1"),
            entity("unit", "u9"),
            entity("node", "n1"),
            entity("flowGroup", "fg"),
            link("unit__inputNode", &["u1", "n1"]),
            link("unit__inputNode", &["u9", "n1"]),
            rule(FG, &[2, 3], &[("unit__inputNode", &[1, 2])]),
            rule("fg_note", &[1, 2, 3], &[(FG, &[1, 2, 3])]),
            link(FG, &["fg", "u1", "n1"]),
            link(FG, &["fg", "u9", "n1"]),
            SC::CreateEntity {
                class: "fg_note".into(),
                name: Some("note__u1".into()),
                elements: vec!["fg".into(), "u1".into(), "n1".into()],
                description: None,
            },
        ],
    );
    db
}

fn current(db: &Path, class: &str) -> Vec<String> {
    let conn = Connection::open(db).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT e.name FROM entity_current e JOIN entity_class_current c \
             ON c.id = e.entity_class_id WHERE c.name = ? ORDER BY e.name",
        )
        .unwrap();
    let v = stmt
        .query_map([class], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    drop(stmt);
    conn.close().unwrap();
    v
}

#[test]
fn delete_dependents_widens_the_delete_transitively_and_reports_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    // RESTRICT by default.
    let err = delete_objects(
        &db,
        vec![del_entity("unit__inputNode", "u1__n1", false)],
        U,
        "d",
        WriteOptions::default(),
    )
    .unwrap_err();
    assert!(matches!(err, DbError::RelevanceViolation { .. }), "{err}");

    // Opt in: fg__u1__n1 goes, and with it note__u1 (whose support was
    // fg__u1__n1).
    let r = delete_objects(
        &db,
        vec![del_entity("unit__inputNode", "u1__n1", true)],
        U,
        "d",
        WriteOptions::default(),
    )
    .unwrap();
    let widened: Vec<(String, String)> = r
        .deleted_dependents
        .iter()
        .map(|d| (d.class.clone(), d.entity.clone()))
        .collect();
    assert_eq!(
        widened,
        vec![
            (FG.to_string(), "fg__u1__n1".to_string()),
            ("fg_note".to_string(), "note__u1".to_string()),
        ]
    );
    assert_eq!(
        r.deleted_dependents[0].support,
        ("unit__inputNode".to_string(), "u1__n1".to_string())
    );
    assert_eq!(current(&db, FG), vec!["fg__u9__n1"]);
    assert!(current(&db, "fg_note").is_empty());
    assert_eq!(current(&db, "unit__inputNode"), vec!["u9__n1"]);
}

#[test]
fn delete_dependents_does_not_excuse_a_created_entity() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let err = commit(
        &db,
        ChangeSet {
            structural: vec![entity("unit", "u5"), link(FG, &["fg", "u5", "n1"])],
            object_deletes: vec![del_entity("unit__inputNode", "u1__n1", true)],
            ..ChangeSet::default()
        },
        U,
        "d",
        WriteOptions::default(),
    )
    .unwrap_err();
    let DbError::RelevanceViolation { violations, .. } = &err else {
        panic!("{err}")
    };
    assert_eq!(violations.len(), 1);
    assert_eq!(violations[0].entity, "fg__u5__n1");
    assert_eq!(
        current(&db, FG),
        vec!["fg__u1__n1", "fg__u9__n1"],
        "rolled back"
    );
}

#[test]
fn a_purge_with_delete_dependents_widens_too() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let mut req = PurgeRequest::new(PurgeScope::Entities {
        class: Some("unit__inputNode".into()),
    });
    assert!(purge(&db, vec![req.clone()], U, "p", WriteOptions::default()).is_err());
    req.delete_dependents = true;
    let r = purge(&db, vec![req], U, "p", WriteOptions::default()).unwrap();
    assert_eq!(r.deleted_dependents.len(), 3, "{:?}", r.deleted_dependents);
    assert!(current(&db, FG).is_empty());
    assert!(current(&db, "fg_note").is_empty());
}
