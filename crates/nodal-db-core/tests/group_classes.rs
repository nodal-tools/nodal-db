//! Group classes (editor request G1, `specs/group_classes_PLAN.md`): the
//! core lists the classes whose entities are groups (`verbs::set_class_group`,
//! the core property `nodal:group_classes`, the stable `group_classes` view).
//! A membership row whose group is not of a group class is refused unless
//! the write sets `allow_non_group_class`; such rows are reported by
//! `audit_membership_non_group_class`.

use std::path::{Path, PathBuf};

use duckdb::Connection;

use nodal_db_core::api::{commit_structural, delete_objects, head_commit, purge};
use nodal_db_core::error::DbError;
use nodal_db_core::schema_init::init_schema;
use nodal_db_core::template::{apply, export, parse_str, plan, ApplyOptions, MigrationRegistry};
use nodal_db_core::types::{
    EntityAddr, ObjectDeleteKey, ObjectDeleteOpts, ObjectKind, ObjectRef, PurgeRequest, PurgeScope,
    StructuralChange as SC, WriteOptions,
};
use nodal_db_core::verbs::{
    ensure_alternative, ensure_class, ensure_entity, set_class_group, set_class_refinement,
    GROUP_CLASSES_KEY,
};

const U: &str = "tester";

/// node n1, n2 and region r1 (classes `node`, `region`), a 2-D `node__region`,
/// and alternative `alt`. Nothing is a group class yet.
fn fixture(dir: &Path) -> PathBuf {
    let db = dir.join("g.duckdb");
    init_schema(&db).unwrap();
    ensure_class(&db, "node", &[], U).unwrap();
    ensure_class(&db, "region", &[], U).unwrap();
    ensure_class(&db, "node__region", &["node".into(), "region".into()], U).unwrap();
    ensure_entity(&db, "node", Some("n1"), &[], U).unwrap();
    ensure_entity(&db, "node", Some("n2"), &[], U).unwrap();
    ensure_entity(&db, "region", Some("r1"), &[], U).unwrap();
    ensure_alternative(&db, "alt", None, U).unwrap();
    db
}

fn addr(class: &str, name: &str) -> EntityAddr {
    EntityAddr {
        class: class.into(),
        name: name.into(),
    }
}

fn membership(group: (&str, &str), member: (&str, &str), included: Option<bool>) -> SC {
    SC::SetMembership {
        group: addr(group.0, group.1),
        member: addr(member.0, member.1),
        alternative: None,
        included,
        allow_non_group_class: false,
    }
}

fn allowed(change: SC) -> SC {
    match change {
        SC::SetMembership {
            group,
            member,
            alternative,
            included,
            ..
        } => SC::SetMembership {
            group,
            member,
            alternative,
            included,
            allow_non_group_class: true,
        },
        other => other,
    }
}

fn save(db: &Path, changes: Vec<SC>) -> Result<(), DbError> {
    commit_structural(db, changes, U, "membership", WriteOptions::default()).map(|_| ())
}

fn q_i64(db: &Path, sql: &str) -> i64 {
    let conn = Connection::open(db).unwrap();
    let v = conn.query_row(sql, [], |r| r.get(0)).unwrap();
    conn.close().unwrap();
    v
}

fn group_classes(db: &Path) -> Vec<String> {
    let conn = Connection::open(db).unwrap();
    let mut stmt = conn
        .prepare("SELECT class_name FROM group_classes ORDER BY class_name")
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

fn stored(db: &Path) -> Option<String> {
    nodal_db_core::api::database_property(db, GROUP_CLASSES_KEY).unwrap()
}

fn class_id(db: &Path, name: &str) -> i64 {
    let conn = Connection::open(db).unwrap();
    let id = conn
        .query_row(
            "SELECT id FROM entity_class_current WHERE name = ?",
            [name],
            |r| r.get(0),
        )
        .unwrap();
    conn.close().unwrap();
    id
}

fn audit_count(db: &Path) -> i64 {
    q_i64(db, "SELECT count(*) FROM audit_membership_non_group_class")
}

fn is_api(err: &DbError, needle: &str) -> bool {
    matches!(err, DbError::Api(m) if m.contains(needle))
}

#[test]
fn register_lists_the_class_idempotently_and_unregister_clears_the_key() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    assert!(group_classes(&db).is_empty());
    assert_eq!(stored(&db), None);

    set_class_group(&db, "REGION", true, false, U).unwrap();
    let rid = class_id(&db, "region");
    assert_eq!(stored(&db), Some(format!("[{rid}]")));
    assert_eq!(group_classes(&db), vec!["region".to_string()]);

    let head = head_commit(&db).unwrap();
    set_class_group(&db, "region", true, false, U).unwrap();
    assert_eq!(head_commit(&db).unwrap(), head, "no change, no commit");

    ensure_class(&db, "zone", &[], U).unwrap();
    set_class_group(&db, "zone", true, false, U).unwrap();
    assert_eq!(
        group_classes(&db),
        vec!["region".to_string(), "zone".into()]
    );

    set_class_group(&db, "region", false, false, U).unwrap();
    set_class_group(&db, "zone", false, false, U).unwrap();
    assert_eq!(stored(&db), None, "an empty list clears the key");
    let head = head_commit(&db).unwrap();
    set_class_group(&db, "zone", false, false, U).unwrap();
    assert_eq!(head_commit(&db).unwrap(), head);
}

#[test]
fn only_a_zero_dimensional_existing_class_can_be_registered() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let err = set_class_group(&db, "node__region", true, false, U).unwrap_err();
    assert!(is_api(&err, "only a 0-D class"), "{err}");
    let err = set_class_group(&db, "nope", true, false, U).unwrap_err();
    assert!(is_api(&err, "not found"), "{err}");
    let err = set_class_group(&db, "region", true, false, "").unwrap_err();
    assert!(is_api(&err, "user"), "{err}");
}

#[test]
fn group_and_refinement_registries_are_independent() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    set_class_group(&db, "region", true, false, U).unwrap();
    set_class_refinement(&db, "node__region", true, U).unwrap();
    set_class_refinement(&db, "node__region", false, U).unwrap();
    assert_eq!(group_classes(&db), vec!["region".to_string()]);
    assert_eq!(
        nodal_db_core::api::database_property(&db, "refinement_classes").unwrap(),
        None
    );
}

#[test]
fn membership_with_a_group_outside_the_group_classes_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let head = head_commit(&db).unwrap();
    let err = save(
        &db,
        vec![membership(("region", "r1"), ("node", "n1"), Some(true))],
    )
    .unwrap_err();
    assert!(is_api(&err, "not a group class"), "{err}");
    assert!(is_api(&err, "allow_non_group_class"), "{err}");
    assert_eq!(head_commit(&db).unwrap(), head, "nothing committed");

    // An alternative-scoped row and an exclusion are refused too.
    let mut alt = membership(("region", "r1"), ("node", "n1"), Some(false));
    if let SC::SetMembership { alternative, .. } = &mut alt {
        *alternative = Some("alt".into());
    }
    assert!(save(&db, vec![alt]).is_err());

    set_class_group(&db, "region", true, false, U).unwrap();
    save(
        &db,
        vec![membership(("region", "r1"), ("node", "n1"), Some(true))],
    )
    .unwrap();
    assert_eq!(
        q_i64(&db, "SELECT count(*) FROM membership_current"),
        1,
        "allowed once the class is a group class"
    );
    assert_eq!(audit_count(&db), 0);
}

#[test]
fn the_flag_allows_it_and_the_audit_reports_it_and_closing_needs_no_flag() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(
        &db,
        vec![allowed(membership(
            ("node", "n1"),
            ("node", "n2"),
            Some(true),
        ))],
    )
    .unwrap();
    assert_eq!(audit_count(&db), 1);
    let nid = class_id(&db, "node");
    assert_eq!(
        q_i64(
            &db,
            "SELECT group_class_id FROM audit_membership_non_group_class"
        ),
        nid
    );
    // Flipping `included` inserts a successor row: refused without the flag.
    let err = save(
        &db,
        vec![membership(("node", "n1"), ("node", "n2"), Some(false))],
    )
    .unwrap_err();
    assert!(is_api(&err, "not a group class"), "{err}");
    // Closing is always allowed.
    save(&db, vec![membership(("node", "n1"), ("node", "n2"), None)]).unwrap();
    assert_eq!(audit_count(&db), 0);
    assert_eq!(q_i64(&db, "SELECT count(*) FROM membership_current"), 0);
}

#[test]
fn a_class_created_in_the_same_call_cannot_hold_membership_without_the_flag() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let create = |name: &str| SC::CreateClass {
        name: name.into(),
        dims: vec![],
        description: None,
    };
    let entity = |class: &str, name: &str| SC::CreateEntity {
        class: class.into(),
        name: Some(name.into()),
        elements: vec![],
        description: None,
    };
    let err = save(
        &db,
        vec![
            create("zone"),
            entity("zone", "z1"),
            membership(("zone", "z1"), ("node", "n1"), Some(true)),
        ],
    )
    .unwrap_err();
    assert!(is_api(&err, "not a group class"), "{err}");
}

#[test]
fn unregistering_a_class_with_live_membership_needs_the_flag() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    set_class_group(&db, "region", true, false, U).unwrap();
    save(
        &db,
        vec![membership(("region", "r1"), ("node", "n1"), Some(true))],
    )
    .unwrap();
    let head = head_commit(&db).unwrap();
    let err = set_class_group(&db, "region", false, false, U).unwrap_err();
    assert!(is_api(&err, "1 current membership row"), "{err}");
    assert_eq!(head_commit(&db).unwrap(), head);
    assert_eq!(group_classes(&db), vec!["region".to_string()]);

    // With the flag: unregistered, the membership stays and is reported.
    set_class_group(&db, "region", false, true, U).unwrap();
    assert!(group_classes(&db).is_empty());
    assert_eq!(q_i64(&db, "SELECT count(*) FROM membership_current"), 1);
    assert_eq!(audit_count(&db), 1);

    // Purging the class's membership empties it; then no flag is needed.
    set_class_group(&db, "region", true, false, U).unwrap();
    purge(
        &db,
        vec![PurgeRequest::new(PurgeScope::Memberships {
            group_class: Some("region".into()),
        })],
        U,
        "purge memberships",
        WriteOptions::default(),
    )
    .unwrap();
    assert_eq!(
        group_classes(&db),
        vec!["region".to_string()],
        "purge keeps the mark"
    );
    set_class_group(&db, "region", false, false, U).unwrap();
    assert!(group_classes(&db).is_empty());
}

#[test]
fn the_mark_follows_a_rename_and_goes_with_a_deleted_class() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    ensure_class(&db, "zone", &[], U).unwrap();
    set_class_group(&db, "region", true, false, U).unwrap();
    set_class_group(&db, "zone", true, false, U).unwrap();
    let zid = class_id(&db, "zone");
    save(
        &db,
        vec![SC::RenameClass {
            current: "region".into(),
            new_name: "area".into(),
            description: None,
            allow_on_template: false,
        }],
    )
    .unwrap();
    assert_eq!(group_classes(&db), vec!["area".to_string(), "zone".into()]);
    save(
        &db,
        vec![membership(("area", "r1"), ("node", "n1"), Some(true))],
    )
    .unwrap();

    let c = delete_objects(
        &db,
        vec![(
            ObjectDeleteKey {
                kind: ObjectKind::Class,
                class: None,
                target: ObjectRef::Name("area".into()),
            },
            ObjectDeleteOpts { cascade: true },
        )],
        U,
        "drop a class",
        WriteOptions::default(),
    )
    .unwrap()
    .commit_id;
    assert_eq!(stored(&db), Some(format!("[{zid}]")));
    let from = q_i64(
        &db,
        "SELECT valid_from_commit FROM database_property_current \
         WHERE key = 'nodal:group_classes'",
    );
    assert_eq!(from, c, "pruned in the delete's own commit");

    // A purge of classes prunes too; the last one clears the key.
    purge(
        &db,
        vec![PurgeRequest {
            allow_outside_scope: true,
            ..PurgeRequest::new(PurgeScope::Classes { except: vec![] })
        }],
        U,
        "purge classes",
        WriteOptions::default(),
    )
    .unwrap();
    assert_eq!(stored(&db), None);
}

#[test]
fn the_metadata_channel_cannot_write_the_list() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let conn = Connection::open(&db).unwrap();
    conn.execute(
        "INSERT INTO database_property (key, value, owner, valid_from_commit) \
         VALUES ('nodal:group_classes', '[1]', 'user', 1)",
        [],
    )
    .expect_err("nodal:group_classes is a core key");
    conn.close().unwrap();
}

#[test]
fn extract_and_compaction_keep_the_registry() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    set_class_group(&db, "region", true, false, U).unwrap();
    save(
        &db,
        vec![membership(("region", "r1"), ("node", "n1"), Some(true))],
    )
    .unwrap();
    let dest = dir.path().join("x.duckdb");
    nodal_db_core::extract::extract(
        &db,
        &dest,
        &nodal_db_core::extract::ExtractOpts {
            as_of: None,
            user: U,
            note: None,
        },
    )
    .unwrap();
    assert_eq!(group_classes(&dest), vec!["region".to_string()]);
    assert_eq!(audit_count(&dest), 0);
    nodal_db_core::compaction::compact(&db).unwrap();
    assert_eq!(group_classes(&db), vec!["region".to_string()]);
    // The copy accepts membership on the group class.
    save(
        &dest,
        vec![membership(("region", "r1"), ("node", "n2"), Some(true))],
    )
    .unwrap();
}

const TEMPLATE_V1: &str = r#"
template: {name: grp, version: "1"}
classes:
  - name: node
  - name: region
    group_class: true
seed:
  entities:
    - {class: node, name: n1}
    - {class: region, name: r1}
  memberships:
    - group: {class: region, entity: r1}
      member: {class: node, entity: n1}
"#;

fn apply_text(db: &Path, text: &str) -> Result<nodal_db_core::template::ApplyOutcome, DbError> {
    let t = parse_str(text).unwrap();
    apply(
        db,
        &t,
        &MigrationRegistry::new(),
        U,
        "apply",
        &ApplyOptions::default(),
    )
}

#[test]
fn a_template_declares_group_classes_and_seeds_their_membership() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("t.duckdb");
    init_schema(&db).unwrap();
    apply_text(&db, TEMPLATE_V1).unwrap();
    assert_eq!(group_classes(&db), vec!["region".to_string()]);
    assert_eq!(q_i64(&db, "SELECT count(*) FROM membership_current"), 1);

    // Export round-trips the declaration; a re-apply is a no-op.
    let (t, _) = export(&db).unwrap();
    let region = t.classes.iter().find(|c| c.name == "region").unwrap();
    assert!(region.group_class);
    assert!(
        !t.classes
            .iter()
            .find(|c| c.name == "node")
            .unwrap()
            .group_class
    );
    assert!(plan(&db, &parse_str(TEMPLATE_V1).unwrap()).unwrap().no_op);

    // A user unregistering it (with the flag) is re-asserted by a changed
    // template.
    set_class_group(&db, "region", false, true, U).unwrap();
    let v2 = TEMPLATE_V1.replace(r#"version: "1""#, r#"version: "2""#);
    let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
    assert!(
        p.actions
            .iter()
            .any(|a| a.to_string() == "register group class region"),
        "{p}"
    );
    apply_text(&db, &v2).unwrap();
    assert_eq!(group_classes(&db), vec!["region".to_string()]);

    // A template that drops the declaration while membership is live blocks.
    let v3 = v2
        .replace(r#"version: "2""#, r#"version: "3""#)
        .replace("    group_class: true\n", "");
    let v3 = v3.split("seed:").next().unwrap().to_string()
        + "seed:\n  entities:\n    - {class: node, name: n1}\n    - {class: region, name: r1}\n";
    let p = plan(&db, &parse_str(&v3).unwrap()).unwrap();
    assert!(p.blocked.iter().any(|b| b.contains("group_class")), "{p}");
    assert!(apply_text(&db, &v3).is_err());

    // Without membership the same template unregisters it.
    save(
        &db,
        vec![membership(("region", "r1"), ("node", "n1"), None)],
    )
    .unwrap();
    apply_text(&db, &v3).unwrap();
    assert!(group_classes(&db).is_empty());
}

#[test]
fn template_checks_group_class_shape_and_seed_membership() {
    let nd = r#"
template: {name: grp, version: "1"}
classes:
  - name: node
  - name: pair
    dimensions: [node, node]
    group_class: true
"#;
    let err = nodal_db_core::template::ir::validate(&parse_str(nd).unwrap())
        .err()
        .expect("an N-D group class is refused");
    assert!(err.to_string().contains("0-D"), "{err}");

    let undeclared = TEMPLATE_V1.replace("    group_class: true\n", "");
    let err = nodal_db_core::template::ir::validate(&parse_str(&undeclared).unwrap())
        .err()
        .expect("a seed membership needs a declared group class");
    assert!(err.to_string().contains("group_class: true"), "{err}");
}

#[test]
fn export_leaves_out_membership_outside_the_group_classes() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(
        &db,
        vec![allowed(membership(
            ("node", "n1"),
            ("node", "n2"),
            Some(true),
        ))],
    )
    .unwrap();
    let (t, warnings) = export(&db).unwrap();
    assert!(t.seed.map(|s| s.memberships.is_empty()).unwrap_or(true));
    assert!(
        warnings.iter().any(|w| w.contains("allow_non_group_class")),
        "{warnings:?}"
    );
}
