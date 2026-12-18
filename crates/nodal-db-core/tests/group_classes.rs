//! Group classes (editor request G1, `specs/group_classes_PLAN.md`, revision
//! 2): a class's role is a versioned column of its row (`entity_class.role`:
//! `plain`, `group`, `refinement`). A membership row whose group is not of a
//! `group` class is refused unless the write sets `allow_role_mismatch`;
//! such rows are reported by `audit_membership_non_group_class`.

use std::path::{Path, PathBuf};

use duckdb::Connection;

use nodal_db_core::api::{commit_structural, delete_objects, head_commit, purge};
use nodal_db_core::error::DbError;
use nodal_db_core::schema_init::init_schema;
use nodal_db_core::template::{apply, export, parse_str, plan, ApplyOptions, MigrationRegistry};
use nodal_db_core::types::{
    ClassRole, EntityAddr, ObjectDeleteKey, ObjectDeleteOpts, ObjectKind, ObjectRef, PurgeRequest,
    PurgeScope, StructuralChange as SC, StructuralEffect, WriteOptions,
};
use nodal_db_core::verbs::{ensure_alternative, ensure_class, ensure_entity, set_class_role};

const U: &str = "tester";
const G: ClassRole = ClassRole::Group;
const P: ClassRole = ClassRole::Plain;

/// node n1, n2 and region r1 (classes `node`, `region`), a 2-D `node__region`,
/// and alternative `alt`. Every class is plain.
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
        allow_role_mismatch: false,
    }
}

fn in_alt(change: SC, alt: &str) -> SC {
    match change {
        SC::SetMembership {
            group,
            member,
            included,
            allow_role_mismatch,
            ..
        } => SC::SetMembership {
            group,
            member,
            alternative: Some(alt.into()),
            included,
            allow_role_mismatch,
        },
        other => other,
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
            allow_role_mismatch: true,
        },
        other => other,
    }
}

fn save(db: &Path, changes: Vec<SC>) -> Result<nodal_db_core::types::WriteReport, DbError> {
    commit_structural(db, changes, U, "membership", WriteOptions::default())
}

fn q_i64(db: &Path, sql: &str) -> i64 {
    let conn = Connection::open(db).unwrap();
    let v = conn.query_row(sql, [], |r| r.get(0)).unwrap();
    conn.close().unwrap();
    v
}

/// The classes of `role`, by name.
fn with_role(db: &Path, role: &str) -> Vec<String> {
    let conn = Connection::open(db).unwrap();
    let mut stmt = conn
        .prepare("SELECT name FROM entity_class_current WHERE role = ? ORDER BY name")
        .unwrap();
    let v = stmt
        .query_map([role], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    drop(stmt);
    conn.close().unwrap();
    v
}

fn groups(db: &Path) -> Vec<String> {
    with_role(db, "group")
}

fn audit_count(db: &Path) -> i64 {
    q_i64(db, "SELECT count(*) FROM audit_membership_non_group_class")
}

fn live_memberships(db: &Path) -> i64 {
    q_i64(db, "SELECT count(*) FROM membership_current")
}

fn is_api(err: &DbError, needle: &str) -> bool {
    matches!(err, DbError::Api(m) if m.contains(needle))
}

#[test]
fn the_role_is_a_versioned_column_set_idempotently() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    assert!(groups(&db).is_empty());
    assert_eq!(
        with_role(&db, "plain").len(),
        3,
        "the default role is plain"
    );

    set_class_role(&db, "REGION", G, false, U).unwrap();
    assert_eq!(groups(&db), vec!["region".to_string()]);
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM entity_class WHERE name = 'region'"
        ),
        2,
        "a role change closes the class row and inserts its successor"
    );

    let head = head_commit(&db).unwrap();
    set_class_role(&db, "region", G, false, U).unwrap();
    assert_eq!(head_commit(&db).unwrap(), head, "no change, no commit");

    set_class_role(&db, "region", P, false, U).unwrap();
    assert!(groups(&db).is_empty());
}

#[test]
fn the_role_needs_its_dimension_count_on_every_path() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let err = set_class_role(&db, "node__region", G, false, U).unwrap_err();
    assert!(is_api(&err, "role group needs 0"), "{err}");
    let err = set_class_role(&db, "region", ClassRole::Refinement, false, U).unwrap_err();
    assert!(is_api(&err, "role refinement needs 2"), "{err}");
    let err = set_class_role(&db, "nope", G, false, U).unwrap_err();
    assert!(is_api(&err, "not found"), "{err}");
    let err = set_class_role(&db, "region", G, false, "").unwrap_err();
    assert!(is_api(&err, "user"), "{err}");

    // The structural paths: CreateClass with a role, SetClassRole.
    let create = |name: &str, dims: &[&str], role| SC::CreateClass {
        name: name.into(),
        dims: dims.iter().map(|d| d.to_string()).collect(),
        description: None,
        role: Some(role),
    };
    let err = save(&db, vec![create("pairs", &["node", "node"], G)]).unwrap_err();
    assert!(is_api(&err, "role group needs 0"), "{err}");
    let err = save(&db, vec![create("lone", &[], ClassRole::Refinement)]).unwrap_err();
    assert!(is_api(&err, "role refinement needs 2"), "{err}");
    let err = save(
        &db,
        vec![SC::SetClassRole {
            class: "node__region".into(),
            role: G,
            allow_role_mismatch: false,
        }],
    )
    .unwrap_err();
    assert!(is_api(&err, "role group needs 0"), "{err}");

    // An existing class re-stated with another role is refused, not changed.
    let err = save(&db, vec![create("region", &[], G)]).unwrap_err();
    assert!(is_api(&err, "set_class_role"), "{err}");
    let r = save(
        &db,
        vec![SC::CreateClass {
            name: "region".into(),
            dims: vec![],
            description: None,
            role: None,
        }],
    )
    .unwrap();
    assert_eq!(r.structural[0].effect, StructuralEffect::NoOp);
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
    assert!(is_api(&err, "allow_role_mismatch"), "{err}");
    assert_eq!(head_commit(&db).unwrap(), head, "nothing committed");

    // A new alternative-scoped row and an exclusion are refused too.
    let alt = in_alt(
        membership(("region", "r1"), ("node", "n1"), Some(false)),
        "alt",
    );
    assert!(save(&db, vec![alt]).is_err());

    set_class_role(&db, "region", G, false, U).unwrap();
    save(
        &db,
        vec![membership(("region", "r1"), ("node", "n1"), Some(true))],
    )
    .unwrap();
    assert_eq!(live_memberships(&db), 1);
    assert_eq!(audit_count(&db), 0);
}

#[test]
fn the_flag_allows_it_the_audit_reports_it_and_closing_needs_no_flag() {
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
    assert_eq!(
        q_i64(
            &db,
            "SELECT group_class_id FROM audit_membership_non_group_class"
        ),
        q_i64(
            &db,
            "SELECT id FROM entity_class_current WHERE name = 'node'"
        )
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
    assert_eq!(live_memberships(&db), 0);
}

/// An alternative-scoped row's `included` flip goes through the same gate
/// as a base row's.
#[test]
fn an_alternative_scoped_flip_is_gated_like_a_base_flip() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let row = |inc| in_alt(membership(("node", "n1"), ("node", "n2"), Some(inc)), "alt");
    save(&db, vec![allowed(row(true))]).unwrap();
    let err = save(&db, vec![row(false)]).unwrap_err();
    assert!(is_api(&err, "not a group class"), "{err}");
    save(&db, vec![allowed(row(false))]).unwrap();
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM membership_current WHERE NOT included \
             AND alternative_id IS NOT NULL"
        ),
        1
    );
}

/// A row this call inserted (with the flag) is edited in place by a later
/// item of the same call: that edit inserts nothing, so it needs no flag.
#[test]
fn a_same_call_edit_of_a_row_the_call_inserted_needs_no_flag() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(
        &db,
        vec![
            allowed(membership(("node", "n1"), ("node", "n2"), Some(true))),
            membership(("node", "n1"), ("node", "n2"), Some(false)),
        ],
    )
    .unwrap();
    assert_eq!(
        q_i64(&db, "SELECT count(*) FROM membership WHERE NOT included"),
        1
    );
}

/// A class created as a group (or given the role) can get members later in
/// the same call: the items apply in order in one transaction.
#[test]
fn a_class_created_as_a_group_gets_members_in_the_same_call() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let entity = |class: &str, name: &str| SC::CreateEntity {
        class: class.into(),
        name: Some(name.into()),
        elements: vec![],
        description: None,
    };
    let zone = |role| SC::CreateClass {
        name: "zone".into(),
        dims: vec![],
        description: None,
        role,
    };
    // Plain (no role): refused.
    let err = save(
        &db,
        vec![
            zone(None),
            entity("zone", "z1"),
            membership(("zone", "z1"), ("node", "n1"), Some(true)),
        ],
    )
    .unwrap_err();
    assert!(is_api(&err, "not a group class"), "{err}");
    // Created as a group: one commit.
    let head = head_commit(&db).unwrap();
    save(
        &db,
        vec![
            zone(Some(G)),
            entity("zone", "z1"),
            membership(("zone", "z1"), ("node", "n1"), Some(true)),
        ],
    )
    .unwrap();
    assert_eq!(head_commit(&db).unwrap(), head + 1);
    assert_eq!(groups(&db), vec!["zone".to_string()]);
    // An existing class: SetClassRole earlier in the same call.
    save(
        &db,
        vec![
            SC::SetClassRole {
                class: "region".into(),
                role: G,
                allow_role_mismatch: false,
            },
            membership(("region", "r1"), ("node", "n2"), Some(true)),
        ],
    )
    .unwrap();
    assert_eq!(live_memberships(&db), 2);
    assert_eq!(audit_count(&db), 0);
}

#[test]
fn leaving_the_group_role_with_live_membership_needs_the_flag() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    set_class_role(&db, "region", G, false, U).unwrap();
    save(
        &db,
        vec![membership(("region", "r1"), ("node", "n1"), Some(true))],
    )
    .unwrap();
    let head = head_commit(&db).unwrap();
    let err = set_class_role(&db, "region", P, false, U).unwrap_err();
    assert!(is_api(&err, "1 current membership row"), "{err}");
    assert_eq!(head_commit(&db).unwrap(), head);
    assert_eq!(groups(&db), vec!["region".to_string()]);

    // With the flag: the role changes, the membership stays and is reported.
    set_class_role(&db, "region", P, true, U).unwrap();
    assert!(groups(&db).is_empty());
    assert_eq!(live_memberships(&db), 1);
    assert_eq!(audit_count(&db), 1);

    // Purging the class's membership empties it; then no flag is needed.
    set_class_role(&db, "region", G, false, U).unwrap();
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
        groups(&db),
        vec!["region".to_string()],
        "purge keeps the role"
    );
    set_class_role(&db, "region", P, false, U).unwrap();
    assert!(groups(&db).is_empty());
}

#[test]
fn the_role_follows_a_rename_and_goes_with_a_deleted_class() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    set_class_role(&db, "region", G, false, U).unwrap();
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
    assert_eq!(groups(&db), vec!["area".to_string()]);
    save(
        &db,
        vec![membership(("area", "r1"), ("node", "n1"), Some(true))],
    )
    .unwrap();
    delete_objects(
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
    .unwrap();
    assert!(groups(&db).is_empty());
    assert_eq!(live_memberships(&db), 0);
}

#[test]
fn extract_and_compaction_keep_the_role_and_an_as_of_extract_sees_the_old_one() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    // Membership written with the flag while `region` is plain, then the
    // class becomes a group.
    save(
        &db,
        vec![allowed(membership(
            ("region", "r1"),
            ("node", "n1"),
            Some(true),
        ))],
    )
    .unwrap();
    let before = head_commit(&db).unwrap();
    set_class_role(&db, "region", G, false, U).unwrap();
    assert_eq!(audit_count(&db), 0);

    let opts = |as_of| nodal_db_core::extract::ExtractOpts {
        as_of,
        user: U,
        note: None,
    };
    let now = dir.path().join("now.duckdb");
    nodal_db_core::extract::extract(&db, &now, &opts(None)).unwrap();
    assert_eq!(groups(&now), vec!["region".to_string()]);
    assert_eq!(audit_count(&now), 0);
    // The copy accepts membership on the group class.
    save(
        &now,
        vec![membership(("region", "r1"), ("node", "n2"), Some(true))],
    )
    .unwrap();

    let past = dir.path().join("past.duckdb");
    nodal_db_core::extract::extract(&db, &past, &opts(Some(before))).unwrap();
    assert!(
        groups(&past).is_empty(),
        "the role as of that commit: plain"
    );
    assert_eq!(
        audit_count(&past),
        1,
        "its membership is outside the group classes"
    );

    nodal_db_core::compaction::compact(&db).unwrap();
    assert_eq!(groups(&db), vec!["region".to_string()]);
}

const TEMPLATE_V1: &str = r#"
template: {name: grp, version: "1"}
classes:
  - name: node
  - name: region
    role: group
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
fn a_template_declares_roles_and_seeds_group_membership() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("t.duckdb");
    init_schema(&db).unwrap();
    apply_text(&db, TEMPLATE_V1).unwrap();
    assert_eq!(groups(&db), vec!["region".to_string()]);
    assert_eq!(live_memberships(&db), 1);

    // Export round-trips the role; a re-apply is a no-op.
    let (t, _) = export(&db).unwrap();
    let role_of = |n: &str| t.classes.iter().find(|c| c.name == n).unwrap().role;
    assert_eq!(role_of("region"), G);
    assert_eq!(role_of("node"), P);
    assert!(plan(&db, &parse_str(TEMPLATE_V1).unwrap()).unwrap().no_op);

    // The template owns the role of the classes it declares: a user's change
    // (here with the flag) is re-asserted by a changed template.
    set_class_role(&db, "region", P, true, U).unwrap();
    let v2 = TEMPLATE_V1.replace(r#"version: "1""#, r#"version: "2""#);
    let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
    assert!(
        p.actions
            .iter()
            .any(|a| a.to_string() == "update class region"),
        "{p}"
    );
    apply_text(&db, &v2).unwrap();
    assert_eq!(groups(&db), vec!["region".to_string()]);

    // A template that makes the class plain while it has membership blocks,
    // and the plan says so.
    let v3 = v2
        .replace(r#"version: "2""#, r#"version: "3""#)
        .replace("    role: group\n", "");
    let v3 = v3.split("seed:").next().unwrap().to_string()
        + "seed:\n  entities:\n    - {class: node, name: n1}\n    - {class: region, name: r1}\n";
    let p = plan(&db, &parse_str(&v3).unwrap()).unwrap();
    assert!(
        p.blocked
            .iter()
            .any(|b| b.contains("region") && b.contains("1 current membership row")),
        "{p}"
    );
    assert!(p.to_string().contains("current membership row"), "{p}");
    assert!(apply_text(&db, &v3).is_err());
    assert_eq!(groups(&db), vec!["region".to_string()]);

    // Without membership the same template makes it plain.
    save(
        &db,
        vec![membership(("region", "r1"), ("node", "n1"), None)],
    )
    .unwrap();
    apply_text(&db, &v3).unwrap();
    assert!(groups(&db).is_empty());
}

/// Several group classes and a refinement class in one template: a load and
/// an upgrade that changes several roles in one commit (the class rows are
/// revised one by one; no shared list is rewritten).
#[test]
fn a_template_with_several_group_and_refinement_classes_loads_and_upgrades() {
    const V1: &str = r#"
template: {name: many, version: "1"}
classes:
  - name: node
  - name: region
    role: group
  - name: zone
    role: group
  - name: portfolio
    role: group
  - name: plant
  - name: plant_node
    dimensions: [plant, node]
    role: refinement
  - name: spare
    dimensions: [plant, node]
    role: refinement
seed:
  entities:
    - {class: node, name: n1}
    - {class: plant, name: p1}
    - {class: region, name: r1}
    - {class: zone, name: z1}
    - {class: plant_node, elements: [p1, n1]}
  memberships:
    - {group: {class: region, entity: r1}, member: {class: node, entity: n1}}
    - {group: {class: zone, entity: z1}, member: {class: region, entity: r1}}
"#;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("m.duckdb");
    init_schema(&db).unwrap();
    let out = apply_text(&db, V1).unwrap();
    assert!(out.converged);
    assert_eq!(
        groups(&db),
        vec!["portfolio".to_string(), "region".into(), "zone".into()]
    );
    assert_eq!(
        with_role(&db, "refinement"),
        vec!["plant_node".to_string(), "spare".into()]
    );
    assert_eq!(q_i64(&db, "SELECT count(*) FROM realizes_edge"), 1);
    assert_eq!(live_memberships(&db), 2);

    // v2: portfolio (empty) becomes plain, a new group class `area`, the
    // empty refinement class `spare` becomes plain, a new refinement class.
    let v2 = V1
        .replace(r#"version: "1""#, r#"version: "2""#)
        .replace(
            "  - name: portfolio\n    role: group\n",
            "  - name: portfolio\n  - name: area\n    role: group\n",
        )
        .replace(
            "  - name: spare\n    dimensions: [plant, node]\n    role: refinement\n",
            "  - name: spare\n    dimensions: [plant, node]\n  - name: node_plant\n    dimensions: [node, plant]\n    role: refinement\n",
        );
    let out = apply_text(&db, &v2).unwrap();
    assert!(out.converged);
    assert_eq!(
        groups(&db),
        vec!["area".to_string(), "region".into(), "zone".into()]
    );
    assert_eq!(
        with_role(&db, "refinement"),
        vec!["node_plant".to_string(), "plant_node".into()]
    );
    assert_eq!(q_i64(&db, "SELECT count(*) FROM realizes_edge"), 1);
    let (t, _) = export(&db).unwrap();
    assert!(plan(&db, &t).unwrap().no_op, "export round-trips the roles");
}

/// v1 of the migration-chain cases: `region` (group) holds r1 > legacy:x1;
/// `node` has a parameter `cap`; `other` is an unrelated class.
const CHAIN_V1: &str = r#"
template: {name: chain, version: "1"}
classes:
  - name: legacy
  - name: other
  - name: node
    parameters:
      - name: cap
  - name: region
    role: group
seed:
  entities:
    - {class: legacy, name: x1}
    - {class: other, name: o1}
    - {class: region, name: r1}
  memberships:
    - {group: {class: region, entity: r1}, member: {class: legacy, entity: x1}}
"#;

/// v2: `region` becomes plain, after one migration `step` (YAML).
fn chain_v2(classes: &str, step: &str) -> String {
    format!(
        "template: {{name: chain, version: \"2\"}}\nclasses:\n{classes}  - name: region\n\
         seed:\n  entities:\n    - {{class: region, name: r1}}\n\
         migrations:\n  - from: \"1\"\n    to: \"2\"\n    steps:\n      - {step}\n"
    )
}

fn chain_db(dir: &Path) -> PathBuf {
    let db = dir.join("c.duckdb");
    init_schema(&db).unwrap();
    apply_text(&db, CHAIN_V1).unwrap();
    assert_eq!(live_memberships(&db), 1);
    db
}

fn stamped_version(db: &Path) -> Option<String> {
    nodal_db_core::api::database_property(db, "template_version").unwrap()
}

/// A `drop_class` that closes the group class's membership (its members'
/// class) runs before the role change: the plan sees the recomputed count,
/// and the apply goes through.
#[test]
fn a_migration_chain_that_closes_the_membership_lets_the_role_change_through() {
    let dir = tempfile::tempdir().unwrap();
    let db = chain_db(dir.path());
    let v2 = chain_v2(
        "  - name: other\n  - name: node\n    parameters:\n      - name: cap\n",
        "drop_class: {class: legacy}",
    );
    let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
    assert!(p.blocked.is_empty(), "{p}");
    apply_text(&db, &v2).unwrap();
    assert!(groups(&db).is_empty());
    assert_eq!(live_memberships(&db), 0);
}

/// A chain that does NOT close the membership: the blocker is known before
/// the chain, so the plan shows it and the apply refuses before writing
/// anything (no step commit, no version stamp).
#[test]
fn a_chain_that_leaves_the_membership_refuses_before_writing_anything() {
    let cases = [
        // a harmless rename
        (
            "  - name: legacy\n  - name: other\n  - name: node\n    parameters:\n      \
             - name: capacity\n",
            "rename_parameter: {class: node, from: cap, to: capacity}",
        ),
        // a drop of an unrelated class
        (
            "  - name: legacy\n  - name: node\n    parameters:\n      - name: cap\n",
            "drop_class: {class: other}",
        ),
    ];
    for (classes, step) in cases {
        let dir = tempfile::tempdir().unwrap();
        let db = chain_db(dir.path());
        let v2 = chain_v2(classes, step);
        let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
        assert!(
            p.blocked
                .iter()
                .any(|b| b.contains("region") && b.contains("1 current membership row")),
            "{step}: {p}"
        );
        let head = head_commit(&db).unwrap();
        let err = apply_text(&db, &v2).unwrap_err();
        assert!(
            err.to_string().contains("current membership row"),
            "{step}: {err}"
        );
        assert_eq!(head_commit(&db).unwrap(), head, "{step}: nothing written");
        assert_eq!(stamped_version(&db).as_deref(), Some("1"), "{step}");
        assert_eq!(groups(&db), vec!["region".to_string()], "{step}");
    }
}

/// A `run:` program is opaque: the plan cannot know the count after it, so
/// it notes the check instead of blocking (the apply re-checks after the
/// chain).
#[test]
fn a_run_program_defers_the_membership_check() {
    let dir = tempfile::tempdir().unwrap();
    let db = chain_db(dir.path());
    let v2 = chain_v2(
        "  - name: legacy\n  - name: other\n  - name: node\n    parameters:\n      - name: cap\n",
        "run: close_members",
    );
    let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
    assert!(p.blocked.is_empty(), "{p}");
    assert!(
        p.notes
            .iter()
            .any(|n| n.contains("after the migration steps")),
        "{p}"
    );
    // The program closes the membership: the apply goes through.
    let mut registry = MigrationRegistry::new();
    registry.register("close_members", |db: &Path, user: &str| {
        commit_structural(
            db,
            vec![membership(("region", "r1"), ("legacy", "x1"), None)],
            user,
            "close",
            WriteOptions::default(),
        )
        .map(|_| ())
    });
    apply(
        &db,
        &parse_str(&v2).unwrap(),
        &registry,
        U,
        "apply",
        &ApplyOptions::default(),
    )
    .unwrap();
    assert!(groups(&db).is_empty());
}

#[test]
fn template_checks_role_shape_and_seed_membership() {
    let nd = r#"
template: {name: grp, version: "1"}
classes:
  - name: node
  - name: pair
    dimensions: [node, node]
    role: group
  - name: lone
    role: refinement
"#;
    let err = nodal_db_core::template::ir::validate(&parse_str(nd).unwrap())
        .err()
        .expect("role shapes are checked");
    let e = err.to_string();
    assert!(e.contains("\"pair\": role group needs"), "{e}");
    assert!(e.contains("\"lone\": role refinement needs"), "{e}");

    let undeclared = TEMPLATE_V1.replace("    role: group\n", "");
    let err = nodal_db_core::template::ir::validate(&parse_str(&undeclared).unwrap())
        .err()
        .expect("a seed membership needs a declared group class");
    assert!(err.to_string().contains("role: group"), "{err}");

    let bad = TEMPLATE_V1.replace("role: group", "role: grouping");
    assert!(parse_str(&bad).is_err(), "an unknown role is refused");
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
        warnings.iter().any(|w| w.contains("allow_role_mismatch")),
        "{warnings:?}"
    );
}

/// Leaving `refinement` with current links needs the flag; the links then
/// stay as plain 2-D entities and stop propagating.
#[test]
fn leaving_the_refinement_role_with_links_needs_the_flag() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    set_class_role(&db, "node__region", ClassRole::Refinement, false, U).unwrap();
    ensure_entity(&db, "node__region", None, &["n1".into(), "r1".into()], U).unwrap();
    assert_eq!(q_i64(&db, "SELECT count(*) FROM realizes_edge"), 1);
    let head = head_commit(&db).unwrap();
    let err = set_class_role(&db, "node__region", P, false, U).unwrap_err();
    assert!(is_api(&err, "1 current entit"), "{err}");
    assert!(is_api(&err, "allow_role_mismatch"), "{err}");
    assert_eq!(head_commit(&db).unwrap(), head);
    set_class_role(&db, "node__region", P, true, U).unwrap();
    assert!(with_role(&db, "refinement").is_empty());
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM entity_current WHERE name = 'n1__r1'"
        ),
        1,
        "the link stays as a plain entity"
    );
    assert_eq!(q_i64(&db, "SELECT count(*) FROM realizes_edge"), 0);
    // An empty refinement class leaves the role without the flag.
    ensure_class(&db, "pairs", &["node".into(), "node".into()], U).unwrap();
    set_class_role(&db, "pairs", ClassRole::Refinement, false, U).unwrap();
    set_class_role(&db, "pairs", P, false, U).unwrap();
}

/// A template that makes a refinement class with links plain is blocked.
#[test]
fn a_template_leaving_refinement_with_links_is_blocked() {
    const V1: &str = r#"
template: {name: refi, version: "1"}
classes:
  - name: plant
  - name: node
  - name: plant_node
    dimensions: [plant, node]
    role: refinement
seed:
  entities:
    - {class: plant, name: p1}
    - {class: node, name: n1}
    - {class: plant_node, elements: [p1, n1]}
"#;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("r.duckdb");
    init_schema(&db).unwrap();
    apply_text(&db, V1).unwrap();
    let v2 = V1
        .replace(r#"version: "1""#, r#"version: "2""#)
        .replace("    role: refinement\n", "");
    let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
    assert!(
        p.blocked
            .iter()
            .any(|b| b.contains("plant_node") && b.contains("refinement class with 1")),
        "{p}"
    );
    let head = head_commit(&db).unwrap();
    assert!(apply_text(&db, &v2).is_err());
    assert_eq!(head_commit(&db).unwrap(), head);
    assert_eq!(with_role(&db, "refinement"), vec!["plant_node".to_string()]);
}

/// The role is the switch for resolution: membership whose group is not of
/// a group class is ignored by the membership views and by the propagation
/// of a group's deactivation; it counts again once the class is a group
/// class.
#[test]
fn resolution_reads_only_membership_of_group_classes() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    ensure_alternative(&db, "off", None, U).unwrap();
    nodal_db_core::verbs::set_scenario_alternatives(&db, "s", &["alt".into(), "off".into()], U)
        .unwrap();
    // region r1 (plain) holds n1 (with the flag); r1 is switched off in s.
    save(
        &db,
        vec![allowed(membership(
            ("region", "r1"),
            ("node", "n1"),
            Some(true),
        ))],
    )
    .unwrap();
    nodal_db_core::verbs::set_entity_activation(&db, "region", "r1", "off", Some(false), U)
        .unwrap();
    let n1_state = |db: &Path| -> (bool, String) {
        let conn = Connection::open(db).unwrap();
        let v = conn
            .query_row(
                "SELECT r.active, r.active_source FROM entity_activation_in('s') r \
                 JOIN entity_current e ON e.id = r.entity_id WHERE e.name = 'n1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        conn.close().unwrap();
        v
    };
    let count = |db: &Path, view: &str| q_i64(db, &format!("SELECT count(*) FROM {view}"));
    assert_eq!(n1_state(&db), (true, "default".to_string()));
    for v in [
        "membership_resolved",
        "membership_flat",
        "membership_base_flat",
        "scenario_contents('s', include_inactive := TRUE) WHERE in_group IS NOT NULL",
    ] {
        assert_eq!(count(&db, v), 0, "{v}");
    }
    assert_eq!(audit_count(&db), 1);

    set_class_role(&db, "region", G, false, U).unwrap();
    assert_eq!(n1_state(&db), (false, "propagated".to_string()));
    assert_eq!(count(&db, "membership_resolved"), 1);
    assert_eq!(count(&db, "membership_base_flat"), 1);
    assert_eq!(audit_count(&db), 0);
}

/// v1 for the class-set cascade cases: class set `anything = [legacy,
/// other]`; `wrap: [{class_set: anything}, other]` holds `x1__o1` over
/// (legacy:x1, other:o1); `region` (group) holds it; `link` (refinement,
/// same dimensions) holds a link over (x1, o1).
const SET_V1: &str = r#"
template: {name: sets, version: "1"}
class_sets:
  - name: anything
    members: [legacy, other]
classes:
  - name: legacy
  - name: other
  - name: wrap
    dimensions: [{class_set: anything}, other]
  - name: link
    dimensions: [{class_set: anything}, other]
    role: refinement
  - name: region
    role: group
seed:
  entities:
    - {class: legacy, name: x1}
    - {class: other, name: o1}
    - {class: wrap, elements: [x1, o1]}
    - {class: link, name: l1, elements: [x1, o1]}
    - {class: region, name: r1}
  memberships:
    - {group: {class: region, entity: r1}, member: {class: wrap, entity: x1__o1}}
"#;

/// v2 drops `legacy` (migration step) and declares `region` and `link`
/// with the given role lines.
fn set_v2(region_role: &str, link_role: &str) -> String {
    format!(
        "template: {{name: sets, version: \"2\"}}\nclass_sets:\n  - name: anything\n    \
         members: [other]\nclasses:\n  - name: other\n  - name: wrap\n    dimensions: \
         [{{class_set: anything}}, other]\n  - name: link\n    dimensions: [{{class_set: \
         anything}}, other]\n{link_role}  - name: region\n{region_role}seed:\n  entities:\n    \
         - {{class: other, name: o1}}\n    - {{class: region, name: r1}}\nmigrations:\n  - from: \
         \"1\"\n    to: \"2\"\n    steps:\n      - drop_class: {{class: legacy}}\n"
    )
}

fn set_db(dir: &Path) -> PathBuf {
    let db = dir.join("s.duckdb");
    init_schema(&db).unwrap();
    apply_text(&db, SET_V1).unwrap();
    assert_eq!(live_memberships(&db), 1);
    assert_eq!(q_i64(&db, "SELECT count(*) FROM realizes_edge"), 1);
    db
}

/// A `drop_class` closes, through the entity cascade, the entities of a
/// surviving class whose dimension is a class set containing the dropped
/// class, with their membership: a group class whose only member was such
/// an entity can leave `group` in the same upgrade.
#[test]
fn a_drop_through_a_class_set_dimension_closes_the_membership_in_the_plan() {
    let dir = tempfile::tempdir().unwrap();
    let db = set_db(dir.path());
    let v2 = set_v2("", "    role: refinement\n");
    let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
    assert!(p.blocked.is_empty(), "{p}");
    apply_text(&db, &v2).unwrap();
    assert!(groups(&db).is_empty());
    assert_eq!(live_memberships(&db), 0);
}

/// The same cascade closes the links of a refinement class with a class-set
/// dimension: it can leave `refinement` in the same upgrade.
#[test]
fn a_drop_through_a_class_set_dimension_closes_the_links_in_the_plan() {
    let dir = tempfile::tempdir().unwrap();
    let db = set_db(dir.path());
    let v2 = set_v2("    role: group\n", "");
    let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
    assert!(p.blocked.is_empty(), "{p}");
    apply_text(&db, &v2).unwrap();
    assert!(with_role(&db, "refinement").is_empty());
    assert_eq!(q_i64(&db, "SELECT count(*) FROM realizes_edge"), 0);
}
