//! Class roles and group membership (`specs/membership_roles_2026-12-20.md`).
//! A class's role is a versioned column of its row (`entity_class.role`:
//! `plain`, `group`, `requires`, `excludes`, `membership`,
//! `membership_param`). There is no membership table: a group's members are
//! the entities of the membership classes (role `membership` or
//! `membership_param`, dimension 1 a group class, 2 or more dimensions),
//! and they resolve by the ordinary element rule (no propagation from a
//! group to its members).

use std::path::{Path, PathBuf};

use duckdb::Connection;

use nodal_db_core::api::{commit_structural, delete_objects, head_commit};
use nodal_db_core::error::DbError;
use nodal_db_core::schema_init::init_schema;
use nodal_db_core::template::{apply, export, parse_str, plan, ApplyOptions, MigrationRegistry};
use nodal_db_core::types::{
    ClassRole, ObjectDeleteKey, ObjectDeleteOpts, ObjectKind, ObjectRef, StructuralChange as SC,
    StructuralEffect, WriteOptions,
};
use nodal_db_core::verbs::{ensure_alternative, ensure_class, ensure_entity, set_class_role};

const U: &str = "tester";
const G: ClassRole = ClassRole::Group;
const P: ClassRole = ClassRole::Plain;
const M: ClassRole = ClassRole::Membership;
const MP: ClassRole = ClassRole::MembershipParam;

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

fn save(db: &Path, changes: Vec<SC>) -> Result<nodal_db_core::types::WriteReport, DbError> {
    commit_structural(db, changes, U, "roles", WriteOptions::default())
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
    let err = set_class_role(&db, "region", ClassRole::Requires, false, U).unwrap_err();
    assert!(is_api(&err, "role requires needs 2"), "{err}");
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
    let err = save(&db, vec![create("lone", &[], ClassRole::Requires)]).unwrap_err();
    assert!(is_api(&err, "role requires needs 2"), "{err}");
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
    delete_objects(
        &db,
        vec![(
            ObjectDeleteKey {
                kind: ObjectKind::Class,
                class: None,
                target: ObjectRef::Name("area".into()),
            },
            ObjectDeleteOpts {
                cascade: true,
                ..Default::default()
            },
        )],
        U,
        "drop a class",
        WriteOptions::default(),
    )
    .unwrap();
    assert!(groups(&db).is_empty());
}

#[test]
fn extract_and_compaction_keep_the_role_and_an_as_of_extract_sees_the_old_one() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let before = head_commit(&db).unwrap();
    set_class_role(&db, "region", G, false, U).unwrap();

    let opts = |as_of| nodal_db_core::extract::ExtractOpts {
        as_of,
        user: U,
        note: None,
    };
    let now = dir.path().join("now.duckdb");
    nodal_db_core::extract::extract(&db, &now, &opts(None)).unwrap();
    assert_eq!(groups(&now), vec!["region".to_string()]);

    let past = dir.path().join("past.duckdb");
    nodal_db_core::extract::extract(&db, &past, &opts(Some(before))).unwrap();
    assert!(
        groups(&past).is_empty(),
        "the role as of that commit: plain"
    );

    nodal_db_core::compaction::compact(&db).unwrap();
    assert_eq!(groups(&db), vec!["region".to_string()]);
}

/// `region` is a group class, `region__node` a 2-D membership class whose
/// dimension 1 is the group: the member `n1` of `r1` is the entity
/// `r1__n1`, a seed entity like any other.
const TEMPLATE_V1: &str = r#"
template: {name: grp, version: "1"}
classes:
  - name: node
  - name: region
    role: group
  - name: region__node
    dimensions: [region, node]
    role: membership
seed:
  entities:
    - {class: node, name: n1}
    - {class: region, name: r1}
    - {class: region__node, elements: [r1, n1]}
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
fn a_template_declares_roles_and_seeds_members_as_entities() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("t.duckdb");
    init_schema(&db).unwrap();
    apply_text(&db, TEMPLATE_V1).unwrap();
    assert_eq!(groups(&db), vec!["region".to_string()]);
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM entity_current WHERE name = 'r1__n1'"
        ),
        1
    );

    // Export round-trips the role and the member entity; a re-apply is a
    // no-op.
    let (t, _) = export(&db).unwrap();
    let role_of = |n: &str| t.classes.iter().find(|c| c.name == n).unwrap().role;
    assert_eq!(role_of("region"), G);
    assert_eq!(role_of("region__node"), M);
    assert_eq!(role_of("node"), P);
    assert!(t
        .seed
        .as_ref()
        .unwrap()
        .entities
        .iter()
        .any(|e| e.class == "region__node"));
    assert!(plan(&db, &parse_str(TEMPLATE_V1).unwrap()).unwrap().no_op);
    assert!(plan(&db, &t).unwrap().no_op, "export round-trips");

    // The template owns the role of the classes it declares: a user's change
    // is re-asserted by a changed template (the group class only after its
    // membership class left the role: no override).
    let err = set_class_role(&db, "region", P, false, U).unwrap_err();
    assert!(is_api(&err, "dimension 1 of membership class(es)"), "{err}");
    set_class_role(&db, "region__node", P, false, U).unwrap();
    set_class_role(&db, "region", P, false, U).unwrap();
    let v2 = TEMPLATE_V1.replace(r#"version: "1""#, r#"version: "2""#);
    let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
    for class in ["region", "region__node"] {
        assert!(
            p.actions
                .iter()
                .any(|a| a.to_string() == format!("update class {class}")),
            "{p}"
        );
    }
    apply_text(&db, &v2).unwrap();
    assert_eq!(groups(&db), vec!["region".to_string()]);
    assert_eq!(
        with_role(&db, "membership"),
        vec!["region__node".to_string()]
    );

    // Leaving `group` together with the membership role of its member
    // class: the apply leaves `membership` first (the template lists the
    // group class first), and the members stay plain 2-D entities.
    let v3 = v2
        .replace(r#"version: "2""#, r#"version: "3""#)
        .replace("    role: group\n", "")
        .replace("    role: membership\n", "");
    let p = plan(&db, &parse_str(&v3).unwrap()).unwrap();
    assert!(p.blocked.is_empty(), "{p}");
    apply_text(&db, &v3).unwrap();
    assert!(groups(&db).is_empty());
}

/// Leaving `group` needs no check and no flag: a group's members are N-D
/// entities that stay valid entities of their class.
#[test]
fn leaving_the_group_role_needs_no_flag() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    ensure_class(&db, "region__node", &["region".into(), "node".into()], U).unwrap();
    set_class_role(&db, "region", G, false, U).unwrap();
    ensure_entity(&db, "region__node", None, &["r1".into(), "n1".into()], U).unwrap();
    set_class_role(&db, "region", P, false, U).unwrap();
    assert!(groups(&db).is_empty());
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM entity_current WHERE name = 'r1__n1'"
        ),
        1
    );
}

/// Several group classes and a requires class in one template: a load and
/// an upgrade that changes several roles in one commit (the class rows are
/// revised one by one; no shared list is rewritten).
#[test]
fn a_template_with_several_group_and_requires_classes_loads_and_upgrades() {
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
    role: requires
  - name: spare
    dimensions: [plant, node]
    role: requires
seed:
  entities:
    - {class: node, name: n1}
    - {class: plant, name: p1}
    - {class: region, name: r1}
    - {class: zone, name: z1}
    - {class: plant_node, elements: [p1, n1]}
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
        with_role(&db, "requires"),
        vec!["plant_node".to_string(), "spare".into()]
    );
    assert_eq!(q_i64(&db, "SELECT count(*) FROM requires_edge"), 1);

    // v2: portfolio (empty) becomes plain, a new group class `area`, the
    // empty requires class `spare` becomes plain, a new requires class.
    let v2 = V1
        .replace(r#"version: "1""#, r#"version: "2""#)
        .replace(
            "  - name: portfolio\n    role: group\n",
            "  - name: portfolio\n  - name: area\n    role: group\n",
        )
        .replace(
            "  - name: spare\n    dimensions: [plant, node]\n    role: requires\n",
            "  - name: spare\n    dimensions: [plant, node]\n  - name: node_plant\n    dimensions: [node, plant]\n    role: requires\n",
        );
    let out = apply_text(&db, &v2).unwrap();
    assert!(out.converged);
    assert_eq!(
        groups(&db),
        vec!["area".to_string(), "region".into(), "zone".into()]
    );
    assert_eq!(
        with_role(&db, "requires"),
        vec!["node_plant".to_string(), "plant_node".into()]
    );
    assert_eq!(q_i64(&db, "SELECT count(*) FROM requires_edge"), 1);
    let (t, _) = export(&db).unwrap();
    assert!(plan(&db, &t).unwrap().no_op, "export round-trips the roles");
}

#[test]
fn template_checks_role_shape_and_refuses_seed_memberships() {
    let nd = r#"
template: {name: grp, version: "1"}
classes:
  - name: node
  - name: pair
    dimensions: [node, node]
    role: group
  - name: lone
    role: requires
"#;
    let err = nodal_db_core::template::ir::validate(&parse_str(nd).unwrap())
        .err()
        .expect("role shapes are checked");
    let e = err.to_string();
    assert!(e.contains("\"pair\": role group needs"), "{e}");
    assert!(e.contains("\"lone\": role requires needs"), "{e}");

    // Seed memberships were removed with the membership table: a template
    // that still has them fails to load, with a message that says what to
    // do instead.
    let old = r#"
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
    let err = parse_str(old).unwrap_err().to_string();
    assert!(
        err.contains(
            "seed memberships were removed in 0.2.0: seed entities of a membership-role \
             class instead"
        ),
        "{err}"
    );
    // A `memberships` key elsewhere is an ordinary unknown field.
    let elsewhere =
        TEMPLATE_V1.replace("  - name: node\n", "  - name: node\n    memberships: []\n");
    let err = parse_str(&elsewhere).unwrap_err().to_string();
    assert!(!err.contains("seed memberships"), "{err}");

    let bad = TEMPLATE_V1.replace("role: group", "role: grouping");
    assert!(parse_str(&bad).is_err(), "an unknown role is refused");
}

/// Leaving `requires` with current links needs the flag; the links then
/// stay as plain 2-D entities and stop propagating.
#[test]
fn leaving_the_requires_role_with_links_needs_the_flag() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    set_class_role(&db, "node__region", ClassRole::Requires, false, U).unwrap();
    ensure_entity(&db, "node__region", None, &["n1".into(), "r1".into()], U).unwrap();
    assert_eq!(q_i64(&db, "SELECT count(*) FROM requires_edge"), 1);
    let head = head_commit(&db).unwrap();
    let err = set_class_role(&db, "node__region", P, false, U).unwrap_err();
    assert!(is_api(&err, "1 current entit"), "{err}");
    assert!(is_api(&err, "allow_role_mismatch"), "{err}");
    assert_eq!(head_commit(&db).unwrap(), head);
    set_class_role(&db, "node__region", P, true, U).unwrap();
    assert!(with_role(&db, "requires").is_empty());
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM entity_current WHERE name = 'n1__r1'"
        ),
        1,
        "the link stays as a plain entity"
    );
    assert_eq!(q_i64(&db, "SELECT count(*) FROM requires_edge"), 0);
    // An empty requires class leaves the role without the flag.
    ensure_class(&db, "pairs", &["node".into(), "node".into()], U).unwrap();
    set_class_role(&db, "pairs", ClassRole::Requires, false, U).unwrap();
    set_class_role(&db, "pairs", P, false, U).unwrap();
}

/// A template that makes a requires class with links plain is blocked.
#[test]
fn a_template_leaving_requires_with_links_is_blocked() {
    const V1: &str = r#"
template: {name: refi, version: "1"}
classes:
  - name: plant
  - name: node
  - name: plant_node
    dimensions: [plant, node]
    role: requires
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
        .replace("    role: requires\n", "");
    let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
    assert!(
        p.blocked
            .iter()
            .any(|b| b.contains("plant_node") && b.contains("requires class with 1")),
        "{p}"
    );
    let head = head_commit(&db).unwrap();
    assert!(apply_text(&db, &v2).is_err());
    assert_eq!(head_commit(&db).unwrap(), head);
    assert_eq!(with_role(&db, "requires"), vec!["plant_node".to_string()]);
}

/// v1 for the class-set cascade case: class set `anything = [legacy,
/// other]`; `link` (requires, dimensions `[{class_set: anything}, other]`)
/// holds a link over (x1, o1).
const SET_V1: &str = r#"
template: {name: sets, version: "1"}
class_sets:
  - name: anything
    members: [legacy, other]
classes:
  - name: legacy
  - name: other
  - name: link
    dimensions: [{class_set: anything}, other]
    role: requires
seed:
  entities:
    - {class: legacy, name: x1}
    - {class: other, name: o1}
    - {class: link, name: l1, elements: [x1, o1]}
"#;

/// A `drop_class` closes, through the entity cascade, the entities of a
/// surviving class whose dimension is a class set containing the dropped
/// class: a requires class whose links were all such entities can leave
/// `requires` in the same upgrade.
#[test]
fn a_drop_through_a_class_set_dimension_closes_the_links_in_the_plan() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("s.duckdb");
    init_schema(&db).unwrap();
    apply_text(&db, SET_V1).unwrap();
    assert_eq!(q_i64(&db, "SELECT count(*) FROM requires_edge"), 1);
    let v2 = "template: {name: sets, version: \"2\"}\nclass_sets:\n  - name: anything\n    \
              members: [other]\nclasses:\n  - name: other\n  - name: link\n    dimensions: \
              [{class_set: anything}, other]\nseed:\n  entities:\n    - {class: other, name: o1}\n\
              migrations:\n  - from: \"1\"\n    to: \"2\"\n    steps:\n      \
              - drop_class: {class: legacy}\n";
    let p = plan(&db, &parse_str(v2).unwrap()).unwrap();
    assert!(p.blocked.is_empty(), "{p}");
    apply_text(&db, v2).unwrap();
    assert!(with_role(&db, "requires").is_empty());
    assert_eq!(q_i64(&db, "SELECT count(*) FROM requires_edge"), 0);
}

// ---------------------------------------------------------------------------
// Membership links resolve by the element rule (slice 1 acceptance)
// ---------------------------------------------------------------------------

/// Classes `group` (role group), `node`, `group__node [group, node]` (role
/// membership);
/// entities g1, n1, n2 and the links g1__n1, g1__n2; alternatives `alt`
/// (rank 1) and `off` (rank 2); scenarios `on` = [alt] and `s` = [alt, off]
/// with g1 switched off in `off`.
fn group_fixture(dir: &Path) -> PathBuf {
    let db = dir.join("m.duckdb");
    init_schema(&db).unwrap();
    ensure_class(&db, "node", &[], U).unwrap();
    save(
        &db,
        vec![SC::CreateClass {
            name: "group".into(),
            dims: vec![],
            description: None,
            role: Some(G),
        }],
    )
    .unwrap();
    save(
        &db,
        vec![SC::CreateClass {
            name: "group__node".into(),
            dims: vec!["group".into(), "node".into()],
            description: None,
            role: Some(M),
        }],
    )
    .unwrap();
    for n in ["n1", "n2"] {
        ensure_entity(&db, "node", Some(n), &[], U).unwrap();
    }
    ensure_entity(&db, "group", Some("g1"), &[], U).unwrap();
    for n in ["n1", "n2"] {
        ensure_entity(&db, "group__node", None, &["g1".into(), n.into()], U).unwrap();
    }
    ensure_alternative(&db, "alt", None, U).unwrap();
    ensure_alternative(&db, "off", None, U).unwrap();
    nodal_db_core::verbs::set_scenario_alternatives(&db, "on", &["alt".into()], U).unwrap();
    nodal_db_core::verbs::set_scenario_alternatives(&db, "s", &["alt".into(), "off".into()], U)
        .unwrap();
    nodal_db_core::verbs::set_entity_activation(&db, "group", "g1", "off", Some(false), U).unwrap();
    db
}

/// `(entity, active, active_source)` of every current entity in scenario
/// `s`, by name.
fn activation(db: &Path, s: &str) -> Vec<(String, bool, String)> {
    let conn = Connection::open(db).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT e.name, a.active, a.active_source FROM entity_activation_in(?) a \
             JOIN entity_current e ON e.id = a.entity_id ORDER BY e.name",
        )
        .unwrap();
    let v = stmt
        .query_map([s], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    drop(stmt);
    conn.close().unwrap();
    v
}

fn row(name: &str, active: bool, source: &str) -> (String, bool, String) {
    (name.into(), active, source.into())
}

/// Acceptance (b): a group switched off drops its links by the element
/// rule, not its members (no propagation). A link's own `true` row cannot
/// switch it on over an inactive element; its own `false` row switches it
/// off where every element is active.
#[test]
fn a_switched_off_group_drops_its_links_not_its_members() {
    let dir = tempfile::tempdir().unwrap();
    let db = group_fixture(dir.path());
    assert_eq!(
        activation(&db, "s"),
        vec![
            row("g1", false, "own"),
            row("g1__n1", false, "element"),
            row("g1__n2", false, "element"),
            row("n1", true, "default"),
            row("n2", true, "default"),
        ]
    );
    assert_eq!(
        activation(&db, "on"),
        vec![
            row("g1", true, "default"),
            row("g1__n1", true, "default"),
            row("g1__n2", true, "default"),
            row("n1", true, "default"),
            row("n2", true, "default"),
        ]
    );
    nodal_db_core::verbs::set_entity_activation(&db, "group__node", "g1__n1", "off", Some(true), U)
        .unwrap();
    nodal_db_core::verbs::set_entity_activation(
        &db,
        "group__node",
        "g1__n2",
        "alt",
        Some(false),
        U,
    )
    .unwrap();
    let s = activation(&db, "s");
    assert!(
        s.contains(&row("g1__n1", false, "element")),
        "an own true row never switches a link on over an inactive group: {s:?}"
    );
    let on = activation(&db, "on");
    assert!(on.contains(&row("g1__n2", false, "own")), "{on:?}");
    assert!(on.contains(&row("n2", true, "default")), "{on:?}");
}

/// Acceptance (a): `scenario_contents` has four columns and lists link
/// entities like any entity; `scenario_diff` is `(entity_class, entity,
/// active_a, active_b)`.
#[test]
fn scenario_contents_and_scenario_diff_have_their_new_shapes() {
    let dir = tempfile::tempdir().unwrap();
    let db = group_fixture(dir.path());
    let conn = Connection::open(&db).unwrap();
    let cols = |sql: &str| -> Vec<String> {
        let mut stmt = conn
            .prepare(&format!("SELECT column_name FROM (DESCRIBE {sql})"))
            .unwrap();
        stmt.query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    assert_eq!(
        cols("SELECT * FROM scenario_contents('s')"),
        ["entity", "entity_class", "active", "active_source"]
    );
    assert_eq!(
        cols("SELECT * FROM scenario_diff('on', 's')"),
        ["entity_class", "entity", "active_a", "active_b"]
    );
    let names = |sql: &str| -> Vec<String> {
        let mut stmt = conn.prepare(sql).unwrap();
        stmt.query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    assert_eq!(
        names("SELECT entity FROM scenario_contents('s') ORDER BY entity"),
        ["n1", "n2"],
        "the group and its links are inactive in s; the members are not"
    );
    assert_eq!(
        names("SELECT entity FROM scenario_contents('on') ORDER BY entity"),
        ["g1", "g1__n1", "g1__n2", "n1", "n2"]
    );
    assert_eq!(
        names(
            "SELECT entity FROM scenario_contents('s', include_inactive := TRUE) \
             ORDER BY entity"
        ),
        ["g1", "g1__n1", "g1__n2", "n1", "n2"]
    );
    let mut stmt = conn
        .prepare("SELECT * FROM scenario_diff('on', 's') ORDER BY entity_class, entity")
        .unwrap();
    let diff: Vec<(String, String, bool, bool)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        diff,
        vec![
            ("group".into(), "g1".into(), true, false),
            ("group__node".into(), "g1__n1".into(), true, false),
            ("group__node".into(), "g1__n2".into(), true, false),
        ]
    );
    let n: i64 = conn
        .query_row(
            "SELECT count(*) FROM scenario_diff('on', 'nope')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(n, 0, "an unknown scenario yields the empty diff");
    drop(stmt);
    conn.close().unwrap();
}

/// Deleting a group closes its links through the N-D element cascade, as
/// for any element; the members stay.
#[test]
fn deleting_a_group_closes_its_links() {
    let dir = tempfile::tempdir().unwrap();
    let db = group_fixture(dir.path());
    delete_objects(
        &db,
        vec![(
            ObjectDeleteKey {
                kind: ObjectKind::Entity,
                class: Some("group".into()),
                target: ObjectRef::Name("g1".into()),
            },
            ObjectDeleteOpts {
                cascade: true,
                ..Default::default()
            },
        )],
        U,
        "drop a group",
        WriteOptions::default(),
    )
    .unwrap();
    assert_eq!(
        activation(&db, "on"),
        vec![row("n1", true, "default"), row("n2", true, "default")]
    );
}

/// The names retired with the membership table. A real 2.10 file is schema
/// 9: every path refuses it before any refresh (`SchemaMismatch`, "re-create
/// the database"), so its old objects are never dropped; it is re-created.
/// What the retired list does is reserve the names: on a file of this
/// schema whose surface marker is older, the refresh drops them. Both are
/// shown on one file: relabelled schema 9 (with a 2.10 marker and the old
/// names), then back to schema 10.
#[test]
fn a_schema_9_file_is_refused_and_the_retired_names_stay_reserved() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let retired = [
        "membership_current",
        "membership_flat",
        "audit_membership_cycle",
        "audit_membership_non_group_class",
    ];
    let conn = Connection::open(&db).unwrap();
    for v in retired {
        conn.execute_batch(&format!("CREATE VIEW {v} AS SELECT 1 AS x"))
            .unwrap();
    }
    conn.execute_batch(
        "CREATE MACRO membership_flat_in(sid) AS TABLE SELECT sid AS x;
         DROP MACRO TABLE IF EXISTS nodal_read_surface;
         CREATE MACRO nodal_read_surface() AS TABLE
         SELECT CAST(2 AS INTEGER) AS contract_major, CAST(10 AS INTEGER) AS revision,
                CAST('9467b5048f3c845b' AS VARCHAR) AS ddl_hash;
         UPDATE database_property SET value = '9'
          WHERE key = 'schema_version' AND valid_to_commit IS NULL;",
    )
    .unwrap();
    conn.close().unwrap();
    let left = |db: &Path| {
        q_i64(
            db,
            "SELECT count(*) FROM duckdb_views() WHERE NOT internal AND view_name IN \
             ('membership_current', 'membership_flat', 'audit_membership_cycle', \
              'audit_membership_non_group_class')",
        ) + q_i64(
            db,
            "SELECT count(*) FROM duckdb_functions() WHERE function_name = 'membership_flat_in'",
        )
    };
    // schema 9 (a real 2.10 file): refused, nothing dropped
    let err = set_class_role(&db, "region", G, false, U).unwrap_err();
    assert!(matches!(err, DbError::SchemaMismatch { .. }), "{err}");
    let err = nodal_db_core::read_surface::refresh_read_surface(&db, false).unwrap_err();
    assert!(matches!(err, DbError::SchemaMismatch { .. }), "{err}");
    assert_eq!(left(&db), 5, "a refused file keeps its objects");
    // schema 10 with an older marker: the refresh of the next write drops them
    let conn = Connection::open(&db).unwrap();
    conn.execute_batch(
        "UPDATE database_property SET value = '10' \
          WHERE key = 'schema_version' AND valid_to_commit IS NULL;",
    )
    .unwrap();
    conn.close().unwrap();
    set_class_role(&db, "region", G, false, U).unwrap();
    assert_eq!(left(&db), 0, "the refresh drops the retired names");
    assert_eq!(
        q_i64(
            &db,
            "SELECT contract_major * 100 + revision FROM nodal_read_surface()"
        ),
        311
    );
}

// ---------------------------------------------------------------------------
// Roles `membership` / `membership_param` (slice 2; SPEC §3, §7, §9)
// ---------------------------------------------------------------------------

fn create(name: &str, dims: &[&str], role: Option<ClassRole>) -> SC {
    SC::CreateClass {
        name: name.into(),
        dims: dims.iter().map(|d| d.to_string()).collect(),
        description: None,
        role,
    }
}

fn set_role(class: &str, role: ClassRole) -> SC {
    SC::SetClassRole {
        class: class.into(),
        role,
        allow_role_mismatch: false,
    }
}

fn param(class: &str, name: &str) -> SC {
    SC::CreateParameter {
        class: class.into(),
        name: name.into(),
        types: vec![],
        value_list: None,
        description: None,
    }
}

/// The fixture plus `solo [node]` (1-D), `region__node__node` (3-D),
/// `node__region` (dimension 1 plain) and `region__region` (a group class
/// at dimension 2); `region` is a group class.
fn shape_fixture(dir: &Path) -> PathBuf {
    let db = fixture(dir);
    set_class_role(&db, "region", G, false, U).unwrap();
    ensure_class(&db, "solo", &["node".into()], U).unwrap();
    ensure_class(
        &db,
        "region__node__node",
        &["region".into(), "node".into(), "node".into()],
        U,
    )
    .unwrap();
    ensure_class(
        &db,
        "region__region",
        &["region".into(), "region".into()],
        U,
    )
    .unwrap();
    db
}

#[test]
fn the_membership_shape_is_checked_on_set_role_and_create_class() {
    let dir = tempfile::tempdir().unwrap();
    let db = shape_fixture(dir.path());
    for role in [M, MP] {
        // too few dimensions
        let err = set_class_role(&db, "solo", role, false, U).unwrap_err();
        assert!(
            is_api(
                &err,
                &format!("class \"solo\" has 1 dimension(s); role {role} needs 2 or more")
            ),
            "{err}"
        );
        let err = set_class_role(&db, "region", role, false, U).unwrap_err();
        assert!(is_api(&err, "has 0 dimension(s)"), "{err}");
        // dimension 1 not a group class
        let err = set_class_role(&db, "node__region", role, false, U).unwrap_err();
        assert!(
            is_api(
                &err,
                &format!(
                    "class \"node__region\": dimension 1 (node) has role plain; role {role} \
                     needs a group class at dimension 1"
                )
            ),
            "{err}"
        );
        let err = save(&db, vec![create("x", &["node", "region"], Some(role))]).unwrap_err();
        assert!(is_api(&err, "dimension 1 (node) has role plain"), "{err}");
        let err = save(&db, vec![create("y", &["region"], Some(role))]).unwrap_err();
        assert!(is_api(&err, "needs 2 or more"), "{err}");
    }
    // dimension 1 a group class: 2-D, 3-D, a group class at dimension 2
    // (nesting), on both paths
    set_class_role(&db, "region__node__node", M, false, U).unwrap();
    set_class_role(&db, "region__region", MP, false, U).unwrap();
    save(
        &db,
        vec![create("region__node", &["region", "node"], Some(M))],
    )
    .unwrap();
    assert_eq!(
        with_role(&db, "membership"),
        vec!["region__node".to_string(), "region__node__node".into()]
    );
    assert_eq!(
        with_role(&db, "membership_param"),
        vec!["region__region".to_string()]
    );
    // entities may exist when a class enters the role
    ensure_class(&db, "region__solo", &["region".into(), "solo".into()], U).unwrap();
    ensure_entity(&db, "solo", Some("s1"), &["n1".into()], U).unwrap();
    ensure_entity(&db, "region__solo", None, &["r1".into(), "s1".into()], U).unwrap();
    set_class_role(&db, "region__solo", M, false, U).unwrap();
    // membership -> plain is always allowed, entities stay
    set_class_role(&db, "region__solo", P, false, U).unwrap();
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM entity_current WHERE name = 'r1__s1'"
        ),
        1
    );
}

#[test]
fn dimension_one_may_not_be_a_class_set() {
    const T: &str = r#"
template: {name: sets, version: "1"}
class_sets:
  - name: anywhere
    members: [region, zone]
classes:
  - name: node
  - name: region
    role: group
  - name: zone
    role: group
  - name: where__node
    dimensions: [{class_set: anywhere}, node]
"#;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("s.duckdb");
    init_schema(&db).unwrap();
    apply_text(&db, T).unwrap();
    let err = set_class_role(&db, "where__node", M, false, U).unwrap_err();
    assert!(
        is_api(
            &err,
            "class \"where__node\": dimension 1 is the class set anywhere; role membership \
             needs a group class"
        ),
        "{err}"
    );
    // the template's static check says the same
    let bad = T.replace(
        "    dimensions: [{class_set: anywhere}, node]\n",
        "    dimensions: [{class_set: anywhere}, node]\n    role: membership\n",
    );
    let e = nodal_db_core::template::ir::validate(&parse_str(&bad).unwrap())
        .err()
        .expect("a class set at dimension 1 is refused")
        .to_string();
    assert!(e.contains("dimension 1 is the class set anywhere"), "{e}");
}

#[test]
fn a_same_save_role_order_is_the_item_order() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    // group first, then the membership class: one save
    let err = save(
        &db,
        vec![
            create("region__node", &["region", "node"], Some(M)),
            set_role("region", G),
        ],
    )
    .unwrap_err();
    assert!(is_api(&err, "set region's role to group first"), "{err}");
    save(
        &db,
        vec![
            set_role("region", G),
            create("region__node", &["region", "node"], Some(M)),
        ],
    )
    .unwrap();
    // leaving: the membership class first, then the group
    let head = head_commit(&db).unwrap();
    let err = save(
        &db,
        vec![set_role("region", P), set_role("region__node", P)],
    )
    .unwrap_err();
    assert!(is_api(&err, "dimension 1 of membership class(es)"), "{err}");
    assert_eq!(head_commit(&db).unwrap(), head);
    save(
        &db,
        vec![set_role("region__node", P), set_role("region", P)],
    )
    .unwrap();
    assert!(groups(&db).is_empty());
}

#[test]
fn leaving_group_under_a_membership_class_is_refused_with_no_override() {
    let dir = tempfile::tempdir().unwrap();
    let db = shape_fixture(dir.path());
    set_class_role(&db, "region__node__node", M, false, U).unwrap();
    set_class_role(&db, "region__region", MP, false, U).unwrap();
    for allow in [false, true] {
        let err = set_class_role(&db, "region", P, allow, U).unwrap_err();
        assert!(
            is_api(
                &err,
                "class \"region\" is dimension 1 of membership class(es) \"region__node__node\", \
                 \"region__region\"; set their role to plain first"
            ),
            "{err}"
        );
    }
    // a group class at dimension 2 only (nesting) does not hold it
    set_class_role(&db, "region__node__node", P, false, U).unwrap();
    set_class_role(&db, "region__region", P, false, U).unwrap();
    set_class_role(&db, "region", P, false, U).unwrap();
    assert!(groups(&db).is_empty());
}

fn scalar_batch(entity: &str, v: f64) -> duckdb::arrow::record_batch::RecordBatch {
    use duckdb::arrow::array::{ArrayRef, Float64Array, StringArray};
    use duckdb::arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;
    duckdb::arrow::record_batch::RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("entity", DataType::Utf8, false),
            Field::new("value", DataType::Float64, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec![entity])) as ArrayRef,
            Arc::new(Float64Array::from(vec![v])) as ArrayRef,
        ],
    )
    .unwrap()
}

#[test]
fn a_membership_class_has_no_parameter_definitions_on_any_path() {
    let dir = tempfile::tempdir().unwrap();
    let db = group_fixture(dir.path());
    let msg = "class \"group__node\" has role membership: it cannot have parameter definitions \
               (set its role to membership_param first)";
    // structural CreateParameter
    let err = save(&db, vec![param("group__node", "w")]).unwrap_err();
    assert!(is_api(&err, msg), "{err}");
    // the verb
    let err = nodal_db_core::verbs::ensure_parameter(&db, "group__node", "w", &[], None, None, U)
        .unwrap_err();
    assert!(is_api(&err, msg), "{err}");
    // the bulk / segment auto-create
    let head = head_commit(&db).unwrap();
    let err = nodal_db_core::api::write_parameter(
        &db,
        "group__node",
        "w",
        "alt",
        scalar_batch("g1__n1", 1.0),
        &[],
        U,
        "values",
        WriteOptions::default(),
    )
    .unwrap_err();
    assert!(is_api(&err, msg), "{err}");
    assert_eq!(head_commit(&db).unwrap(), head, "nothing written");
    // membership_param takes them
    set_class_role(&db, "group__node", MP, false, U).unwrap();
    nodal_db_core::api::write_parameter(
        &db,
        "group__node",
        "w",
        "alt",
        scalar_batch("g1__n1", 1.0),
        &[],
        U,
        "values",
        WriteOptions::default(),
    )
    .unwrap();
    // back to membership only without definitions
    let err = set_class_role(&db, "group__node", M, false, U).unwrap_err();
    assert!(
        is_api(
            &err,
            "class \"group__node\" has 1 parameter definition(s); delete them first"
        ),
        "{err}"
    );
    // entering membership from plain with definitions: refused the same way
    set_class_role(&db, "group__node", P, false, U).unwrap();
    let err = set_class_role(&db, "group__node", M, false, U).unwrap_err();
    assert!(is_api(&err, "has 1 parameter definition(s)"), "{err}");
    delete_objects(
        &db,
        vec![(
            ObjectDeleteKey {
                kind: ObjectKind::Parameter,
                class: Some("group__node".into()),
                target: ObjectRef::Name("w".into()),
            },
            ObjectDeleteOpts {
                cascade: true,
                ..Default::default()
            },
        )],
        U,
        "drop w",
        WriteOptions::default(),
    )
    .unwrap();
    set_class_role(&db, "group__node", M, false, U).unwrap();
    assert_eq!(
        with_role(&db, "membership"),
        vec!["group__node".to_string()]
    );
}

/// Activation of membership links: the element rule over every element
/// (group and members), own rows, the class default; never propagation into
/// the member entities.
#[test]
fn membership_links_follow_the_element_rule_over_every_element() {
    let dir = tempfile::tempdir().unwrap();
    let db = group_fixture(dir.path());
    // a member element off: its link goes, the group and other link stay
    nodal_db_core::verbs::set_entity_activation(&db, "node", "n2", "alt", Some(false), U).unwrap();
    nodal_db_core::verbs::set_entity_activation(&db, "group__node", "g1__n2", "alt", Some(true), U)
        .unwrap();
    assert_eq!(
        activation(&db, "on"),
        vec![
            row("g1", true, "default"),
            row("g1__n1", true, "default"),
            row("g1__n2", false, "element"),
            row("n1", true, "default"),
            row("n2", false, "own"),
        ]
    );
    // the class default switches the links off where they have no own row
    nodal_db_core::verbs::set_class_active_by_default(&db, "group__node", false, U).unwrap();
    let on = activation(&db, "on");
    assert!(on.contains(&row("g1__n1", false, "default")), "{on:?}");
    assert!(on.contains(&row("n1", true, "default")), "{on:?}");
}

/// `group_member`: one row per current entity of a membership-role class,
/// element 1 the group, the members in position order; not the links of
/// other classes.
#[test]
fn group_member_lists_the_member_tuples() {
    let dir = tempfile::tempdir().unwrap();
    let db = shape_fixture(dir.path());
    set_class_role(&db, "region__node__node", M, false, U).unwrap();
    set_class_role(&db, "region__region", MP, false, U).unwrap();
    ensure_entity(&db, "region", Some("r2"), &[], U).unwrap();
    ensure_entity(
        &db,
        "region__node__node",
        None,
        &["r1".into(), "n2".into(), "n1".into()],
        U,
    )
    .unwrap();
    ensure_entity(&db, "region__region", None, &["r1".into(), "r2".into()], U).unwrap();
    ensure_entity(&db, "node__region", None, &["n1".into(), "r1".into()], U).unwrap();
    let conn = Connection::open(&db).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT c.name, l.name, g.name, gm.member_names, \
                    array_to_string(gm.member_ids, ',') = \
                      (SELECT string_agg(e.id::VARCHAR, ',' ORDER BY u.o) \
                       FROM (SELECT unnest(gm.member_names) AS n, \
                                    generate_subscripts(gm.member_names, 1) AS o) u \
                       JOIN entity_current e ON e.name = u.n) \
             FROM group_member gm \
             JOIN entity_class_current c ON c.id = gm.class_id \
             JOIN entity_current l ON l.id = gm.link_id \
             JOIN entity_current g ON g.id = gm.group_entity_id \
             ORDER BY 1, 2",
        )
        .unwrap();
    let rows: Vec<(String, String, String, Vec<String>, bool)> = stmt
        .query_map([], |r| {
            let names: duckdb::types::Value = r.get(3)?;
            let names = match names {
                duckdb::types::Value::List(v) => v
                    .into_iter()
                    .map(|x| match x {
                        duckdb::types::Value::Text(s) => s,
                        o => panic!("{o:?}"),
                    })
                    .collect(),
                o => panic!("{o:?}"),
            };
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, names, r.get(4)?))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (
                "region__node__node".to_string(),
                "r1__n2__n1".to_string(),
                "r1".to_string(),
                vec!["n2".to_string(), "n1".into()],
                true
            ),
            (
                "region__region".into(),
                "r1__r2".into(),
                "r1".into(),
                vec!["r2".to_string()],
                true
            ),
        ]
    );
    drop(stmt);
    conn.close().unwrap();
}

/// `audit_group_cycle`: entities reachable from themselves over membership
/// links whose member elements are groups; none on a DAG.
#[test]
fn audit_group_cycle_reports_two_and_three_cycles_not_a_dag() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("c.duckdb");
    init_schema(&db).unwrap();
    save(
        &db,
        vec![
            create("grp", &[], Some(G)),
            create("node", &[], None),
            create("grp__grp", &["grp", "grp"], Some(M)),
            create("grp__node", &["grp", "node"], Some(M)),
        ],
    )
    .unwrap();
    for e in ["a", "b", "c", "d", "x", "y"] {
        ensure_entity(&db, "grp", Some(e), &[], U).unwrap();
    }
    ensure_entity(&db, "node", Some("n"), &[], U).unwrap();
    let link = |a: &str, b: &str| {
        ensure_entity(&db, "grp__grp", None, &[a.into(), b.into()], U).unwrap();
    };
    let cycle = || -> Vec<String> {
        let conn = Connection::open(&db).unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT e.name FROM audit_group_cycle a JOIN entity_current e \
                 ON e.id = a.entity_id ORDER BY 1",
            )
            .unwrap();
        let v = stmt
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        drop(stmt);
        conn.close().unwrap();
        v
    };
    // a DAG: a > b > c, a > c, and a node member
    link("a", "b");
    link("b", "c");
    link("a", "c");
    ensure_entity(&db, "grp__node", None, &["c".into(), "n".into()], U).unwrap();
    assert!(cycle().is_empty());
    // a 2-cycle x <-> y
    link("x", "y");
    link("y", "x");
    assert_eq!(cycle(), ["x", "y"]);
    // a 3-cycle a > b > c > a
    link("c", "a");
    assert_eq!(cycle(), ["a", "b", "c", "x", "y"]);
    // a plain class with the same shape is no membership
    save(&db, vec![set_role("grp__grp", P)]).unwrap();
    assert!(cycle().is_empty());
}

/// The template declares the roles: load, export round trip, the static
/// checks, `membership_param` with parameters.
#[test]
fn a_template_declares_membership_roles() {
    const T: &str = r#"
template: {name: mem, version: "1"}
classes:
  - name: node
  - name: unit
  - name: flowGroup
    role: group
  - name: flowGroup__unit__node
    dimensions: [flowGroup, unit, node]
    role: membership
  - name: flowGroup__node
    dimensions: [flowGroup, node]
    role: membership_param
    parameters:
      - name: share
        types: [{kind: float}]
seed:
  entities:
    - {class: node, name: n1}
    - {class: unit, name: u1}
    - {class: flowGroup, name: fg}
    - {class: flowGroup__unit__node, elements: [fg, u1, n1]}
"#;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("t.duckdb");
    init_schema(&db).unwrap();
    apply_text(&db, T).unwrap();
    assert_eq!(
        with_role(&db, "membership"),
        vec!["flowGroup__unit__node".to_string()]
    );
    assert_eq!(
        with_role(&db, "membership_param"),
        vec!["flowGroup__node".to_string()]
    );
    assert_eq!(q_i64(&db, "SELECT count(*) FROM group_member"), 1);
    let (t, _) = export(&db).unwrap();
    let role_of = |n: &str| t.classes.iter().find(|c| c.name == n).unwrap().role;
    assert_eq!(role_of("flowGroup__unit__node"), M);
    assert_eq!(role_of("flowGroup__node"), MP);
    assert!(plan(&db, &t).unwrap().no_op, "export round-trips the roles");
    let text = nodal_db_core::template::to_yaml(&t).unwrap();
    assert!(text.contains("role: membership_param"), "{text}");

    // static checks: dimension 1 a declared group class; no parameters
    // under `role: membership`
    let bad = T.replace(
        "  - name: flowGroup\n    role: group\n",
        "  - name: flowGroup\n",
    );
    let e = nodal_db_core::template::ir::validate(&parse_str(&bad).unwrap())
        .err()
        .unwrap()
        .to_string();
    assert!(
        e.contains("class \"flowGroup__unit__node\": dimension 1 (flowGroup) has role plain"),
        "{e}"
    );
    let bad = T.replace("role: membership_param", "role: membership");
    let e = nodal_db_core::template::ir::validate(&parse_str(&bad).unwrap())
        .err()
        .unwrap()
        .to_string();
    assert!(
        e.contains(
            "class \"flowGroup__node\" has role membership: it cannot have parameter definitions"
        ),
        "{e}"
    );
    let bad = T.replace(
        "    dimensions: [flowGroup, node]\n",
        "    dimensions: [flowGroup]\n",
    );
    let e = nodal_db_core::template::ir::validate(&parse_str(&bad).unwrap())
        .err()
        .unwrap()
        .to_string();
    assert!(e.contains("role membership_param needs 2 or more"), "{e}");
}

/// The apply orders the role revisions: entering `group` before entering a
/// membership role, leaving a membership role before leaving `group`,
/// whatever the template's class order.
#[test]
fn a_template_apply_orders_role_revisions_both_ways() {
    const V1: &str = r#"
template: {name: ord, version: "1"}
classes:
  - name: node
  - name: region__node
    dimensions: [region, node]
  - name: region
seed:
  entities:
    - {class: node, name: n1}
    - {class: region, name: r1}
    - {class: region__node, elements: [r1, n1]}
"#;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("o.duckdb");
    init_schema(&db).unwrap();
    apply_text(&db, V1).unwrap();
    // entering: the membership class is listed before its group class
    let v2 = V1
        .replace(r#"version: "1""#, r#"version: "2""#)
        .replace(
            "    dimensions: [region, node]\n",
            "    dimensions: [region, node]\n    role: membership\n",
        )
        .replace("  - name: region\n", "  - name: region\n    role: group\n");
    let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
    assert!(p.blocked.is_empty(), "{p}");
    apply_text(&db, &v2).unwrap();
    assert_eq!(groups(&db), vec!["region".to_string()]);
    assert_eq!(
        with_role(&db, "membership"),
        vec!["region__node".to_string()]
    );
    // leaving: the group class listed first
    let v3 = "template: {name: ord, version: \"3\"}\nclasses:\n  - name: node\n  \
              - name: region\n  - name: region__node\n    dimensions: [region, node]\n\
              seed:\n  entities:\n    - {class: node, name: n1}\n    \
              - {class: region, name: r1}\n    - {class: region__node, elements: [r1, n1]}\n";
    apply_text(&db, v3).unwrap();
    assert!(groups(&db).is_empty());
    assert!(with_role(&db, "membership").is_empty());
}

/// Plan blockers on the database's vocabulary: leaving `group` while a
/// membership class the template does not declare has the class at
/// dimension 1; entering `membership` (also from `membership_param`) while
/// the class has parameter definitions.
#[test]
fn template_role_blockers() {
    const V1: &str = r#"
template: {name: blk, version: "1"}
classes:
  - name: node
  - name: region
    role: group
  - name: region__node
    dimensions: [region, node]
    role: membership_param
    parameters:
      - name: share
        types: [{kind: float}]
"#;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("b.duckdb");
    init_schema(&db).unwrap();
    apply_text(&db, V1).unwrap();
    // a hand-made membership class over the template's group class
    save(
        &db,
        vec![create("region__node2", &["region", "node"], Some(M))],
    )
    .unwrap();
    let v2 = V1
        .replace(r#"version: "1""#, r#"version: "2""#)
        .replace("  - name: region\n    role: group\n", "  - name: region\n")
        .replace("    role: membership_param\n", "")
        .replace(
            "    parameters:\n      - name: share\n        types: [{kind: float}]\n",
            "",
        );
    let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
    assert!(
        p.blocked.iter().any(|b| b
            .contains("class \"region\" is dimension 1 of membership class(es) \"region__node2\"")),
        "{p}"
    );
    let head = head_commit(&db).unwrap();
    assert!(apply_text(&db, &v2).is_err());
    assert_eq!(head_commit(&db).unwrap(), head);

    // membership_param -> membership with a definition in the database
    let v3 = V1
        .replace(r#"version: "1""#, r#"version: "3""#)
        .replace("role: membership_param", "role: membership")
        .replace(
            "    parameters:\n      - name: share\n        types: [{kind: float}]\n",
            "",
        );
    let p = plan(&db, &parse_str(&v3).unwrap()).unwrap();
    assert!(
        p.blocked
            .iter()
            .any(|b| b.contains("class \"region__node\" has 1 parameter definition(s)")),
        "{p}"
    );
    assert!(apply_text(&db, &v3).is_err());
    assert_eq!(head_commit(&db).unwrap(), head);
}

/// A `move_parameter` migration step onto a `membership` class is refused:
/// a plan blocker, and the apply's step refuses it too (review, slice 2).
#[test]
fn a_parameter_cannot_move_onto_a_membership_class() {
    let v1 = r#"
template: {name: mv, version: "1"}
classes:
  - name: node
    parameters:
      - {name: w}
  - name: grp
    role: group
  - name: grp__node
    dimensions: [grp, node]
    role: membership
"#;
    let v2 = r#"
template: {name: mv, version: "2"}
classes:
  - name: node
  - name: grp
    role: group
  - name: grp__node
    dimensions: [grp, node]
    role: membership
migrations:
  - from: "1"
    to: "2"
    steps:
      - move_parameter: {name: w, from_class: node, to_class: grp__node}
"#;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("mv.duckdb");
    init_schema(&db).unwrap();
    apply_text(&db, v1).unwrap();
    let p = plan(&db, &parse_str(v2).unwrap()).unwrap();
    assert!(
        p.blocked.iter().any(|b| b.contains("move_parameter \"w\"")
            && b.contains("cannot have parameter definitions")),
        "{p}"
    );
    let err = apply_text(&db, v2).unwrap_err();
    assert!(
        err.to_string()
            .contains("cannot have parameter definitions"),
        "{err}"
    );
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM parameter_definition_current p JOIN entity_class_current c \
             ON c.id = p.entity_class_id WHERE c.name = 'grp__node'"
        ),
        0
    );
}
