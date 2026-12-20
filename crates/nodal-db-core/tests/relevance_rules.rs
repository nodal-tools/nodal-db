//! Relevance rules (`specs/membership_roles_2026-12-20.md` §5): a class-level
//! rule that an entity's element sub-tuple at `positions` must appear at the
//! target positions of some current entity of a source class. Checked
//! statically when set, and on the data once, at the end of every save.
//!
//! The hand fixture (PLAN slice 3): classes unit, node, flowGroup (group),
//! unit__inputNode [unit, node], flowGroup__unit__node (membership) with the
//! rule (2, 3) within unit__inputNode (1, 2); entities u1, u9, n1, fg,
//! u1__n1.

use std::path::{Path, PathBuf};

use duckdb::Connection;

use nodal_db_core::api::{commit, commit_structural, delete_objects, purge, ChangeSet};
use nodal_db_core::error::DbError;
use nodal_db_core::schema_init::init_schema;
use nodal_db_core::template::{apply, export, parse_str, plan, ApplyOptions, MigrationRegistry};
use nodal_db_core::types::{
    ClassRole, ObjectDeleteKey, ObjectDeleteOpts, ObjectDeleteResult, ObjectKind, ObjectRef,
    PurgeRequest, PurgeScope, RelevanceSource, RelevanceViolation, StructuralChange as SC,
    StructuralEffect, ViolationCause, WriteOptions, WriteReport,
};
use nodal_db_core::verbs::{ensure_entity, set_relevance_rule};

const U: &str = "tester";

fn save(db: &Path, changes: Vec<SC>) -> Result<WriteReport, DbError> {
    commit_structural(db, changes, U, "relevance", WriteOptions::default())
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

fn del(class: Option<&str>, kind: ObjectKind, name: &str) -> (ObjectDeleteKey, ObjectDeleteOpts) {
    (
        ObjectDeleteKey {
            kind,
            class: class.map(str::to_string),
            target: ObjectRef::Name(name.into()),
        },
        ObjectDeleteOpts { cascade: true },
    )
}

fn del_entity(class: &str, name: &str) -> (ObjectDeleteKey, ObjectDeleteOpts) {
    del(Some(class), ObjectKind::Entity, name)
}

const FG: &str = "flowGroup__unit__node";

/// The hand fixture, with the rule set.
fn fixture(dir: &Path) -> PathBuf {
    let db = dir.join("r.duckdb");
    init_schema(&db).unwrap();
    save(
        &db,
        vec![
            class("unit", &[], ClassRole::Plain),
            class("node", &[], ClassRole::Plain),
            class("flowGroup", &[], ClassRole::Group),
            class("unit__inputNode", &["unit", "node"], ClassRole::Plain),
            class("unit__outputNode", &["unit", "node"], ClassRole::Plain),
            class(FG, &["flowGroup", "unit", "node"], ClassRole::Membership),
            entity("unit", "u1"),
            entity("unit", "u9"),
            entity("node", "n1"),
            entity("node", "n2"),
            entity("flowGroup", "fg"),
            link("unit__inputNode", &["u1", "n1"]),
        ],
    )
    .unwrap();
    save(
        &db,
        vec![rule(FG, &[2, 3], &[("unit__inputNode", &[1, 2])])],
    )
    .unwrap();
    db
}

fn q_i64(db: &Path, sql: &str) -> i64 {
    let conn = Connection::open(db).unwrap();
    let v = conn.query_row(sql, [], |r| r.get(0)).unwrap();
    conn.close().unwrap();
    v
}

fn q_strings(db: &Path, sql: &str) -> Vec<String> {
    let conn = Connection::open(db).unwrap();
    let mut stmt = conn.prepare(sql).unwrap();
    let v = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    drop(stmt);
    conn.close().unwrap();
    v
}

fn current(db: &Path, class: &str) -> Vec<String> {
    q_strings(
        db,
        &format!(
            "SELECT e.name FROM entity_current e JOIN entity_class_current c \
             ON c.id = e.entity_class_id WHERE c.name = '{class}' ORDER BY e.name"
        ),
    )
}

fn violations(r: Result<WriteReport, DbError>) -> (Vec<RelevanceViolation>, String) {
    match r {
        Err(e @ DbError::RelevanceViolation { .. }) => {
            let msg = e.to_string();
            let DbError::RelevanceViolation { violations, .. } = e else {
                unreachable!()
            };
            (violations, msg)
        }
        Err(e) => panic!("expected a relevance violation, got: {e}"),
        Ok(_) => panic!("expected a relevance violation, the save went through"),
    }
}

fn api_err(r: Result<WriteReport, DbError>) -> String {
    match r {
        Err(DbError::Api(m)) => m,
        Err(e) => panic!("expected an API error, got: {e:?}"),
        Ok(_) => panic!("expected an API error, the save went through"),
    }
}

// ---------------------------------------------------------------------------
// The hand fixture (PLAN slice 3)
// ---------------------------------------------------------------------------

#[test]
fn hand_fixture() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());

    // Create fg__u1__n1: (u1, n1) is an input arc.
    save(&db, vec![link(FG, &["fg", "u1", "n1"])]).unwrap();
    assert_eq!(current(&db, FG), vec!["fg__u1__n1"]);

    // Create fg__u9__n1: no arc (u9, n1).
    let (v, msg) = violations(save(&db, vec![link(FG, &["fg", "u9", "n1"])]));
    assert_eq!(v.len(), 1);
    assert_eq!(v[0].class, FG);
    assert_eq!(v[0].entity, "fg__u9__n1");
    assert_eq!(v[0].positions, vec![2, 3]);
    assert_eq!(v[0].elements, vec!["u9".to_string(), "n1".to_string()]);
    assert_eq!(
        v[0].within,
        vec![("unit__inputNode".to_string(), vec![1, 2])]
    );
    assert_eq!(v[0].cause, ViolationCause::Created);
    assert!(
        msg.contains(
            "flowGroup__unit__node \"fg__u9__n1\" (created): (unit, node) = (u9, n1) is not \
             (1, 2) of any unit__inputNode"
        ),
        "{msg}"
    );
    assert_eq!(current(&db, FG), vec!["fg__u1__n1"], "rolled back");

    // Delete u1__n1 alone: fg__u1__n1 loses its support.
    let r = delete_objects(
        &db,
        vec![del_entity("unit__inputNode", "u1__n1")],
        U,
        "d",
        WriteOptions::default(),
    );
    let (v, msg) = violations(r);
    assert_eq!(v.len(), 1);
    assert_eq!(v[0].entity, "fg__u1__n1");
    assert_eq!(
        v[0].cause,
        ViolationCause::SupportClosed {
            class: "unit__inputNode".into(),
            entity: "u1__n1".into()
        }
    );
    assert!(
        msg.contains(
            "flowGroup__unit__node \"fg__u1__n1\": its support unit__inputNode \"u1__n1\" was \
             deleted; delete \"fg__u1__n1\" in the same save, or keep a supporting entity"
        ),
        "{msg}"
    );
    assert_eq!(current(&db, "unit__inputNode"), vec!["u1__n1"]);

    // Delete u1__n1 and fg__u1__n1 in one save.
    delete_objects(
        &db,
        vec![
            del_entity("unit__inputNode", "u1__n1"),
            del_entity(FG, "fg__u1__n1"),
        ],
        U,
        "d",
        WriteOptions::default(),
    )
    .unwrap();
    assert!(current(&db, FG).is_empty());
    assert!(current(&db, "unit__inputNode").is_empty());
}

#[test]
fn deleting_the_element_of_both_passes_by_the_cascade() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(&db, vec![link(FG, &["fg", "u1", "n1"])]).unwrap();
    // u1 closes u1__n1 and fg__u1__n1 by the N-D cascade.
    let r = delete_objects(
        &db,
        vec![del_entity("unit", "u1")],
        U,
        "d",
        WriteOptions::default(),
    )
    .unwrap();
    assert!(matches!(
        r.object_deletes[0].result,
        ObjectDeleteResult::Deleted { .. }
    ));
    assert!(current(&db, FG).is_empty());
    assert!(current(&db, "unit__inputNode").is_empty());
}

// ---------------------------------------------------------------------------
// Static checks (§5.2)
// ---------------------------------------------------------------------------

#[test]
fn static_checks_refuse_malformed_rules() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(
        &db,
        vec![
            class("connection", &[], ClassRole::Plain),
            class(
                "connection__node__node",
                &["connection", "node", "node"],
                ClassRole::Plain,
            ),
            class(
                "unit__node__unit",
                &["unit", "node", "unit"],
                ClassRole::Plain,
            ),
        ],
    )
    .unwrap();
    let cases: &[(SC, &str)] = &[
        (
            rule("nope", &[1], &[("unit__inputNode", &[1])]),
            "class \"nope\" not found",
        ),
        (
            rule(FG, &[2, 3], &[("nope", &[1, 2])]),
            "class \"nope\" not found",
        ),
        (
            rule(FG, &[2, 3], &[("unit__inputNode", &[1])]),
            "1 position(s)",
        ),
        (
            rule(FG, &[2, 4], &[("unit__inputNode", &[1, 2])]),
            "position 4 is out of range",
        ),
        (
            rule(FG, &[2, 3], &[("unit__inputNode", &[1, 3])]),
            "position 3 is out of range",
        ),
        (
            rule(FG, &[2, 2], &[("unit__inputNode", &[1, 1])]),
            "repeats position 2",
        ),
        (
            rule(FG, &[], &[("unit__inputNode", &[])]),
            "needs at least one position",
        ),
        (
            rule(FG, &[0], &[("unit__inputNode", &[1])]),
            "position 0 is out of range",
        ),
        (
            rule(
                FG,
                &[2, 3],
                &[("unit__inputNode", &[1, 2]), ("UNIT__INPUTNODE", &[1, 2])],
            ),
            "lists the source unit__inputNode (1, 2) twice",
        ),
        (
            rule(FG, &[2, 3], &[("connection__node__node", &[1, 2])]),
            "relevance rule on flowGroup__unit__node (2, 3): position 2 (unit) can never \
             equal connection__node__node position 1 (connection)",
        ),
        (
            rule(FG, &[2, 3], &[(FG, &[2, 3])]),
            "cannot be its own source",
        ),
        (
            rule("unit", &[1], &[("unit__inputNode", &[1])]),
            "position 1 is out of range",
        ),
    ];
    for (change, needle) in cases {
        let m = api_err(save(&db, vec![change.clone()]));
        assert!(m.contains(needle), "{change:?}: {m}");
    }
    // The canonical form: (3, 2) / (2, 1) is (2, 3) / (1, 2), so this is a
    // NoOp of the fixture's rule.
    let r = save(
        &db,
        vec![rule(FG, &[3, 2], &[("unit__inputNode", &[2, 1])])],
    )
    .unwrap();
    assert_eq!(r.structural[0].effect, StructuralEffect::NoOp);
    assert_eq!(r.commit_id, 0, "no change, no commit");
    // A permutation over the same class: (2, 3) within (1, 2) of
    // unit__node__unit and (3, 2) within (2, 3), i.e. (2, 3) within (3, 2).
    let r = save(
        &db,
        vec![rule(
            FG,
            &[2, 3],
            &[("unit__inputNode", &[1, 2]), ("unit__node__unit", &[3, 2])],
        )],
    )
    .unwrap();
    assert_eq!(r.structural[0].effect, StructuralEffect::Updated);
}

#[test]
fn class_sets_are_compatible_when_they_share_a_member() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let conn = Connection::open(&db).unwrap();
    let head: i64 = conn
        .query_row("SELECT max(id) FROM \"commit\"", [], |r| r.get(0))
        .unwrap();
    // Sets: unit_or_node {unit, node}, nodes {node}; classes with set
    // dimensions, by raw SQL (no writer path makes a class set).
    conn.execute_batch(&format!(
        "INSERT INTO class_set (name, valid_from_commit) VALUES ('unit_or_node', {head}), \
           ('nodes', {head});
         INSERT INTO class_set_member (class_set_id, member_class_id, valid_from_commit)
           SELECT s.id, c.id, {head} FROM class_set s, entity_class c
           WHERE (s.name = 'unit_or_node' AND c.name IN ('unit', 'node'))
              OR (s.name = 'nodes' AND c.name = 'node');
         INSERT INTO entity_class (name, valid_from_commit) VALUES ('any_pair', {head}),
           ('node_pair', {head});
         INSERT INTO entity_class_dimension
           (entity_class_id, position, dimension_class_set_id, valid_from_commit)
           SELECT c.id, p.pos, s.id, {head}
           FROM entity_class c, class_set s, (VALUES (1), (2)) p(pos)
           WHERE (c.name = 'any_pair' AND s.name = 'unit_or_node')
              OR (c.name = 'node_pair' AND s.name = 'nodes');"
    ))
    .unwrap();
    conn.close().unwrap();
    // class (unit) vs set containing it: compatible.
    save(&db, vec![rule(FG, &[2, 3], &[("any_pair", &[1, 2])])]).unwrap();
    // two sets with a common member (node): compatible.
    save(&db, vec![rule("node_pair", &[1], &[("any_pair", &[2])])]).unwrap();
    // class (unit) vs a set without it: never equal.
    let m = api_err(save(&db, vec![rule(FG, &[2], &[("node_pair", &[1])])]));
    assert!(m.contains("can never equal"), "{m}");
}

#[test]
fn an_empty_within_drops_the_rule_and_reads_show_the_rules() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let rows = q_strings(
        &db,
        "SELECT class || ' ' || CAST(positions AS VARCHAR) || ' ' || target_class || ' ' \
         || CAST(target_positions AS VARCHAR) FROM class_relevance",
    );
    assert_eq!(
        rows,
        vec!["flowGroup__unit__node [2, 3] unit__inputNode [1, 2]"]
    );
    assert_eq!(q_i64(&db, "SELECT count(*) FROM relevance_rule_current"), 1);
    let head = q_i64(&db, "SELECT max(id) FROM \"commit\"");

    let r = save(&db, vec![rule(FG, &[2, 3], &[])]).unwrap();
    assert_eq!(r.structural[0].effect, StructuralEffect::Cleared);
    assert_eq!(q_i64(&db, "SELECT count(*) FROM class_relevance"), 0);
    assert_eq!(
        q_i64(
            &db,
            &format!("SELECT count(*) FROM relevance_rule_asof({head})")
        ),
        1,
        "history keeps the closed rule"
    );
    // A dropped rule no longer refuses a member without support.
    save(&db, vec![link(FG, &["fg", "u9", "n1"])]).unwrap();
    // Re-adding it over that member is refused (no override, Q9) ...
    let (v, msg) = violations(save(
        &db,
        vec![rule(FG, &[2, 3], &[("unit__inputNode", &[1, 2])])],
    ));
    assert_eq!(v[0].cause, ViolationCause::RuleChanged);
    assert!(msg.contains("(rule changed)"), "{msg}");
    // ... unless the same save fixes the data (the delete runs before the
    // end-of-save check).
    commit(
        &db,
        ChangeSet {
            structural: vec![rule(FG, &[2, 3], &[("unit__inputNode", &[1, 2])])],
            object_deletes: vec![del_entity(FG, "fg__u9__n1")],
            ..ChangeSet::default()
        },
        U,
        "fix",
        WriteOptions::default(),
    )
    .unwrap();
    // The version of a re-added row continues its key's history.
    assert_eq!(
        q_i64(
            &db,
            "SELECT version FROM relevance_rule WHERE valid_to_commit IS NULL"
        ),
        2
    );
}

// ---------------------------------------------------------------------------
// Data checks (§5.4)
// ---------------------------------------------------------------------------

#[test]
fn support_created_in_the_same_save_counts_in_either_order() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(
        &db,
        vec![
            link(FG, &["fg", "u9", "n1"]),
            link("unit__inputNode", &["u9", "n1"]),
        ],
    )
    .unwrap();
    save(
        &db,
        vec![
            link("unit__inputNode", &["u9", "n2"]),
            link(FG, &["fg", "u9", "n2"]),
        ],
    )
    .unwrap();
    assert_eq!(current(&db, FG), vec!["fg__u9__n1", "fg__u9__n2"]);
}

#[test]
fn purging_the_support_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(
        &db,
        vec![
            rule(
                FG,
                &[2, 3],
                &[("unit__inputNode", &[1, 2]), ("unit__outputNode", &[1, 2])],
            ),
            link("unit__outputNode", &["u9", "n2"]),
            link(FG, &["fg", "u1", "n1"]),
            link(FG, &["fg", "u9", "n2"]),
        ],
    )
    .unwrap();
    // Entities of the target.
    let r = purge(
        &db,
        vec![PurgeRequest::new(PurgeScope::Entities {
            class: Some("unit__inputNode".into()),
        })],
        U,
        "p",
        WriteOptions::default(),
    );
    let (v, _) = violations(r);
    assert_eq!(v.len(), 1);
    assert_eq!(v[0].entity, "fg__u1__n1");
    // The target class itself, while the other source keeps the rule.
    let mut req = PurgeRequest::new(PurgeScope::Classes {
        except: vec![
            "unit".into(),
            "node".into(),
            "flowGroup".into(),
            FG.into(),
            "unit__outputNode".into(),
        ],
    });
    req.allow_outside_scope = true;
    let (v, _) = violations(purge(
        &db,
        vec![req.clone()],
        U,
        "p",
        WriteOptions::default(),
    ));
    assert_eq!(v[0].entity, "fg__u1__n1");
    // With the dependent purged too, the purge goes through and its counts
    // include the closed source row.
    let r = commit(
        &db,
        ChangeSet {
            purges: vec![req],
            object_deletes: vec![del_entity(FG, "fg__u1__n1")],
            ..ChangeSet::default()
        },
        U,
        "p",
        WriteOptions::default(),
    )
    .unwrap();
    let rr = r.purges[0]
        .closed_out
        .per_table
        .iter()
        .find(|t| t.table == "relevance_rule")
        .map(|t| t.rows);
    assert_eq!(rr, Some(1), "{:?}", r.purges[0]);
    let rows = q_strings(&db, "SELECT target_class FROM class_relevance");
    assert_eq!(rows, vec!["unit__outputNode"]);
}

#[test]
fn class_deletes_close_their_rules() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    // A target class delete closes its source rows; the rule left with no
    // source is gone.
    let r = delete_objects(
        &db,
        vec![del(None, ObjectKind::Class, "unit__inputNode")],
        U,
        "d",
        WriteOptions::default(),
    )
    .unwrap();
    let ObjectDeleteResult::Deleted { closed_out } = &r.object_deletes[0].result else {
        panic!("{r:?}")
    };
    assert!(
        closed_out
            .per_table
            .iter()
            .any(|t| t.table == "relevance_rule" && t.rows == 1),
        "{closed_out:?}"
    );
    assert_eq!(q_i64(&db, "SELECT count(*) FROM class_relevance"), 0);
    // A rule on a class goes with the class.
    save(
        &db,
        vec![rule(FG, &[2, 3], &[("unit__outputNode", &[1, 2])])],
    )
    .unwrap();
    delete_objects(
        &db,
        vec![del(None, ObjectKind::Class, FG)],
        U,
        "d",
        WriteOptions::default(),
    )
    .unwrap();
    assert_eq!(q_i64(&db, "SELECT count(*) FROM relevance_rule_current"), 0);
    // A restricted class delete names the rule as a blocker.
    save(
        &db,
        vec![
            class(FG, &["flowGroup", "unit", "node"], ClassRole::Membership),
            rule(FG, &[2, 3], &[("unit__outputNode", &[1, 2])]),
        ],
    )
    .unwrap();
    let (k, _) = del(None, ObjectKind::Class, "unit__outputNode");
    let r = delete_objects(
        &db,
        vec![(k, ObjectDeleteOpts { cascade: false })],
        U,
        "d",
        WriteOptions::default(),
    )
    .unwrap();
    let ObjectDeleteResult::Restricted { blockers } = &r.object_deletes[0].result else {
        panic!("{r:?}")
    };
    assert!(
        blockers.iter().any(|b| b.table == "relevance_rule"),
        "{blockers:?}"
    );
}

#[test]
fn ensure_entity_is_checked() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    ensure_entity(&db, FG, None, &["fg".into(), "u1".into(), "n1".into()], U).unwrap();
    let err =
        ensure_entity(&db, FG, None, &["fg".into(), "u9".into(), "n1".into()], U).unwrap_err();
    assert!(
        matches!(&err, DbError::RelevanceViolation { violations, .. }
            if violations[0].entity == "fg__u9__n1"),
        "{err}"
    );
}

#[test]
fn the_verb_sets_a_rule_in_its_own_commit() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let head = q_i64(&db, "SELECT max(id) FROM \"commit\"");
    let within = vec![RelevanceSource {
        class: "unit__inputNode".into(),
        positions: vec![1, 2],
    }];
    set_relevance_rule(&db, FG, &[2, 3], &within, U).unwrap();
    assert_eq!(
        q_i64(&db, "SELECT max(id) FROM \"commit\""),
        head,
        "no change, no commit"
    );
    let within = vec![RelevanceSource {
        class: "unit__outputNode".into(),
        positions: vec![1, 2],
    }];
    set_relevance_rule(&db, FG, &[2, 3], &within, U).unwrap();
    let rows = q_strings(&db, "SELECT target_class FROM class_relevance");
    assert_eq!(rows, vec!["unit__outputNode"]);
}

#[test]
fn renames_keep_the_rule() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(&db, vec![link(FG, &["fg", "u1", "n1"])]).unwrap();
    save(
        &db,
        vec![
            SC::RenameClass {
                current: "unit__inputNode".into(),
                new_name: "arc_in".into(),
                description: None,
                allow_on_template: false,
            },
            SC::RenameClass {
                current: FG.into(),
                new_name: "members".into(),
                description: None,
                allow_on_template: false,
            },
            SC::RenameEntity {
                class: "arc_in".into(),
                current: "u1__n1".into(),
                new_name: "first_arc".into(),
                description: None,
            },
        ],
    )
    .unwrap();
    let rows = q_strings(
        &db,
        "SELECT class || ' ' || target_class FROM class_relevance",
    );
    assert_eq!(rows, vec!["members arc_in"]);
    let (v, _) = violations(delete_objects(
        &db,
        vec![del_entity("arc_in", "first_arc")],
        U,
        "d",
        WriteOptions::default(),
    ));
    assert_eq!(v[0].class, "members");
    assert_eq!(
        v[0].cause,
        ViolationCause::SupportClosed {
            class: "arc_in".into(),
            entity: "first_arc".into()
        }
    );
}

#[test]
fn the_message_lists_twenty_violations() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let mut changes = Vec::new();
    for i in 0..25 {
        changes.push(entity("node", &format!("x{i:02}")));
        changes.push(link(FG, &["fg", "u9", &format!("x{i:02}")]));
    }
    let (v, msg) = violations(save(&db, changes));
    assert_eq!(v.len(), 25);
    assert!(
        msg.starts_with("relevance rule refused the save: 25 entit(y/ies) without support"),
        "{msg}"
    );
    assert_eq!(msg.matches("(created)").count(), 20, "{msg}");
    assert!(msg.ends_with("… and 5 more"), "{msg}");
}

#[test]
fn several_rules_must_all_hold() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(&db, vec![link(FG, &["fg", "u1", "n1"])]).unwrap();
    // A second rule on the same class: (2) within unit__outputNode (1); u1
    // has no output arc yet.
    let (v, _) = violations(save(
        &db,
        vec![rule(FG, &[2], &[("unit__outputNode", &[1])])],
    ));
    assert_eq!(v[0].cause, ViolationCause::RuleChanged);
    save(
        &db,
        vec![
            link("unit__outputNode", &["u1", "n2"]),
            rule(FG, &[2], &[("unit__outputNode", &[1])]),
        ],
    )
    .unwrap();
    assert_eq!(q_i64(&db, "SELECT count(*) FROM class_relevance"), 2);
    // (u9, n1) is an input arc now, but u9 has no output arc.
    let (v, _) = violations(save(
        &db,
        vec![
            link("unit__inputNode", &["u9", "n1"]),
            link(FG, &["fg", "u9", "n1"]),
        ],
    ));
    assert_eq!(v.len(), 1);
    assert_eq!(v[0].positions, vec![2]);
    assert_eq!(v[0].elements, vec!["u9".to_string()]);
}

// ---------------------------------------------------------------------------
// Enforcement cost (§5.4)
// ---------------------------------------------------------------------------

#[cfg(debug_assertions)]
#[test]
fn a_file_without_rules_pays_one_probe() {
    use nodal_db_core::relevance::test_hooks::statements;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("n.duckdb");
    init_schema(&db).unwrap();
    let before = statements();
    save(
        &db,
        vec![class("unit", &[], ClassRole::Plain), entity("unit", "u1")],
    )
    .unwrap();
    assert_eq!(statements() - before, 1, "one probe per save");
    let before = statements();
    ensure_entity(&db, "unit", Some("u2"), &[], U).unwrap();
    assert_eq!(statements() - before, 1);

    // With rules, a save that touches none of their classes reads the rules
    // and the touched classes only.
    let db = fixture(dir.path());
    let before = statements();
    save(&db, vec![entity("unit", "u3")]).unwrap();
    assert_eq!(statements() - before, 2);
    // A save that creates a member checks its one rule.
    let before = statements();
    save(&db, vec![link(FG, &["fg", "u1", "n1"])]).unwrap();
    assert_eq!(statements() - before, 3);
    // A save that changes no entity (values only) runs no statement of the
    // check (review finding 6).
    use duckdb::arrow::array::{ArrayRef, Float64Array, StringArray};
    use duckdb::arrow::datatypes::{DataType, Field, Schema};
    use duckdb::arrow::record_batch::RecordBatch;
    use std::sync::Arc;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("entity", DataType::Utf8, false),
            Field::new("value", DataType::Float64, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["u1"])) as ArrayRef,
            Arc::new(Float64Array::from(vec![1.0])) as ArrayRef,
        ],
    )
    .unwrap();
    let before = statements();
    commit(
        &db,
        ChangeSet {
            segments: vec![nodal_db_core::api::Segment {
                class: "unit".into(),
                parameter: "cap".into(),
                alternative: "Base".into(),
                batches: vec![batch],
                domains: vec![],
            }],
            ..ChangeSet::default()
        },
        U,
        "v",
        WriteOptions::default(),
    )
    .unwrap();
    assert_eq!(statements() - before, 0, "a value-only save");
}

/// The end-of-save check on a file with 10^5 members under a rule (built
/// by raw SQL: the writer's per-item creates are not what is measured):
/// a save that creates one member and deletes one arc with its member
/// costs about what it costs without the rule, and re-setting the rule
/// (which checks all 10^5) stays cheap.
#[test]
#[ignore = "slow: pre-release tier"]
fn a_large_file_with_rules_stays_cheap() {
    let dir = tempfile::tempdir().unwrap();
    let build = |name: &str, with_rule: bool| -> PathBuf {
        let db = dir.path().join(name);
        init_schema(&db).unwrap();
        save(
            &db,
            vec![
                class("unit", &[], ClassRole::Plain),
                class("node", &[], ClassRole::Plain),
                class("flowGroup", &[], ClassRole::Group),
                class("unit__inputNode", &["unit", "node"], ClassRole::Plain),
                class(FG, &["flowGroup", "unit", "node"], ClassRole::Membership),
                entity("flowGroup", "fg"),
                entity("unit", "u_new"),
                entity("node", "n_new"),
                link("unit__inputNode", &["u_new", "n_new"]),
            ],
        )
        .unwrap();
        let conn = Connection::open(&db).unwrap();
        conn.execute_batch(
            "CREATE TEMP TABLE ids AS SELECT \
               (SELECT id FROM entity_class WHERE name = 'unit') AS cu, \
               (SELECT id FROM entity_class WHERE name = 'node') AS cn, \
               (SELECT id FROM entity_class WHERE name = 'unit__inputNode') AS ca, \
               (SELECT id FROM entity_class WHERE name = 'flowGroup__unit__node') AS cm, \
               (SELECT id FROM entity WHERE name = 'fg') AS fg, \
               (SELECT max(id) FROM \"commit\") AS c;
             INSERT INTO entity (entity_class_id, name, valid_from_commit) \
               SELECT cu, 'u' || i, c FROM ids, range(1000) r(i);
             INSERT INTO entity (entity_class_id, name, valid_from_commit) \
               SELECT cn, 'n' || i, c FROM ids, range(100) r(i);
             INSERT INTO entity (entity_class_id, name, valid_from_commit) \
               SELECT cm, 'fg__u' || u.i || '__n' || n.i, c FROM ids, range(1000) u(i), range(100) n(i);
             INSERT INTO entity (entity_class_id, name, valid_from_commit) \
               SELECT ca, 'u' || u.i || '__n' || n.i, c FROM ids, range(1000) u(i), range(100) n(i);
             INSERT INTO entity_element (entity_id, position, element_entity_id, valid_from_commit) \
               SELECT a.id, 1, u.id, ids.c FROM ids, entity a, entity u \
               WHERE a.entity_class_id = ids.ca AND a.name <> 'u_new__n_new' \
                 AND u.entity_class_id = ids.cu AND u.name = split_part(a.name, '__', 1);
             INSERT INTO entity_element (entity_id, position, element_entity_id, valid_from_commit) \
               SELECT a.id, 2, n.id, ids.c FROM ids, entity a, entity n \
               WHERE a.entity_class_id = ids.ca AND a.name <> 'u_new__n_new' \
                 AND n.entity_class_id = ids.cn AND n.name = split_part(a.name, '__', 2);
             INSERT INTO entity_element (entity_id, position, element_entity_id, valid_from_commit) \
               SELECT m.id, 1, ids.fg, ids.c FROM ids, entity m WHERE m.entity_class_id = ids.cm;
             INSERT INTO entity_element (entity_id, position, element_entity_id, valid_from_commit) \
               SELECT m.id, 2, u.id, ids.c FROM ids, entity m, entity u \
               WHERE m.entity_class_id = ids.cm AND u.entity_class_id = ids.cu \
                 AND u.name = split_part(m.name, '__', 2);
             INSERT INTO entity_element (entity_id, position, element_entity_id, valid_from_commit) \
               SELECT m.id, 3, n.id, ids.c FROM ids, entity m, entity n \
               WHERE m.entity_class_id = ids.cm AND n.entity_class_id = ids.cn \
                 AND n.name = split_part(m.name, '__', 3);",
        )
        .unwrap();
        conn.close().unwrap();
        if with_rule {
            save(
                &db,
                vec![rule(FG, &[2, 3], &[("unit__inputNode", &[1, 2])])],
            )
            .unwrap();
        }
        db
    };
    let touch = |db: &Path| -> std::time::Duration {
        let t = std::time::Instant::now();
        commit(
            db,
            ChangeSet {
                structural: vec![link(FG, &["fg", "u_new", "n_new"])],
                object_deletes: vec![
                    del_entity("unit__inputNode", "u7__n7"),
                    del_entity(FG, "fg__u7__n7"),
                ],
                ..ChangeSet::default()
            },
            U,
            "touch",
            WriteOptions::default(),
        )
        .unwrap();
        t.elapsed()
    };
    let a = build("a.duckdb", false);
    let b = build("b.duckdb", true);
    assert_eq!(
        q_i64(&b, "SELECT count(*) FROM audit_relevance_violation"),
        0
    );
    let without = touch(&a);
    let with = touch(&b);
    let t = std::time::Instant::now();
    save(
        &b,
        vec![rule(
            FG,
            &[2, 3],
            &[("unit__inputNode", &[1, 2]), ("unit__outputNode", &[1, 2])],
        )],
    )
    .unwrap_err(); // no unit__outputNode class here: refused statically
    save(
        &b,
        vec![class(
            "unit__outputNode",
            &["unit", "node"],
            ClassRole::Plain,
        )],
    )
    .unwrap();
    save(
        &b,
        vec![rule(
            FG,
            &[2, 3],
            &[("unit__inputNode", &[1, 2]), ("unit__outputNode", &[1, 2])],
        )],
    )
    .unwrap();
    let rule_change = t.elapsed();
    eprintln!(
        "10^5 members: save without rule {without:?}, with rule {with:?}; \
         rule change (checks all) {rule_change:?}"
    );
    assert!(
        with.as_secs_f64() < without.as_secs_f64() * 1.5 + 0.2,
        "with {with:?} vs without {without:?}"
    );
    assert!(rule_change.as_secs_f64() < 5.0, "{rule_change:?}");
}

// ---------------------------------------------------------------------------
// Audits (§5.6)
// ---------------------------------------------------------------------------

#[test]
fn the_audit_lists_a_raw_sql_violation() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(
        &db,
        vec![rule(FG, &[2, 3], &[]), link(FG, &["fg", "u9", "n1"])],
    )
    .unwrap();
    assert_eq!(
        q_i64(&db, "SELECT count(*) FROM audit_relevance_violation"),
        0
    );
    let conn = Connection::open(&db).unwrap();
    conn.execute_batch(
        "INSERT INTO relevance_rule (entity_class_id, positions, target_class_id, \
           target_positions, valid_from_commit) \
         SELECT k.id, '2,3', t.id, '1,2', (SELECT max(id) FROM \"commit\") \
         FROM entity_class k, entity_class t \
         WHERE k.name = 'flowGroup__unit__node' AND t.name = 'unit__inputNode' \
           AND k.valid_to_commit IS NULL AND t.valid_to_commit IS NULL",
    )
    .unwrap();
    conn.close().unwrap();
    let rows = q_strings(
        &db,
        "SELECT e.name || ' ' || CAST(a.positions AS VARCHAR) || ' ' \
                || CAST(len(a.element_ids) AS VARCHAR) \
         FROM audit_relevance_violation a JOIN entity_current e ON e.id = a.entity_id",
    );
    assert_eq!(rows, vec!["fg__u9__n1 [2, 3] 2"]);
    // An unrelated save does not trip on the old violation.
    save(&db, vec![entity("unit", "u5")]).unwrap();
}

// ---------------------------------------------------------------------------
// Templates (§9)
// ---------------------------------------------------------------------------

const TEMPLATE: &str = r#"
template: {name: flows, version: "1"}
classes:
  - name: unit
  - name: node
  - name: flowGroup
    role: group
  - name: unit__inputNode
    dimensions: [unit, node]
  - name: unit__outputNode
    dimensions: [unit, node]
  - name: flowGroup__unit__node
    dimensions: [flowGroup, unit, node]
    role: membership
    relevance:
      - positions: [3, 2]
        within:
          - {class: unit__inputNode, positions: [2, 1]}
          - {class: unit__outputNode, positions: [2, 1]}
seed:
  entities:
    - {class: unit, name: u1}
    - {class: node, name: n1}
    - {class: flowGroup, name: fg}
    - {class: unit__inputNode, elements: [u1, n1]}
    - {class: flowGroup__unit__node, elements: [fg, u1, n1]}
"#;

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

#[test]
fn a_template_declares_rules_and_exports_them() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("t.duckdb");
    init_schema(&db).unwrap();
    apply_text(&db, TEMPLATE).unwrap();
    let rows = q_strings(
        &db,
        "SELECT class || ' ' || CAST(positions AS VARCHAR) || ' ' || target_class || ' ' \
         || CAST(target_positions AS VARCHAR) FROM class_relevance ORDER BY target_class",
    );
    assert_eq!(
        rows,
        vec![
            "flowGroup__unit__node [2, 3] unit__inputNode [1, 2]",
            "flowGroup__unit__node [2, 3] unit__outputNode [1, 2]",
        ]
    );
    let (t, _) = export(&db).unwrap();
    let fg = t.classes.iter().find(|c| c.name == FG).unwrap();
    assert_eq!(fg.relevance.len(), 1);
    assert_eq!(fg.relevance[0].positions, vec![2, 3]);
    assert!(plan(&db, &t).unwrap().no_op, "export round-trips");
    assert!(plan(&db, &parse_str(TEMPLATE).unwrap()).unwrap().no_op);
    // The rules are part of the content hash.
    let other = TEMPLATE.replace(
        "          - {class: unit__outputNode, positions: [2, 1]}\n",
        "",
    );
    assert_ne!(
        nodal_db_core::template::ir::template_content_hash(&parse_str(TEMPLATE).unwrap()),
        nodal_db_core::template::ir::template_content_hash(&parse_str(&other).unwrap())
    );
}

#[test]
fn the_template_owns_the_rules_of_its_declared_classes() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("t.duckdb");
    init_schema(&db).unwrap();
    apply_text(&db, TEMPLATE).unwrap();
    // Hand-set rules: one on a declared class, one on an undeclared one.
    save(
        &db,
        vec![
            class("other", &["unit", "node"], ClassRole::Plain),
            rule("unit__outputNode", &[1], &[("unit__inputNode", &[1])]),
            rule("other", &[1], &[("unit__inputNode", &[1])]),
        ],
    )
    .unwrap();
    let v2 = TEMPLATE.replace(r#"version: "1""#, r#"version: "2""#);
    let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
    assert!(
        p.actions.iter().any(|a| a
            .to_string()
            .starts_with("set relevance rule of unit__outputNode (1)")),
        "{p}"
    );
    apply_text(&db, &v2).unwrap();
    let rows = q_strings(
        &db,
        "SELECT DISTINCT class FROM class_relevance ORDER BY class",
    );
    assert_eq!(rows, vec![FG.to_string(), "other".to_string()]);
}

#[test]
fn template_validation_refuses_bad_rules() {
    let cases: &[(&str, &str, &str)] = &[
        (
            "{class: unit__inputNode, positions: [2, 1]}",
            "{class: undeclared, positions: [2, 1]}",
            "undeclared",
        ),
        (
            "{class: unit__inputNode, positions: [2, 1]}",
            "{class: unit__inputNode, positions: [1]}",
            "1 position(s)",
        ),
        (
            "{class: unit__inputNode, positions: [2, 1]}",
            "{class: flowGroup__unit__node, positions: [2, 3]}",
            "cannot be its own source",
        ),
        (
            "{class: unit__inputNode, positions: [2, 1]}",
            "{class: unit__inputNode, positions: [1, 2]}",
            "can never equal",
        ),
    ];
    for (from, to, needle) in cases {
        let bad = TEMPLATE.replace(from, to);
        let err = parse_str(&bad)
            .and_then(|t| nodal_db_core::template::ir::validate(&t).map(|_| ()))
            .unwrap_err()
            .to_string();
        assert!(err.contains(needle), "{to}: {err}");
    }
}

#[test]
fn a_seed_without_support_is_a_plan_blocker() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("t.duckdb");
    init_schema(&db).unwrap();
    let bad = TEMPLATE.replace("    - {class: unit__inputNode, elements: [u1, n1]}\n", "");
    let p = plan(&db, &parse_str(&bad).unwrap()).unwrap();
    assert!(
        p.blocked.iter().any(|b| b.contains(
            "class \"flowGroup__unit__node\": relevance rule (2, 3) within unit__inputNode \
             (1, 2) | unit__outputNode (1, 2): 1 entit(y/ies) have no support \
             (e.g. \"fg__u1__n1\": (u1, n1))"
        )),
        "{p}"
    );
    assert!(apply_text(&db, &bad).is_err());
    assert_eq!(q_i64(&db, "SELECT count(*) FROM entity_current"), 0);
}

#[test]
fn a_rule_over_violating_data_is_a_plan_blocker() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("t.duckdb");
    init_schema(&db).unwrap();
    let no_rule = TEMPLATE
        .replace("    relevance:\n", "")
        .replace("      - positions: [3, 2]\n", "")
        .replace("        within:\n", "")
        .replace(
            "          - {class: unit__inputNode, positions: [2, 1]}\n",
            "",
        )
        .replace(
            "          - {class: unit__outputNode, positions: [2, 1]}\n",
            "",
        );
    apply_text(&db, &no_rule).unwrap();
    save(
        &db,
        vec![entity("unit", "u9"), link(FG, &["fg", "u9", "n1"])],
    )
    .unwrap();
    let v2 = TEMPLATE.replace(r#"version: "1""#, r#"version: "2""#);
    let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
    assert!(
        p.blocked
            .iter()
            .any(|b| b.contains("1 entit(y/ies) have no support")
                && b.contains("\"fg__u9__n1\": (u9, n1)")
                && b.contains("delete them or create their support first")),
        "{p}"
    );
    let err = apply_text(&db, &v2).unwrap_err().to_string();
    assert!(err.contains("have no support"), "{err}");
}
