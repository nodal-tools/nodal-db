//! `delete_dependents` (specs/membership_roles_2026-12-20.md §18 Q4; a save
//! option since owner decision O4): an opt-in that widens the save to the
//! entities its object deletes and purges leave without relevance support,
//! transitively. RESTRICT (refuse the save) stays the default.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use duckdb::arrow::array::{ArrayRef, Float64Array, StringArray};
use duckdb::arrow::datatypes::{DataType, Field, Schema};
use duckdb::arrow::record_batch::RecordBatch;
use duckdb::Connection;

use nodal_db_core::api::{
    commit, commit_structural, delete_objects, preview_purge, purge, ChangeSet, Segment,
};
use nodal_db_core::error::DbError;
use nodal_db_core::schema_init::{init_schema, init_schema_with_default};
use nodal_db_core::types::{
    ClassRole, ObjectDeleteKey, ObjectDeleteOpts, ObjectKind, ObjectRef, PurgeRequest, PurgeScope,
    RelevanceSource, StructuralChange as SC, ViolationCause, WriteOptions, WriteReport,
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

fn del_entity(class: &str, name: &str) -> (ObjectDeleteKey, ObjectDeleteOpts) {
    (
        ObjectDeleteKey {
            kind: ObjectKind::Entity,
            class: Some(class.into()),
            target: ObjectRef::Name(name.into()),
        },
        ObjectDeleteOpts { cascade: true },
    )
}

/// The save option.
fn dd() -> WriteOptions {
    WriteOptions {
        delete_dependents: true,
        ..WriteOptions::default()
    }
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
        vec![del_entity("unit__inputNode", "u1__n1")],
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
        vec![del_entity("unit__inputNode", "u1__n1")],
        U,
        "d",
        dd(),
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
            object_deletes: vec![del_entity("unit__inputNode", "u1__n1")],
            ..ChangeSet::default()
        },
        U,
        "d",
        dd(),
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
    let req = PurgeRequest::new(PurgeScope::Entities {
        class: Some("unit__inputNode".into()),
    });
    assert!(purge(&db, vec![req.clone()], U, "p", WriteOptions::default()).is_err());
    let r = purge(&db, vec![req], U, "p", dd()).unwrap();
    assert_eq!(r.deleted_dependents.len(), 3, "{:?}", r.deleted_dependents);
    assert!(current(&db, FG).is_empty());
    assert!(current(&db, "fg_note").is_empty());
}

// ---------------------------------------------------------------------------
// Review round (specs/membership_roles_REVIEW.md "Slice 3"): the reviewer's
// fixture. K = unit__node__profile [unit, node] with the rule (1, 2) within
// unit__inputNode (1, 2), wrap [K], the entities u1, u9, n1, the arc u1__n1
// and K u1__n1.
// ---------------------------------------------------------------------------

const K: &str = "unit__node__profile";
const ARC: &str = "unit__inputNode";

fn review_fixture(dir: &Path) -> PathBuf {
    let db = dir.join("r.duckdb");
    init_schema_with_default(&db, Some("Base")).unwrap();
    save(
        &db,
        vec![
            class("unit", &[], ClassRole::Plain),
            class("node", &[], ClassRole::Plain),
            class(ARC, &["unit", "node"], ClassRole::Plain),
            class("unit__outputNode", &["unit", "node"], ClassRole::Plain),
            class(K, &["unit", "node"], ClassRole::Plain),
            class("wrap", &[K], ClassRole::Plain),
            entity("unit", "u1"),
            entity("unit", "u9"),
            entity("node", "n1"),
            link(ARC, &["u1", "n1"]),
            link(K, &["u1", "n1"]),
        ],
    );
    save(&db, vec![rule(K, &[1, 2], &[(ARC, &[1, 2])])]);
    db
}

fn scalar(entities: &[&str], v: f64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("entity", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(entities.to_vec())) as ArrayRef,
            Arc::new(Float64Array::from(vec![v; entities.len()])) as ArrayRef,
        ],
    )
    .unwrap()
}

fn seg_p(entity: &str) -> Segment {
    Segment {
        class: K.into(),
        parameter: "p".into(),
        alternative: "Base".into(),
        batches: vec![scalar(&[entity], 1.0)],
        domains: vec![],
    }
}

fn q_i64(db: &Path, sql: &str) -> i64 {
    let conn = Connection::open(db).unwrap();
    let v = conn.query_row(sql, [], |r| r.get(0)).unwrap();
    conn.close().unwrap();
    v
}

fn api_err(r: Result<WriteReport, DbError>) -> String {
    match r {
        Err(DbError::Api(m)) => m,
        Err(e) => panic!("expected an API error, got: {e:?}"),
        Ok(r) => panic!("expected an API error, the save went through: {r:?}"),
    }
}

/// Review finding 1: the widened delete keeps the same-save guards of an
/// explicit object delete (D10, create-and-delete, activation).
#[test]
fn widened_deletes_keep_the_same_save_guards() {
    let dir = tempfile::tempdir().unwrap();
    let db = review_fixture(dir.path());
    let with = |segments: Vec<Segment>, structural: Vec<SC>| {
        commit(
            &db,
            ChangeSet {
                segments,
                structural,
                object_deletes: vec![del_entity(ARC, "u1__n1")],
                ..ChangeSet::default()
            },
            U,
            "d",
            dd(),
        )
    };
    // (a) a value this save writes on the dependent.
    let m = api_err(with(vec![seg_p("u1__n1")], vec![]));
    assert!(
        m.contains("delete_dependents") && m.contains("u1__n1"),
        "{m}"
    );
    // (b) an activation this save sets on the dependent.
    let m = api_err(with(
        vec![],
        vec![SC::SetEntityActivation {
            class: K.into(),
            entity: "u1__n1".into(),
            alternative: "Base".into(),
            active: Some(false),
        }],
    ));
    assert!(m.contains("delete_dependents"), "{m}");
    // (c) an N-D entity this save creates over the dependent.
    let m = api_err(with(vec![], vec![link("wrap", &["u1__n1"])]));
    assert!(m.contains("delete_dependents"), "{m}");
    // Nothing was written; the audits are clean.
    assert_eq!(current(&db, K), vec!["u1__n1"]);
    assert_eq!(current(&db, ARC), vec!["u1__n1"]);
    assert_eq!(q_i64(&db, "SELECT count(*) FROM audit_dangling_ref"), 0);
    // Without those, the same delete widens.
    let r = with(vec![], vec![]).unwrap();
    assert_eq!(r.deleted_dependents.len(), 1);
    assert!(current(&db, K).is_empty());
}

/// Review finding 2: deleting or purging a rule's only source class keeps
/// the rule's protection for that save (SPEC §5.3), as with two sources.
#[test]
fn deleting_the_only_source_class_is_checked() {
    let dir = tempfile::tempdir().unwrap();
    let db = review_fixture(dir.path());
    let class_del = || {
        vec![(
            ObjectDeleteKey {
                kind: ObjectKind::Class,
                class: None,
                target: ObjectRef::Name(ARC.into()),
            },
            ObjectDeleteOpts { cascade: true },
        )]
    };
    let err = delete_objects(&db, class_del(), U, "d", WriteOptions::default()).unwrap_err();
    let DbError::RelevanceViolation { violations, .. } = &err else {
        panic!("{err}")
    };
    assert_eq!(violations.len(), 1);
    assert_eq!(violations[0].entity, "u1__n1");
    assert!(
        matches!(&violations[0].cause, ViolationCause::SupportClosed { class, entity }
            if class == ARC && entity == "u1__n1"),
        "{:?}",
        violations[0].cause
    );
    // The purge of the class, the same.
    let req = PurgeRequest::new(PurgeScope::Classes {
        except: vec![
            "unit".into(),
            "node".into(),
            "unit__outputNode".into(),
            K.into(),
            "wrap".into(),
        ],
    });
    let err = purge(&db, vec![req.clone()], U, "p", WriteOptions::default()).unwrap_err();
    assert!(matches!(err, DbError::RelevanceViolation { .. }), "{err}");
    // With delete_dependents, the dependent goes with it.
    let r = purge(&db, vec![req], U, "p", dd()).unwrap();
    assert_eq!(r.deleted_dependents.len(), 1, "{r:?}");
    assert!(current(&db, K).is_empty());
    assert_eq!(q_i64(&db, "SELECT count(*) FROM relevance_rule_current"), 0);
}

/// Review finding 3: the widened deletes take the save's options: a purge
/// without allow_outside_scope does not reach the dependents' N-D
/// containers, and an object delete with cascade: false closes no
/// dependent that has dependent rows.
#[test]
fn widened_deletes_honour_the_save_options() {
    let dir = tempfile::tempdir().unwrap();
    let db = review_fixture(dir.path());
    save(&db, vec![link("wrap", &["u1__n1"])]);
    let req = PurgeRequest::new(PurgeScope::Entities {
        class: Some(ARC.into()),
    });
    let m = api_err(purge(&db, vec![req.clone()], U, "p", dd()));
    assert!(
        m.contains("allow_outside_scope") && m.contains("wrap"),
        "{m}"
    );
    assert_eq!(current(&db, "wrap"), vec!["u1__n1"]);
    // cascade: false on the object delete: the dependent's container and
    // its value refuse.
    let restricted = |cascade: bool| {
        delete_objects(
            &db,
            vec![(
                ObjectDeleteKey {
                    kind: ObjectKind::Entity,
                    class: Some(ARC.into()),
                    target: ObjectRef::Name("u1__n1".into()),
                },
                ObjectDeleteOpts { cascade },
            )],
            U,
            "d",
            dd(),
        )
    };
    let m = api_err(restricted(false));
    assert!(m.contains("cascade") && m.contains("wrap"), "{m}");
    commit(
        &db,
        ChangeSet {
            segments: vec![seg_p("u1__n1")],
            object_deletes: vec![del_entity("wrap", "u1__n1")],
            ..ChangeSet::default()
        },
        U,
        "v",
        WriteOptions::default(),
    )
    .unwrap();
    let m = api_err(restricted(false));
    assert!(m.contains("cascade") && m.contains("value_scalar"), "{m}");
    assert_eq!(current(&db, K), vec!["u1__n1"]);
    // allow_outside_scope / cascade: true: they go, counted.
    let r = restricted(true).unwrap();
    let d = &r.deleted_dependents[0];
    assert_eq!(d.entity, "u1__n1");
    assert!(
        d.closed_out
            .per_table
            .iter()
            .any(|t| t.table == "value_scalar" && t.rows == 1),
        "{d:?}"
    );
    assert!(current(&db, K).is_empty());
}

/// Review finding 3, the purge leg with allow_outside_scope: the container
/// closes, counted on its dependent.
#[test]
fn a_purge_allowed_outside_its_scope_closes_the_containers() {
    let dir = tempfile::tempdir().unwrap();
    let db = review_fixture(dir.path());
    save(&db, vec![link("wrap", &["u1__n1"])]);
    let mut req = PurgeRequest::new(PurgeScope::Entities {
        class: Some(ARC.into()),
    });
    req.allow_outside_scope = true;
    let r = purge(&db, vec![req], U, "p", dd()).unwrap();
    assert_eq!(r.deleted_dependents.len(), 1);
    // K u1__n1 (entity + 2 element rows) and wrap u1__n1 (entity + 1).
    assert_eq!(r.deleted_dependents[0].closed_out.object_rows, 5);
    assert!(current(&db, "wrap").is_empty());
    assert_eq!(q_i64(&db, "SELECT count(*) FROM audit_dangling_ref"), 0);
}

/// Review finding 5: a source dropped from the rule in the same save is
/// not support; the violation is the rule change's and is never widened.
#[test]
fn a_dropped_source_does_not_count_as_closed_support() {
    let dir = tempfile::tempdir().unwrap();
    let db = review_fixture(dir.path());
    save(
        &db,
        vec![
            class("unit__fakeNode", &["unit", "node"], ClassRole::Plain),
            rule(K, &[1, 2], &[("unit__fakeNode", &[1, 2]), (ARC, &[1, 2])]),
            link("unit__fakeNode", &["u9", "n1"]),
            link(K, &["u9", "n1"]),
        ],
    );
    let err = commit(
        &db,
        ChangeSet {
            structural: vec![rule(K, &[1, 2], &[(ARC, &[1, 2])])],
            object_deletes: vec![del_entity("unit__fakeNode", "u9__n1")],
            ..ChangeSet::default()
        },
        U,
        "d",
        dd(),
    )
    .unwrap_err();
    let DbError::RelevanceViolation { violations, .. } = &err else {
        panic!("{err}")
    };
    assert_eq!(violations.len(), 1);
    assert_eq!(violations[0].entity, "u9__n1");
    assert_eq!(violations[0].cause, ViolationCause::RuleChanged);
    assert_eq!(current(&db, K), vec!["u1__n1", "u9__n1"]);
}

/// Review finding 4: the widening is set-based: its statements do not grow
/// with the number of dependents.
#[cfg(debug_assertions)]
#[test]
fn widening_costs_the_same_for_few_and_many_dependents() {
    use nodal_db_core::relevance::test_hooks::statements;
    let dir = tempfile::tempdir().unwrap();
    let mut cost = Vec::new();
    for n in [2usize, 12] {
        let db = dir.path().join(format!("w{n}.duckdb"));
        init_schema(&db).unwrap();
        let mut items = vec![
            class("unit", &[], ClassRole::Plain),
            class("node", &[], ClassRole::Plain),
            class(ARC, &["unit", "node"], ClassRole::Plain),
            class(K, &["unit", "node"], ClassRole::Plain),
            entity("node", "n1"),
        ];
        for i in 0..n {
            let u = format!("u{i}");
            items.push(entity("unit", &u));
            items.push(link(ARC, &[&u, "n1"]));
            items.push(link(K, &[&u, "n1"]));
        }
        items.push(rule(K, &[1, 2], &[(ARC, &[1, 2])]));
        save(&db, items);
        let before = statements();
        let r = purge(
            &db,
            vec![PurgeRequest::new(PurgeScope::Entities {
                class: Some(ARC.into()),
            })],
            U,
            "p",
            dd(),
        )
        .unwrap();
        assert_eq!(r.deleted_dependents.len(), n);
        cost.push(statements() - before);
    }
    assert_eq!(cost[0], cost[1], "statements for 2 and 12 dependents");
}

/// Review finding 4, measured: the reviewer's 401-dependent purge (release
/// build: 5.58 s before the set-based widening).
#[test]
#[ignore = "slow: pre-release tier"]
fn widening_401_dependents_is_fast() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("w.duckdb");
    init_schema(&db).unwrap();
    let mut items = vec![
        class("unit", &[], ClassRole::Plain),
        class("node", &[], ClassRole::Plain),
        class(ARC, &["unit", "node"], ClassRole::Plain),
        class(K, &["unit", "node"], ClassRole::Plain),
        entity("node", "n1"),
    ];
    for i in 0..401 {
        let u = format!("u{i}");
        items.push(entity("unit", &u));
        items.push(link(ARC, &[&u, "n1"]));
        items.push(link(K, &[&u, "n1"]));
    }
    items.push(rule(K, &[1, 2], &[(ARC, &[1, 2])]));
    save(&db, items);
    let t = std::time::Instant::now();
    let r = purge(
        &db,
        vec![PurgeRequest::new(PurgeScope::Entities {
            class: Some(ARC.into()),
        })],
        U,
        "p",
        dd(),
    )
    .unwrap();
    let el = t.elapsed();
    assert_eq!(r.deleted_dependents.len(), 401);
    eprintln!("widening 401 dependents: {el:?}");
}

/// The class delete of the final-review cases: `ARC`, cascading.
fn del_arc_class() -> Vec<(ObjectDeleteKey, ObjectDeleteOpts)> {
    vec![(
        ObjectDeleteKey {
            kind: ObjectKind::Class,
            class: None,
            target: ObjectRef::Name(ARC.into()),
        },
        ObjectDeleteOpts { cascade: true },
    )]
}

/// One save: the rule of `K` set to `within`, and the class `ARC` deleted.
fn rule_and_class_delete(
    db: &Path,
    within: &[(&str, &[u32])],
    opts: WriteOptions,
) -> Result<WriteReport, DbError> {
    commit(
        db,
        ChangeSet {
            structural: vec![rule(K, &[1, 2], within)],
            object_deletes: del_arc_class(),
            ..ChangeSet::default()
        },
        U,
        "d",
        opts,
    )
}

/// The review fixture with a second source: `K` within ARC | outputNode,
/// and a `K` entity u9__n1 over the current outputNode u9__n1.
fn two_source_fixture(dir: &Path) -> PathBuf {
    let db = review_fixture(dir);
    save(
        &db,
        vec![
            link("unit__outputNode", &["u9", "n1"]),
            rule(K, &[1, 2], &[(ARC, &[1, 2]), ("unit__outputNode", &[1, 2])]),
            link(K, &["u9", "n1"]),
        ],
    );
    db
}

/// Final review finding 1 (one source): a rule dropped in the save that
/// deletes its only source class enforces nothing, with or without
/// delete_dependents (the rules as they stand at the end of the save).
#[test]
fn a_rule_dropped_with_its_only_source_class_enforces_nothing() {
    for opts in [WriteOptions::default(), dd()] {
        let dir = tempfile::tempdir().unwrap();
        let db = review_fixture(dir.path());
        let r = rule_and_class_delete(&db, &[], opts).unwrap();
        assert!(r.deleted_dependents.is_empty(), "{r:?}");
        assert_eq!(current(&db, K), vec!["u1__n1"]);
        assert!(current(&db, ARC).is_empty());
        assert_eq!(q_i64(&db, "SELECT count(*) FROM relevance_rule_current"), 0);
    }
}

/// Final review finding 1 (two sources): dropping the rule and deleting one
/// source class passes; restating it on the other source keeps the
/// dependent that source supports and refuses only the one it does not (a
/// rule change, which delete_dependents does not excuse).
#[test]
fn a_rule_changed_with_a_source_class_is_judged_as_it_ends() {
    for opts in [WriteOptions::default(), dd()] {
        let dir = tempfile::tempdir().unwrap();
        let db = two_source_fixture(dir.path());
        let r = rule_and_class_delete(&db, &[], opts).unwrap();
        assert!(r.deleted_dependents.is_empty(), "{r:?}");
        assert_eq!(current(&db, K), vec!["u1__n1", "u9__n1"]);
        assert_eq!(q_i64(&db, "SELECT count(*) FROM relevance_rule_current"), 0);

        let dir = tempfile::tempdir().unwrap();
        let db = two_source_fixture(dir.path());
        let err = rule_and_class_delete(&db, &[("unit__outputNode", &[1, 2])], opts).unwrap_err();
        let DbError::RelevanceViolation { violations, .. } = &err else {
            panic!("{err}")
        };
        assert_eq!(violations.len(), 1, "{violations:?}");
        assert_eq!(violations[0].entity, "u1__n1");
        assert_eq!(violations[0].cause, ViolationCause::RuleChanged);
        // Without u1__n1, the same save passes: u9__n1 keeps its support.
        delete_objects(
            &db,
            vec![del_entity(K, "u1__n1")],
            U,
            "d",
            WriteOptions::default(),
        )
        .unwrap();
        let r = rule_and_class_delete(&db, &[("unit__outputNode", &[1, 2])], opts).unwrap();
        assert!(r.deleted_dependents.is_empty(), "{r:?}");
        assert_eq!(current(&db, K), vec!["u9__n1"]);
        assert_eq!(q_i64(&db, "SELECT count(*) FROM relevance_rule_current"), 1);
    }
}

/// Final review finding 1, the purge `classes` variant.
#[test]
fn a_rule_dropped_with_a_purged_source_class_enforces_nothing() {
    for opts in [WriteOptions::default(), dd()] {
        let dir = tempfile::tempdir().unwrap();
        let db = two_source_fixture(dir.path());
        let mut req = PurgeRequest::new(PurgeScope::Classes {
            except: vec![
                "unit".into(),
                "node".into(),
                "unit__outputNode".into(),
                K.into(),
                "wrap".into(),
            ],
        });
        req.allow_outside_scope = true;
        let r = commit(
            &db,
            ChangeSet {
                structural: vec![rule(K, &[1, 2], &[])],
                purges: vec![req],
                ..ChangeSet::default()
            },
            U,
            "p",
            opts,
        )
        .unwrap();
        assert!(r.deleted_dependents.is_empty(), "{r:?}");
        assert!(current(&db, ARC).is_empty());
        assert_eq!(current(&db, K), vec!["u1__n1", "u9__n1"]);
        assert_eq!(q_i64(&db, "SELECT count(*) FROM relevance_rule_current"), 0);
    }
}

/// Final review finding 3: the purge preview does not run the relevance
/// check, but names the ruled classes whose support a request closes (the
/// save checks their rules: refused, or widened with delete_dependents).
#[test]
fn the_purge_preview_names_the_rules_whose_support_it_closes() {
    let dir = tempfile::tempdir().unwrap();
    let db = review_fixture(dir.path());
    let ents = |class: &str| {
        PurgeRequest::new(PurgeScope::Entities {
            class: Some(class.into()),
        })
    };
    let classes = |except: &[&str]| {
        PurgeRequest::new(PurgeScope::Classes {
            except: except.iter().map(|c| c.to_string()).collect(),
        })
    };
    let pv = preview_purge(
        &db,
        vec![
            ents(ARC),
            ents("unit__outputNode"),
            classes(&["unit", "node", "unit__outputNode", K, "wrap"]),
            // The ruled class closes too: its rule goes with it.
            classes(&["unit", "node", "unit__outputNode"]),
        ],
    )
    .unwrap();
    let got: Vec<Vec<String>> = pv.iter().map(|p| p.relevance_rules.clone()).collect();
    assert_eq!(
        got,
        vec![vec![K.to_string()], vec![], vec![K.to_string()], vec![]]
    );
    // The real purge of the first request: refused, as named.
    let err = purge(&db, vec![ents(ARC)], U, "p", WriteOptions::default()).unwrap_err();
    assert!(matches!(err, DbError::RelevanceViolation { .. }), "{err}");
}
