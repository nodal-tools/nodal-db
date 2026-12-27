//! The set path of `SetEntityLayout` (`entity_layout_set`, REQ R8.2) gives
//! the per-item path's tables, outcomes, warnings and errors: two items for
//! one entity, entities created in the same call, rows of this commit
//! written before the run, rows with history, clears, no-ops, folded
//! names, and the errors of an unknown class, an unknown entity and a name
//! a rename of the call freed. Debug builds only (the switch is a test
//! hook).
#![cfg(debug_assertions)]

use std::path::{Path, PathBuf};

use duckdb::Connection;

use nodal_db_core::api::{commit_structural, head_commit};
use nodal_db_core::entity_layout_set::{test_hooks, LAYOUT_SET_MIN};
use nodal_db_core::schema_init::init_schema_with_default;
use nodal_db_core::types::{StructuralChange as SC, WriteOptions};

const U: &str = "tester";

fn entity(name: &str) -> SC {
    SC::CreateEntity {
        class: "node".into(),
        name: Some(name.into()),
        elements: Vec::new(),
        description: None,
    }
}

fn lay(entity: &str, position: Option<(f64, f64)>) -> SC {
    SC::SetEntityLayout {
        class: "node".into(),
        entity: entity.into(),
        position,
    }
}

fn at(x: f64) -> Option<(f64, f64)> {
    Some((x, -x))
}

/// What a save returned, comparably: the outcomes and warnings, or the
/// error.
fn save(db: &Path, changes: Vec<SC>) -> String {
    match commit_structural(db, changes, U, "s", WriteOptions::default()) {
        Ok(r) => format!("commit {} {:?} {:?}", r.commit_id, r.structural, r.warnings),
        Err(e) => format!("error {e:?}"),
    }
}

/// node n0..n39; n0..n9 with two versions of a position; n10..n14 set and
/// cleared (closed rows only); link(node, node) l01 = (n0, n1).
fn fixture(dir: &Path, file: &str) -> PathBuf {
    let db = dir.join(file);
    init_schema_with_default(&db, Some("Base")).unwrap();
    let mut ch = vec![SC::CreateClass {
        name: "node".into(),
        dims: vec![],
        description: None,
        role: None,
    }];
    ch.extend((0..40).map(|i| entity(&format!("n{i}"))));
    assert!(save(&db, ch).starts_with("commit"));
    for round in [1.0, 2.0] {
        let ch = (0..15)
            .map(|i| lay(&format!("n{i}"), at(f64::from(i) + round)))
            .collect();
        assert!(save(&db, ch).starts_with("commit"));
    }
    let ch = (10..15).map(|i| lay(&format!("n{i}"), None)).collect();
    assert!(save(&db, ch).starts_with("commit"));
    db
}

/// Every row of `entity_layout`, every column.
fn table(db: &Path) -> Vec<String> {
    let conn = Connection::open(db).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT entity_id, graph_x, graph_y, valid_from_commit, valid_to_commit, version \
             FROM entity_layout ORDER BY ALL",
        )
        .unwrap();
    let out = stmt
        .query_map([], |r| {
            Ok(format!(
                "{} {:?} {:?} {} {:?} {}",
                r.get::<_, i64>(0)?,
                r.get::<_, f64>(1)?,
                r.get::<_, f64>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, Option<i64>>(4)?,
                r.get::<_, i64>(5)?
            ))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    drop(stmt);
    conn.close().unwrap();
    out
}

/// Run `calls` on two fresh fixtures, with and without the set path, and
/// compare every result and the table after each.
fn equivalent(label: &str, calls: Vec<Vec<SC>>) {
    let dir = tempfile::tempdir().unwrap();
    let set_db = fixture(dir.path(), "set.duckdb");
    let item_db = fixture(dir.path(), "item.duckdb");
    for (k, call) in calls.into_iter().enumerate() {
        let before = test_hooks::statements();
        let set = save(&set_db, call.clone());
        let ran_set_path = test_hooks::statements() > before;
        let item = test_hooks::without_set_path(|| save(&item_db, call.clone()));
        assert_eq!(set, item, "{label}, call {k}: results");
        assert_eq!(table(&set_db), table(&item_db), "{label}, call {k}: tables");
        assert_eq!(
            head_commit(&set_db).unwrap(),
            head_commit(&item_db).unwrap(),
            "{label}, call {k}: heads"
        );
        let run = call
            .iter()
            .fold((0usize, 0usize), |(best, cur), c| match c {
                SC::SetEntityLayout { .. } => (best.max(cur + 1), cur + 1),
                _ => (best, 0),
            })
            .0;
        assert_eq!(
            ran_set_path,
            run >= LAYOUT_SET_MIN,
            "{label}, call {k}: the set path ran iff a run is long enough"
        );
    }
}

/// A run of `n` plain moves of n20.. (filler that lengthens a run).
fn filler(n: usize, x: f64) -> Vec<SC> {
    (0..n)
        .map(|i| lay(&format!("n{}", 20 + i), at(x + i as f64)))
        .collect()
}

#[test]
fn the_set_path_writes_what_the_item_path_writes() {
    let mut call = vec![
        // Rows of this commit before the run: n0 (with history) and a new
        // entity's first row.
        lay("n0", at(50.0)),
        entity("new1"),
        lay("new1", at(51.0)),
        entity("new2"),
    ];
    let mut run = vec![
        lay("n0", at(52.0)),  // this commit's row, edited in place
        lay("n0", at(53.0)),  // again
        lay("n1", at(54.0)),  // older row: close + version 4
        lay("n1", at(55.0)),  // the run's own row, edited
        lay("n1", None),      // removed; older row stays closed
        lay("n1", at(56.0)),  // re-created after the clear: version 4 again
        lay("n2", None),      // cleared
        lay("n3", at(5.0)),   // NoOp: equal to the current row (3 + 2)
        lay("N4", at(-0.0)),  // folded name; -0.0 stored as 0.0
        lay("n10", at(57.0)), // only closed rows: version 3
        lay("n10", at(58.0)),
        lay("new1", None), // this commit's row of a new entity, removed
        lay("new1", at(59.0)),
        lay("new2", at(60.0)), // created before the run, first row
        lay("new2", at(60.0)), // NoOp
        lay("n30", None),      // no row: NoOp
        lay("n0", None),       // this commit's row of n0 removed
    ];
    run.extend(filler(LAYOUT_SET_MIN, 100.0));
    call.extend(run);
    equivalent(
        "mixed",
        vec![
            call,
            // The next commit: every row of the last one is older now.
            filler(LAYOUT_SET_MIN + 5, 200.0),
            // All no-ops: no commit on either path.
            filler(LAYOUT_SET_MIN + 5, 200.0),
        ],
    );
}

#[test]
fn the_set_path_refuses_what_the_item_path_refuses() {
    let unknown_entity = {
        let mut c = filler(LAYOUT_SET_MIN, 1.0);
        c.insert(7, lay("nope", at(1.0)));
        c
    };
    let unknown_class = {
        let mut c = filler(LAYOUT_SET_MIN, 1.0);
        c.insert(
            3,
            SC::SetEntityLayout {
                class: "nodes".into(),
                entity: "n1".into(),
                position: at(1.0),
            },
        );
        c
    };
    let renamed_away = {
        let mut c = vec![SC::RenameEntity {
            class: "node".into(),
            current: "n5".into(),
            new_name: "five".into(),
            description: None,
        }];
        c.extend(filler(LAYOUT_SET_MIN, 1.0));
        c.push(lay("n5", at(1.0)));
        c
    };
    let renamed_ok = {
        let mut c = vec![SC::RenameEntity {
            class: "node".into(),
            current: "n5".into(),
            new_name: "five".into(),
            description: None,
        }];
        c.extend(filler(LAYOUT_SET_MIN, 1.0));
        c.push(lay("five", at(1.0)));
        c
    };
    // The last call is not refused, so it also checks a run after a rename.
    for (label, call) in [
        ("unknown entity", unknown_entity),
        ("unknown class", unknown_class),
        ("renamed away", renamed_away),
        ("renamed, by the new name", renamed_ok),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let set_db = fixture(dir.path(), "set.duckdb");
        let item_db = fixture(dir.path(), "item.duckdb");
        let set = save(&set_db, call.clone());
        let item = test_hooks::without_set_path(|| save(&item_db, call.clone()));
        assert_eq!(set, item, "{label}");
        if label.starts_with("renamed,") {
            assert!(set.starts_with("commit"), "{label}: {set}");
        } else {
            assert!(set.starts_with("error Api"), "{label}: {set}");
        }
        assert_eq!(table(&set_db), table(&item_db), "{label}: tables");
    }
}

/// A run costs a constant number of statements: classes once, entities
/// once, layout rows once, and at most four writes.
#[test]
fn a_run_costs_a_constant_number_of_statements() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path(), "t.duckdb");
    let before = test_hooks::statements();
    let mut call: Vec<SC> = (0..40).map(|i| lay(&format!("n{i}"), at(9.0))).collect();
    call.extend((0..40).map(|i| lay(&format!("n{i}"), None)));
    call.extend((0..40).map(|i| lay(&format!("n{i}"), at(8.0))));
    assert!(save(&db, call).starts_with("commit"));
    let n = test_hooks::statements() - before;
    assert!(n <= 7, "{n} statements");
}
