//! Entity activation and the inactive filter of `resolved_value_rows`
//! (inactive_filter_PLAN, owner decisions 2026-12-04), through the core's
//! write API:
//!
//! - an entity inactive in a scenario (own row, propagated, class default,
//!   or an N-D entity with an inactive element) has no values in
//!   `resolved_value_rows(scenario)`; `include_inactive := TRUE` keeps them
//!   and the trailing `active` column says which;
//! - the element rule overrides the N-D entity's own active row and goes
//!   through nested N-D elements;
//! - the id-level resolution views keep every row (no activation column);
//! - activation is per scenario; per-alternative reads are not filtered;
//! - the extract self-check (which compares the activation views) passes.
//!
//! The full spinedb_api matrix is in `schema/smoke_test.py`
//! (`activation_checks`) and, against spinedb_api itself, in
//! `python/tests/test_inactive_filter_spine.py`.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use duckdb::arrow::array::{ArrayRef, Float64Array, StringArray};
use duckdb::arrow::datatypes::{DataType, Field, Schema};
use duckdb::arrow::record_batch::RecordBatch;
use duckdb::Connection;

use nodal_db_core::api::{commit, read_parameter, ChangeSet, Segment};
use nodal_db_core::extract::{extract, ExtractOpts};
use nodal_db_core::schema_init::init_schema_with_default;
use nodal_db_core::types::{ClassRole, WriteOptions};
use nodal_db_core::verbs::{
    ensure_alternative, ensure_class, ensure_entity, set_class_active_by_default, set_class_role,
    set_entity_activation, set_scenario_alternatives,
};

const U: &str = "tester";

fn batch(entities: &[&str]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("entity", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
    ]));
    let vals: Vec<f64> = (1..=entities.len()).map(|i| i as f64).collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(entities.to_vec())) as ArrayRef,
            Arc::new(Float64Array::from(vals)) as ArrayRef,
        ],
    )
    .unwrap()
}

fn write(db: &Path, class: &str, alternative: &str, entities: &[&str]) {
    commit(
        db,
        ChangeSet {
            segments: vec![Segment {
                class: class.into(),
                parameter: "p".into(),
                alternative: alternative.into(),
                batches: vec![batch(entities)],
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

/// unit (inactive by default) and node (active by default), 2-D
/// `unit__node`, nested 3-D `link__node` = (unit__node, node), and a
/// requires link class `needs` = (node, node) with the link n3 requires
/// n2. Scenario `on` = [base]; `off` = [base, off]. In base: u1 active, u2
/// no row (default inactive); in off: u1 inactive, n2 inactive (required by
/// n3, which goes off with it; the link itself stays active: links are
/// exempt from the element rule).
/// Every entity has one value of `p` in base.
fn fixture(dir: &Path) -> PathBuf {
    let db = dir.join("act.duckdb");
    init_schema_with_default(&db, Some("base")).unwrap();
    ensure_class(&db, "unit", &[], U).unwrap();
    ensure_class(&db, "node", &[], U).unwrap();
    set_class_active_by_default(&db, "unit", false, U).unwrap();
    ensure_class(&db, "unit__node", &["unit".into(), "node".into()], U).unwrap();
    ensure_class(&db, "link__node", &["unit__node".into(), "node".into()], U).unwrap();
    ensure_class(&db, "needs", &["node".into(), "node".into()], U).unwrap();
    set_class_role(&db, "needs", ClassRole::Requires, false, U).unwrap();
    for u in ["u1", "u2"] {
        ensure_entity(&db, "unit", Some(u), &[], U).unwrap();
    }
    for n in ["n1", "n2", "n3"] {
        ensure_entity(&db, "node", Some(n), &[], U).unwrap();
    }
    for (u, n) in [("u1", "n1"), ("u2", "n1")] {
        ensure_entity(&db, "unit__node", None, &[u.into(), n.into()], U).unwrap();
    }
    ensure_entity(&db, "link__node", None, &["u1__n1".into(), "n1".into()], U).unwrap();
    ensure_entity(&db, "link__node", None, &["u2__n1".into(), "n1".into()], U).unwrap();
    ensure_entity(&db, "needs", None, &["n3".into(), "n2".into()], U).unwrap();
    ensure_alternative(&db, "off", None, U).unwrap();
    set_scenario_alternatives(&db, "on", &["base".into()], U).unwrap();
    set_scenario_alternatives(&db, "off", &["base".into(), "off".into()], U).unwrap();
    set_entity_activation(&db, "unit", "u1", "base", Some(true), U).unwrap();
    set_entity_activation(&db, "unit", "u1", "off", Some(false), U).unwrap();
    set_entity_activation(&db, "node", "n2", "off", Some(false), U).unwrap();
    // the element rule wins over the N-D entity's own active row
    set_entity_activation(&db, "unit__node", "u2__n1", "base", Some(true), U).unwrap();
    write(&db, "unit", "base", &["u1", "u2"]);
    write(&db, "node", "base", &["n1", "n2", "n3"]);
    write(&db, "unit__node", "base", &["u1__n1", "u2__n1"]);
    write(&db, "link__node", "base", &["u1__n1__n1", "u2__n1__n1"]);
    write(&db, "needs", "base", &["n3__n2"]);
    db
}

fn rows(db: &Path, sql: &str) -> Vec<(String, bool)> {
    let conn = Connection::open(db).unwrap();
    let mut st = conn.prepare(sql).unwrap();
    let mut v: Vec<(String, bool)> = st
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    v.sort();
    v
}

fn activation(db: &Path, scenario: &str) -> Vec<(String, String)> {
    let conn = Connection::open(db).unwrap();
    let mut st = conn
        .prepare(
            "SELECT e.name, CASE WHEN r.active THEN 'on/' ELSE 'off/' END || r.active_source \
             FROM entity_activation_resolved r \
             JOIN entity e ON e.id = r.entity_id \
             JOIN scenario s ON s.id = r.scenario_id \
             WHERE s.name = ? ORDER BY e.name",
        )
        .unwrap();
    st.query_map([scenario], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn s(v: &[(&str, &str)]) -> Vec<(String, String)> {
    v.iter()
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .collect()
}

#[test]
fn activation_sources_include_the_element_rule() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    assert_eq!(
        activation(&db, "on"),
        s(&[
            ("n1", "on/default"),
            ("n2", "on/default"),
            ("n3", "on/default"),
            ("n3__n2", "on/default"),
            ("u1", "on/own"),
            ("u1__n1", "on/default"),
            ("u1__n1__n1", "on/default"),
            ("u2", "off/default"),
            ("u2__n1", "off/element"),
            ("u2__n1__n1", "off/element"),
        ])
    );
    assert_eq!(
        activation(&db, "off"),
        s(&[
            ("n1", "on/default"),
            ("n2", "off/own"),
            ("n3", "off/propagated"),
            ("n3__n2", "on/default"),
            ("u1", "off/own"),
            ("u1__n1", "off/element"),
            ("u1__n1__n1", "off/element"),
            ("u2", "off/default"),
            ("u2__n1", "off/element"),
            ("u2__n1__n1", "off/element"),
        ])
    );
}

#[test]
fn resolved_value_rows_leaves_out_inactive_entities_by_default() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let on = |e: &str| (e.to_string(), true);
    let off = |e: &str| (e.to_string(), false);
    assert_eq!(
        rows(&db, "SELECT entity, active FROM resolved_value_rows('on')"),
        vec![
            on("n1"),
            on("n2"),
            on("n3"),
            on("n3__n2"),
            on("u1"),
            on("u1__n1"),
            on("u1__n1__n1")
        ]
    );
    assert_eq!(
        rows(&db, "SELECT entity, active FROM resolved_value_rows('OFF')"),
        vec![on("n1"), on("n3__n2")],
        "names are case-insensitive; only n1 and the link (exempt from the element \
         rule) are active in `off`"
    );
    assert_eq!(
        rows(
            &db,
            "SELECT entity, active FROM resolved_value_rows('off', include_inactive := TRUE)"
        ),
        vec![
            on("n1"),
            off("n2"),
            off("n3"),
            on("n3__n2"),
            off("u1"),
            off("u1__n1"),
            off("u1__n1__n1"),
            off("u2"),
            off("u2__n1"),
            off("u2__n1__n1"),
        ]
    );
}

#[test]
fn id_level_views_and_per_alternative_reads_are_not_filtered() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let conn = Connection::open(&db).unwrap();
    let n: i64 = conn
        .query_row(
            "SELECT count(*) FROM scenario_value_resolved r \
             JOIN scenario s ON s.id = r.scenario_id WHERE s.name = 'off'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(n, 10, "every entity's winner, active or not");
    let cols: Vec<String> = conn
        .prepare("SELECT column_name FROM (DESCRIBE SELECT * FROM scenario_value_resolved)")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert!(!cols.iter().any(|c| c == "active"), "{cols:?}");
    conn.close().unwrap();
    // read_parameter is per alternative: u2 (inactive everywhere) is there
    let b = read_parameter(&db, "unit", "p", "base").unwrap();
    assert_eq!(b.num_rows(), 2);
}

#[test]
fn extract_self_check_passes_with_activation() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let dest = dir.path().join("x.duckdb");
    let rep = extract(
        &db,
        &dest,
        &ExtractOpts {
            as_of: None,
            user: U,
            note: None,
        },
    )
    .unwrap();
    assert_eq!(rep.warning, None, "the derived-view check ran");
    assert_eq!(activation(&dest, "off"), activation(&db, "off"));
}
