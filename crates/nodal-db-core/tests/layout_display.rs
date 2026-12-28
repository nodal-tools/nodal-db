//! Locations, graph layout, class colours and arc direction (editor layout
//! and display, slice A): the read views (`entity_details`, the column 8 of
//! `entity_class_display`, the mirrors of `entity_layout` and
//! `direction_rule`), the leg-based delete rule (presentation rows close with
//! their object and never block a `cascade: false` delete; a direction rule
//! blocks the delete of its parameter), the purge grain, and compaction and
//! the history-free extract keeping the current rows.
//!
//! The write APIs come later: the presentation rows are planted by raw SQL
//! here, each in a commit of its own.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use duckdb::arrow::array::{ArrayRef, Float64Array, StringArray};
use duckdb::arrow::datatypes::{DataType, Field, Schema};
use duckdb::arrow::record_batch::RecordBatch;
use duckdb::Connection;

use nodal_db_core::api::{
    commit, commit_structural, delete_objects, preview_object_deletes, ChangeSet, Segment,
};
use nodal_db_core::compaction::compact;
use nodal_db_core::error::DbError;
use nodal_db_core::extract::{extract, ExtractOpts};
use nodal_db_core::schema_init::init_schema_with_default;
use nodal_db_core::types::{
    Blocker, CascadeCounts, ObjectDeleteKey, ObjectDeleteOpts, ObjectDeletePreview,
    ObjectDeleteResult, ObjectKind, ObjectRef, PurgeRequest, PurgeScope, RelevanceSource,
    StructuralChange as SC, WriteOptions, WriteReport,
};

const U: &str = "tester";

// --- fixture -----------------------------------------------------------------

fn save(db: &Path, changes: Vec<SC>) -> WriteReport {
    commit_structural(db, changes, U, "s", WriteOptions::default()).unwrap()
}

fn class(name: &str, dims: &[&str]) -> SC {
    SC::CreateClass {
        name: name.into(),
        dims: dims.iter().map(|d| d.to_string()).collect(),
        description: None,
        role: None,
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

fn parameter(class: &str, name: &str) -> SC {
    SC::CreateParameter {
        class: class.into(),
        name: name.into(),
        types: Vec::new(),
        value_list: None,
        description: None,
    }
}

/// node n1, n2, n3; unit u1; link [node, unit] n1__u1, n2__u1; arc
/// [node, node] (no entities, no parameters); the parameter flow_mode of
/// link.
fn fixture(dir: &Path) -> PathBuf {
    let db = dir.join("t.duckdb");
    init_schema_with_default(&db, Some("Base")).unwrap();
    save(
        &db,
        vec![
            class("node", &[]),
            class("unit", &[]),
            class("link", &["node", "unit"]),
            class("arc", &["node", "node"]),
            entity("node", "n1"),
            entity("node", "n2"),
            entity("node", "n3"),
            entity("unit", "u1"),
            link("link", &["n1", "u1"]),
            link("link", &["n2", "u1"]),
            parameter("link", "flow_mode"),
        ],
    );
    db
}

/// Run `body` in a commit of its own (raw SQL: the write APIs come in a
/// later slice). `body` refers to the commit as `currval('seq_commit')`.
fn raw(db: &Path, body: &str) {
    let conn = Connection::open(db).unwrap();
    conn.execute_batch(&format!(
        "BEGIN; INSERT INTO commit (user, message) VALUES ('{U}', 'raw'); {body} COMMIT;"
    ))
    .unwrap_or_else(|e| panic!("{body}: {e}"));
    conn.close().unwrap();
}

fn eid(name: &str) -> String {
    format!("(SELECT id FROM entity WHERE cur_name = lower('{name}'))")
}

fn cid(name: &str) -> String {
    format!("(SELECT id FROM entity_class WHERE cur_name = lower('{name}'))")
}

fn pid(name: &str) -> String {
    format!("(SELECT id FROM parameter_definition WHERE cur_name = lower('{name}'))")
}

fn put_location(db: &Path, entity: &str, lat: f64, lon: f64) {
    raw(
        db,
        &format!(
            "INSERT INTO entity_location (entity_id, lat, lon, valid_from_commit) \
             VALUES ({}, {lat}, {lon}, currval('seq_commit'));",
            eid(entity)
        ),
    );
}

/// Set an entity's graph position: close the current row (if any) in one
/// commit, insert the successor in the next (as a writer versions a row).
fn put_layout(db: &Path, entity: &str, x: f64, y: f64) {
    let e = eid(entity);
    raw(
        db,
        &format!(
            "UPDATE entity_layout SET valid_to_commit = currval('seq_commit') \
             WHERE entity_id = {e} AND valid_to_commit IS NULL;"
        ),
    );
    raw(
        db,
        &format!(
            "INSERT INTO entity_layout (entity_id, graph_x, graph_y, valid_from_commit, version) \
             VALUES ({e}, {x}, {y}, currval('seq_commit'), \
                     1 + (SELECT count(*) FROM entity_layout WHERE entity_id = {e}));"
        ),
    );
}

/// Colours of `class` in the display mode `default` (created if missing).
fn put_colours(db: &Path, class: &str, text: &str, fill: &str, outline: &str) {
    raw(
        db,
        &format!(
            "INSERT INTO display_mode (name, valid_from_commit) \
             SELECT 'default', currval('seq_commit') \
             WHERE NOT EXISTS (SELECT 1 FROM display_mode WHERE cur_name = 'default'); \
             INSERT INTO entity_class_display_mode (display_mode_id, entity_class_id, \
               font_color, background_color, outline_color, valid_from_commit) \
             VALUES ((SELECT id FROM display_mode WHERE cur_name = 'default'), {}, \
                     '{text}', '{fill}', '{outline}', currval('seq_commit'));",
            cid(class)
        ),
    );
}

/// A direction rule of `class`: the default row plus `values`
/// (kind, text, direction), all carrying `parameter` (NULL: fixed).
fn put_rule(
    db: &Path,
    class: &str,
    default: &str,
    parameter: Option<&str>,
    values: &[(&str, &str, &str)],
) {
    let p = parameter.map_or("NULL".to_string(), pid);
    let c = cid(class);
    let mut rows = vec![format!(
        "({c}, 'default', '', '{default}', {p}, currval('seq_commit'))"
    )];
    for (k, v, d) in values {
        rows.push(format!(
            "({c}, '{k}', '{v}', '{d}', {p}, currval('seq_commit'))"
        ));
    }
    raw(
        db,
        &format!(
            "INSERT INTO direction_rule (entity_class_id, value_kind, value_text, direction, \
             parameter_definition_id, valid_from_commit) VALUES {};",
            rows.join(", ")
        ),
    );
}

fn q_i64(db: &Path, sql: &str) -> i64 {
    let conn = Connection::open(db).unwrap();
    let v = conn
        .query_row(sql, [], |r| r.get(0))
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    conn.close().unwrap();
    v
}

fn live(db: &Path, table: &str) -> i64 {
    q_i64(
        db,
        &format!("SELECT count(*) FROM {table} WHERE valid_to_commit IS NULL"),
    )
}

/// Every row of `sql`, each column rendered as text (NULL as "NULL").
fn rows(db: &Path, sql: &str) -> Vec<Vec<String>> {
    let conn = Connection::open(db).unwrap();
    let mut stmt = conn.prepare(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let out: Vec<Vec<String>> = stmt
        .query_map([], |r| {
            let n = r.as_ref().column_count();
            (0..n)
                .map(|i| {
                    let v: duckdb::types::Value = r.get(i)?;
                    Ok(match v {
                        duckdb::types::Value::Null => "NULL".to_string(),
                        duckdb::types::Value::Text(s) => s,
                        other => format!("{other:?}"),
                    })
                })
                .collect()
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    drop(stmt);
    conn.close().unwrap();
    out
}

fn columns(db: &Path, rel: &str) -> Vec<String> {
    rows(db, &format!("DESCRIBE SELECT * FROM {rel}"))
        .into_iter()
        .map(|r| r[0].clone())
        .collect()
}

// --- object-delete helpers ---------------------------------------------------

fn key(kind: ObjectKind, class: Option<&str>, name: &str) -> ObjectDeleteKey {
    ObjectDeleteKey {
        kind,
        class: class.map(str::to_string),
        target: ObjectRef::Name(name.into()),
    }
}

fn ent(class: &str, name: &str) -> ObjectDeleteKey {
    key(ObjectKind::Entity, Some(class), name)
}

fn cls(name: &str) -> ObjectDeleteKey {
    key(ObjectKind::Class, None, name)
}

fn par(class: &str, name: &str) -> ObjectDeleteKey {
    key(ObjectKind::Parameter, Some(class), name)
}

fn preview(db: &Path, k: &ObjectDeleteKey) -> ObjectDeletePreview {
    let mut p = preview_object_deletes(db, vec![k.clone()]).unwrap();
    assert_eq!(p.len(), 1);
    p.remove(0)
}

fn delete(db: &Path, k: &ObjectDeleteKey, cascade: bool) -> ObjectDeleteResult {
    let r = delete_objects(
        db,
        vec![(k.clone(), ObjectDeleteOpts { cascade })],
        U,
        "delete",
        WriteOptions::default(),
    )
    .unwrap();
    r.object_deletes[0].result.clone()
}

fn sorted(mut c: CascadeCounts) -> CascadeCounts {
    c.per_table.sort_by(|a, b| a.table.cmp(&b.table));
    c
}

fn per_table(c: &CascadeCounts) -> Vec<(String, usize)> {
    let mut v: Vec<(String, usize)> = c
        .per_table
        .iter()
        .map(|t| (t.table.clone(), t.rows))
        .collect();
    v.sort();
    v
}

fn blocker_tables(b: &[Blocker]) -> Vec<String> {
    let mut v: Vec<String> = b.iter().map(|b| b.table.clone()).collect();
    v.sort();
    v
}

/// A `cascade: false` delete that goes through: the preview names no
/// blocker and counts what the commit closes, exactly (R7.7).
fn deleted_without_cascade(db: &Path, k: &ObjectDeleteKey) -> CascadeCounts {
    let p = preview(db, k);
    assert!(p.found);
    assert!(p.blockers.is_empty(), "blockers: {:?}", p.blockers);
    match delete(db, k, false) {
        ObjectDeleteResult::Deleted { closed_out } => {
            assert_eq!(
                sorted(closed_out.clone()),
                sorted(p.cascade),
                "preview == commit"
            );
            closed_out
        }
        other => panic!("expected Deleted, got {other:?}"),
    }
}

/// A `cascade: false` delete that is restricted: the preview and the
/// commit name the same blockers, and nothing closes.
fn restricted(db: &Path, k: &ObjectDeleteKey) -> Vec<Blocker> {
    let p = preview(db, k);
    let head = q_i64(db, "SELECT count(*) FROM commit");
    match delete(db, k, false) {
        ObjectDeleteResult::Restricted { blockers } => {
            assert_eq!(blockers, p.blockers, "preview == commit");
            assert_eq!(
                q_i64(db, "SELECT count(*) FROM commit"),
                head + 1,
                "the save commits, closing nothing"
            );
            blockers
        }
        other => panic!("expected Restricted, got {other:?}"),
    }
}

// --- R3: entity_details --------------------------------------------------------

#[test]
fn entity_details_lists_every_current_entity_once() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    put_location(&db, "n1", 60.5, 25.0);
    put_layout(&db, "n1", 1.0, 2.0);
    put_layout(&db, "n1", 3.0, -4.0); // the first position closes
    put_layout(&db, "n1__u1", 10.0, 20.0);
    put_location(&db, "n2", 61.0, 24.0);
    raw(
        &db,
        &format!(
            "UPDATE entity_location SET valid_to_commit = currval('seq_commit') \
             WHERE entity_id = {} AND valid_to_commit IS NULL;",
            eid("n2")
        ),
    );
    put_layout(&db, "n3", 5.0, 5.0);
    assert!(matches!(
        delete(&db, &ent("node", "n3"), false),
        ObjectDeleteResult::Deleted { .. }
    ));

    assert_eq!(
        columns(&db, "entity_details"),
        [
            "class",
            "entity",
            "entity_id",
            "description",
            "lat",
            "lon",
            "alt",
            "shape",
            "graph_x",
            "graph_y"
        ]
    );
    let got = rows(
        &db,
        "SELECT class, entity, CAST(entity_id = (SELECT id FROM entity_current e \
         WHERE e.name = d.entity) AS VARCHAR), description, lat, lon, alt, shape, \
         graph_x, graph_y FROM entity_details d ORDER BY class, entity",
    );
    let n = "NULL";
    let want: Vec<Vec<&str>> = vec![
        vec![
            "link",
            "n1__u1",
            "true",
            n,
            n,
            n,
            n,
            n,
            "Double(10.0)",
            "Double(20.0)",
        ],
        vec!["link", "n2__u1", "true", n, n, n, n, n, n, n],
        vec![
            "node",
            "n1",
            "true",
            n,
            "Double(60.5)",
            "Double(25.0)",
            n,
            n,
            "Double(3.0)",
            "Double(-4.0)",
        ],
        // n2's location is closed, n3 is deleted.
        vec!["node", "n2", "true", n, n, n, n, n, n, n],
        vec!["unit", "u1", "true", n, n, n, n, n, n, n],
    ];
    assert_eq!(got, want);
}

#[test]
fn the_new_tables_have_current_and_asof_mirrors() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    put_layout(&db, "n1", 1.0, 2.0);
    let c1 = q_i64(&db, "SELECT max(id) FROM commit");
    put_layout(&db, "n1", 3.0, 4.0);
    put_rule(&db, "arc", "reverse", None, &[]);
    let c2 = q_i64(&db, "SELECT max(id) FROM commit");
    raw(
        &db,
        "UPDATE direction_rule SET valid_to_commit = currval('seq_commit') \
         WHERE valid_to_commit IS NULL;",
    );
    put_rule(
        &db,
        "link",
        "both",
        Some("flow_mode"),
        &[("string", "one_way", "forward")],
    );

    let xy = |rel: &str| rows(&db, &format!("SELECT graph_x, graph_y FROM {rel}"));
    assert_eq!(
        xy("entity_layout_current"),
        [["Double(3.0)", "Double(4.0)"]]
    );
    assert_eq!(
        xy(&format!("entity_layout_asof({c1})")),
        [["Double(1.0)", "Double(2.0)"]]
    );
    for rel in ["entity_layout_current", "entity_layout_asof(1)"] {
        assert_eq!(
            columns(&db, rel),
            [
                "entity_id",
                "graph_x",
                "graph_y",
                "valid_from_commit",
                "valid_to_commit",
                "version"
            ]
        );
    }
    let rule = |rel: &str| {
        rows(
            &db,
            &format!(
                "SELECT c.name, r.value_kind, r.value_text, r.direction, \
                 coalesce(p.name, 'NULL') FROM {rel} r \
                 JOIN entity_class c ON c.id = r.entity_class_id AND c.valid_to_commit IS NULL \
                 LEFT JOIN parameter_definition p ON p.id = r.parameter_definition_id \
                 ORDER BY 1, 2, 3"
            ),
        )
    };
    assert_eq!(
        rule("direction_rule_current"),
        [
            ["link", "default", "", "both", "flow_mode"],
            ["link", "string", "one_way", "forward", "flow_mode"],
        ]
    );
    assert_eq!(
        rule(&format!("direction_rule_asof({c2})")),
        [["arc", "default", "", "reverse", "NULL"]]
    );
    assert_eq!(
        columns(&db, "direction_rule_current"),
        [
            "entity_class_id",
            "value_kind",
            "value_text",
            "direction",
            "parameter_definition_id",
            "parameter_dimension",
            "valid_from_commit",
            "valid_to_commit",
            "version"
        ]
    );
}

#[test]
fn class_display_has_the_outline_colour_as_column_8() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    // No mode `default` in the file: no rows.
    assert!(rows(&db, "SELECT * FROM entity_class_display('default')").is_empty());
    put_colours(&db, "node", "#000000", "#ffe0b0", "#804000");
    assert_eq!(
        columns(&db, "entity_class_display('default')"),
        [
            "display_mode",
            "entity_class_id",
            "entity_class",
            "display_status",
            "display_order",
            "font_color",
            "background_color",
            "outline_color",
            "shape",
            "size",
            "badge"
        ]
    );
    let got = rows(
        &db,
        "SELECT entity_class, display_status, font_color, background_color, outline_color \
         FROM entity_class_display('default') ORDER BY entity_class",
    );
    assert_eq!(
        got,
        [
            ["arc", "visible", "NULL", "NULL", "NULL"],
            ["link", "visible", "NULL", "NULL", "NULL"],
            ["node", "visible", "#000000", "#ffe0b0", "#804000"],
            ["unit", "visible", "NULL", "NULL", "NULL"],
        ]
    );
}

// --- R7: deletes and previews --------------------------------------------------

/// R7.1, R7.7: an entity whose only dependents are a location and a layout
/// goes with `cascade: false`; both rows close and are counted, and neither
/// is a blocker. For a 0-D and an N-D entity.
#[test]
fn an_entity_with_only_location_and_layout_deletes_without_cascade() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    put_location(&db, "n2", 60.0, 25.0);
    put_layout(&db, "n2", 1.0, 1.0);
    put_layout(&db, "n2", 2.0, 2.0); // one closed version
    put_location(&db, "n1__u1", 60.0, 25.0);
    put_layout(&db, "n1__u1", 1.0, 1.0);

    // n2 is also an element of n2__u1, which blocks; delete that first.
    let c = deleted_without_cascade(&db, &ent("link", "n2__u1"));
    assert_eq!(per_table(&c), []);
    let c = deleted_without_cascade(&db, &ent("node", "n2"));
    assert_eq!(c.object_rows, 1);
    assert_eq!(
        per_table(&c),
        [
            ("entity_layout".to_string(), 1),
            ("entity_location".to_string(), 1)
        ]
    );
    assert_eq!(c.total_rows, 3);
    let c = deleted_without_cascade(&db, &ent("link", "n1__u1"));
    assert_eq!(c.object_rows, 3, "the entity and its two element rows");
    assert_eq!(
        per_table(&c),
        [
            ("entity_layout".to_string(), 1),
            ("entity_location".to_string(), 1)
        ]
    );
    assert_eq!(live(&db, "entity_location"), 0);
    assert_eq!(live(&db, "entity_layout"), 0);
    assert_eq!(q_i64(&db, "SELECT count(*) FROM entity_layout"), 3);
    assert_eq!(q_i64(&db, "SELECT count(*) FROM audit_dangling_ref"), 0);
}

/// R7.2, R7.7: a class whose only dependents are its colours and a (fixed)
/// direction rule goes with `cascade: false`.
#[test]
fn a_class_with_only_colours_and_direction_deletes_without_cascade() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    put_colours(&db, "arc", "#000000", "#ffffff", "#ff0000");
    put_rule(&db, "arc", "reverse", None, &[]);
    let c = deleted_without_cascade(&db, &cls("arc"));
    assert_eq!(c.object_rows, 3, "the class and its two dimension rows");
    assert_eq!(
        per_table(&c),
        [
            ("direction_rule".to_string(), 1),
            ("entity_class_display_mode".to_string(), 1)
        ]
    );
    assert_eq!(live(&db, "direction_rule"), 0);
    assert_eq!(live(&db, "entity_class_display_mode"), 0);
    assert_eq!(live(&db, "display_mode"), 1, "the mode stays");
    assert_eq!(q_i64(&db, "SELECT count(*) FROM audit_dangling_ref"), 0);
}

/// R7.2 with a parameter-mapped rule: the class's own rule closes with it
/// (the class leg), counted once although the class's parameter leg reaches
/// the same rows in a cascade.
#[test]
fn a_class_cascade_closes_its_mapped_rule_once() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    put_rule(
        &db,
        "link",
        "both",
        Some("flow_mode"),
        &[("string", "one_way", "forward"), ("int", "2", "none")],
    );
    let k = cls("link");
    let blockers = restricted(&db, &k);
    // The class's entities and parameter block; its rule does not.
    assert_eq!(
        blocker_tables(&blockers),
        ["entity", "parameter_definition"]
    );
    let p = preview(&db, &k);
    let ObjectDeleteResult::Deleted { closed_out } = delete(&db, &k, true) else {
        panic!("expected Deleted")
    };
    assert_eq!(sorted(closed_out.clone()), sorted(p.cascade));
    assert!(per_table(&closed_out).contains(&("direction_rule".to_string(), 3)));
    assert_eq!(live(&db, "direction_rule"), 0);
}

/// R7.3: an entity with a value stays restricted; the blockers name the value
/// table, not its location or layout, and nothing closes.
#[test]
fn an_entity_with_a_value_stays_restricted_by_the_value_only() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    commit(
        &db,
        ChangeSet {
            segments: vec![seg("node", "demand", "n1", 1.0)],
            ..ChangeSet::default()
        },
        U,
        "v",
        WriteOptions::default(),
    )
    .unwrap();
    put_location(&db, "n1", 60.0, 25.0);
    put_layout(&db, "n1", 1.0, 1.0);
    // n1__u1 (n1 is its element) is the other blocker.
    let b = restricted(&db, &ent("node", "n1"));
    assert_eq!(blocker_tables(&b), ["entity", "value_scalar"]);
    assert_eq!(live(&db, "entity_location"), 1);
    assert_eq!(live(&db, "entity_layout"), 1);
    assert_eq!(live(&db, "value_scalar"), 1);
}

/// R7.4: deleting the direction parameter with `cascade: false` is
/// restricted, naming `direction_rule`; with `cascade: true` the class has
/// no rule left (its default row included).
#[test]
fn deleting_the_direction_parameter_needs_cascade_and_closes_the_whole_rule() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    put_rule(
        &db,
        "link",
        "both",
        Some("flow_mode"),
        &[
            ("string", "one_way", "forward"),
            ("bool", "true", "reverse"),
        ],
    );
    put_rule(&db, "arc", "reverse", None, &[]);
    let k = par("link", "flow_mode");
    let b = restricted(&db, &k);
    assert_eq!(blocker_tables(&b), ["direction_rule"]);
    assert_eq!(b[0].column, "parameter_definition_id");
    assert_eq!(b[0].count, 3);
    assert_eq!(live(&db, "direction_rule"), 4);

    let p = preview(&db, &k);
    let ObjectDeleteResult::Deleted { closed_out } = delete(&db, &k, true) else {
        panic!("expected Deleted")
    };
    assert_eq!(sorted(closed_out.clone()), sorted(p.cascade));
    assert_eq!(per_table(&closed_out), [("direction_rule".to_string(), 3)]);
    assert_eq!(
        rows(
            &db,
            "SELECT c.name, r.direction FROM direction_rule_current r \
             JOIN entity_class c ON c.id = r.entity_class_id AND c.valid_to_commit IS NULL"
        ),
        [["arc", "reverse"]],
        "link has no rule left; arc's fixed rule stays"
    );
}

/// The parameter leg closes the whole rule of every class whose rule names
/// the parameter, rows without the parameter id included (a raw-SQL rule
/// whose default row has a NULL parameter): restricted with every row of
/// the rule counted, and with `cascade: true` the class has no rule left.
/// Preview and commit agree; another class's fixed rule stays.
#[test]
fn the_parameter_leg_closes_a_rule_whose_default_row_has_no_parameter() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    raw(
        &db,
        &format!(
            "INSERT INTO direction_rule (entity_class_id, value_kind, value_text, direction, \
             parameter_definition_id, valid_from_commit) VALUES \
             ({c}, 'default', '', 'both', NULL, currval('seq_commit')), \
             ({c}, 'string', 'a', 'forward', {p}, currval('seq_commit'));",
            c = cid("link"),
            p = pid("flow_mode")
        ),
    );
    put_rule(&db, "arc", "reverse", None, &[]);
    let k = par("link", "flow_mode");
    let b = restricted(&db, &k);
    assert_eq!(blocker_tables(&b), ["direction_rule"]);
    assert_eq!(b[0].count, 2, "the whole rule: {b:?}");
    let p = preview(&db, &k);
    assert_eq!(per_table(&p.cascade), [("direction_rule".to_string(), 2)]);
    let ObjectDeleteResult::Deleted { closed_out } = delete(&db, &k, true) else {
        panic!("expected Deleted")
    };
    assert_eq!(sorted(closed_out.clone()), sorted(p.cascade));
    assert_eq!(per_table(&closed_out), [("direction_rule".to_string(), 2)]);
    assert_eq!(
        rows(
            &db,
            "SELECT c.name, r.direction FROM direction_rule_current r \
             JOIN entity_class c ON c.id = r.entity_class_id AND c.valid_to_commit IS NULL"
        ),
        [["arc", "reverse"]],
        "link has no rule left; arc's fixed rule stays"
    );
}

/// R7.9: `delete_dependents` follows the same rule: a restricted
/// (`cascade: false`) delete widens to a dependent whose only dependent rows
/// are a location and a layout, and they close with it, counted.
#[test]
fn delete_dependents_without_cascade_takes_location_and_layout_along() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("r.duckdb");
    init_schema_with_default(&db, Some("Base")).unwrap();
    save(
        &db,
        vec![
            class("unit", &[]),
            class("node", &[]),
            class("unit__inputNode", &["unit", "node"]),
            class("profile", &["unit", "node"]),
            entity("unit", "u1"),
            entity("node", "n1"),
            link("unit__inputNode", &["u1", "n1"]),
            link("profile", &["u1", "n1"]),
        ],
    );
    save(
        &db,
        vec![SC::SetRelevanceRule {
            class: "profile".into(),
            positions: vec![1, 2],
            within: vec![RelevanceSource {
                class: "unit__inputNode".into(),
                positions: vec![1, 2],
            }],
        }],
    );
    // The dependent profile u1__n1 has a location and a layout (two
    // entities are named u1__n1: the arc and the profile).
    raw(
        &db,
        "INSERT INTO entity_location (entity_id, lat, lon, valid_from_commit) \
         SELECT e.id, 60, 25, currval('seq_commit') FROM entity e \
         JOIN entity_class c ON c.id = e.entity_class_id AND c.name = 'profile' \
         WHERE e.valid_to_commit IS NULL; \
         INSERT INTO entity_layout (entity_id, graph_x, graph_y, valid_from_commit) \
         SELECT e.id, 1, 1, currval('seq_commit') FROM entity e \
         JOIN entity_class c ON c.id = e.entity_class_id AND c.name = 'profile' \
         WHERE e.valid_to_commit IS NULL;",
    );
    let r = delete_objects(
        &db,
        vec![(
            ent("unit__inputNode", "u1__n1"),
            ObjectDeleteOpts { cascade: false },
        )],
        U,
        "d",
        WriteOptions {
            delete_dependents: true,
            ..WriteOptions::default()
        },
    )
    .unwrap();
    assert!(matches!(
        r.object_deletes[0].result,
        ObjectDeleteResult::Deleted { .. }
    ));
    assert_eq!(r.deleted_dependents.len(), 1);
    let d = &r.deleted_dependents[0];
    assert_eq!((d.class.as_str(), d.entity.as_str()), ("profile", "u1__n1"));
    assert_eq!(
        per_table(&d.closed_out),
        [
            ("entity_layout".to_string(), 1),
            ("entity_location".to_string(), 1)
        ]
    );
    assert_eq!(live(&db, "entity_location"), 0);
    assert_eq!(live(&db, "entity_layout"), 0);
}

fn seg(class: &str, parameter: &str, entity: &str, v: f64) -> Segment {
    let schema = Arc::new(Schema::new(vec![
        Field::new("entity", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![entity])) as ArrayRef,
            Arc::new(Float64Array::from(vec![v])) as ArrayRef,
        ],
    )
    .unwrap();
    Segment {
        class: class.into(),
        parameter: parameter.into(),
        alternative: "Base".into(),
        batches: vec![batch],
        domains: vec![],
    }
}

// --- R7.8: purges --------------------------------------------------------------

fn purge_call(db: &Path, structural: Vec<SC>, scope: PurgeScope) -> WriteReport {
    commit(
        db,
        ChangeSet {
            structural,
            purges: vec![PurgeRequest {
                allow_outside_scope: true,
                ..PurgeRequest::new(scope)
            }],
            ..ChangeSet::default()
        },
        U,
        "purge",
        WriteOptions::default(),
    )
    .unwrap()
}

fn live_of(db: &Path, table: &str, key: &str, sub: &str) -> Vec<String> {
    rows(
        db,
        &format!(
            "SELECT DISTINCT {sub} FROM {table} t WHERE t.valid_to_commit IS NULL \
             AND {key} IS NOT NULL ORDER BY 1"
        ),
    )
    .into_iter()
    .map(|r| r[0].clone())
    .collect()
}

/// Entities: the location and layout of a closed entity close, those of a
/// spared (re-stated) entity stay.
#[test]
fn an_entities_purge_closes_presentation_with_the_closed_entities_only() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    for e in ["n1", "n2"] {
        put_location(&db, e, 60.0, 25.0);
        put_layout(&db, e, 1.0, 1.0);
    }
    let r = purge_call(
        &db,
        vec![entity("node", "n1")],
        PurgeScope::Entities {
            class: Some("node".into()),
        },
    );
    let name = "(SELECT name FROM entity WHERE id = t.entity_id)";
    assert_eq!(live_of(&db, "entity_layout", "entity_id", name), ["n1"]);
    assert_eq!(live_of(&db, "entity_location", "entity_id", name), ["n1"]);
    let closed = per_table(&r.purges[0].closed_out);
    assert!(
        closed.contains(&("entity_layout".to_string(), 1)),
        "{closed:?}"
    );
    assert!(
        closed.contains(&("entity_location".to_string(), 1)),
        "{closed:?}"
    );
}

/// Classes and parameters: colours and direction rules close with a closed
/// class or parameter and stay with a spared one.
#[test]
fn class_and_parameter_purges_close_presentation_with_the_closed_objects_only() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(&db, vec![parameter("arc", "mode")]);
    for c in ["arc", "link"] {
        put_colours(&db, c, "#000000", "#ffffff", "#ff0000");
    }
    put_rule(
        &db,
        "link",
        "both",
        Some("flow_mode"),
        &[("string", "one_way", "forward")],
    );
    put_rule(
        &db,
        "arc",
        "none",
        Some("mode"),
        &[("string", "x", "forward")],
    );
    let class_of = "(SELECT name FROM entity_class WHERE id = t.entity_class_id)";
    // Parameters: arc's `mode` is spared (re-stated), link's flow_mode closes
    // and takes link's whole rule along.
    let r = purge_call(
        &db,
        vec![parameter("arc", "mode")],
        PurgeScope::Parameters { class: None },
    );
    assert_eq!(
        live_of(&db, "direction_rule", "entity_class_id", class_of),
        ["arc"]
    );
    assert!(per_table(&r.purges[0].closed_out).contains(&("direction_rule".to_string(), 2)));
    // Classes: link is spared (re-stated), arc closes with its colours and
    // its rule.
    let r = purge_call(
        &db,
        vec![class("link", &["node", "unit"])],
        PurgeScope::Classes { except: vec![] },
    );
    assert!(live_of(&db, "direction_rule", "entity_class_id", class_of).is_empty());
    assert_eq!(
        live_of(
            &db,
            "entity_class_display_mode",
            "entity_class_id",
            class_of
        ),
        ["link"]
    );
    let closed = per_table(&r.purges[0].closed_out);
    assert!(
        closed.contains(&("direction_rule".to_string(), 2)),
        "{closed:?}"
    );
    assert!(
        closed.contains(&("entity_class_display_mode".to_string(), 1)),
        "{closed:?}"
    );
}

// --- R9.4: compaction and extract keep the current rows -------------------------

/// The current presentation, as the editor reads it.
const PRESENTATION: &[&str] = &[
    "SELECT * FROM entity_layout_current ORDER BY entity_id",
    "SELECT * FROM direction_rule_current ORDER BY entity_class_id, value_kind, value_text",
    "SELECT * FROM entity_class_display_mode_current ORDER BY entity_class_id",
    "SELECT * FROM entity_details ORDER BY entity_id",
    "SELECT * FROM entity_class_display('default') ORDER BY entity_class_id",
];

fn presentation(db: &Path) -> Vec<Vec<Vec<String>>> {
    PRESENTATION.iter().map(|q| rows(db, q)).collect()
}

#[test]
fn compaction_and_extract_keep_the_current_presentation() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    put_location(&db, "n1", 60.0, 25.0);
    put_layout(&db, "n1", 1.0, 1.0);
    put_layout(&db, "n1", 2.0, -2.0);
    put_layout(&db, "n2__u1", 7.0, 8.0);
    put_colours(&db, "link", "#000000", "#ffe0b0", "#804000");
    put_rule(&db, "arc", "forward", None, &[]);
    raw(
        &db,
        "UPDATE direction_rule SET valid_to_commit = currval('seq_commit') \
         WHERE valid_to_commit IS NULL;",
    );
    put_rule(
        &db,
        "link",
        "both",
        Some("flow_mode"),
        &[("int", "1", "forward")],
    );
    let want = presentation(&db);
    assert_eq!(want[0].len(), 2, "two current layouts");
    assert_eq!(want[1].len(), 2, "link's rule");
    assert_eq!(want[2][0][6], "#804000", "the outline colour");

    let dest = dir.path().join("extract.duckdb");
    extract(
        &db,
        &dest,
        &ExtractOpts {
            as_of: None,
            user: U,
            note: None,
        },
    )
    .unwrap();
    assert_eq!(presentation(&dest), want, "history-free extract");
    // The extract carries no history: the closed rows are gone.
    assert_eq!(q_i64(&dest, "SELECT count(*) FROM entity_layout"), 2);
    assert_eq!(q_i64(&dest, "SELECT count(*) FROM direction_rule"), 2);

    let all = |p: &Path| {
        rows(
            p,
            "SELECT (SELECT count(*) FROM entity_layout), (SELECT count(*) FROM direction_rule)",
        )
    };
    let before = all(&db);
    compact(&db).unwrap();
    assert_eq!(presentation(&db), want, "compaction");
    assert_eq!(all(&db), before, "compaction keeps the history too");
}

#[test]
fn a_file_of_schema_10_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    raw(
        &db,
        "UPDATE database_property SET value = '10' WHERE cur_key = 'schema_version';",
    );
    let err = commit_structural(
        &db,
        vec![entity("node", "n9")],
        U,
        "s",
        WriteOptions::default(),
    )
    .unwrap_err();
    assert!(matches!(err, DbError::SchemaMismatch { .. }), "{err:?}");
}
