//! The reading functions of `model_read::Reader`: a small model with answers
//! worked out by hand, each function against the views of the read surface on
//! that model, on generated ones and on the files named in
//! `NODAL_DB_EXAMPLES`, the tables against `model_read_contract.tsv`, and
//! files that SQL made inconsistent.

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use duckdb::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Float64Array, Int64Array, StringArray,
    TimestampMicrosecondArray,
};
use duckdb::arrow::compute::filter_record_batch;
use duckdb::arrow::datatypes::{DataType, Int64Type};
use duckdb::arrow::record_batch::RecordBatch;
use duckdb::arrow::util::display::{ArrayFormatter, FormatOptions};
use duckdb::Connection;

use nodal_db_core::api::{clear_values, commit, ChangeSet, DeleteKey, Segment};
use nodal_db_core::canon::LabelDomain;
use nodal_db_core::error::{DbError, InconsistentWhat as What, Problem, UnknownKind};
use nodal_db_core::model_read::{QueryValue, Reader, ReaderOptions, Table, ValuePart, PART_SIZE};
use nodal_db_core::schema_init::init_schema_with_default;
use nodal_db_core::template::ir::parse_str;
use nodal_db_core::template::reconcile::{apply, ApplyOptions, MigrationRegistry};
use nodal_db_core::types::{
    ClassRole, MetadataChange, ObjectDeleteKey, ObjectDeleteOpts, ObjectKind, ObjectRef,
    StructuralChange as SC, WriteOptions,
};

const U: &str = "tester";

/// The names and the keys of the problems.
fn names_and_keys(problems: &[Problem]) -> (Vec<&str>, Vec<(i64, i64, i64)>) {
    (
        problems.iter().map(|p| &*p.name).collect(),
        problems.iter().filter_map(|p| p.key).collect(),
    )
}

// --- building ----------------------------------------------------------------

fn class(name: &str, dims: &[&str], role: Option<ClassRole>) -> SC {
    SC::CreateClass {
        name: name.into(),
        dims: dims.iter().map(|d| d.to_string()).collect(),
        description: None,
        role,
    }
}

fn entity(class: &str, name: Option<&str>, elements: &[&str]) -> SC {
    SC::CreateEntity {
        class: class.into(),
        name: name.map(Into::into),
        elements: elements.iter().map(|e| e.to_string()).collect(),
        description: None,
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

fn alternative(name: &str) -> SC {
    SC::CreateAlternative {
        name: name.into(),
        description: None,
    }
}

fn scenario(name: &str, alternatives: &[&str]) -> [SC; 2] {
    [
        SC::CreateScenario {
            name: name.into(),
            description: None,
        },
        SC::SetScenarioAlternatives {
            scenario: name.into(),
            alternatives: alternatives.iter().map(|a| a.to_string()).collect(),
        },
    ]
}

fn segment(
    class: &str,
    parameter: &str,
    alternative: &str,
    columns: Vec<(&str, ArrayRef)>,
) -> Segment {
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    Segment {
        class: class.into(),
        parameter: parameter.into(),
        alternative: alternative.into(),
        domains: domains(&batch),
        batches: vec![batch],
    }
}

/// The order of the keys in each level of texts: as they first appear.
fn domains(batch: &RecordBatch) -> Vec<LabelDomain> {
    let levels = 1..batch.num_columns() - 1;
    levels
        .filter_map(|i| {
            let keys = batch.column(i).as_any().downcast_ref::<StringArray>()?;
            let mut labels: Vec<String> = vec![];
            for key in keys.iter().flatten() {
                if !labels.iter().any(|l| l == key) {
                    labels.push(key.into());
                }
            }
            Some(LabelDomain {
                position: i as u8,
                labels,
            })
        })
        .collect()
}

fn texts(v: &[&str]) -> ArrayRef {
    Arc::new(StringArray::from(v.to_vec()))
}

fn floats(v: &[f64]) -> ArrayRef {
    Arc::new(Float64Array::from(v.to_vec()))
}

fn save(db: &Path, structural: Vec<SC>, segments: Vec<Segment>) {
    let changes = ChangeSet {
        structural,
        segments,
        ..Default::default()
    };
    commit(db, changes, U, "", WriteOptions::default()).unwrap();
}

/// Plants and a site: `p2` is inactive in `high`, `note` of `p1` cleared there.
fn model(dir: &Path) -> PathBuf {
    let db = dir.join("m.duckdb");
    init_schema_with_default(&db, Some("Base")).unwrap();
    let mut changes = vec![
        class("plant", &[], None),
        class("site", &[], None),
        class("plant__site", &["plant", "site"], None),
        entity("plant", Some("p1"), &[]),
        entity("plant", Some("p2"), &[]),
        entity("site", Some("s1"), &[]),
        entity("plant__site", Some("p1__s1"), &["p1", "s1"]),
        alternative("high"),
        SC::SetEntityActivation {
            class: "plant".into(),
            entity: "p2".into(),
            alternative: "high".into(),
            active: Some(false),
        },
    ];
    for name in ["capacity", "note", "output", "gaps"] {
        changes.push(param("plant", name));
    }
    changes.push(param("plant__site", "flow"));
    changes.extend(scenario("ref", &["Base"]));
    changes.extend(scenario("up", &["Base", "high"]));
    save(&db, changes, vec![]);
    let one = |c, p, a, e: &[&str], v| segment(c, p, a, vec![("entity", texts(e)), ("value", v)]);
    save(
        &db,
        vec![],
        vec![
            one(
                "plant",
                "capacity",
                "Base",
                &["p1", "p2"],
                floats(&[10., 5.]),
            ),
            one("plant", "capacity", "high", &["p1"], floats(&[12.])),
            one("plant", "note", "Base", &["p1"], texts(&["old"])),
            one("plant__site", "flow", "Base", &["p1__s1"], floats(&[1.5])),
            segment(
                "plant",
                "output",
                "Base",
                vec![
                    ("entity", texts(&["p1"; 3])),
                    ("season", texts(&["winter", "autumn", "summer"])),
                    ("value", floats(&[3., 1., 2.])),
                ],
            ),
            segment(
                "plant",
                "gaps",
                "Base",
                vec![
                    ("entity", texts(&["p1"; 3])),
                    ("a", texts(&["x", "x", "y"])),
                    ("b", texts(&["n", "m", "n"])),
                    ("value", floats(&[2., 1., 3.])),
                ],
            ),
        ],
    );
    let note = DeleteKey {
        class: "plant".into(),
        parameter: "note".into(),
        alternative: "high".into(),
        entity: "p1".into(),
    };
    clear_values(&db, vec![note], U, "", WriteOptions::default()).unwrap();
    db
}

fn open(db: &Path) -> Reader {
    Reader::open(db, ReaderOptions::default()).unwrap()
}

/// Every row as texts; null is `-`.
fn rows(table: &Table) -> Vec<Vec<String>> {
    let options = FormatOptions::default().with_null("-");
    let mut out = vec![];
    for batch in &table.batches {
        let columns: Vec<_> = batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).unwrap())
            .collect();
        for row in 0..batch.num_rows() {
            out.push(columns.iter().map(|c| c.value(row).to_string()).collect());
        }
    }
    out
}

fn column(table: &Table, name: &str) -> Vec<String> {
    let at = table.schema.index_of(name).unwrap();
    rows(table).into_iter().map(|mut r| r.remove(at)).collect()
}

fn sql(r: &Reader, text: &str) -> Vec<Vec<String>> {
    rows(&r.query(text, &[]).unwrap())
}

// --- the small model ---------------------------------------------------------

#[test]
fn structure_of_the_small_model() {
    let dir = tempfile::tempdir().unwrap();
    let r = open(&model(dir.path()));
    let s = r.structure().unwrap();
    assert_eq!(column(&s.classes, "name"), ["plant", "site", "plant__site"]);
    assert_eq!(
        column(&s.classes, "dimensions"),
        ["[]", "[]", "[plant, site]"]
    );
    assert_eq!(
        column(&s.classes, "dimension_is_set"),
        ["[]", "[]", "[false, false]"]
    );
    let id = column(&s.alternatives, "id");
    assert_eq!(column(&s.alternatives, "name"), ["Base", "high"]);
    assert_eq!(column(&s.scenarios, "name"), ["ref", "up"]);
    assert_eq!(
        column(&s.scenarios, "alternative_ids"),
        [format!("[{}]", id[0]), format!("[{}, {}]", id[0], id[1])]
    );
}

#[test]
fn entities_and_activity_of_the_small_model() {
    let dir = tempfile::tempdir().unwrap();
    let r = open(&model(dir.path()));
    let up = r.entities(Some("up"), None).unwrap();
    assert_eq!(column(&up, "name"), ["p1", "p2", "s1", "p1__s1"]);
    assert_eq!(column(&up, "active"), ["true", "false", "true", "true"]);
    assert_eq!(
        column(&up, "active_source"),
        ["default", "own", "default", "default"]
    );
    assert_eq!(column(&up, "element_names"), ["[]", "[]", "[]", "[p1, s1]"]);
    let classes = r.structure().unwrap().classes;
    let id = column(&classes, "id");
    assert_eq!(column(&classes, "name"), ["plant", "site", "plant__site"]);
    assert_eq!(
        column(&up, "element_class_ids"),
        ["[]", "[]", "[]", &format!("[{}, {}]", id[0], id[1])]
    );
    let all = r.entities(Some("ref"), None).unwrap();
    assert_eq!(column(&all, "active"), ["true"; 4]);
    let none = r.entities(None, None).unwrap();
    assert_eq!(column(&none, "active"), ["-"; 4]);
    assert_eq!(column(&none, "active_source"), ["-"; 4]);

    // Classes by any spelling; the elements are there without their classes.
    let links = r.entities(Some("UP"), Some(&["PLANT__site"])).unwrap();
    assert_eq!(rows(&links), rows(&up)[3..]);
    assert_eq!(r.entities(None, Some(&[])).unwrap().num_rows(), 0);
    let twice = r.entities(None, Some(&["site", "Site"])).unwrap();
    assert_eq!(column(&twice, "name"), ["s1"]);

    let activity = r.activity().unwrap();
    assert_eq!(column(&activity, "active"), ["false"]);
    assert_eq!(column(&activity, "entity_id"), [&*column(&up, "id")[1]]);
}

/// `parameter/entity/alternative` of each row.
fn named(r: &Reader, keys: &Table) -> Vec<String> {
    let names = |t: &Table| -> HashMap<String, String> {
        column(t, "id").into_iter().zip(column(t, "name")).collect()
    };
    let s = r.structure().unwrap();
    let (p, e, a) = (
        names(&s.parameters),
        names(&r.entities(None, None).unwrap()),
        names(&s.alternatives),
    );
    rows(keys)
        .iter()
        .map(|k| format!("{}/{}/{}", p[&k[0]], e[&k[1]], a[&k[2]]))
        .collect()
}

#[test]
fn value_keys_of_the_small_model() {
    let dir = tempfile::tempdir().unwrap();
    let r = open(&model(dir.path()));
    let keys = r.value_keys(None, None).unwrap();
    assert_eq!(
        named(&r, &keys),
        [
            "capacity/p1/Base",
            "capacity/p1/high",
            "capacity/p2/Base",
            "note/p1/Base",
            "note/p1/high",
            "output/p1/Base",
            "gaps/p1/Base",
            "flow/p1__s1/Base"
        ]
    );
    assert_eq!(
        column(&keys, "form"),
        ["scalar", "scalar", "scalar", "scalar", "cleared", "series", "entries", "scalar"]
    );
    assert_eq!(
        column(&keys, "size"),
        ["1", "1", "1", "1", "0", "3", "3", "1"]
    );
    assert_eq!(column(&keys, "rank"), ["-"; 8]);
    assert_eq!(column(&keys, "wins"), ["-"; 8]);

    let t = "true";
    let f = "false";
    let up = r.value_keys(Some("up"), None).unwrap();
    assert_eq!(column(&up, "wins"), [f, t, f, f, t, t, t, t]);
    assert_eq!(
        column(&up, "rank"),
        ["1", "2", "1", "1", "2", "1", "1", "1"]
    );
    let base = r.value_keys(Some("ref"), None).unwrap();
    assert_eq!(column(&base, "wins"), [t, f, t, t, f, t, t, t]);
    assert_eq!(
        column(&base, "rank"),
        ["1", "-", "1", "1", "-", "1", "1", "1"]
    );
    assert_eq!(
        rows(&r.value_keys(Some("UP"), None).unwrap()),
        rows(&up),
        "the letter case of a scenario does not matter"
    );
    let flow = r.value_keys(Some("up"), Some(&["plant__site"])).unwrap();
    assert_eq!(rows(&flow), rows(&up)[7..]);
}

#[test]
fn an_unknown_name_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let r = open(&model(dir.path()));
    for (kind, name, result) in [
        (UnknownKind::Scenario, "upp", r.entities(Some("upp"), None)),
        (
            UnknownKind::Scenario,
            "upp",
            r.value_keys(Some("upp"), None),
        ),
        (UnknownKind::Scenario, "", r.value_keys(Some(""), None)),
        (
            UnknownKind::Class,
            "plänt",
            r.entities(None, Some(&["plant", "plänt"])),
        ),
        (
            UnknownKind::Class,
            "x' OR 'a'='a",
            r.value_keys(Some("up"), Some(&["x' OR 'a'='a"])),
        ),
    ] {
        match result {
            Err(DbError::UnknownName { kind: k, name: n }) => assert_eq!((k, &*n), (kind, name)),
            other => panic!("{other:?}"),
        }
    }
    // The reader goes on.
    assert_eq!(r.activity().unwrap().num_rows(), 1);
}

/// The functions bring their own macros: on a file whose views are others,
/// before and after a `query` that copies all of them.
#[test]
fn the_files_own_views_are_not_read() {
    let dir = tempfile::tempdir().unwrap();
    let db = model(dir.path());
    let before = {
        let r = open(&db);
        (
            rows(&r.entities(Some("up"), None).unwrap()),
            rows(&r.value_keys(Some("up"), None).unwrap()),
        )
    };
    let conn = Connection::open(&db).unwrap();
    conn.execute_batch(
        "CREATE OR REPLACE MACRO entity_inactive_in(sid) AS TABLE
           SELECT 1 AS scenario_id, 1 AS entity_id, 'own' AS active_source;
         DROP MACRO TABLE entity_activation_resolved_in;
         CREATE OR REPLACE MACRO nodal_read_surface() AS TABLE
           SELECT 1 AS contract_major, 1 AS revision, 'x' AS ddl_hash;",
    )
    .unwrap();
    drop(conn);
    let r = open(&db);
    for _ in 0..2 {
        assert_eq!(rows(&r.entities(Some("up"), None).unwrap()), before.0);
        assert_eq!(rows(&r.value_keys(Some("up"), None).unwrap()), before.1);
        // The view needs a macro that the file lacks.
        let n = r.query("SELECT * FROM entity_activation_in('up')", &[]);
        assert_eq!(n.unwrap().num_rows(), 4);
    }
}

// --- the values ------------------------------------------------------------------

/// A row: the three ids, then key and value columns.
type Row = Vec<String>;

/// Every table of every part, joined, as rows of texts.
fn all_parts(parts: &[ValuePart]) -> [Vec<Row>; 4] {
    [0, 1, 2, 3].map(|t| {
        let tables = parts.iter().map(|p| p.tables()[t].1);
        tables.flat_map(rows).collect()
    })
}

fn values_of(r: &Reader, keys: &Table) -> Vec<ValuePart> {
    let parts: Result<Vec<_>, _> = r.values(keys, PART_SIZE).unwrap().collect();
    parts.unwrap()
}

/// The rows from the fourth column on: without the three ids.
fn no_ids(rows: &[Row]) -> Vec<&[String]> {
    rows.iter().map(|r| &r[3..]).collect()
}

/// A change by SQL, as no nodal-db write makes it.
fn change(db: &Path, sql: &str) {
    let conn = Connection::open(db).unwrap();
    conn.execute_batch(sql)
        .unwrap_or_else(|e| panic!("{e}\n{sql}"));
    conn.close().unwrap();
}

#[test]
fn values_of_the_small_model() {
    let dir = tempfile::tempdir().unwrap();
    let r = open(&model(dir.path()));
    let keys = r.value_keys(None, None).unwrap();
    let parts = values_of(&r, &keys);
    let ids: Vec<Row> = rows(&keys).iter().map(|k| k[..3].to_vec()).collect();
    let [scalars, series, entries, axes] = all_parts(&parts);
    // Ids of the keys: capacity (three), note (two), output, gaps, flow.
    let found = |rows: &[Row]| -> Vec<Row> { rows.iter().map(|r| r[..3].to_vec()).collect() };
    assert_eq!(found(&scalars), [&ids[..5], &ids[7..]].concat());
    assert_eq!(found(&series), ids[5..6]);
    assert_eq!(found(&entries), [&ids[6..7]; 3].concat());
    let float = |v: &str| ["float", v, "-", "-", "-", "-", "-", "-"].map(String::from);
    assert_eq!(
        no_ids(&scalars),
        [
            float("10.0"),
            float("12.0"),
            float("5.0"),
            ["string", "-", "-", "-", "old", "-", "-", "-"].map(String::from),
            ["cleared", "-", "-", "-", "-", "-", "-", "-"].map(String::from),
            float("1.5"),
        ]
    );
    let id: HashMap<&str, &str> = axes.iter().map(|a| (&*a[5], &*a[0])).collect();
    let (season, a, b) = (id["[winter, autumn, summer]"], id["[x, y]"], id["[n, m]"]);
    assert_eq!(axes.len(), 3);
    assert!(axes
        .iter()
        .all(|a| a[1] == "label" && a[2..5] == ["-"; 3] && a[6..] == ["-"; 4]));
    assert_eq!(
        no_ids(&series),
        [[
            "float",
            &format!("[{season}]"),
            "[season]",
            "[3.0, 1.0, 2.0]",
            "-"
        ]]
    );
    let gaps = |at: &str, v: &str| -> Row {
        let keys = [format!("[{a}, {b}]"), "[a, b]".into(), at.into()];
        [&keys[..], &float(v)].concat()
    };
    assert_eq!(
        no_ids(&entries),
        [
            gaps("[0, 0]", "2.0"),
            gaps("[0, 1]", "1.0"),
            gaps("[1, 0]", "3.0")
        ]
    );

    // No keys, no parts; a key that is asked for twice comes once.
    assert!(values_of(&r, &r.value_keys(None, Some(&[])).unwrap()).is_empty());
    let twice = Table {
        batches: [&keys.batches[..], &keys.batches[..]].concat(),
        ..keys
    };
    assert_eq!(all_parts(&values_of(&r, &twice)), all_parts(&parts));
}

/// Two axes with the same keys can mean different ones.
#[test]
fn an_axis_says_its_time_zone_calendar_and_coordinates() {
    let dir = tempfile::tempdir().unwrap();
    let db = model(dir.path());
    change(
        &db,
        "UPDATE axis SET timezone = 'Europe/Helsinki', calendar = 'noleap', crs = 'EPSG:4326'
         WHERE id = (SELECT min(axis1_id) FROM value_array)",
    );
    let r = open(&db);
    let parts = values_of(&r, &r.value_keys(None, None).unwrap());
    let of = |name| -> Vec<String> {
        let mut all: Vec<_> = parts.iter().flat_map(|p| column(&p.axes, name)).collect();
        all.sort();
        all
    };
    assert_eq!(of("time_zone"), ["-", "-", "Europe/Helsinki"]);
    assert_eq!(of("calendar"), ["-", "-", "noleap"]);
    assert_eq!(of("crs"), ["-", "-", "EPSG:4326"]);
}

/// Stored at `pos`, presented by `ordinal`: the numbers go with the keys.
#[test]
fn numbers_follow_the_order_of_the_keys() {
    let dir = tempfile::tempdir().unwrap();
    let db = model(dir.path());
    let grid = segment(
        "plant",
        "grid",
        "Base",
        vec![
            ("entity", texts(&["p1"; 6])),
            ("a", texts(&["x", "x", "x", "y", "y", "y"])),
            ("b", texts(&["k", "l", "m", "k", "l", "m"])),
            ("value", floats(&[1., 2., 3., 4., 5., 6.])),
        ],
    );
    save(&db, vec![param("plant", "grid")], vec![grid]);
    change(
        &db,
        "UPDATE axis_label SET ordinal = ordinal + 100;
         UPDATE axis_label SET ordinal = CASE label
           WHEN 'winter' THEN 2 WHEN 'autumn' THEN 0 WHEN 'summer' THEN 1
           WHEN 'k' THEN 2 WHEN 'l' THEN 1 WHEN 'm' THEN 0 ELSE ordinal - 100 END
         WHERE label NOT IN ('n') AND axis_id NOT IN
           (SELECT axis_id FROM axis_label WHERE label = 'n');
         UPDATE axis_label SET ordinal = ordinal - 100 WHERE ordinal >= 100;",
    );
    let r = open(&db);
    let [_, series, _, axes] = all_parts(&values_of(&r, &r.value_keys(None, None).unwrap()));
    let of = |s: &Row| -> Vec<&str> {
        let ids = s[4].trim_matches(['[', ']']).split(", ");
        ids.map(|id| &*axes.iter().find(|a| a[0] == id).unwrap()[5])
            .collect()
    };
    assert_eq!(series[0][6], "[1.0, 2.0, 3.0]");
    assert_eq!(of(&series[0]), ["[autumn, summer, winter]"]);
    assert_eq!(series[1][6], "[3.0, 2.0, 1.0, 6.0, 5.0, 4.0]");
    assert_eq!(of(&series[1]), ["[x, y]", "[m, l, k]"]);
    against_value_rows(&r, &r.value_keys(None, None).unwrap());
}

/// One axis of every kind, regular and not, and a value of every kind.
#[test]
fn every_kind_of_key_and_value() {
    let dir = tempfile::tempdir().unwrap();
    let db = model(dir.path());
    let mut changes = vec![param("plant", "k"), param("plant", "four")];
    changes.extend((0..11).map(|i| entity("plant", Some(&format!("k{i:02}")), &[])));
    let (mut level, mut numbers) = ([vec![], vec![], vec![], vec![]], vec![]);
    for i in 0..16 {
        for (l, keys) in level.iter_mut().enumerate() {
            keys.push(["x", "y"][(i >> (3 - l)) & 1]);
        }
        numbers.push(f64::from(i as i32));
    }
    let four = segment(
        "plant",
        "four",
        "Base",
        vec![
            ("entity", texts(&["p1"; 16])),
            ("a", texts(&level[0])),
            ("b", texts(&level[1])),
            ("c", texts(&level[2])),
            ("d", texts(&level[3])),
            ("value", floats(&numbers)),
        ],
    );
    save(&db, changes, vec![four]);
    // Axes 101 to 111, one for each of k00 to k10; k10 has one entry of each
    // kind of value.
    change(
        &db,
        "INSERT INTO axis (id, kind, length, content_hash, p_start_ts, p_step_months, p_step_micros)
           VALUES (101, 'datetime', 3, 1, TIMESTAMP '1969-12-31', 1, 0);
         INSERT INTO axis (id, kind, length, content_hash, p_start_int, p_step_int)
           VALUES (102, 'integer', 2, 2, 9007199254740993, 2);
         INSERT INTO axis (id, kind, length, content_hash, p_start_dbl, p_step_dbl)
           VALUES (103, 'float', 3, 3, 0.1, 0.1);
         INSERT INTO axis (id, kind, length, content_hash) VALUES
           (104, 'datetime', 2, 4), (105, 'integer', 2, 5), (106, 'float', 2, 6),
           (107, 'period', 2, 7), (108, 'time_pattern', 2, 8), (109, 'label', 2, 9),
           (110, 'label', 1, 10), (111, 'label', 8, 11);
         INSERT INTO axis_datetime VALUES
           (104, 0, TIMESTAMP '1899-12-31 23:59:59.999999'), (104, 1, TIMESTAMP '2024-02-29');
         INSERT INTO axis_integer VALUES (105, 0, -5), (105, 1, 9223372036854775807);
         INSERT INTO axis_float VALUES (106, 0, -0.5), (106, 1, 1e300);
         INSERT INTO axis_period VALUES
           (107, 0, TIMESTAMP '2025-01-01', TIMESTAMP '2030-01-01', 5),
           (107, 1, TIMESTAMP '2030-01-01', TIMESTAMP '2031-01-01', NULL);
         INSERT INTO axis_time_pattern
           (axis_id, pos, ordinal, term_no, clause_no, unit, range_start, range_end) VALUES
           (108, 0, 1, 1, 0, 'M', 1, 4), (108, 0, 1, 2, 0, 'WD', 1, 5), (108, 0, 1, 3, 1, 'M', 9, 10),
           (108, 1, 0, 1, 0, 'h', 1, 24);
         INSERT INTO axis_label (axis_id, pos, label, ordinal) VALUES
           (109, 0, '1', 0), (109, 1, '1.0', 1), (110, 0, 'ä', 0);
         INSERT INTO axis_label (axis_id, pos, label, ordinal)
           SELECT 111, i, 'e' || i, 7 - i FROM range(8) t(i);
         CREATE TEMP TABLE o AS
           SELECT e.id AS e, p.id AS p, row_number() OVER (ORDER BY e.name) + 100 AS axis
           FROM entity e, parameter_definition p WHERE p.name = 'k' AND e.name LIKE 'k%';
         INSERT INTO value_array (entity_id, parameter_definition_id, alternative_id,
             valid_from_commit, version, axis1_id, \"values\", values_int)
           SELECT e, p, 1, 1, 1, axis,
             CASE WHEN axis <> 102 THEN ['1.5', 'nan', '-inf'][:length]::DOUBLE[] END,
             CASE WHEN axis = 102 THEN [9007199254740993, -9223372036854775808] END
           FROM o JOIN axis ON axis.id = axis WHERE axis < 111;
         INSERT INTO value_long (entity_id, parameter_definition_id, alternative_id,
             valid_from_commit, version, axis1_id, i1_pos, value_kind, v_float, v_int, v_bool,
             v_str, v_datetime, v_dur_months, v_dur_micros)
           SELECT e, p, 1, 1, 1, axis, v.* FROM o, (VALUES
             (0, 'float', 'inf'::DOUBLE, NULL, NULL, NULL, NULL, NULL, NULL),
             (1, 'int', NULL, 9007199254740993, NULL, NULL, NULL, NULL, NULL),
             (2, 'bool', NULL, NULL, FALSE, NULL, NULL, NULL, NULL),
             (3, 'string', NULL, NULL, NULL, '12', NULL, NULL, NULL),
             (4, 'date_time', NULL, NULL, NULL, NULL, TIMESTAMP '1969-07-20 20:17:40', NULL, NULL),
             (5, 'duration', NULL, NULL, NULL, NULL, NULL, 14, -1),
             (7, 'string', NULL, NULL, NULL, '', NULL, NULL, NULL)) v
           WHERE axis = 111;",
    );
    let r = open(&db);
    let keys = r.value_keys(None, None).unwrap();
    let parts = values_of(&r, &keys);
    let [_, series, entries, axes] = all_parts(&parts);
    let axis = |id: &str| {
        let a = axes.iter().find(|a| a[0] == id).unwrap();
        [&a[1..2], &a[5..]].concat().join(" ")
    };
    for (id, keys) in [
        (
            "101",
            "datetime - [1969-12-31T00:00:00, 1970-01-31T00:00:00, 1970-02-28T00:00:00] - - -",
        ),
        (
            "102",
            "integer - - - [9007199254740993, 9007199254740995] -",
        ),
        ("103", "float - - - - [0.1, 0.2, 0.30000000000000004]"),
        (
            "104",
            "datetime - [1899-12-31T23:59:59.999999, 2024-02-29T00:00:00] - - -",
        ),
        ("105", "integer - - - [-5, 9223372036854775807] -"),
        ("106", "float - - - - [-0.5, 1e300]"),
        (
            "107",
            "period - [2025-01-01T00:00:00, 2030-01-01T00:00:00] \
             [2030-01-01T00:00:00, 2031-01-01T00:00:00] - -",
        ),
        ("108", "time_pattern [h1-24, M1-4;WD1-5,M9-10] - - - -"),
        ("109", "label [1, 1.0] - - - -"),
        ("110", "label [ä] - - - -"),
        ("111", "label [e7, e6, e5, e4, e3, e2, e1, e0] - - - -"),
    ] {
        assert_eq!(axis(id), keys, "{id}");
    }
    let of = |id: &str| {
        let row = series.iter().find(|s| s[4] == format!("[{id}]")).unwrap();
        [&*row[3], &*row[5], &*row[6], &*row[7]].join(" ")
    };
    assert_eq!(of("101"), "float [-] [1.5, NaN, -inf] -");
    assert_eq!(
        of("102"),
        "int [-] - [9007199254740993, -9223372036854775808]"
    );
    assert_eq!(
        of("108"),
        "float [-] [NaN, 1.5] -",
        "the second position comes first"
    );
    assert_eq!(of("110"), "float [-] [1.5] -");
    let k10: Vec<String> = entries
        .iter()
        .filter(|e| e[3] == "[111]")
        .map(|e| e[5..].join(" "))
        .collect();
    assert_eq!(
        k10,
        [
            "[0] string - - -  - - -",
            "[2] duration - - - - - 14 -1",
            "[3] date_time - - - - 1969-07-20T20:17:40 - -",
            "[4] string - - - 12 - - -",
            "[5] bool - - false - - - -",
            "[6] int - 9007199254740993 - - - - -",
            "[7] float inf - - - - - -",
        ]
    );
    let four = series.iter().find(|s| s[5] == "[a, b, c, d]").unwrap();
    let written: Vec<String> = (0..16).map(|i| format!("{i}.0")).collect();
    assert_eq!(four[6], format!("[{}]", written.join(", ")));
    against_value_rows(&r, &keys);
    check_contract(&r);
}

/// Three series of 100 numbers over one axis.
fn three_series(dir: &Path) -> PathBuf {
    let db = model(dir);
    let names = ["a1", "a2", "a3"];
    let mut changes = vec![class("long", &[], None), param("long", "series")];
    changes.extend(names.map(|n| entity("long", Some(n), &[])));
    let entity: Vec<&str> = names.iter().flat_map(|n| [*n; 100]).collect();
    let hour = Int64Array::from_iter_values((0..300).map(|i| i % 100));
    let number: Vec<f64> = (0..300).map(f64::from).collect();
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("entity", texts(&entity)),
        ("hour", Arc::new(hour)),
        ("value", floats(&number)),
    ];
    save(&db, changes, vec![]);
    save(
        &db,
        vec![],
        vec![segment("long", "series", "Base", columns)],
    );
    db
}

#[test]
fn parts_hold_whole_values_and_axes_come_once() {
    let dir = tempfile::tempdir().unwrap();
    let r = open(&three_series(dir.path()));
    let keys = r.value_keys(None, Some(&["long"])).unwrap();
    let sizes = |part_size| -> (Vec<usize>, Vec<usize>) {
        let parts = r.values(&keys, part_size).unwrap();
        parts
            .map(|p| p.unwrap())
            .map(|p| (p.series.num_rows(), p.axes.num_rows()))
            .unzip()
    };
    assert_eq!(sizes(150), (vec![1, 1, 1], vec![1, 0, 0]));
    assert_eq!(sizes(200), (vec![2, 1], vec![1, 0]));
    assert_eq!(sizes(1), (vec![1, 1, 1], vec![1, 0, 0]), "never split");
    assert_eq!(sizes(u64::MAX), (vec![3], vec![1]));
    let none = r.values(&keys, 0).err().unwrap();
    assert!(matches!(none, DbError::Api(_)), "{none}");

    // Other calls between the parts, another iteration among them.
    let all = r.value_keys(None, None).unwrap();
    let whole = all_parts(&values_of(&r, &all));
    let mut parts = vec![];
    for part in r.values(&all, 2).unwrap() {
        assert_eq!(sql(&r, "SELECT 1"), [["1"]]);
        let mut other = r.values(&keys, 100).unwrap();
        assert_eq!(other.next().unwrap().unwrap().axes.num_rows(), 1);
        r.entities(Some("up"), None).unwrap();
        parts.push(part.unwrap());
    }
    assert_eq!(parts.len(), 3 + 1 + 4);
    assert_eq!(all_parts(&parts), whole);

    // A reader that was stopped gives an error for the part, not an end.
    let mut parts = r.values(&keys, 100).unwrap();
    parts.next().unwrap().unwrap();
    r.interrupt_handle().interrupt();
    for _ in 0..2 {
        let e = parts.next().unwrap().unwrap_err();
        assert!(matches!(e, DbError::Interrupted { .. }), "{e}");
    }
}

/// Values of each form for 300 entities in two alternatives, written one after
/// the other and then put in no order: whatever keys are asked for, and in
/// parts of any size, they are those of the view.
#[test]
fn any_choice_of_many_keys() {
    let dir = tempfile::tempdir().unwrap();
    let db = model(dir.path());
    let names: Vec<String> = (0..300).map(|i| format!("m{i:03}")).collect();
    let mut changes = vec![class("many", &[], None)];
    changes.extend(["one", "text", "short"].map(|p| param("many", p)));
    changes.extend(names.iter().map(|n| entity("many", Some(n), &[])));
    save(&db, changes, vec![]);
    for (a, alternative) in ["Base", "high"].into_iter().enumerate() {
        let of = |cells: usize| -> Vec<(&str, ArrayRef)> {
            let entity = names.iter().flat_map(|n| vec![n.as_str(); cells]);
            let key = (0..300).flat_map(|_| 0..cells as i64);
            vec![
                ("entity", Arc::new(StringArray::from_iter_values(entity))),
                ("key", Arc::new(Int64Array::from_iter_values(key))),
            ]
        };
        let number =
            |cells: usize| floats(&(0..300 * cells).map(|i| (i + a) as f64).collect::<Vec<_>>());
        let text = (0..900).map(|i| format!("t{}", i + a));
        let mut one = of(1);
        one[1] = ("value", number(1));
        let mut text_of = of(3);
        text_of.push(("value", Arc::new(StringArray::from_iter_values(text))));
        let mut short = of(24);
        short.push(("value", number(24)));
        let segments = [("one", one), ("text", text_of), ("short", short)]
            .map(|(parameter, columns)| segment("many", parameter, alternative, columns));
        save(&db, vec![], segments.into());
    }
    for table in ["value_scalar", "value_long"] {
        change(
            &db,
            &format!(
                "CREATE TABLE t AS FROM {table} ORDER BY hash(rowid); DROP TABLE {table};
                 ALTER TABLE t RENAME TO {table}"
            ),
        );
    }
    let r = open(&db);
    let keys = r.value_keys(None, Some(&["many"])).unwrap();
    assert_eq!(keys.num_rows(), 1800);
    // All, one alternative (the keys alternate), and one in seven.
    for (each, first) in [(1, 0), (2, 0), (2, 1), (7, 3)] {
        let mut place = 0..;
        let mut some = keys.clone();
        for batch in &mut some.batches {
            let wanted: Vec<bool> = place
                .by_ref()
                .take(batch.num_rows())
                .collect::<Vec<usize>>()
                .iter()
                .map(|i| i % each == first)
                .collect();
            *batch = filter_record_batch(batch, &wanted.into()).unwrap();
        }
        against_value_rows(&r, &some);
        let sizes = r.values(&some, 5000).unwrap();
        assert!(sizes.map(Result::unwrap).count() >= 3);
    }
}

/// Every kind side by side, with more bytes of texts than are read at once.
#[test]
fn scalars_of_every_kind_in_many_parts() {
    let dir = tempfile::tempdir().unwrap();
    let db = model(dir.path());
    let names: Vec<String> = (0..320).map(|i| format!("m{i:03}")).collect();
    let mut changes = vec![class("many", &[], None), param("many", "any")];
    changes.extend(names.iter().map(|n| entity("many", Some(n), &[])));
    save(&db, changes, vec![]);
    for alternative in ["Base", "high"] {
        let numbers: Vec<f64> = (0..320).map(|i| f64::from(i) / 4.0).collect();
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("entity", Arc::new(StringArray::from_iter_values(&names))),
            ("value", floats(&numbers)),
        ];
        save(
            &db,
            vec![],
            vec![segment("many", "any", alternative, columns)],
        );
    }
    change(
        &db,
        "CREATE TABLE t AS
           WITH k AS (SELECT *, (entity_id + alternative_id) % 8 AS k FROM value_scalar)
           SELECT * EXCLUDE (k) REPLACE (
             ['float', 'int', 'bool', 'string', 'date_time', 'duration', 'cleared', 'string'][k + 1]
               AS value_kind,
             CASE k WHEN 0 THEN v_float END AS v_float,
             CASE k WHEN 1 THEN -entity_id END AS v_int,
             CASE k WHEN 2 THEN entity_id % 3 = 0 END AS v_bool,
             CASE k WHEN 3 THEN ['', 'ä', 'text ' || entity_id][entity_id % 3 + 1]
                    WHEN 7 THEN repeat(chr((65 + entity_id % 26)::INTEGER), 500_000) END AS v_str,
             CASE k WHEN 4 THEN TIMESTAMP '1969-12-31' + INTERVAL 1 HOUR * entity_id END
               AS v_datetime,
             CASE k WHEN 5 THEN 1 - entity_id % 3 END::INTEGER AS v_dur_months,
             CASE k WHEN 5 THEN entity_id END AS v_dur_micros)
           FROM k ORDER BY hash(entity_id, alternative_id);
         DROP TABLE value_scalar; ALTER TABLE t RENAME TO value_scalar",
    );
    let r = open(&db);
    let bytes = sql(&r, "SELECT sum(strlen(v_str)) >> 20 FROM value_scalar");
    assert!(bytes[0][0].parse::<u32>().unwrap() > 32, "{bytes:?}");
    // All, and so few that the texts are found by their keys.
    for each in [1, 100] {
        let keys = format!(
            "SELECT parameter_definition_id AS parameter_id, entity_id, alternative_id
             FROM value_keys WHERE (entity_id + alternative_id) % {each} = 3"
        );
        let keys = if each == 1 {
            keys.replace("= 3", "= 0")
        } else {
            keys
        };
        let keys = r.query(&keys, &[]).unwrap();
        let kinds = against_value_rows(&r, &keys);
        assert!(each > 1 || kinds.len() >= 7, "{kinds:?}");
    }
}

#[test]
fn keys_that_cannot_be_read() {
    let dir = tempfile::tempdir().unwrap();
    let r = open(&model(dir.path()));
    let asked = |text: &str| {
        let keys = r.query(text, &[]).unwrap();
        r.values(&keys, PART_SIZE).err().map(|e| match e {
            DbError::UnknownName { kind, name } => format!("{kind:?} {name}"),
            DbError::Api(message) => message,
            e => panic!("{e}"),
        })
    };
    // `capacity` is 1, `p1` 1, `p2` 2, `high` 2.
    const SELECT: &str = "SELECT 1 AS other, 2 AS alternative_id, 1 AS parameter_id,";
    assert_eq!(asked(&format!("{SELECT} 1 AS entity_id")), None);
    for (entity, name) in [
        ("2 AS entity_id", "Key plant.p2 / capacity / high"),
        ("99::UTINYINT AS entity_id", "Key #99 / capacity / high"),
        ("NULL::BIGINT AS entity_id", "an id in the keys is null"),
        (
            "1.0::DOUBLE AS entity_id",
            "the column \"entity_id\" of the keys holds Float64, not whole numbers",
        ),
        (
            "1 AS entity",
            "the keys have no column \"entity_id\"; give rows of value_keys()",
        ),
    ] {
        assert_eq!(asked(&format!("{SELECT} {entity}")).unwrap(), name);
    }
}

#[test]
fn broken_values_are_named_and_the_rest_can_be_read() {
    let dir = tempfile::tempdir().unwrap();
    let good = three_series(dir.path());
    const OUTPUT: &str = "plant.p1 / output / Base";
    const GAPS: &str = "plant.p1 / gaps / Base";
    const LONG: [&str; 3] = [
        "long.a1 / series / Base",
        "long.a2 / series / Base",
        "long.a3 / series / Base",
    ];
    let output_axis = "(SELECT axis1_id FROM value_array WHERE len(\"values\") = 3)";
    let entity = |name: &str| format!("entity_id = (SELECT id FROM entity WHERE name = '{name}')");
    let cases: Vec<(String, Vec<&str>, &str)> = vec![
        (
            "UPDATE value_array SET \"values\" = \"values\"[:2] WHERE len(\"values\") = 3".into(),
            vec![OUTPUT],
            "length series",
        ),
        (
            "UPDATE value_array SET \"values\" = [1, NULL, 2] WHERE len(\"values\") = 3".into(),
            vec![OUTPUT],
            "no_content series",
        ),
        (
            format!(
                "UPDATE value_array SET \"values\" = \"values\"[:99] WHERE {}; \
                 UPDATE value_array SET \"values\" = \"values\" || [1.0] WHERE {}",
                entity("a1"),
                entity("a3")
            ),
            vec![LONG[0], LONG[2]],
            "length series",
        ),
        (
            format!("UPDATE axis SET kind = 'colour' WHERE id = {output_axis}"),
            vec![OUTPUT],
            "unknown_axis_kind series",
        ),
        (
            format!("UPDATE axis SET length = 2000000000 WHERE id = {output_axis}"),
            vec![OUTPUT],
            "length series",
        ),
        (
            "UPDATE axis SET p_step_int = NULL WHERE kind = 'integer'".into(),
            LONG.to_vec(),
            "axis_keys series",
        ),
        (
            "UPDATE axis SET p_start_int = 9223372036854775800 WHERE kind = 'integer'".into(),
            LONG.to_vec(),
            "axis_keys series",
        ),
        (
            "DELETE FROM axis_label WHERE label = 'winter'".into(),
            vec![OUTPUT],
            "axis_keys series",
        ),
        (
            "UPDATE axis_label SET pos = 7 WHERE label = 'winter'".into(),
            vec![OUTPUT],
            "axis_keys series",
        ),
        (
            "DELETE FROM axis_label WHERE label = 'm'".into(),
            vec![GAPS],
            "axis_keys entries",
        ),
        (
            "UPDATE value_long SET i2_pos = 2 WHERE v_float = 1".into(),
            vec![GAPS],
            "position entries",
        ),
        (
            "UPDATE value_long SET i1_pos = -1 WHERE v_float = 1".into(),
            vec![GAPS],
            "position entries",
        ),
        (
            "UPDATE value_long SET i3_pos = 1 WHERE v_float = 1".into(),
            vec![GAPS],
            "position entries",
        ),
        (
            "UPDATE value_long SET axis3_id = axis2_id, axis2_id = NULL".into(),
            vec![GAPS],
            "levels entries",
        ),
        (
            "UPDATE value_long SET value_kind = 'int' WHERE v_float = 1".into(),
            vec![GAPS],
            "no_content entries",
        ),
        (
            "UPDATE value_scalar SET v_float = NULL WHERE v_float IN (10, 5)".into(),
            vec!["plant.p1 / capacity / Base", "plant.p2 / capacity / Base"],
            "no_content scalar float",
        ),
        (
            "UPDATE value_scalar SET value_kind = 'colour' WHERE v_float = 1.5".into(),
            vec!["plant__site.p1__s1 / flow / Base"],
            "unknown_kind scalar colour",
        ),
        (
            "UPDATE value_scalar SET value_kind = 'duration', v_dur_months = 1 WHERE v_float = 1.5"
                .into(),
            vec!["plant__site.p1__s1 / flow / Base"],
            "no_content scalar duration",
        ),
        (
            "CREATE TABLE t AS FROM value_scalar; DROP TABLE value_scalar;
             ALTER TABLE t RENAME TO value_scalar;
             UPDATE value_scalar SET value_kind = NULL WHERE v_float = 1.5"
                .into(),
            vec!["plant__site.p1__s1 / flow / Base"],
            "unknown_kind scalar",
        ),
        (
            "CREATE TABLE t AS FROM value_array; DROP TABLE value_array;
             ALTER TABLE t RENAME TO value_array;
             UPDATE value_array SET axis1_id = 98 WHERE len(\"values\") = 3"
                .into(),
            vec![OUTPUT],
            "missing_axis series",
        ),
        (
            "UPDATE value_long SET value_kind = 'colour' WHERE v_float = 1".into(),
            vec![GAPS],
            "unknown_kind entries",
        ),
    ];
    for (i, (sql, bad, why)) in cases.iter().enumerate() {
        let db = dir.path().join(format!("bad{i}.duckdb"));
        std::fs::copy(&good, &db).unwrap();
        change(&db, sql);
        let r = open(&db);
        let keys = r.value_keys(None, None).unwrap();
        let total = keys.num_rows();
        // Twice: the part that failed is not passed over.
        let mut parts = r.values(&keys, PART_SIZE).unwrap();
        let mut broken = vec![];
        for _ in 0..2 {
            let error = parts.by_ref().find_map(Result::err).unwrap();
            let text = error.to_string();
            let DbError::Inconsistent { what, problems } = error else {
                panic!("{sql}: {text}")
            };
            let (names, keys) = names_and_keys(&problems);
            assert_eq!((what, &names), (What::BrokenValue, bad), "{sql}");
            assert_eq!(keys.len(), bad.len());
            for p in &problems {
                let b = p.broken.as_ref().unwrap();
                let words = [b.reason.tag(), b.form.tag()].into_iter();
                let words: Vec<&str> = words.chain(b.value_kind.as_deref()).collect();
                assert_eq!(words.join(" "), *why, "{sql}");
                assert!(text.contains(&format!("{} (", p.name)), "{text}");
            }
            broken = keys;
        }
        let without: Vec<String> = broken.iter().map(|k| format!("{k:?}")).collect();
        let keys = format!(
            "SELECT parameter_definition_id AS parameter_id, entity_id, alternative_id
             FROM value_keys WHERE (parameter_definition_id, entity_id, alternative_id)
               NOT IN ({})",
            without.join(", ")
        );
        let keys = r.query(&keys, &[]).unwrap();
        assert_eq!(keys.num_rows(), total - bad.len());
        if sql.contains("p_start_int") {
            // `value_rows` as a whole fails on a key beyond its type.
            unfolded(&r, &keys, PART_SIZE);
        } else {
            against_value_rows(&r, &keys);
        }
    }

    let db = dir.path().join("two.duckdb");
    std::fs::copy(&good, &db).unwrap();
    let r = open(&good);
    let keys = r.value_keys(None, None).unwrap();
    drop(r);
    change(
        &db,
        "INSERT INTO value_scalar (entity_id, parameter_definition_id, alternative_id,
           valid_from_commit, version, value_kind, v_float)
         SELECT entity_id, parameter_definition_id, alternative_id, 1, 1, 'float', 1.0
         FROM value_array WHERE len(\"values\") = 3",
    );
    match open(&db).values(&keys, PART_SIZE).err() {
        Some(DbError::Inconsistent { what, problems }) => {
            let (names, keys) = names_and_keys(&problems);
            assert_eq!(
                (what, &*names, keys.len()),
                (What::TwoValues, &[OUTPUT][..], 1)
            );
            assert_eq!(problems[0].broken, None);
        }
        other => panic!("{other:?}"),
    }
}

/// The cells of one value may be bound to different axes: each row says which.
/// What a small file says about the length of an axis does not decide how much
/// memory a read takes, and sizes beyond 64 bits name their value.
#[test]
fn an_axis_that_claims_a_huge_length() {
    let dir = tempfile::tempdir().unwrap();
    let good = model(dir.path());
    let axis = "INSERT INTO axis (id, kind, length, content_hash, p_start_int, p_step_int)
                VALUES (99, 'integer', 2147483647, 0, 0, 1)";
    for (bind, name, by_keys) in [
        ("UPDATE value_long SET axis1_id = 99", "gaps", false),
        ("UPDATE value_array SET axis1_id = 99", "output", false),
        (
            "UPDATE value_array SET axis1_id = 99, axis2_id = 99, axis3_id = 99",
            "output",
            true,
        ),
    ] {
        let db = dir.path().join("bad.duckdb");
        std::fs::copy(&good, &db).unwrap();
        let keys = open(&db).value_keys(None, None).unwrap();
        change(&db, &format!("{axis}; {bind}"));
        let r = open(&db);
        let broken = |e: DbError| match e {
            DbError::Inconsistent { what, problems } => {
                assert_eq!((what, problems.len()), (What::BrokenValue, 1));
                assert!(problems[0].name.contains(name), "{problems:?}");
                assert_eq!(
                    problems[0].broken.as_ref().unwrap().reason.tag(),
                    "length",
                    "{bind}"
                );
            }
            e => panic!("{bind}: {e:?}"),
        };
        assert_eq!(r.value_keys(None, None).is_err(), by_keys, "{bind}");
        if by_keys {
            broken(r.value_keys(None, None).unwrap_err());
        }
        let parts: Result<Vec<_>, _> = r.values(&keys, PART_SIZE).unwrap().collect();
        broken(parts.unwrap_err());
    }
}

#[test]
fn entries_of_one_value_on_two_axes() {
    let dir = tempfile::tempdir().unwrap();
    let db = model(dir.path());
    change(
        &db,
        "INSERT INTO axis (id, kind, length, content_hash, p_start_int, p_step_int)
           VALUES (50, 'integer', 2, 1, 7, 1);
         UPDATE value_long SET axis1_id = 50 WHERE v_float = 1;",
    );
    let r = open(&db);
    let keys = r.value_keys(None, None).unwrap();
    let [_, _, entries, axes] = all_parts(&values_of(&r, &keys));
    let found: Vec<_> = entries
        .iter()
        .map(|e| (e[3].starts_with("[50, "), &*e[5], &*e[7]))
        .collect();
    assert_eq!(
        found,
        [
            (false, "[0, 0]", "2.0"),
            (true, "[0, 1]", "1.0"),
            (false, "[1, 0]", "3.0")
        ]
    );
    assert_eq!(axes.len(), 4);
    against_value_rows(&r, &keys);
}

/// The values of `keys` as one row for each single value: the three ids, for
/// each of four levels the key (text, time, end, whole number, number), and
/// the value columns. Ordered.
fn unfolded(r: &Reader, keys: &Table, part_size: u64) -> Vec<Row> {
    let none = || "-".to_string();
    // Of each axis the columns of its keys.
    let mut axes: HashMap<i64, Vec<Row>> = HashMap::new();
    let mut out = vec![];
    for part in r.values(keys, part_size).unwrap() {
        let part = part.unwrap();
        let forms = [&part.scalars, &part.series, &part.entries];
        assert_eq!(forms.iter().filter(|t| t.num_rows() > 0).count(), 1);
        for batch in &part.axes.batches {
            for (row, id) in ids_of(batch, 0).iter().enumerate() {
                let keys = (5..10).map(|c| items(batch.column(c), row)).collect();
                assert!(axes.insert(*id, keys).is_none(), "axis {id} came twice");
            }
        }
        // The keys at a place, filled up to four levels.
        let place = |used: &[i64], at: &[usize]| -> Row {
            let mut cells = vec![];
            for (id, &at) in used.iter().zip(at) {
                let key = axes[id].iter();
                cells.extend(key.map(|k| k.get(at).cloned().unwrap_or_else(none)));
            }
            cells.resize(4 * 5, none());
            cells
        };
        for row in rows(&part.scalars) {
            out.push([&row[..3], &place(&[], &[]), &row[3..]].concat());
        }
        for batch in &part.entries.batches {
            let all = rows(&Table {
                schema: batch.schema(),
                batches: vec![batch.clone()],
            });
            for (i, row) in all.iter().enumerate() {
                let used = batch.column(3).as_list::<i32>().value(i);
                let at = items(batch.column(5), i);
                let at: Vec<usize> = at.iter().map(|a| a.parse().unwrap()).collect();
                let place = place(used.as_primitive::<Int64Type>().values(), &at);
                out.push([&row[..3], &place, &row[6..]].concat());
            }
        }
        for batch in &part.series.batches {
            for row in 0..batch.num_rows() {
                let ids = [0, 1, 2].map(|c| ids_of(batch, c)[row].to_string());
                let used = batch.column(4).as_list::<i32>().value(row);
                let used = used.as_primitive::<Int64Type>().values();
                let lengths: Vec<usize> = used
                    .iter()
                    .map(|id| axes[id].iter().map(Vec::len).max().unwrap())
                    .collect();
                let whole = batch.column(6).is_null(row);
                let numbers = items(batch.column(if whole { 7 } else { 6 }), row);
                assert_eq!(numbers.len(), lengths.iter().product::<usize>());
                for (i, number) in numbers.into_iter().enumerate() {
                    // The last level is the fastest.
                    let mut rest = i;
                    let mut at = vec![0; lengths.len()];
                    for level in (0..lengths.len()).rev() {
                        at[level] = rest % lengths[level];
                        rest /= lengths[level];
                    }
                    let mut value = vec![none(); 8];
                    value[0] = if whole { "int" } else { "float" }.into();
                    value[if whole { 2 } else { 1 }] = number;
                    out.push([&ids[..], &place(used, &at), &value].concat());
                }
            }
        }
    }
    out.sort();
    out
}

fn ids_of(batch: &RecordBatch, column: usize) -> &[i64] {
    batch.column(column).as_primitive::<Int64Type>().values()
}

/// The items of a list as texts; none of a null one.
fn items(lists: &ArrayRef, row: usize) -> Vec<String> {
    if lists.is_null(row) {
        return vec![];
    }
    let list = lists.as_list::<i32>().value(row);
    let options = FormatOptions::default().with_null("-");
    let text = ArrayFormatter::try_new(&list, &options).unwrap();
    (0..list.len()).map(|i| text.value(i).to_string()).collect()
}

/// The columns of [`unfolded`] after the ids, from `value_rows` or
/// `resolved_value_rows`.
fn unfolded_sql() -> String {
    let level = |n| format!("idx{n}_text, idx{n}_ts, idx{n}_end_ts, idx{n}_num, idx{n}_coord");
    format!("{}, {VALUE}", [1, 2, 3, 4].map(level).join(", "))
}

/// The values of `keys`, in parts of several sizes, against `value_rows`, and
/// their axes against `axis_position`. Returns the kinds of both.
fn against_value_rows(r: &Reader, keys: &Table) -> BTreeSet<String> {
    let [scalars, series, entries, mut axes] = all_parts(&values_of(r, keys));
    let values = [(scalars, 3), (series, 3), (entries, 6)];
    let of_column = |(t, c): &(Vec<Row>, usize)| t.iter().map(|row| row[*c].clone()).collect();
    let mut kinds: BTreeSet<String> = values.iter().flat_map::<Vec<_>, _>(of_column).collect();
    kinds.extend(axes.iter().map(|a| format!("{} keys", a[1])));
    axes.sort();
    let list =
        |key| format!("CASE WHEN count({key}) > 0 THEN list({key} ORDER BY ordinal, pos) END");
    let mut expected = sql(
        r,
        &format!(
            "SELECT axis_id, any_value(p.kind), any_value(timezone), any_value(calendar),
               any_value(crs), {} FROM axis_position p JOIN axis x ON x.id = axis_id GROUP BY axis_id",
            ["label", "ts", "end_ts", "num", "coord"]
                .map(list)
                .join(", ")
        ),
    );
    expected.retain(|e| axes.iter().any(|a| a[0] == e[0]));
    expected.sort();
    assert_eq!(axes, expected, "{}", r.path().display());

    let of: BTreeSet<Row> = rows(keys).iter().map(|k| k[..3].to_vec()).collect();
    let mut expected = sql(
        r,
        &format!(
            "SELECT parameter_definition_id, entity_id, alternative_id, {} FROM value_rows",
            unfolded_sql()
        ),
    );
    expected.retain(|row| of.contains(&row[..3]));
    expected.sort();
    for part_size in [PART_SIZE, 7] {
        let found = unfolded(r, keys, part_size);
        let wrong = found.iter().zip(&expected).find(|(a, b)| a != b);
        assert_eq!(wrong, None, "{}", r.path().display());
        assert_eq!(found.len(), expected.len(), "{}", r.path().display());
    }
    kinds
}

/// The values that win in a scenario, against `resolved_value_rows`.
fn winners_against_the_views(r: &Reader, scenario: &str, quoted: &str) {
    let keys = r.value_keys(Some(scenario), None).unwrap();
    let batches = keys.batches.iter().map(|batch| {
        let wins = batch.column(6).as_boolean();
        filter_record_batch(batch, wins).unwrap()
    });
    let wins = Table {
        batches: batches.collect(),
        ..keys
    };
    let mut expected = sql(
        r,
        &format!(
            "SELECT p.id, e.id, a.id, {}
             FROM resolved_value_rows({quoted}) v
             JOIN entity_class_current c ON c.name = v.entity_class
             JOIN parameter_definition_current p
               ON p.name = v.parameter AND p.entity_class_id = c.id
             JOIN entity_current e ON e.name = v.entity AND e.entity_class_id = c.id
             JOIN alternative_current a ON a.name = v.alternative",
            unfolded_sql()
        ),
    );
    expected.sort();
    let mut found = unfolded(r, &wins, PART_SIZE);
    // The view leaves out the values that the scenario clears.
    found.retain(|row| row[23] != "cleared");
    assert!(found == expected, "{}: {scenario}", r.path().display());
}

// --- content that no nodal-db write leaves -------------------------------------

/// A table made anew by another program may have other types of columns, which
/// no function can read.
#[test]
fn other_types_of_columns_are_named_at_the_opening() {
    let dir = tempfile::tempdir().unwrap();
    let good = model(dir.path());
    for (table, change_of, wrong) in [
        (
            "value_scalar",
            "REPLACE (parameter_definition_id::INTEGER AS parameter_definition_id)",
            "value_scalar.parameter_definition_id (INTEGER, not BIGINT)",
        ),
        (
            "value_array",
            "REPLACE (\"values\"::FLOAT[] AS \"values\")",
            "value_array.values (FLOAT[], not DOUBLE[])",
        ),
        (
            "value_long",
            "REPLACE (i1_pos::BIGINT AS i1_pos)",
            "value_long.i1_pos (BIGINT, not INTEGER)",
        ),
        (
            "value_long",
            "EXCLUDE (v_str)",
            "value_long.v_str (missing)",
        ),
    ] {
        let db = dir.path().join("bad.duckdb");
        std::fs::copy(&good, &db).unwrap();
        change(
            &db,
            &format!(
                "CREATE TABLE t AS SELECT * {change_of} FROM {table}; DROP TABLE {table};
                 ALTER TABLE t RENAME TO {table}"
            ),
        );
        match Reader::open(&db, ReaderOptions::default()).err().unwrap() {
            DbError::Inconsistent { what, problems } => {
                assert_eq!(what, What::ColumnTypes);
                assert_eq!(names_and_keys(&problems).0, [wrong]);
                assert_eq!(problems[0].kind.tag(), "column");
            }
            e => panic!("{table}: {e:?}"),
        }
    }
}

#[test]
fn inconsistent_content_is_named() {
    let dir = tempfile::tempdir().unwrap();
    let good = model(dir.path());
    type Call = fn(&Reader) -> Result<(), DbError>;
    let structure: Call = |r| r.structure().map(drop);
    let entities: Call = |r| r.entities(None, None).map(drop);
    let entities_up: Call = |r| r.entities(Some("up"), None).map(drop);
    let activity: Call = |r| r.activity().map(drop);
    let keys: Call = |r| r.value_keys(None, None).map(drop);
    let keys_up: Call = |r| r.value_keys(Some("up"), None).map(drop);
    const TWO_VALUES: &str = "INSERT INTO value_scalar (entity_id, parameter_definition_id,
        alternative_id, valid_from_commit, version, value_kind, v_float)
        SELECT entity_id, parameter_definition_id, alternative_id, 1, 1, 'float', 1.0
        FROM value_array";
    const SAME_ENTITY: &str = "DROP INDEX one_current_entity; DROP INDEX uq_entity_name;
        INSERT INTO entity (id, entity_class_id, name, valid_from_commit)
        SELECT id, entity_class_id, name, valid_from_commit FROM entity WHERE name = 'p1'";
    const SAME_ELEMENTS: &str = "INSERT INTO entity (id, entity_class_id, name, valid_from_commit)
        SELECT 99, entity_class_id, 'copy', 1 FROM entity WHERE name = 'p1__s1';
        INSERT INTO entity_element (entity_id, position, element_entity_id, valid_from_commit)
        SELECT 99, position, element_entity_id, 1 FROM entity_element";
    let no_high = "DELETE FROM alternative WHERE name = 'high'";
    let no_site = "DELETE FROM entity_class WHERE name = 'site'";
    // The change, the calls that find it, and what, names and number of keys.
    type Case<'a> = (&'a str, &'a [Call], What, &'a [&'a str], usize);
    let cases: &[Case] = &[
        (
            no_high,
            &[structure, entities_up, keys_up],
            What::MissingAlternative,
            &["up / #2"],
            0,
        ),
        (
            no_high,
            &[keys],
            What::MissingOwner,
            &["plant.p1 / capacity / #2", "plant.p1 / note / #2"],
            2,
        ),
        (
            no_high,
            &[activity],
            What::MissingOwner,
            &["plant.p2 / #2"],
            0,
        ),
        (
            no_site,
            &[structure],
            What::MissingClass,
            &["plant__site / #2"],
            0,
        ),
        (no_site, &[entities], What::MissingClass, &["#2.s1"], 0),
        (
            "UPDATE parameter_definition SET entity_class_id = 9 WHERE name = 'flow'",
            &[structure],
            What::MissingClass,
            &["#9.flow"],
            0,
        ),
        (
            "UPDATE parameter_definition SET parameter_value_list_id = 7 WHERE name = 'note'",
            &[structure],
            What::MissingValueList,
            &["plant.note / #7"],
            0,
        ),
        (
            "DELETE FROM entity_element WHERE position = 2",
            &[entities, entities_up],
            What::Elements,
            &["plant__site.p1__s1"],
            0,
        ),
        (
            "UPDATE entity_element SET element_entity_id = 2 WHERE position = 2",
            &[entities],
            What::Elements,
            &["plant__site.p1__s1"],
            0,
        ),
        (
            SAME_ENTITY,
            &[entities, entities_up],
            What::DuplicateEntity,
            &["plant.p1"],
            0,
        ),
        (
            SAME_ENTITY,
            &[keys, keys_up],
            What::DuplicateEntity,
            &["plant.p1"],
            0,
        ),
        (
            SAME_ELEMENTS,
            &[entities],
            What::DuplicateEntity,
            &["plant__site.p1__s1", "plant__site.copy"],
            0,
        ),
        (
            "DELETE FROM entity WHERE name = 'p2'",
            &[keys, keys_up],
            What::MissingOwner,
            &["#2 / capacity / Base"],
            1,
        ),
        (
            "UPDATE value_scalar SET entity_id = 3 WHERE v_float = 5",
            &[keys],
            What::MissingOwner,
            &["site.s1 / capacity / Base"],
            1,
        ),
        (
            TWO_VALUES,
            &[keys, keys_up],
            What::TwoValues,
            &["plant.p1 / output / Base"],
            1,
        ),
    ];
    for (i, (change, calls, what, names, n_keys)) in cases.iter().enumerate() {
        let db = dir.path().join(format!("bad{i}.duckdb"));
        std::fs::copy(&good, &db).unwrap();
        Connection::open(&db)
            .unwrap()
            .execute_batch(change)
            .unwrap();
        let r = open(&db);
        for call in *calls {
            match call(&r) {
                Err(DbError::Inconsistent { what: w, problems }) => {
                    let (n, keys) = names_and_keys(&problems);
                    assert_eq!(
                        (w, n, keys.len()),
                        (*what, names.to_vec(), *n_keys),
                        "{change}"
                    );
                }
                other => panic!("{change}: {other:?}"),
            }
        }
        assert_eq!(sql(&r, "SELECT 1"), [["1"]], "the reader stays open");
    }
}

/// The facts of a problem, without its name: `kind field=value … missing what=id`.
fn facts(p: &Problem) -> String {
    let mut out = p.kind.tag().to_string();
    for (field, value) in [
        ("class", &p.class),
        ("set", &p.class_set),
        ("parameter", &p.parameter),
        ("entity", &p.entity),
        ("alternative", &p.alternative),
        ("scenario", &p.scenario),
        ("position", &p.position.map(|i| i.to_string())),
        ("key", &p.key.map(|k| format!("{k:?}"))),
    ] {
        if let Some(value) = value {
            out += &format!(" {field}={value}");
        }
    }
    for (kind, id) in &p.missing {
        out += &format!(" missing {}={id}", kind.tag());
    }
    out
}

/// Nobody has to take a name apart to know what is missing where.
#[test]
fn an_inconsistency_gives_its_facts() {
    let dir = tempfile::tempdir().unwrap();
    let good = model(dir.path());
    type Call = fn(&Reader) -> Result<(), DbError>;
    let structure: Call = |r| r.structure().map(drop);
    let entities: Call = |r| r.entities(None, None).map(drop);
    let activity: Call = |r| r.activity().map(drop);
    let keys: Call = |r| r.value_keys(None, None).map(drop);
    let keys_up: Call = |r| r.value_keys(Some("up"), None).map(drop);
    let no_site = "DELETE FROM entity_class WHERE name = 'site'";
    let no_high = "DELETE FROM alternative WHERE name = 'high'";
    let no_p2 = "DELETE FROM entity WHERE name = 'p2'";
    // The classes are plant 1, site 2, plant__site 3; the entities p1 1, p2 2,
    // s1 3; the parameters capacity 1, note 2 and flow 5; `high` is 2.
    let cases: &[(&str, Call, &str, &[&str])] = &[
        (
            "UPDATE parameter_definition SET entity_class_id = 9 WHERE name = 'flow'",
            structure,
            "missing_class",
            &["parameter parameter=flow missing class=9"],
        ),
        (
            no_site,
            structure,
            "missing_class",
            &["dimension class=plant__site position=2 missing class=2"],
        ),
        (
            "UPDATE entity_class_dimension
             SET dimension_class_id = NULL, dimension_class_set_id = 2 WHERE position = 1",
            structure,
            "missing_class",
            &["dimension class=plant__site position=1 missing class_set=2"],
        ),
        (
            "INSERT INTO class_set (id, name, valid_from_commit) VALUES (7, 'things', 1);
             INSERT INTO class_set_member (class_set_id, member_class_id, valid_from_commit)
             VALUES (7, 1, 1), (7, 8, 1)",
            structure,
            "missing_class",
            &["class_set set=things missing class=8"],
        ),
        (
            no_site,
            entities,
            "missing_class",
            &["entity entity=s1 missing class=2"],
        ),
        (
            "UPDATE parameter_definition SET parameter_value_list_id = 7 WHERE name = 'note';
             INSERT INTO list_value (parameter_value_list_id, ordinal, value_kind, v_str,
               valid_from_commit) VALUES (8, 1, 'string', 'a', 1), (8, 2, 'string', 'b', 1)",
            structure,
            "missing_value_list",
            &[
                "parameter class=plant parameter=note missing value_list=7",
                "list_member missing value_list=8",
            ],
        ),
        (
            no_high,
            structure,
            "missing_alternative",
            &["scenario scenario=up missing alternative=2"],
        ),
        (
            no_high,
            keys_up,
            "missing_alternative",
            &["scenario scenario=up missing alternative=2"],
        ),
        (
            "INSERT INTO definition_value_scalar (parameter_definition_id, slot,
               valid_from_commit, version, value_kind, v_float)
             VALUES (9, 'default_value', 1, 1, 'float', 1);
             INSERT INTO parameter_type (parameter_definition_id, value_kind, rank,
               valid_from_commit) VALUES (9, 'float', 0, 1), (9, 'float', 1, 1)",
            structure,
            "missing_owner",
            &["default missing parameter=9", "type missing parameter=9"],
        ),
        (
            "DROP INDEX one_current_def_scalar;
             INSERT INTO definition_value_scalar (parameter_definition_id, slot,
               valid_from_commit, version, value_kind, v_float)
             VALUES (5, 'default_value', 1, 1, 'float', 1), (5, 'default_value', 1, 1, 'float', 2)",
            structure,
            "two_values",
            &["default class=plant__site parameter=flow"],
        ),
        (
            no_high,
            activity,
            "missing_owner",
            &["activity class=plant entity=p2 missing alternative=2"],
        ),
        (
            no_p2,
            activity,
            "missing_owner",
            &["activity alternative=high missing entity=2"],
        ),
        (
            no_p2,
            keys,
            "missing_owner",
            &["value class=plant parameter=capacity alternative=Base key=(1, 2, 1) missing entity=2"],
        ),
        (
            // An entity of another class than the parameter's.
            "UPDATE value_scalar SET entity_id = 3 WHERE v_float = 5",
            keys,
            "missing_owner",
            &["value class=plant parameter=capacity entity=s1 alternative=Base key=(1, 3, 1) \
               missing entity=3"],
        ),
        (
            "DELETE FROM parameter_definition WHERE name = 'flow'",
            keys,
            "missing_owner",
            &["value class=plant__site entity=p1__s1 alternative=Base key=(5, 4, 1) \
               missing parameter=5"],
        ),
        (
            "DELETE FROM entity_element WHERE position = 2",
            entities,
            "elements",
            &["entity class=plant__site entity=p1__s1"],
        ),
    ];
    for (i, (change, call, what, expected)) in cases.iter().enumerate() {
        let db = dir.path().join(format!("bad{i}.duckdb"));
        std::fs::copy(&good, &db).unwrap();
        Connection::open(&db)
            .unwrap()
            .execute_batch(change)
            .unwrap();
        match call(&open(&db)) {
            Err(DbError::Inconsistent { what: w, problems }) => {
                let found: Vec<String> = problems.iter().map(facts).collect();
                assert_eq!(
                    (w.tag(), found),
                    (*what, expected.iter().map(|e| e.to_string()).collect()),
                    "{change}"
                );
            }
            other => panic!("{change}: {other:?}"),
        }
    }
}

// --- against the read surface --------------------------------------------------

const VALUE: &str = "value_kind, v_float, v_int, v_bool, v_str, v_datetime, v_dur_months, \
                     v_dur_micros";

/// Every function against the views of the same file, for the scenarios at the
/// places that `chosen` takes, and for none. Returns what the model has: forms of values, sources of activity, winning forms.
fn check_against_views(db: &Path, chosen: impl Fn(usize) -> bool) -> BTreeSet<String> {
    let r = open(db);
    let mut seen = BTreeSet::new();
    let s = r.structure().unwrap();
    let same = |table: &Table, text: &str| {
        assert_eq!(rows(table), sql(&r, text), "{}: {text}", db.display());
    };
    same(
        &s.classes,
        "SELECT id, name, description, active_by_default, role, display_order,
           (SELECT coalesce(list(coalesce(k.name, s.name) ORDER BY d.position), [])
            FROM entity_class_dimension_current d
            LEFT JOIN entity_class_current k ON k.id = d.dimension_class_id
            LEFT JOIN class_set_current s ON s.id = d.dimension_class_set_id
            WHERE d.entity_class_id = c.id),
           (SELECT coalesce(list(dimension_class_id IS NULL ORDER BY position), [])
            FROM entity_class_dimension_current WHERE entity_class_id = c.id)
         FROM entity_class_current c ORDER BY id",
    );
    same(
        &s.class_sets,
        "SELECT id, name, description, (SELECT coalesce(list(member_class_id ORDER BY 1), [])
           FROM class_set_member_current WHERE class_set_id = s.id)
         FROM class_set_current s ORDER BY id",
    );
    same(
        &s.parameters,
        &format!(
            "SELECT p.id, p.entity_class_id, p.name, p.description, p.parameter_value_list_id,
               (SELECT name FROM units_of_measure_current WHERE id = p.unit_id), p.required,
               p.display_order, {VALUE}
             FROM parameter_definition_current p
             LEFT JOIN parameter_default_rows d ON d.parameter_definition_id = p.id ORDER BY p.id"
        ),
    );
    same(
        &s.types,
        "SELECT parameter_definition_id, value_kind, rank,
           (SELECT coalesce(list(dimension_name ORDER BY position), [])
            FROM parameter_type_dimension_current WHERE parameter_type_id = t.id),
           (SELECT coalesce(list(kind ORDER BY position), [])
            FROM parameter_type_dimension_current WHERE parameter_type_id = t.id)
         FROM parameter_type_current t ORDER BY 1, t.rank, t.value_kind, t.id",
    );
    for (table, columns, view, order) in [
        (
            &s.value_lists,
            "id, name, description",
            "parameter_value_list_current",
            "id",
        ),
        (
            &s.alternatives,
            "id, name, description",
            "alternative_current",
            "id",
        ),
        (
            &s.metadata,
            "id, name, value",
            "metadata_pair_current",
            "id",
        ),
        (
            &s.list_members,
            &*format!("parameter_value_list_id, ordinal, description, {VALUE}"),
            "list_value_current",
            "parameter_value_list_id, ordinal",
        ),
    ] {
        same(
            table,
            &format!("SELECT {columns} FROM {view} ORDER BY {order}"),
        );
    }
    same(
        &s.scenarios,
        "SELECT id, name, description, (SELECT coalesce(list(alternative_id ORDER BY rank), [])
           FROM scenario_alternative_current WHERE scenario_id = s.id)
         FROM scenario_current s ORDER BY id",
    );
    same(
        &r.activity().unwrap(),
        "SELECT entity_id, alternative_id, active FROM entity_alternative_current ORDER BY 1, 2",
    );

    let classes = column(&s.classes, "name");
    let mut scenarios: Vec<Option<String>> = vec![None];
    let names = column(&s.scenarios, "name").into_iter().enumerate();
    scenarios.extend(
        names
            .filter(|(i, _)| chosen(*i))
            .map(|(_, name)| Some(name)),
    );
    for name in &scenarios {
        // A caller may spell a name in other letters and another Unicode form.
        let asked = name.as_ref().map(|n| {
            use unicode_normalization::UnicodeNormalization;
            nodal_db_core::types::fold(n).nfd().collect::<String>()
        });
        let asked = asked.as_deref();
        let quoted = match name {
            None => "NULL".to_string(),
            Some(n) => format!("'{}'", n.replace('\'', "''")),
        };
        let entities = r.entities(asked, None).unwrap();
        let expected = sql(
            &r,
            &format!(
                "SELECT b.entity_id, c.id, b.entity, e.description,
                   (SELECT coalesce(list(element_entity_id ORDER BY position), [])
                    FROM entity_element_current WHERE entity_id = b.entity_id),
                   b.element_names,
                   (SELECT coalesce(list(k.entity_class_id ORDER BY l.position), [])
                    FROM entity_element_current l
                    JOIN entity_current k ON k.id = l.element_entity_id
                    WHERE l.entity_id = b.entity_id),
                   a.active, a.active_source
                 FROM entity_byname b
                 JOIN entity_details e USING (entity_id)
                 JOIN entity_class_current c ON c.name = b.class
                 LEFT JOIN entity_activation_in({quoted}) a USING (entity_id)
                 ORDER BY 1"
            ),
        );
        assert_eq!(rows(&entities), expected, "{}: {name:?}", db.display());
        seen.extend(column(&entities, "active_source"));

        let keys = r.value_keys(asked, None).unwrap();
        let expected = sql(
            &r,
            &format!(
                "WITH s AS (SELECT id FROM scenario_current WHERE name = {quoted}),
                 n AS (SELECT parameter_definition_id p, entity_id e, alternative_id a, count(*) n
                       FROM value_cells GROUP BY ALL),
                 k AS (SELECT DISTINCT * FROM value_keys)
                 SELECT k.parameter_definition_id, k.entity_id, k.alternative_id,
                   CASE WHEN k.cleared THEN 'cleared' WHEN k.tier = 'array' THEN 'series'
                        WHEN k.tier = 'long' THEN 'entries' ELSE 'scalar' END,
                   CASE WHEN k.cleared THEN 0 ELSE n.n END,
                   (SELECT count(*) FROM scenario_alternative_current y
                    WHERE y.scenario_id = x.scenario_id AND y.rank <= x.rank)
                     + CASE WHEN x.rank IS NULL THEN NULL ELSE 0 END,
                   CASE WHEN {quoted} IS NOT NULL THEN w.rank IS NOT NULL AND c.active END
                 FROM k
                 LEFT JOIN n ON n.p = k.parameter_definition_id AND n.e = k.entity_id
                            AND n.a = k.alternative_id
                 LEFT JOIN scenario_alternative_current x
                        ON x.alternative_id = k.alternative_id
                       AND x.scenario_id = (SELECT id FROM s)
                 LEFT JOIN scenario_value_resolved w
                        ON w.parameter_definition_id = k.parameter_definition_id
                       AND w.entity_id = k.entity_id AND w.alternative_id = k.alternative_id
                       AND w.scenario_id = (SELECT id FROM s)
                 LEFT JOIN entity_activation_in({quoted}) c ON c.entity_id = k.entity_id
                 ORDER BY 1, 2, 3"
            ),
        );
        assert_eq!(rows(&keys), expected, "{}: {name:?}", db.display());
        for (form, wins) in column(&keys, "form").iter().zip(column(&keys, "wins")) {
            seen.insert(form.clone());
            if wins == "true" {
                seen.insert(format!("{form} wins"));
            }
        }
        // A choice of classes is a choice of rows.
        let chosen: Vec<&str> = classes.iter().step_by(2).map(|c| &**c).collect();
        let class_id = column(&s.classes, "id");
        let chosen_ids: Vec<&String> = class_id.iter().step_by(2).collect();
        let some: Vec<_> = rows(&entities)
            .into_iter()
            .filter(|e| chosen_ids.contains(&&e[1]))
            .collect();
        assert_eq!(rows(&r.entities(asked, Some(&chosen)).unwrap()), some);
        let owners: BTreeSet<&String> = some.iter().map(|e| &e[0]).collect();
        let some: Vec<_> = rows(&keys)
            .into_iter()
            .filter(|k| owners.contains(&k[1]))
            .collect();
        assert_eq!(rows(&r.value_keys(asked, Some(&chosen)).unwrap()), some);
        match asked {
            None => seen.extend(against_value_rows(&r, &keys)),
            Some(name) => winners_against_the_views(&r, name, &quoted),
        }
    }
    check_contract(&r);
    seen
}

#[test]
fn the_small_model_against_the_views() {
    let dir = tempfile::tempdir().unwrap();
    check_against_views(&model(dir.path()), |_| true);
}

/// Files of a person's own, named in `NODAL_DB_EXAMPLES` (paths separated as
/// in `PATH`): nodal-db keeps no database files.
#[test]
fn example_files_against_the_views() {
    let Some(files) = std::env::var_os("NODAL_DB_EXAMPLES") else {
        eprintln!("SKIPPED: NODAL_DB_EXAMPLES names no files");
        return;
    };
    for file in std::env::split_paths(&files) {
        let seen = check_against_views(&file, |i| i < 8);
        eprintln!("{}: {seen:?}", file.display());
    }
}

// --- the contract --------------------------------------------------------------

fn type_name(t: &DataType) -> String {
    use duckdb::arrow::datatypes::TimeUnit;
    match t {
        DataType::Int64 => "int64".into(),
        DataType::Int32 => "int32".into(),
        DataType::Float64 => "double".into(),
        DataType::Boolean => "bool".into(),
        DataType::Utf8 => "string".into(),
        DataType::Timestamp(TimeUnit::Microsecond, None) => "timestamp[us]".into(),
        DataType::List(f) => format!("list<{}>", type_name(f.data_type())),
        other => panic!("{other} is no type of the contract"),
    }
}

/// The tables have the columns of `model_read_contract.tsv`, and a null only
/// where it says so.
fn check_contract(r: &Reader) {
    let s = r.structure().unwrap();
    let mut tables: Vec<(&str, &str, &Table)> = s
        .tables()
        .into_iter()
        .map(|(name, t)| ("structure", name, t))
        .collect();
    let (e, a, k) = (
        r.entities(None, None).unwrap(),
        r.activity().unwrap(),
        r.value_keys(None, None).unwrap(),
    );
    tables.extend([
        ("entities", "-", &e),
        ("activity", "-", &a),
        ("value_keys", "-", &k),
    ]);
    let parts = values_of(r, &k);
    for (i, name) in ["scalars", "series", "entries", "axes"].iter().enumerate() {
        // The table of every part, with rows or without.
        let of_part = parts.iter().map(|p| p.tables()[i]);
        tables.extend(of_part.map(|(n, t)| {
            assert_eq!(n, *name);
            ("values", n, t)
        }));
    }
    let mut found = vec![];
    for (function, name, table) in tables {
        for (i, field) in table.schema.fields().iter().enumerate() {
            found.push([
                function.to_string(),
                name.to_string(),
                (i + 1).to_string(),
                field.name().clone(),
                type_name(field.data_type()),
            ]);
            let nulls: usize = table.batches.iter().map(|b| b.column(i).null_count()).sum();
            let line = found.last().unwrap().join("\t");
            assert!(
                nulls == 0 || CONTRACT.contains(&format!("{line}\tyes\n")),
                "{line}: {nulls} nulls"
            );
            for batch in &table.batches {
                assert_eq!(batch.column(i).data_type(), field.data_type());
            }
        }
    }
    let mut seen = BTreeSet::new();
    found.retain(|line| seen.insert(line.clone()));
    let written: Vec<[String; 5]> = CONTRACT
        .lines()
        .filter(|l| !l.starts_with('#') && !(parts.is_empty() && l.starts_with("values\t")))
        .skip(1)
        .map(|l| {
            let cells: Vec<&str> = l.split('\t').collect();
            assert!(cells.len() == 6 && ["yes", "no"].contains(&cells[5]), "{l}");
            std::array::from_fn(|i| cells[i].to_string())
        })
        .collect();
    assert_eq!(found, written);
}

const CONTRACT: &str = include_str!("../model_read_contract.tsv");

#[test]
fn an_empty_model_has_the_same_columns() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("empty.duckdb");
    init_schema_with_default(&db, None).unwrap();
    check_against_views(&db, |_| true);
    let r = open(&db);
    assert_eq!(r.value_keys(None, None).unwrap().num_rows(), 0);
    assert_eq!(r.structure().unwrap().classes.num_rows(), 0);
}

// --- generated models ------------------------------------------------------------

/// splitmix64: the same models on every machine.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    /// 0 to `n` - 1.
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }
    fn pick<'a, T>(&mut self, from: &'a [T]) -> &'a T {
        &from[self.below(from.len())]
    }
    /// Some of `from`, in a random order.
    fn some<T: Clone>(&mut self, from: &[T]) -> Vec<T> {
        let mut left = from.to_vec();
        let n = self.below(from.len() + 1);
        (0..n)
            .map(|_| left.swap_remove(self.below(left.len())))
            .collect()
    }
}

/// Words with letters that have two Unicode forms, or a case of their own.
const WORDS: &[&str] = &[
    "käyttö", "Ünit", "Łódź", "ÉTÉ", "σας", "水力", "o'hara", "x y", "Plain",
];

/// Texts that look like numbers among them, and whole numbers beyond 2^53.
const TEXTS: &[&str] = &["käyttö", "水力", "", "1", "1.0", "true", "NaN", "a, b]"];
const WHOLE_NUMBERS: &[i64] = &[0, 1, -7, 9_007_199_254_740_993, i64::MAX, i64::MIN];
const NUMBERS: &[f64] = &[
    0.25,
    -1.5,
    3.0,
    1e300,
    5e-324,
    f64::NAN,
    f64::INFINITY,
    f64::NEG_INFINITY,
];

const PARAMETERS: [&str; 2] = ["free", "Määrä"];

/// The kinds of the one to four levels that an indexed value of a parameter
/// has (it may have a scalar too).
fn levels(seed: u64, class: usize, parameter: &str) -> Vec<&'static str> {
    let g = &mut Random(seed * 1000 + (class * 10 + parameter.len()) as u64);
    (0..1 + g.below(4))
        .map(|_| *g.pick(&["label", "integer"]))
        .collect()
}

/// A random structure: units, value lists, a class set, plain classes, and
/// classes with one to three dimensions in the roles that links and groups
/// take.
fn random_template(g: &mut Random, seed: u64) -> (String, Vec<(String, Vec<String>)>) {
    let word = |g: &mut Random, i: usize| format!("{} {i}", g.pick(WORDS));
    let mut classes: Vec<(String, Vec<String>)> = vec![];
    let mut text = String::from(
        "template: {name: t, version: \"1\"}\nunits: [{name: MW}]\nvalue_lists:\n\
         - {name: answers, description: Ääni, members: [{value: \"yes\"}, {value: \"no\", description: ei}]}\n\
         - {name: numbers, members: [{value: 1}, {value: 2.5}, {value: true}]}\n",
    );
    for i in 0..2 + g.below(2) {
        classes.push((word(g, i), vec![]));
    }
    let members = [classes[0].0.clone(), classes[1].0.clone()];
    text += &format!("class_sets: [{{name: any, members: [{members:?}]}}]\nclasses:\n")
        .replace("[[", "[")
        .replace("]]", "]");
    let plain = classes.len();
    let mut roles = vec![""; plain];
    roles[plain - 1] = *g.pick(&["", "group"]);
    for role in ["", "", "requires", "excludes", "membership_param"] {
        if g.one_in(3) || (role == "membership_param" && roles[plain - 1] != "group") {
            continue;
        }
        let dims = match role {
            "membership_param" => vec![classes[plain - 1].0.clone(), classes[0].0.clone()],
            "" => (0..1 + g.below(3))
                .map(|_| {
                    let n = classes.len();
                    if g.one_in(4) {
                        "any".to_string()
                    } else {
                        classes[g.below(n)].0.clone()
                    }
                })
                .collect(),
            _ => vec![classes[0].0.clone(), classes[0].0.clone()],
        };
        let name = word(g, classes.len());
        classes.push((name, dims));
        roles.push(role);
    }
    for (i, (name, dims)) in classes.iter().enumerate() {
        text += &format!("- name: {name:?}\n");
        if !dims.is_empty() {
            let dims: Vec<String> = dims
                .iter()
                .map(|d| match &**d {
                    "any" => "{class_set: any}".into(),
                    d => format!("{d:?}"),
                })
                .collect();
            text += &format!("  dimensions: [{}]\n", dims.join(", "));
        }
        if !roles[i].is_empty() {
            text += &format!("  role: {}\n", roles[i]);
        }
        if g.one_in(4) {
            text += "  active_by_default: false\n";
        }
        text += "  parameters:\n";
        for parameter in PARAMETERS {
            let dims: Vec<String> = levels(seed, i, parameter)
                .iter()
                .enumerate()
                .map(|(l, kind)| format!("{{name: level{l}, kind: {kind}}}"))
                .collect();
            text += &format!(
                "  - {{name: {parameter}, unit: MW, types: [{{kind: float}}, {{kind: int}}, \
                 {{kind: bool}}, {{kind: string}}, {{kind: date_time}}, \
                 {{kind: indexed, dims: [{}]}}]}}\n",
                dims.join(", ")
            );
        }
        if g.one_in(2) {
            text +=
                "  - {name: choice, value_list: answers, default: {kind: string, value: \"no\"}}\n";
        }
        if g.one_in(2) {
            text += "  - {name: typed, required: true, display_order: 3, description: d, types: \
                     [{kind: float}, {kind: indexed, dims: [{name: t, kind: integer}]}], \
                     default: {kind: float, value: 1.5}}\n";
        }
    }
    (text, classes)
}

/// The values of one parameter in one alternative: one kind, zero to four
/// levels of label or whole-number keys, with or without gaps.
fn random_batch(g: &mut Random, kinds: &[&str], entities: &[String]) -> RecordBatch {
    let levels = if g.one_in(3) { 0 } else { kinds.len() };
    let gaps = g.one_in(3);
    let mut cells: Vec<(String, Vec<usize>)> = vec![];
    for e in entities {
        let lengths: Vec<usize> = (0..levels).map(|_| 1 + g.below(3)).collect();
        let n: usize = lengths.iter().product();
        for i in 0..n {
            if i > 0 && gaps && g.one_in(3) {
                continue;
            }
            let mut rest = i;
            let key = lengths
                .iter()
                .map(|l| {
                    let k = rest % l;
                    rest /= l;
                    k
                })
                .collect();
            cells.push((e.clone(), key));
        }
    }
    let names: Vec<&str> = cells.iter().map(|c| &*c.0).collect();
    let mut columns: Vec<(String, ArrayRef)> = vec![("entity".into(), texts(&names))];
    for (level, kind) in kinds.iter().enumerate().take(levels) {
        let keys: Vec<usize> = cells.iter().map(|c| c.1[level]).collect();
        let keys: ArrayRef = if *kind == "label" {
            texts(&keys.iter().map(|&k| WORDS[k]).collect::<Vec<_>>())
        } else {
            Arc::new(Int64Array::from_iter_values(
                keys.iter().map(|&k| 7 * k as i64),
            ))
        };
        columns.push((format!("level{level}"), keys));
    }
    let n = cells.len();
    let values: ArrayRef = match g.below(5) {
        0 => Arc::new(Int64Array::from_iter_values(
            (0..n).map(|_| *g.pick(WHOLE_NUMBERS)),
        )),
        1 => Arc::new(BooleanArray::from_iter((0..n).map(|_| Some(g.one_in(2))))),
        2 => texts(&(0..n).map(|_| *g.pick(TEXTS)).collect::<Vec<_>>()),
        3 => Arc::new(TimestampMicrosecondArray::from_iter_values(
            (0..n).map(|_| (g.below(9) as i64 - 4) * 3_600_000_001),
        )),
        _ => floats(&(0..n).map(|_| *g.pick(NUMBERS)).collect::<Vec<_>>()),
    };
    columns.push(("value".into(), values));
    RecordBatch::try_from_iter(columns).unwrap()
}

/// What the API does not write, by SQL: every kind of axis, keys in another
/// order than they are stored in, mixed kinds and durations. The axes change
/// by their id, so values that share one still do.
const OTHER_KINDS: &str = "
CREATE TEMP TABLE x AS SELECT id, kind, length, id % 5 AS n FROM axis;
DELETE FROM axis_integer WHERE axis_id IN (SELECT id FROM x WHERE n < 4);
UPDATE axis SET p_start_int = NULL, p_step_int = NULL
  WHERE id IN (SELECT id FROM x WHERE kind = 'integer' AND n < 4);
UPDATE axis SET kind = 'float', p_start_dbl = -0.1, p_step_dbl = 0.1
  WHERE id IN (SELECT id FROM x WHERE kind = 'integer' AND n = 0);
UPDATE axis SET kind = 'datetime', p_start_ts = '1969-12-31 06:00', p_step_months = 1,
  p_step_micros = 1 WHERE id IN (SELECT id FROM x WHERE kind = 'integer' AND n = 1);
UPDATE axis SET kind = 'datetime' WHERE id IN (SELECT id FROM x WHERE kind = 'integer' AND n = 2);
INSERT INTO axis_datetime SELECT id, i, TIMESTAMP '1950-01-01' + to_days((i * i * 9000)::INTEGER)
  FROM x, range(length) t(i) WHERE kind = 'integer' AND n = 2;
UPDATE axis SET kind = 'period' WHERE id IN (SELECT id FROM x WHERE kind = 'integer' AND n = 3);
INSERT INTO axis_period SELECT id, i, TIMESTAMP '1960-01-01' + to_years((10 * i)::INTEGER),
    TIMESTAMP '1965-01-01' + to_years((10 * i)::INTEGER), NULL
  FROM x, range(length) t(i) WHERE kind = 'integer' AND n = 3;
DELETE FROM axis_label WHERE axis_id IN (SELECT id FROM x WHERE n = 0);
UPDATE axis SET kind = 'time_pattern'
  WHERE id IN (SELECT id FROM x WHERE kind = 'label' AND n = 0);
INSERT INTO axis_time_pattern
    (axis_id, pos, ordinal, term_no, clause_no, unit, range_start, range_end)
  SELECT id, i, (i + 1) % length, term, term // 3, ['M', 'h', 'WD'][term], 1 + i, 3 + i
  FROM x, range(length) t(i), range(1, 4) u(term) WHERE kind = 'label' AND n = 0;
UPDATE axis_label SET ordinal = -1 - ordinal WHERE axis_id IN (SELECT id FROM x WHERE n < 3);
UPDATE axis_label SET ordinal = 100
  WHERE pos = 0 AND axis_id IN (SELECT id FROM x WHERE n = 3);
UPDATE value_long SET value_kind = 'bool', v_str = NULL, v_bool = TRUE
  WHERE value_kind = 'string' AND i1_pos = 1;
UPDATE value_scalar SET value_kind = 'duration', v_str = NULL, v_dur_months = entity_id,
  v_dur_micros = -1 WHERE value_kind = 'string' AND entity_id % 2 = 0;
";

/// Model number `seed`, in `db`, a copy of an empty database.
fn random_model(db: &Path, seed: u64) {
    let g = &mut Random(seed);
    let (template, classes) = random_template(g, seed);
    let template = parse_str(&template).unwrap_or_else(|e| panic!("{e}\n{template}"));
    let registry = MigrationRegistry::new();
    apply(db, &template, &registry, U, "", &ApplyOptions::default())
        .unwrap_or_else(|e| panic!("model {seed}: {e}"));

    let mut changes = vec![];
    let mut alternatives = vec!["Base".to_string()];
    for i in 0..g.below(4) {
        alternatives.push(format!("{} alt {i}", g.pick(WORDS)));
        changes.push(alternative(&alternatives[i + 1]));
    }
    // The empty scenario, one with one alternative, others.
    changes.extend(scenario("empty", &[]));
    changes.extend(scenario("one", &[&**g.pick(&alternatives)]));
    for i in 0..2 {
        let some = g.some(&alternatives);
        let some: Vec<&str> = some.iter().map(|a| &**a).collect();
        changes.extend(scenario(&format!("{} {i}", g.pick(WORDS)), &some));
    }
    let mut entities: Vec<Vec<String>> = vec![];
    for (i, (name, dims)) in classes.iter().enumerate() {
        let mut names: Vec<String> = vec![];
        let mut tuples = BTreeSet::new();
        for k in 0..g.below(6) {
            let mut elements: Vec<String> = vec![];
            for d in dims {
                let of = match &**d {
                    "any" => g.below(2),
                    d => classes.iter().position(|c| c.0 == d).unwrap(),
                };
                if !entities[of].is_empty() {
                    elements.push(g.pick(&entities[of]).clone());
                }
            }
            if elements.len() < dims.len() || (!dims.is_empty() && !tuples.insert(elements.clone()))
            {
                continue;
            }
            names.push(format!("{} {i}.{k}", g.pick(WORDS)));
            changes.push(SC::CreateEntity {
                class: name.clone(),
                name: names.last().cloned(),
                elements,
                description: g.one_in(3).then(|| "a\u{308} as it is".into()),
            });
        }
        entities.push(names);
    }
    for (i, (class, _)) in classes.iter().enumerate() {
        for entity in &entities[i] {
            for alternative in &alternatives {
                if g.one_in(5) {
                    changes.push(SC::SetEntityActivation {
                        class: class.clone(),
                        entity: entity.clone(),
                        alternative: alternative.clone(),
                        active: Some(g.one_in(2)),
                    });
                }
            }
        }
    }
    // Two rounds, so that values are replaced, and some tiers change.
    for round in 0..2 {
        let mut set = ChangeSet {
            structural: std::mem::take(&mut changes),
            ..Default::default()
        };
        for (i, (class, _)) in classes.iter().enumerate() {
            for parameter in PARAMETERS {
                for alternative in &alternatives {
                    let mut chosen = g.some(&entities[i]);
                    if round == 1 {
                        chosen.truncate(1);
                        if let (true, Some(entity)) = (g.one_in(2), chosen.first()) {
                            set.clears.push(DeleteKey {
                                class: class.clone(),
                                parameter: parameter.into(),
                                alternative: alternative.clone(),
                                entity: entity.clone(),
                            });
                            continue;
                        }
                    }
                    if !chosen.is_empty() {
                        let kinds = levels(seed, i, parameter);
                        let batch = random_batch(g, &kinds, &chosen);
                        set.segments.push(Segment {
                            class: class.clone(),
                            parameter: parameter.into(),
                            alternative: alternative.clone(),
                            domains: domains(&batch),
                            batches: vec![batch],
                        });
                    }
                }
            }
        }
        if round == 0 {
            set.metadata.push(MetadataChange::CreatePair {
                name: "lähde".into(),
                value: "a\u{308}".into(),
            });
        }
        // A second round may have drawn nothing.
        if round == 0 || !(set.segments.is_empty() && set.clears.is_empty()) {
            commit(db, set, U, "", WriteOptions::default())
                .unwrap_or_else(|e| panic!("model {seed}: {e}"));
        }
    }
    // A deleted alternative leaves a gap in the ranks; an entity takes its
    // links along.
    let mut deletes = vec![];
    let mut delete = |kind, class: Option<&String>, name: &String| {
        deletes.push((
            ObjectDeleteKey {
                kind,
                class: class.cloned(),
                target: ObjectRef::Name(name.clone()),
            },
            ObjectDeleteOpts { cascade: true },
        ));
    };
    if g.one_in(2) && alternatives.len() > 1 {
        delete(ObjectKind::Alternative, None, &alternatives[1]);
    }
    if g.one_in(2) && !entities[0].is_empty() {
        delete(ObjectKind::Entity, Some(&classes[0].0), &entities[0][0]);
    }
    if g.one_in(4) {
        delete(ObjectKind::Class, None, &classes[1].0);
    }
    if !deletes.is_empty() {
        let set = ChangeSet {
            object_deletes: deletes,
            ..Default::default()
        };
        commit(db, set, U, "", WriteOptions::default())
            .unwrap_or_else(|e| panic!("model {seed}: {e}"));
    }
    change(db, OTHER_KINDS);
}

/// Models `from..to`, on a few threads.
fn random_models(from: u64, to: u64) {
    const THREADS: u64 = 6;
    let dir = tempfile::tempdir().unwrap();
    let empty = dir.path().join("empty.duckdb");
    init_schema_with_default(&empty, Some("Base")).unwrap();
    let seen: BTreeSet<String> = std::thread::scope(|scope| {
        let work: Vec<_> = (0..THREADS)
            .map(|t| {
                let (dir, empty) = (dir.path(), &empty);
                scope.spawn(move || {
                    let mut seen = BTreeSet::new();
                    for seed in (from..to).filter(|s| s % THREADS == t) {
                        let db = dir.join(format!("model{seed}.duckdb"));
                        std::fs::copy(empty, &db).unwrap();
                        random_model(&db, seed);
                        // Of four scenarios, two in turn.
                        seen.extend(check_against_views(&db, |i| {
                            i as u64 % 2 == seed / THREADS % 2
                        }));
                        std::fs::remove_file(&db).unwrap();
                    }
                    seen
                })
            })
            .collect();
        work.into_iter().flat_map(|w| w.join().unwrap()).collect()
    });
    // The generator reaches what it is for.
    for expected in [
        "own",
        "propagated",
        "default",
        "element",
        "cleared wins",
        "scalar wins",
        "series wins",
        "entries wins",
        "bool",
        "date_time",
        "duration",
        "float",
        "int",
        "string",
        "datetime keys",
        "float keys",
        "integer keys",
        "label keys",
        "period keys",
        "time_pattern keys",
    ] {
        assert!(seen.contains(expected), "no {expected} in {seen:?}");
    }
}

/// Few models, side by side: some seconds. They have every form and kind of
/// value and axis and every source of activity (asserted above).
#[test]
fn generated_models_against_the_views() {
    random_models(0, 24);
}

/// The rare combinations: some ten minutes.
#[test]
#[ignore = "slow: pre-release tier"]
fn many_generated_models_against_the_views() {
    random_models(24, 1024);
}

/// `QueryValue` binds what a reading function returned.
#[test]
fn ids_join_with_a_query() {
    let dir = tempfile::tempdir().unwrap();
    let r = open(&model(dir.path()));
    let id: i64 = column(&r.entities(None, None).unwrap(), "id")[3]
        .parse()
        .unwrap();
    let t = r
        .query(
            "SELECT class, element_names FROM entity_byname WHERE entity_id = ?",
            &[QueryValue::Int(id)],
        )
        .unwrap();
    assert_eq!(rows(&t), [["plant__site", "[p1, s1]"]]);
}
