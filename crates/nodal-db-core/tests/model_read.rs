//! The reading functions of `model_read::Reader`: a small model with answers
//! worked out by hand, each function against the views of the read surface on
//! that model, on generated ones and on the files named in
//! `NODAL_DB_EXAMPLES`, the tables against `model_read_contract.tsv`, and
//! files that SQL made inconsistent.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use duckdb::arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray, TimestampMicrosecondArray,
};
use duckdb::arrow::datatypes::DataType;
use duckdb::arrow::record_batch::RecordBatch;
use duckdb::arrow::util::display::{ArrayFormatter, FormatOptions};
use duckdb::Connection;

use nodal_db_core::api::{clear_values, commit, ChangeSet, DeleteKey, Segment};
use nodal_db_core::canon::LabelDomain;
use nodal_db_core::error::{DbError, InconsistentWhat as What, UnknownKind};
use nodal_db_core::model_read::{QueryValue, Reader, ReaderOptions, Table};
use nodal_db_core::schema_init::init_schema_with_default;
use nodal_db_core::template::ir::parse_str;
use nodal_db_core::template::reconcile::{apply, ApplyOptions, MigrationRegistry};
use nodal_db_core::types::{
    ClassRole, MetadataChange, ObjectDeleteKey, ObjectDeleteOpts, ObjectKind, ObjectRef,
    StructuralChange as SC, WriteOptions,
};

const U: &str = "tester";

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
    let names = |t: &Table| -> std::collections::HashMap<String, String> {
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

// --- content that no nodal-db write leaves -------------------------------------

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
                Err(DbError::Inconsistent {
                    what: w,
                    names: n,
                    keys,
                }) => assert_eq!(
                    (w, n.iter().map(|n| &**n).collect::<Vec<_>>(), keys.len()),
                    (*what, names.to_vec(), *n_keys),
                    "{change}"
                ),
                other => panic!("{change}: {other:?}"),
            }
        }
        assert_eq!(sql(&r, "SELECT 1"), [["1"]], "the reader stays open");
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
                   b.element_names, a.active, a.active_source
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
    let written: Vec<[String; 5]> = CONTRACT
        .lines()
        .filter(|l| !l.starts_with('#'))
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
            (0..n).map(|_| g.below(9) as i64),
        )),
        1 => Arc::new(BooleanArray::from_iter((0..n).map(|_| Some(g.one_in(2))))),
        2 => texts(&(0..n).map(|_| *g.pick(WORDS)).collect::<Vec<_>>()),
        3 => Arc::new(TimestampMicrosecondArray::from_iter_values(
            (0..n).map(|_| g.below(9) as i64 * 3_600_000_000),
        )),
        _ => floats(&(0..n).map(|_| g.below(9) as f64 / 4.).collect::<Vec<_>>()),
    };
    columns.push(("value".into(), values));
    RecordBatch::try_from_iter(columns).unwrap()
}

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
    ] {
        assert!(seen.contains(expected), "no {expected} in {seen:?}");
    }
}

#[test]
fn generated_models_against_the_views() {
    random_models(0, 200);
}

#[test]
#[ignore = "slow: pre-release tier"]
fn many_generated_models_against_the_views() {
    random_models(200, 5200);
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
