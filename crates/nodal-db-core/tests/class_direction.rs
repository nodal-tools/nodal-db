//! Declaring arc direction (editor layout and display, slice D; REQ R5,
//! R7.4–R7.6, R7.8): `StructuralChange::SetClassDirection`, the stable view
//! `class_direction`, its effects, refusals, versioning, same-call ordering
//! (creates and renames), the delete rule of the direction parameter, the
//! same-call guards against an object delete, the purge survivors, and the
//! own-commit verb.

use std::path::{Path, PathBuf};

use duckdb::Connection;

use nodal_db_core::api::{
    commit, commit_structural, delete_objects, head_commit, preview_object_deletes, ChangeSet,
};
use nodal_db_core::error::DbError;
use nodal_db_core::schema_init::init_schema_with_default;
use nodal_db_core::template::ir::TypeDecl;
use nodal_db_core::template::{apply, parse_str, ApplyOptions, MigrationRegistry};
use nodal_db_core::types::{
    ClassDirection, Direction as D, ObjectDeleteKey, ObjectDeleteOpts, ObjectDeleteResult,
    ObjectKind, ObjectRef, PurgeRequest, PurgeScope, ScalarValue as V, StructuralChange as SC,
    StructuralEffect as E, StructuralKind, WarningKind, WriteOptions, WriteReport,
};

const U: &str = "tester";

// --- fixture -----------------------------------------------------------------

fn try_save(db: &Path, changes: Vec<SC>) -> Result<WriteReport, DbError> {
    commit_structural(db, changes, U, "s", WriteOptions::default())
}

fn save(db: &Path, changes: Vec<SC>) -> WriteReport {
    try_save(db, changes).unwrap()
}

fn class(name: &str, dims: &[&str]) -> SC {
    SC::CreateClass {
        name: name.into(),
        dims: dims.iter().map(|d| d.to_string()).collect(),
        description: None,
        role: None,
    }
}

/// A parameter of `class` with the scalar types `kinds` (none: untyped),
/// bound to `list` when given.
fn param(class: &str, name: &str, kinds: &[&str], list: Option<&str>) -> SC {
    SC::CreateParameter {
        class: class.into(),
        name: name.into(),
        types: kinds
            .iter()
            .map(|k| TypeDecl {
                kind: k.to_string(),
                dims: None,
            })
            .collect(),
        value_list: list.map(Into::into),
        description: None,
    }
}

/// The rule of `class`: `default`, and `values` mapped through `parameter`.
fn rule(class: &str, default: D, parameter: Option<&str>, values: Vec<(V, D)>) -> SC {
    SC::SetClassDirection {
        class: class.into(),
        direction: Some(ClassDirection {
            default,
            parameter: parameter.map(Into::into),
            parameter_dimension: None,
            values,
        }),
    }
}

/// The rule of `class` reading `parameter` of the class at dimension `k`.
fn element_rule(class: &str, default: D, parameter: &str, k: u32, values: Vec<(V, D)>) -> SC {
    SC::SetClassDirection {
        class: class.into(),
        direction: Some(ClassDirection {
            default,
            parameter: Some(parameter.into()),
            parameter_dimension: Some(k),
            values,
        }),
    }
}

fn fixed(class: &str, d: D) -> SC {
    rule(class, d, None, Vec::new())
}

fn drop_rule(class: &str) -> SC {
    SC::SetClassDirection {
        class: class.into(),
        direction: None,
    }
}

fn st(s: &str) -> V {
    V::Str(s.into())
}

const LISTS: &str = "\
template: {name: lists, version: \"1\"}
value_lists:
  - name: modes
    members: [{value: one_way}, {value: two_way}, {value: \"Äx\"}]
  - name: levels
    members: [{value: 1}, {value: 2}]
classes: []
";

/// Classes node, unit, single [node], link [node, unit], unit__inputNode
/// [unit, node], arc [node, node]; value lists modes (strings) and levels
/// (ints); parameters of link: flow_mode (modes), level (levels), flag
/// (bool), free (string), count (int), ratio (float), when (date_time),
/// span (duration), untyped (no type); of arc: mode (string).
fn fixture(dir: &Path) -> PathBuf {
    fixture_named(dir, "t.duckdb")
}

fn fixture_named(dir: &Path, file: &str) -> PathBuf {
    let db = dir.join(file);
    init_schema_with_default(&db, Some("Base")).unwrap();
    apply(
        &db,
        &parse_str(LISTS).unwrap(),
        &MigrationRegistry::new(),
        U,
        "",
        &ApplyOptions::default(),
    )
    .unwrap();
    save(
        &db,
        vec![
            class("node", &[]),
            class("unit", &[]),
            class("single", &["node"]),
            class("link", &["node", "unit"]),
            class("unit__inputNode", &["unit", "node"]),
            class("arc", &["node", "node"]),
            param("link", "flow_mode", &[], Some("modes")),
            param("link", "level", &[], Some("levels")),
            param("link", "flag", &["bool"], None),
            param("link", "free", &["string"], None),
            param("link", "count", &["int"], None),
            param("link", "ratio", &["float"], None),
            param("link", "when", &["date_time"], None),
            param("link", "span", &["duration"], None),
            param("link", "untyped", &[], None),
            param("arc", "mode", &["string"], None),
        ],
    );
    db
}

fn q_i64(db: &Path, sql: &str) -> i64 {
    let conn = Connection::open(db).unwrap();
    let v = conn
        .query_row(sql, [], |r| r.get(0))
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    conn.close().unwrap();
    v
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
                        duckdb::types::Value::Int(i) => i.to_string(),
                        duckdb::types::Value::BigInt(i) => i.to_string(),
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

fn s(v: &[&str]) -> Vec<String> {
    v.iter().map(|x| x.to_string()).collect()
}

/// `class_direction` rows of `class`: parameter, value_kind, value_text,
/// direction, sorted.
fn view_of(db: &Path, class: &str) -> Vec<Vec<String>> {
    rows(
        db,
        &format!(
            "SELECT parameter, value_kind, value_text, direction FROM class_direction \
             WHERE class = '{class}' ORDER BY value_kind, value_text"
        ),
    )
}

/// Every `direction_rule` row of `class` (closed ones too): kind, text,
/// direction, version, valid_from, valid_to.
fn history(db: &Path, class: &str) -> Vec<Vec<String>> {
    rows(
        db,
        &format!(
            "SELECT value_kind, value_text, direction, version::VARCHAR, \
                    valid_from_commit::VARCHAR, valid_to_commit::VARCHAR \
             FROM direction_rule \
             WHERE entity_class_id = (SELECT id FROM entity_class WHERE cur_name = lower('{class}')) \
             ORDER BY valid_from_commit, value_kind, value_text"
        ),
    )
}

fn live(db: &Path) -> i64 {
    q_i64(
        db,
        "SELECT count(*) FROM direction_rule WHERE valid_to_commit IS NULL",
    )
}

fn outcomes(r: &WriteReport) -> Vec<(StructuralKind, E)> {
    r.structural.iter().map(|o| (o.kind, o.effect)).collect()
}

fn class_id(db: &Path, name: &str) -> i64 {
    q_i64(
        db,
        &format!("SELECT id FROM entity_class WHERE cur_name = lower('{name}')"),
    )
}

fn api_msg(e: DbError) -> String {
    match e {
        DbError::Api(m) => m,
        other => panic!("expected DbError::Api, got {other:?}"),
    }
}

// --- R5.1, R5.5, R5.9: round trip ---------------------------------------------

/// A fixed direction and mappings of string, bool and int values round-trip
/// through `class_direction`; an explicit mapping to `none` is stored; the
/// mirrors show the same rows. Outcome `ClassDirection` with the class id.
#[test]
fn fixed_and_mapped_rules_round_trip_through_the_view() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let r = save(
        &db,
        vec![
            fixed("unit__inputNode", D::Reverse),
            rule(
                "link",
                D::Both,
                Some("flow_mode"),
                vec![(st("one_way"), D::Forward), (st("two_way"), D::None)],
            ),
            rule("arc", D::None, Some("mode"), vec![(st("x"), D::Reverse)]),
        ],
    );
    assert_eq!(
        outcomes(&r),
        [(StructuralKind::ClassDirection, E::Created); 3]
    );
    assert_eq!(r.structural[0].id, class_id(&db, "unit__inputNode"));
    assert_eq!(
        view_of(&db, "unit__inputNode"),
        [s(&["NULL", "default", "", "reverse"])]
    );
    assert_eq!(
        view_of(&db, "link"),
        [
            s(&["flow_mode", "default", "", "both"]),
            s(&["flow_mode", "string", "one_way", "forward"]),
            s(&["flow_mode", "string", "two_way", "none"]),
        ]
    );
    assert_eq!(
        view_of(&db, "arc"),
        [
            s(&["mode", "default", "", "none"]),
            s(&["mode", "string", "x", "reverse"]),
        ]
    );
    // bool and int (a rule is replaced as a whole).
    save(
        &db,
        vec![rule(
            "link",
            D::None,
            Some("flag"),
            vec![(V::Bool(true), D::Forward), (V::Bool(false), D::Reverse)],
        )],
    );
    assert_eq!(
        view_of(&db, "link"),
        [
            s(&["flag", "bool", "false", "reverse"]),
            s(&["flag", "bool", "true", "forward"]),
            s(&["flag", "default", "", "none"]),
        ]
    );
    save(
        &db,
        vec![rule(
            "link",
            D::Forward,
            Some("count"),
            vec![(V::Int(-3), D::Both), (V::Int(12), D::Reverse)],
        )],
    );
    assert_eq!(
        view_of(&db, "link"),
        [
            s(&["count", "default", "", "forward"]),
            s(&["count", "int", "-3", "both"]),
            s(&["count", "int", "12", "reverse"]),
        ]
    );
    save(
        &db,
        vec![rule(
            "link",
            D::Forward,
            Some("level"),
            vec![(V::Int(2), D::Reverse)],
        )],
    );
    assert_eq!(
        view_of(&db, "link"),
        [
            s(&["level", "default", "", "forward"]),
            s(&["level", "int", "2", "reverse"]),
        ]
    );
    // Columns of the view, in order; the mirrors carry the same rows.
    assert_eq!(
        rows(&db, "DESCRIBE SELECT * FROM class_direction")
            .into_iter()
            .map(|r| r[0].clone())
            .collect::<Vec<_>>(),
        s(&[
            "class_id",
            "class",
            "parameter",
            "value_kind",
            "value_text",
            "direction",
            "parameter_dimension"
        ])
    );
    assert_eq!(
        q_i64(&db, "SELECT count(*) FROM class_direction"),
        q_i64(&db, "SELECT count(*) FROM direction_rule_current")
    );
    let head = head_commit(&db).unwrap();
    assert_eq!(
        q_i64(
            &db,
            &format!("SELECT count(*) FROM direction_rule_asof({head})")
        ),
        live(&db)
    );
    // Every row of a rule carries the parameter id.
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(DISTINCT coalesce(parameter_definition_id, -1)) \
             FROM direction_rule_current \
             WHERE entity_class_id = (SELECT id FROM entity_class WHERE cur_name = 'link')"
        ),
        1
    );
}

// --- R5.2: refusals -----------------------------------------------------------

/// Each refusal is a `DbError::Api` naming the problem; nothing commits.
#[test]
fn bad_rules_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let fm = Some("flow_mode");
    let cases: Vec<(&str, SC, &str)> = vec![
        ("0-D class", fixed("node", D::Forward), "two dimensions"),
        ("1-D class", fixed("single", D::Forward), "two dimensions"),
        ("unknown class", fixed("ghost", D::Forward), "not found"),
        (
            "unknown parameter",
            rule("link", D::None, Some("nope"), vec![(st("a"), D::Forward)]),
            "not found",
        ),
        (
            "parameter of another class",
            rule("link", D::None, Some("mode"), vec![(st("a"), D::Forward)]),
            "not found",
        ),
        (
            "values without parameter",
            rule("link", D::None, None, vec![(st("one_way"), D::Forward)]),
            "without a parameter",
        ),
        (
            "parameter without values",
            rule("link", D::Forward, fm, Vec::new()),
            "no values",
        ),
        (
            "int for a string list",
            rule("link", D::None, fm, vec![(V::Int(1), D::Forward)]),
            "int",
        ),
        (
            "string for a bool parameter",
            rule(
                "link",
                D::None,
                Some("flag"),
                vec![(st("true"), D::Forward)],
            ),
            "string",
        ),
        (
            "untyped parameter",
            rule(
                "link",
                D::None,
                Some("untyped"),
                vec![(st("a"), D::Forward)],
            ),
            "string",
        ),
        (
            "outside the list",
            rule("link", D::None, fm, vec![(st("three_way"), D::Forward)]),
            "value list",
        ),
        (
            "int outside the list",
            rule(
                "link",
                D::None,
                Some("level"),
                vec![(V::Int(3), D::Forward)],
            ),
            "value list",
        ),
        (
            "case differs from the member",
            rule("link", D::None, fm, vec![(st("ONE_WAY"), D::Forward)]),
            "value list",
        ),
        (
            "same value twice",
            rule(
                "link",
                D::None,
                fm,
                vec![(st("one_way"), D::Forward), (st("one_way"), D::Reverse)],
            ),
            "twice",
        ),
        (
            "same bool twice",
            rule(
                "link",
                D::None,
                Some("flag"),
                vec![(V::Bool(true), D::Forward), (V::Bool(true), D::Forward)],
            ),
            "twice",
        ),
        (
            "float",
            rule(
                "link",
                D::None,
                Some("ratio"),
                vec![(V::Float(1.0), D::Forward)],
            ),
            "float",
        ),
        (
            "date",
            rule(
                "link",
                D::None,
                Some("when"),
                vec![(V::DateTime(0), D::Forward)],
            ),
            "date_time",
        ),
        (
            "duration",
            rule(
                "link",
                D::None,
                Some("span"),
                vec![(
                    V::Duration {
                        months: 1,
                        micros: 0,
                    },
                    D::Forward,
                )],
            ),
            "duration",
        ),
    ];
    let head = head_commit(&db).unwrap();
    for (label, change, needle) in cases {
        let m = api_msg(try_save(&db, vec![change]).expect_err(label));
        assert!(m.contains(needle), "{label}: {m}");
        assert!(m.contains("set_class_direction"), "{label}: {m}");
        assert_eq!(
            head_commit(&db).unwrap(),
            head,
            "{label}: nothing committed"
        );
    }
    // A refused item takes the call's other items with it.
    let m = api_msg(
        try_save(
            &db,
            vec![fixed("arc", D::Forward), fixed("node", D::Forward)],
        )
        .unwrap_err(),
    );
    assert!(m.contains("two dimensions"), "{m}");
    assert_eq!(live(&db), 0);
}

// --- R5.3: strings are data -----------------------------------------------------

/// String values compare byte for byte: values differing in case or in
/// Unicode form are two values, stored as given; a list member matches only
/// its exact bytes.
#[test]
fn string_values_compare_byte_for_byte() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let nfc = "\u{e9}"; // é
    let nfd = "e\u{301}"; // e + combining acute
    save(
        &db,
        vec![rule(
            "link",
            D::None,
            Some("free"),
            vec![
                (st("a"), D::Forward),
                (st("A"), D::Reverse),
                (st(nfc), D::Both),
                (st(nfd), D::Forward),
            ],
        )],
    );
    assert_eq!(live(&db), 5);
    let conn = Connection::open(&db).unwrap();
    let texts: Vec<String> = conn
        .prepare(
            "SELECT value_text FROM direction_rule_current \
             WHERE value_kind = 'string' ORDER BY value_text",
        )
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    conn.close().unwrap();
    let mut want = vec![
        "A".to_string(),
        "a".to_string(),
        nfd.to_string(),
        nfc.to_string(),
    ];
    want.sort();
    let mut got = texts.clone();
    got.sort();
    assert_eq!(got, want);
    // List members: the exact bytes only (the member is NFC "Äx").
    let ae_nfd = "A\u{308}x";
    let m = api_msg(
        try_save(
            &db,
            vec![rule(
                "link",
                D::None,
                Some("flow_mode"),
                vec![(st(ae_nfd), D::Forward)],
            )],
        )
        .unwrap_err(),
    );
    assert!(m.contains("value list"), "{m}");
    save(
        &db,
        vec![rule(
            "link",
            D::None,
            Some("flow_mode"),
            vec![(st("\u{c4}x"), D::Forward)],
        )],
    );
    assert_eq!(
        view_of(&db, "link")[1],
        s(&["flow_mode", "string", "\u{c4}x", "forward"])
    );
}

// --- R5.4: none only is no rule ---------------------------------------------------

/// A rule that says only `none` (default none, no parameter) is no rule:
/// `NoOp` with no rule (no commit), `Cleared` over a rule. A drop
/// (`direction: None`) is the same.
#[test]
fn a_rule_of_only_none_is_no_rule() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let head = head_commit(&db).unwrap();
    for change in [fixed("link", D::None), drop_rule("link")] {
        let r = save(&db, vec![change]);
        assert_eq!(outcomes(&r), [(StructuralKind::ClassDirection, E::NoOp)]);
        assert_eq!(head_commit(&db).unwrap(), head, "a no-op burns no commit");
    }
    for clear in [fixed("link", D::None), drop_rule("link")] {
        save(
            &db,
            vec![rule(
                "link",
                D::Both,
                Some("flow_mode"),
                vec![(st("one_way"), D::Forward)],
            )],
        );
        assert_eq!(live(&db), 2);
        let r = save(&db, vec![clear]);
        assert_eq!(outcomes(&r), [(StructuralKind::ClassDirection, E::Cleared)]);
        assert_eq!(live(&db), 0);
        assert!(view_of(&db, "link").is_empty());
    }
    // Default none with a mapping is a rule.
    let r = save(
        &db,
        vec![rule(
            "link",
            D::None,
            Some("flow_mode"),
            vec![(st("one_way"), D::None)],
        )],
    );
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDirection, E::Created)]);
    assert_eq!(
        view_of(&db, "link"),
        [
            s(&["flow_mode", "default", "", "none"]),
            s(&["flow_mode", "string", "one_way", "none"]),
        ]
    );
}

// --- R5.8 and versioning ------------------------------------------------------------

/// Declaring the same rule again, in any order of `values`, is a `NoOp`
/// (no commit). A changed rule closes only the rows that change and
/// inserts their successors (version + 1); new keys start at 1; a dropped
/// key closes. Two changes in one call leave only the last, with no row
/// closed at that commit for rows the commit itself wrote.
#[test]
fn rules_are_declarative_and_versioned() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let v1 = vec![
        (st("one_way"), D::Forward),
        (st("two_way"), D::Both),
        (st("\u{c4}x"), D::None),
    ];
    let c1 = save(
        &db,
        vec![rule("link", D::Reverse, Some("flow_mode"), v1.clone())],
    )
    .commit_id;
    let head = head_commit(&db).unwrap();
    let mut reordered = v1.clone();
    reordered.reverse();
    let r = save(
        &db,
        vec![rule("link", D::Reverse, Some("flow_mode"), reordered)],
    );
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDirection, E::NoOp)]);
    assert_eq!(head_commit(&db).unwrap(), head);

    // two_way changes, Äx is dropped, the rest stays.
    let c2 = save(
        &db,
        vec![rule(
            "link",
            D::Reverse,
            Some("flow_mode"),
            vec![(st("two_way"), D::Forward), (st("one_way"), D::Forward)],
        )],
    );
    assert_eq!(
        outcomes(&c2),
        [(StructuralKind::ClassDirection, E::Updated)]
    );
    let (c1, c2) = (c1.to_string(), c2.commit_id.to_string());
    assert_eq!(
        history(&db, "link"),
        [
            s(&["default", "", "reverse", "1", &c1, "NULL"]),
            s(&["string", "one_way", "forward", "1", &c1, "NULL"]),
            s(&["string", "two_way", "both", "1", &c1, &c2]),
            s(&["string", "\u{c4}x", "none", "1", &c1, &c2]),
            s(&["string", "two_way", "forward", "2", &c2, "NULL"]),
        ]
    );
    // Re-adding a dropped key continues its versions.
    let c3 = save(
        &db,
        vec![rule(
            "link",
            D::Reverse,
            Some("flow_mode"),
            vec![
                (st("two_way"), D::Forward),
                (st("one_way"), D::Forward),
                (st("\u{c4}x"), D::Both),
            ],
        )],
    )
    .commit_id
    .to_string();
    assert!(history(&db, "link").contains(&s(&["string", "\u{c4}x", "both", "2", &c3, "NULL"])));

    // A different parameter replaces every row.
    let c4 = save(
        &db,
        vec![rule(
            "link",
            D::Reverse,
            Some("free"),
            vec![(st("one_way"), D::Forward)],
        )],
    )
    .commit_id
    .to_string();
    assert_eq!(
        view_of(&db, "link"),
        [
            s(&["free", "default", "", "reverse"]),
            s(&["free", "string", "one_way", "forward"]),
        ]
    );
    let current: Vec<Vec<String>> = history(&db, "link")
        .into_iter()
        .filter(|r| r[5] == "NULL")
        .collect();
    assert_eq!(
        current,
        [
            s(&["default", "", "reverse", "2", &c4, "NULL"]),
            s(&["string", "one_way", "forward", "2", &c4, "NULL"]),
        ]
    );

    // Two changes in one call: the commit's own rows are edited or removed,
    // never closed at the commit itself.
    let r = save(
        &db,
        vec![
            fixed("arc", D::Forward),
            fixed("arc", D::Both),
            rule("arc", D::Both, Some("mode"), vec![(st("x"), D::Reverse)]),
            rule("arc", D::Both, Some("mode"), vec![(st("y"), D::Forward)]),
        ],
    );
    assert_eq!(
        outcomes(&r),
        [
            (StructuralKind::ClassDirection, E::Created),
            (StructuralKind::ClassDirection, E::Updated),
            (StructuralKind::ClassDirection, E::Updated),
            (StructuralKind::ClassDirection, E::Updated),
        ]
    );
    let c5 = r.commit_id.to_string();
    assert_eq!(
        history(&db, "arc"),
        [
            s(&["default", "", "both", "1", &c5, "NULL"]),
            s(&["string", "y", "forward", "1", &c5, "NULL"]),
        ]
    );
    // A set then a drop in one call leaves nothing at all.
    let r = save(
        &db,
        vec![
            fixed("unit__inputNode", D::Reverse),
            drop_rule("unit__inputNode"),
        ],
    );
    assert_eq!(
        outcomes(&r),
        [
            (StructuralKind::ClassDirection, E::Created),
            (StructuralKind::ClassDirection, E::Cleared),
        ]
    );
    assert!(history(&db, "unit__inputNode").is_empty());
}

// --- R5.6, R5.7: renames and same-call creates -----------------------------------

/// The rule follows class and parameter renames (it is keyed on ids); the
/// next declaration uses the new names and is a `NoOp`.
#[test]
fn the_rule_follows_class_and_parameter_renames() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(
        &db,
        vec![rule(
            "link",
            D::Both,
            Some("flow_mode"),
            vec![(st("one_way"), D::Forward)],
        )],
    );
    save(
        &db,
        vec![
            SC::RenameClass {
                current: "link".into(),
                new_name: "conn".into(),
                description: None,
                allow_on_template: true,
            },
            SC::RenameParameter {
                class: "conn".into(),
                current: "flow_mode".into(),
                new_name: "mode_of_flow".into(),
                description: None,
                allow_on_template: true,
            },
        ],
    );
    assert_eq!(
        view_of(&db, "conn"),
        [
            s(&["mode_of_flow", "default", "", "both"]),
            s(&["mode_of_flow", "string", "one_way", "forward"]),
        ]
    );
    let r = save(
        &db,
        vec![rule(
            "conn",
            D::Both,
            Some("mode_of_flow"),
            vec![(st("one_way"), D::Forward)],
        )],
    );
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDirection, E::NoOp)]);
    // The old names no longer resolve.
    let m = api_msg(try_save(&db, vec![fixed("link", D::Forward)]).unwrap_err());
    assert!(m.contains("not found"), "{m}");
    // Within one call: a rename, then the rule under the new names.
    let r = save(
        &db,
        vec![
            SC::RenameParameter {
                class: "conn".into(),
                current: "mode_of_flow".into(),
                new_name: "fm".into(),
                description: None,
                allow_on_template: true,
            },
            rule(
                "conn",
                D::Reverse,
                Some("fm"),
                vec![(st("two_way"), D::Both)],
            ),
        ],
    );
    assert_eq!(r.structural[1].effect, E::Updated);
    assert_eq!(
        view_of(&db, "conn"),
        [
            s(&["fm", "default", "", "reverse"]),
            s(&["fm", "string", "two_way", "both"]),
        ]
    );
}

/// The class and the parameter may be created earlier in the same call.
#[test]
fn class_and_parameter_created_in_the_same_call() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let r = save(
        &db,
        vec![
            class("flow", &["unit", "node"]),
            param("flow", "dir", &["string"], None),
            rule("flow", D::None, Some("dir"), vec![(st("in"), D::Reverse)]),
        ],
    );
    assert_eq!(r.structural[2].effect, E::Created);
    assert_eq!(
        view_of(&db, "flow"),
        [
            s(&["dir", "default", "", "none"]),
            s(&["dir", "string", "in", "reverse"]),
        ]
    );
}

/// Names fold, with a `NameFolded` warning; the stored names are kept.
#[test]
fn names_fold_with_a_warning() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let r = save(
        &db,
        vec![rule(
            "LINK",
            D::None,
            Some("Flow_Mode"),
            vec![(st("one_way"), D::Forward)],
        )],
    );
    let folded: Vec<&str> = r
        .warnings
        .iter()
        .filter(|w| matches!(w.kind, WarningKind::NameFolded { .. }))
        .map(|w| w.object_type.as_str())
        .collect();
    assert!(
        folded.contains(&"class") && folded.contains(&"parameter"),
        "{:?}",
        r.warnings
    );
    assert_eq!(view_of(&db, "link")[0][0], "flow_mode");
}

// --- R7.4, R7.5: deleting the parameter ----------------------------------------

fn okey(kind: ObjectKind, class: Option<&str>, n: &str) -> ObjectDeleteKey {
    ObjectDeleteKey {
        kind,
        class: class.map(Into::into),
        target: ObjectRef::Name(n.into()),
    }
}

fn del_call(
    db: &Path,
    structural: Vec<SC>,
    key: ObjectDeleteKey,
    cascade: bool,
) -> Result<WriteReport, DbError> {
    commit(
        db,
        ChangeSet {
            structural,
            object_deletes: vec![(key, ObjectDeleteOpts { cascade })],
            ..Default::default()
        },
        U,
        "d",
        WriteOptions::default(),
    )
}

fn flow_rule() -> SC {
    rule(
        "link",
        D::Both,
        Some("flow_mode"),
        vec![(st("one_way"), D::Forward)],
    )
}

/// With `cascade: false` the delete of the direction parameter is
/// `Restricted`, naming `direction_rule` (preview and commit agree); with
/// `cascade: true` the class has no rule left. Dropping the rule in the
/// same call lets a `cascade: false` delete through, and so does moving the
/// rule to another parameter.
#[test]
fn deleting_the_direction_parameter() {
    let dir = tempfile::tempdir().unwrap();
    let k = okey(ObjectKind::Parameter, Some("link"), "flow_mode");

    let db = fixture_named(dir.path(), "a.duckdb");
    save(&db, vec![flow_rule(), fixed("arc", D::Forward)]);
    let p = preview_object_deletes(&db, vec![k.clone()])
        .unwrap()
        .remove(0);
    let tables: Vec<&str> = p.blockers.iter().map(|b| b.table.as_str()).collect();
    assert_eq!(tables, ["direction_rule"]);
    let r = delete_objects(
        &db,
        vec![(k.clone(), ObjectDeleteOpts { cascade: false })],
        U,
        "d",
        WriteOptions::default(),
    )
    .unwrap();
    let ObjectDeleteResult::Restricted { blockers } = &r.object_deletes[0].result else {
        panic!("expected Restricted: {:?}", r.object_deletes[0].result)
    };
    assert_eq!(blockers, &p.blockers);
    assert_eq!(live(&db), 3);

    let r = del_call(&db, Vec::new(), k.clone(), true).unwrap();
    assert!(matches!(
        r.object_deletes[0].result,
        ObjectDeleteResult::Deleted { .. }
    ));
    assert!(view_of(&db, "link").is_empty());
    assert_eq!(
        view_of(&db, "arc"),
        [s(&["NULL", "default", "", "forward"])]
    );

    // R7.5: drop the rule and delete the parameter in one call.
    let db = fixture_named(dir.path(), "b.duckdb");
    save(&db, vec![flow_rule()]);
    let r = del_call(&db, vec![drop_rule("link")], k.clone(), false).unwrap();
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDirection, E::Cleared)]);
    assert!(
        matches!(
            r.object_deletes[0].result,
            ObjectDeleteResult::Deleted { .. }
        ),
        "{:?}",
        r.object_deletes[0].result
    );
    assert_eq!(live(&db), 0);

    // The rule moved to another parameter in the same call.
    let db = fixture_named(dir.path(), "c.duckdb");
    save(&db, vec![flow_rule()]);
    let r = del_call(
        &db,
        vec![rule(
            "link",
            D::Both,
            Some("free"),
            vec![(st("one_way"), D::Forward)],
        )],
        k.clone(),
        false,
    )
    .unwrap();
    assert!(
        matches!(
            r.object_deletes[0].result,
            ObjectDeleteResult::Deleted { .. }
        ),
        "{:?}",
        r.object_deletes[0].result
    );
    assert_eq!(view_of(&db, "link")[0][0], "free");
}

// --- R7.6: a set and a delete in one call ---------------------------------------

/// A rule set plus a delete that reaches its class or its parameter (by
/// name, or through a dimension class) is refused under both `cascade`
/// values, with nothing committed. A drop of the rule of a class deleted by
/// name is refused too (the name-level guard, as for colours).
#[test]
fn a_set_and_a_delete_reaching_the_class_or_parameter_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    // (label, change, delete)
    let cases: Vec<(&str, SC, ObjectDeleteKey)> = vec![
        (
            "set + delete class",
            flow_rule(),
            okey(ObjectKind::Class, None, "link"),
        ),
        (
            "fixed + delete class",
            fixed("link", D::Forward),
            okey(ObjectKind::Class, None, "link"),
        ),
        (
            "drop + delete class",
            drop_rule("link"),
            okey(ObjectKind::Class, None, "link"),
        ),
        (
            "set + delete parameter",
            flow_rule(),
            okey(ObjectKind::Parameter, Some("link"), "flow_mode"),
        ),
        (
            "set + delete dimension class",
            flow_rule(),
            okey(ObjectKind::Class, None, "unit"),
        ),
        (
            "fixed + delete dimension class",
            fixed("link", D::Reverse),
            okey(ObjectKind::Class, None, "node"),
        ),
    ];
    let mut n = 0;
    for (label, change, key) in &cases {
        for cascade in [false, true] {
            n += 1;
            let db = fixture_named(dir.path(), &format!("g{n}.duckdb"));
            // A rule before the call, so a drop has something to drop.
            save(&db, vec![fixed("link", D::Both)]);
            let head = head_commit(&db).unwrap();
            let err = del_call(&db, vec![change.clone()], key.clone(), cascade)
                .expect_err(&format!("{label}, cascade {cascade}"));
            assert!(
                matches!(&err, DbError::Api(m)
                    if m.contains("structurally referenced and object-deleted")
                        || m.contains("structural change of this call creates or revises")),
                "{label}, cascade {cascade}: {err:?}"
            );
            assert_eq!(
                head_commit(&db).unwrap(),
                head,
                "{label}, cascade {cascade}: nothing committed"
            );
        }
    }
}

/// The resolved-id guard counts only rows the call leaves written: a NoOp
/// or a dropped rule does not stop a delete reaching the class through a
/// dimension, and the delete closes the pre-call rows.
#[test]
fn a_noop_or_dropped_rule_does_not_block_a_cascade() {
    let dir = tempfile::tempdir().unwrap();
    for (label, change, effect) in [
        ("noop", flow_rule(), E::NoOp),
        ("dropped", drop_rule("link"), E::Cleared),
    ] {
        let db = fixture_named(dir.path(), &format!("{label}.duckdb"));
        save(&db, vec![flow_rule()]);
        let r = del_call(
            &db,
            vec![change],
            okey(ObjectKind::Class, None, "node"),
            true,
        )
        .unwrap_or_else(|e| panic!("{label}: {e:?}"));
        assert_eq!(outcomes(&r), [(StructuralKind::ClassDirection, effect)]);
        assert_eq!(live(&db), 0, "{label}");
    }
}

// --- R7.8: purge survivors ---------------------------------------------------------

fn purge_call(db: &Path, structural: Vec<SC>, scope: PurgeScope) -> WriteReport {
    commit(
        db,
        ChangeSet {
            structural,
            purges: vec![PurgeRequest {
                allow_outside_scope: true,
                allow_on_template: true,
                ..PurgeRequest::new(scope)
            }],
            ..Default::default()
        },
        U,
        "purge",
        WriteOptions::default(),
    )
    .unwrap()
}

/// A class and a parameter named by a direction change of the call (a
/// `NoOp` included) count as spared by a purge, with the rule; the others
/// close.
#[test]
fn a_class_and_parameter_named_by_a_rule_survive_a_purge() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let arc_rule = || rule("arc", D::None, Some("mode"), vec![(st("x"), D::Forward)]);
    save(&db, vec![flow_rule(), arc_rule()]);
    // Parameters: link's flow_mode is named (NoOp), arc's mode is not.
    let r = purge_call(
        &db,
        vec![flow_rule()],
        PurgeScope::Parameters { class: None },
    );
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDirection, E::NoOp)]);
    assert_eq!(
        rows(
            &db,
            "SELECT DISTINCT class, parameter FROM class_direction ORDER BY 1"
        ),
        [s(&["link", "flow_mode"])]
    );
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM parameter_definition WHERE valid_to_commit IS NULL"
        ),
        1
    );
    // Classes: unit__inputNode's rule names it (NoOp); link's rule closes.
    save(&db, vec![fixed("unit__inputNode", D::Reverse)]);
    purge_call(
        &db,
        vec![fixed("unit__inputNode", D::Reverse)],
        PurgeScope::Classes { except: vec![] },
    );
    assert_eq!(
        rows(&db, "SELECT DISTINCT class FROM class_direction"),
        [s(&["unit__inputNode"])]
    );
    assert_eq!(live(&db), 1);
}

// --- verb ------------------------------------------------------------------------------

#[test]
fn the_verb_writes_in_its_own_commit() {
    use nodal_db_core::verbs::set_class_direction;
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let d = ClassDirection {
        default: D::Both,
        parameter: Some("flow_mode".into()),
        parameter_dimension: None,
        values: vec![(st("one_way"), D::Forward)],
    };
    set_class_direction(&db, "link", Some(d.clone()), U).unwrap();
    let head = head_commit(&db).unwrap();
    set_class_direction(&db, "link", Some(d), U).unwrap();
    assert_eq!(head_commit(&db).unwrap(), head, "a no-op burns no commit");
    let m = api_msg(
        set_class_direction(
            &db,
            "node",
            Some(ClassDirection {
                default: D::Forward,
                parameter: None,
                parameter_dimension: None,
                values: Vec::new(),
            }),
            U,
        )
        .unwrap_err(),
    );
    assert!(m.contains("two dimensions"), "{m}");
    assert_eq!(live(&db), 2);
    set_class_direction(&db, "link", None, U).unwrap();
    assert_eq!(live(&db), 0);
    assert!(
        set_class_direction(&db, "link", None, "").is_err(),
        "a user is required"
    );
}

/// `Direction` tags and the serde form of the change.
#[test]
fn direction_tags_and_serde() {
    for (d, t, upper) in [
        (D::None, "none", "NONE"),
        (D::Forward, "forward", "Forward"),
        (D::Reverse, "reverse", "REVERSE"),
        (D::Both, "both", " Both "),
    ] {
        assert_eq!(d.tag(), t);
        assert_eq!(D::parse(t), Some(d));
        assert_eq!(D::parse(upper), Some(d));
    }
    assert_eq!(D::parse("up"), None);
    let ch: SC = serde_json::from_str(
        r#"{"SetClassDirection": {"class": "link",
            "direction": {"default": "both", "parameter": "p",
                          "values": [[{"Str": "a"}, "forward"]]}}}"#,
    )
    .unwrap();
    assert_eq!(ch, flow_rule_named("link", "p", "a"));
    let ch: SC = serde_json::from_str(
        r#"{"SetClassDirection": {"class": "link", "direction": {"default": "reverse"}}}"#,
    )
    .unwrap();
    assert_eq!(ch, fixed("link", D::Reverse));
    // `direction` must be present: null drops, a missing key is an error.
    let ch: SC =
        serde_json::from_str(r#"{"SetClassDirection": {"class": "link", "direction": null}}"#)
            .unwrap();
    assert_eq!(ch, drop_rule("link"));
    let err =
        serde_json::from_str::<SC>(r#"{"SetClassDirection": {"class": "link"}}"#).unwrap_err();
    assert!(err.to_string().contains("direction"), "{err}");
}

fn flow_rule_named(class: &str, p: &str, v: &str) -> SC {
    rule(class, D::Both, Some(p), vec![(st(v), D::Forward)])
}

// --- Slice D2 (owner Q5): a rule reading an element's parameter ------------------

const FLEX: &str = "\
template: {name: flex, version: \"1\"}
value_lists:
  - name: transfer_methods
    members: [{value: unidirectional}, {value: regular}, {value: exact}]
class_sets:
  - {name: endpoint, members: [node, unit]}
classes:
  - name: connection
    parameters:
      - {name: transfer_method, value_list: transfer_methods}
  - name: node
    parameters:
      - {name: kind, types: [{kind: string}]}
  - name: unit
  - name: connection__node__node
    dimensions: [connection, node, node]
    parameters:
      - {name: own, types: [{kind: string}]}
  - name: connection__endpoint
    dimensions: [connection, {class_set: endpoint}]
";

/// The FlexTool shape: `connection` (0-D, `transfer_method` from a value
/// list), `node` (0-D, `kind`), `unit`, `connection__node__node`
/// [connection, node, node] (own parameter `own`), `connection__endpoint`
/// [connection, {class_set: endpoint}].
fn flex(dir: &Path, file: &str) -> PathBuf {
    let db = dir.join(file);
    init_schema_with_default(&db, Some("Base")).unwrap();
    apply(
        &db,
        &parse_str(FLEX).unwrap(),
        &MigrationRegistry::new(),
        U,
        "",
        &ApplyOptions::default(),
    )
    .unwrap();
    db
}

const CNN: &str = "connection__node__node";

/// The owner's example: `unidirectional` → forward, every other value →
/// the default `both`, read from `connection.transfer_method` at dimension 1.
fn flex_rule() -> SC {
    element_rule(
        CNN,
        D::Both,
        "transfer_method",
        1,
        vec![(st("unidirectional"), D::Forward)],
    )
}

/// All seven `class_direction` columns of `class`, sorted.
fn view7_of(db: &Path, class: &str) -> Vec<Vec<String>> {
    rows(
        db,
        &format!(
            "SELECT class_id::VARCHAR, class, parameter, value_kind, value_text, direction, \
                    parameter_dimension::VARCHAR \
             FROM class_direction WHERE class = '{class}' ORDER BY value_kind, value_text"
        ),
    )
}

/// The FlexTool rule round-trips through the seven columns of
/// `class_direction` and the mirrors; a fixed rule and a rule on the
/// class's own parameter carry NULL; declaring it again is a `NoOp`; the
/// same parameter read at another dimension is a changed rule.
#[test]
fn an_element_parameter_rule_round_trips_through_the_view() {
    let dir = tempfile::tempdir().unwrap();
    let db = flex(dir.path(), "t.duckdb");
    let cols = rows(
        &db,
        "SELECT column_name FROM duckdb_columns() WHERE table_name = 'class_direction' \
         ORDER BY column_index",
    );
    assert_eq!(
        cols.concat(),
        s(&[
            "class_id",
            "class",
            "parameter",
            "value_kind",
            "value_text",
            "direction",
            "parameter_dimension"
        ])
    );
    let r = save(&db, vec![flex_rule()]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDirection, E::Created)]);
    let id = class_id(&db, CNN).to_string();
    assert_eq!(
        view7_of(&db, CNN),
        [
            s(&[&id, CNN, "transfer_method", "default", "", "both", "1"]),
            s(&[
                &id,
                CNN,
                "transfer_method",
                "string",
                "unidirectional",
                "forward",
                "1"
            ]),
        ]
    );
    for mirror in [
        "direction_rule_current".to_string(),
        format!("direction_rule_asof({})", head_commit(&db).unwrap()),
    ] {
        assert_eq!(
            rows(
                &db,
                &format!(
                    "SELECT DISTINCT parameter_dimension::VARCHAR, \
                       (SELECT name FROM parameter_definition p \
                        WHERE p.id = m.parameter_definition_id) FROM {mirror} m"
                )
            ),
            [s(&["1", "transfer_method"])],
            "{mirror}"
        );
    }
    let r = save(&db, vec![flex_rule()]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDirection, E::NoOp)]);

    // The class's own parameter, and a fixed rule: parameter_dimension NULL.
    save(
        &db,
        vec![rule(CNN, D::None, Some("own"), vec![(st("x"), D::Reverse)])],
    );
    assert_eq!(
        view7_of(&db, CNN)
            .iter()
            .map(|r| r[6].as_str())
            .collect::<Vec<_>>(),
        ["NULL", "NULL"]
    );
    save(&db, vec![fixed(CNN, D::Forward)]);
    assert_eq!(
        view7_of(&db, CNN),
        [s(&[&id, CNN, "NULL", "default", "", "forward", "NULL"])]
    );

    // node.kind at dimension 2, then at dimension 3: the same parameter id,
    // another dimension, so the rule changes (every row succeeded).
    let kind_at = |k| element_rule(CNN, D::None, "kind", k, vec![(st("a"), D::Forward)]);
    save(&db, vec![kind_at(2)]);
    let r = save(&db, vec![kind_at(3)]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDirection, E::Updated)]);
    assert_eq!(
        view7_of(&db, CNN)
            .iter()
            .map(|r| (r[2].as_str(), r[6].as_str()))
            .collect::<Vec<_>>(),
        [("kind", "3"), ("kind", "3")]
    );
    let r = save(&db, vec![kind_at(3)]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDirection, E::NoOp)]);
}

/// Each refusal of an element-parameter rule names the problem; nothing
/// commits.
#[test]
fn bad_element_parameter_rules_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = flex(dir.path(), "t.duckdb");
    let one = || vec![(st("unidirectional"), D::Forward)];
    let cases: Vec<(&str, SC, &str)> = vec![
        (
            "dimension without parameter",
            SC::SetClassDirection {
                class: CNN.into(),
                direction: Some(ClassDirection {
                    default: D::Forward,
                    parameter: None,
                    parameter_dimension: Some(1),
                    values: Vec::new(),
                }),
            },
            "parameter dimension 1 is given without a parameter",
        ),
        (
            "dimension 0",
            element_rule(CNN, D::Both, "transfer_method", 0, one()),
            "parameter dimension 0",
        ),
        (
            "dimension past the last",
            element_rule(CNN, D::Both, "transfer_method", 4, one()),
            "parameter dimension 4: the class has 3 dimensions",
        ),
        (
            "dimension at a class set",
            element_rule("connection__endpoint", D::Both, "transfer_method", 2, one()),
            "dimension 2 is the class set \"endpoint\", not a class",
        ),
        (
            "parameter not of the element class",
            element_rule(CNN, D::Both, "transfer_method", 2, one()),
            "parameter \"transfer_method\" not found in class \"node\" (dimension 2)",
        ),
        (
            "the arc class's own parameter at a dimension",
            element_rule(CNN, D::None, "own", 1, vec![(st("x"), D::Forward)]),
            "parameter \"own\" not found in class \"connection\" (dimension 1)",
        ),
        (
            "the element's parameter without a dimension",
            rule(CNN, D::Both, Some("transfer_method"), one()),
            "parameter \"transfer_method\" not found",
        ),
        (
            "value outside the element parameter's list",
            element_rule(
                CNN,
                D::Both,
                "transfer_method",
                1,
                vec![(st("Unidirectional"), D::Forward)],
            ),
            "not in the value list \"transfer_methods\" of parameter \"transfer_method\"",
        ),
        (
            "kind the element parameter does not declare",
            element_rule(
                CNN,
                D::Both,
                "transfer_method",
                1,
                vec![(V::Int(1), D::Forward)],
            ),
            "does not declare int",
        ),
    ];
    let head = head_commit(&db).unwrap();
    for (label, change, needle) in cases {
        let m = api_msg(try_save(&db, vec![change]).unwrap_err());
        assert!(m.contains(needle), "{label}: {m}");
    }
    assert_eq!(head_commit(&db).unwrap(), head);
    assert_eq!(live(&db), 0);
}

/// The rule follows renames of the element class and of its parameter.
#[test]
fn an_element_parameter_rule_follows_renames() {
    let dir = tempfile::tempdir().unwrap();
    let db = flex(dir.path(), "t.duckdb");
    save(&db, vec![flex_rule()]);
    save(
        &db,
        vec![
            SC::RenameClass {
                current: "connection".into(),
                new_name: "link".into(),
                description: None,
                allow_on_template: true,
            },
            SC::RenameParameter {
                class: "link".into(),
                current: "transfer_method".into(),
                new_name: "method".into(),
                description: None,
                allow_on_template: true,
            },
        ],
    );
    assert_eq!(
        view_of(&db, CNN),
        [
            s(&["method", "default", "", "both"]),
            s(&["method", "string", "unidirectional", "forward"]),
        ]
    );
    let r = save(
        &db,
        vec![element_rule(
            CNN,
            D::Both,
            "method",
            1,
            vec![(st("unidirectional"), D::Forward)],
        )],
    );
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDirection, E::NoOp)]);
}

/// Deleting the element's parameter: `cascade: false` is `Restricted`
/// naming `direction_rule` (preview and commit agree), `cascade: true`
/// closes the rule; dropping the rule in the same call lets it through.
/// Deleting the element class closes the rule with the arc class.
#[test]
fn deleting_the_element_parameter_or_class() {
    let dir = tempfile::tempdir().unwrap();
    let k = okey(ObjectKind::Parameter, Some("connection"), "transfer_method");

    let db = flex(dir.path(), "a.duckdb");
    save(&db, vec![flex_rule()]);
    let p = preview_object_deletes(&db, vec![k.clone()])
        .unwrap()
        .remove(0);
    let tables: Vec<&str> = p.blockers.iter().map(|b| b.table.as_str()).collect();
    assert_eq!(tables, ["direction_rule"]);
    let r = del_call(&db, Vec::new(), k.clone(), false).unwrap();
    let ObjectDeleteResult::Restricted { blockers } = &r.object_deletes[0].result else {
        panic!("expected Restricted: {:?}", r.object_deletes[0].result)
    };
    assert_eq!(blockers, &p.blockers);
    assert_eq!(live(&db), 2);
    let r = del_call(&db, Vec::new(), k.clone(), true).unwrap();
    assert!(matches!(
        r.object_deletes[0].result,
        ObjectDeleteResult::Deleted { .. }
    ));
    assert_eq!(live(&db), 0);
    assert!(class_id(&db, CNN) > 0, "the arc class stays");

    // R7.5: drop the rule and delete the parameter in one call.
    let db = flex(dir.path(), "b.duckdb");
    save(&db, vec![flex_rule()]);
    let r = del_call(&db, vec![drop_rule(CNN)], k.clone(), false).unwrap();
    assert!(
        matches!(
            r.object_deletes[0].result,
            ObjectDeleteResult::Deleted { .. }
        ),
        "{:?}",
        r.object_deletes[0].result
    );
    assert_eq!(live(&db), 0);

    // The element class: the arc class over it closes, and its rule.
    let db = flex(dir.path(), "c.duckdb");
    save(&db, vec![flex_rule()]);
    let r = del_call(
        &db,
        Vec::new(),
        okey(ObjectKind::Class, None, "connection"),
        true,
    )
    .unwrap();
    assert!(matches!(
        r.object_deletes[0].result,
        ObjectDeleteResult::Deleted { .. }
    ));
    assert_eq!(live(&db), 0);
    assert!(view_of(&db, CNN).is_empty());
}

/// A set of an element-parameter rule plus a delete of that parameter (by
/// name, on the element class) or of the element class is refused under
/// both `cascade` values, with nothing committed.
#[test]
fn a_set_and_a_delete_of_the_element_parameter_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let keys = [
        okey(ObjectKind::Parameter, Some("connection"), "transfer_method"),
        okey(ObjectKind::Class, None, "connection"),
    ];
    let mut n = 0;
    for key in &keys {
        for cascade in [false, true] {
            n += 1;
            let db = flex(dir.path(), &format!("g{n}.duckdb"));
            save(&db, vec![fixed(CNN, D::Both)]);
            let head = head_commit(&db).unwrap();
            let err = del_call(&db, vec![flex_rule()], key.clone(), cascade)
                .expect_err(&format!("{key:?}, cascade {cascade}"));
            assert!(
                matches!(&err, DbError::Api(m)
                    if m.contains("structurally referenced and object-deleted")
                        || m.contains("structural change of this call creates or revises")),
                "{key:?}, cascade {cascade}: {err:?}"
            );
            assert_eq!(head_commit(&db).unwrap(), head);
        }
    }
}

/// A parameter of the element class named by an element-parameter rule of
/// the call (a `NoOp` included) is spared by a purge of parameters.
#[test]
fn the_element_parameter_named_by_a_rule_survives_a_purge() {
    let dir = tempfile::tempdir().unwrap();
    let db = flex(dir.path(), "t.duckdb");
    save(&db, vec![flex_rule()]);
    purge_call(
        &db,
        vec![flex_rule()],
        PurgeScope::Parameters { class: None },
    );
    assert_eq!(
        rows(
            &db,
            "SELECT name FROM parameter_definition WHERE valid_to_commit IS NULL"
        ),
        [s(&["transfer_method"])]
    );
    assert_eq!(live(&db), 2);
}

/// Serde: `parameter_dimension` absent is `None` (existing JSON stays
/// valid); present, it is read.
#[test]
fn parameter_dimension_serde() {
    let d: ClassDirection = serde_json::from_str(r#"{"default": "both"}"#).unwrap();
    assert_eq!(d.parameter_dimension, None);
    let d: ClassDirection = serde_json::from_str(
        r#"{"default": "both", "parameter": "transfer_method", "parameter_dimension": 1,
            "values": [[{"Str": "unidirectional"}, "forward"]]}"#,
    )
    .unwrap();
    assert_eq!(d.parameter_dimension, Some(1));
    let SC::SetClassDirection {
        direction: Some(want),
        ..
    } = flex_rule()
    else {
        unreachable!()
    };
    assert_eq!(d, want);
}

/// Compaction and the history-free extract carry `parameter_dimension`.
#[test]
fn compaction_and_extract_carry_the_parameter_dimension() {
    use nodal_db_core::compaction::compact;
    use nodal_db_core::extract::{extract, ExtractOpts};
    let dir = tempfile::tempdir().unwrap();
    let db = flex(dir.path(), "t.duckdb");
    save(&db, vec![fixed(CNN, D::Reverse)]);
    save(&db, vec![flex_rule()]);
    let want = view7_of(&db, CNN);
    let history = |db: &Path| {
        rows(
            db,
            "SELECT value_kind, value_text, direction, coalesce(parameter_dimension::VARCHAR, \
             'NULL'), version::VARCHAR, (valid_to_commit IS NULL)::VARCHAR \
             FROM direction_rule ORDER BY valid_from_commit, value_kind, value_text",
        )
    };
    let before = history(&db);
    compact(&db).unwrap();
    assert_eq!(history(&db), before);
    assert_eq!(view7_of(&db, CNN), want);
    let out = dir.path().join("x.duckdb");
    extract(
        &db,
        &out,
        &ExtractOpts {
            as_of: None,
            user: U,
            note: None,
        },
    )
    .unwrap();
    let got: Vec<Vec<String>> = view7_of(&out, CNN)
        .into_iter()
        .map(|r| r[2..].to_vec())
        .collect();
    let want: Vec<Vec<String>> = want.into_iter().map(|r| r[2..].to_vec()).collect();
    assert_eq!(got, want);
}

/// Final review #3: an unchanged (`NoOp`) rule re-sent with a delete of the
/// parameter it reads is refused under both `cascade` values, whether the
/// parameter is the class's own or the element class's (one guard), with
/// nothing committed.
#[test]
fn an_unchanged_rule_and_a_delete_of_its_parameter_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut n = 0;
    for cascade in [false, true] {
        // (label, database, the stored rule re-sent, the parameter delete)
        let own = {
            n += 1;
            let db = fixture_named(dir.path(), &format!("own{n}.duckdb"));
            save(&db, vec![flow_rule()]);
            (
                "own",
                db,
                flow_rule(),
                okey(ObjectKind::Parameter, Some("link"), "flow_mode"),
            )
        };
        let element = {
            let db = flex(dir.path(), &format!("el{n}.duckdb"));
            save(&db, vec![flex_rule()]);
            (
                "element",
                db,
                flex_rule(),
                okey(ObjectKind::Parameter, Some("connection"), "transfer_method"),
            )
        };
        for (label, db, change, key) in [own, element] {
            let head = head_commit(&db).unwrap();
            let err = del_call(&db, vec![change], key, cascade)
                .expect_err(&format!("{label}, cascade {cascade}"));
            assert!(
                matches!(&err, DbError::Api(m)
                    if m.contains("structurally referenced and object-deleted")),
                "{label}, cascade {cascade}: {err:?}"
            );
            assert_eq!(
                head_commit(&db).unwrap(),
                head,
                "{label}: nothing committed"
            );
        }
    }
}
