//! Templates carry class colours and arc direction (editor layout and
//! display, slice E; REQ R6 with the owner's Q1 answer = "absent = no
//! opinion"): a class's `colors: {text, fill, outline}` (display mode
//! `default`) and `direction: {default, parameter, values}`. Re-applying the
//! same template does nothing; a changed template sets the declared keys
//! exactly and leaves a class without the key alone; `colors: {}` and
//! `direction: {default: none}` remove; undeclared classes are never
//! touched; `display_status` / `display_order` are never the template's.

use std::path::{Path, PathBuf};

use duckdb::Connection;

use nodal_db_core::api::commit_structural;
use nodal_db_core::error::DbError;
use nodal_db_core::schema_init::init_schema_with_default;
use nodal_db_core::template::ir::{normalized_model, validate};
use nodal_db_core::template::{
    apply, export, parse_str, plan, template_content_hash, ApplyOptions, ApplyOutcome,
    MigrationRegistry,
};
use nodal_db_core::types::{
    ClassDirection, Direction as D, DisplayStatus, Patch, StructuralChange as SC, WriteOptions,
    WriteReport,
};

const U: &str = "tester";

/// Version 1: node coloured (spellings to normalize), connection__node__node
/// mapped through flow_mode, unit__inputNode fixed `reverse`,
/// unit__outputNode with neither key.
const V1: &str = r##"
template: {name: net, version: "1"}
value_lists:
  - name: flow_modes
    members: [{value: one_way}, {value: two_way}]
classes:
  - name: node
    colors: {text: "#000000", fill: FFE0B0, outline: "#804000"}
  - name: unit
  - name: connection
  - name: connection__node__node
    dimensions: [connection, node, node]
    colors: {fill: "#AABBCC"}
    direction:
      default: both
      parameter: flow_mode
      values:
        - {value: one_way, direction: forward}
        - {value: two_way, direction: both}
    parameters:
      - name: flow_mode
        value_list: flow_modes
  - name: unit__inputNode
    dimensions: [unit, node]
    direction: {default: reverse}
  - name: unit__outputNode
    dimensions: [unit, node]
"##;

fn bump(text: &str, version: &str) -> String {
    text.replace(r#"version: "1""#, &format!(r#"version: "{version}""#))
}

fn try_apply(db: &Path, text: &str) -> Result<ApplyOutcome, DbError> {
    apply(
        db,
        &parse_str(text)?,
        &MigrationRegistry::new(),
        U,
        "apply",
        &ApplyOptions::default(),
    )
}

fn apply_text(db: &Path, text: &str) -> ApplyOutcome {
    try_apply(db, text).unwrap_or_else(|e| panic!("{e}"))
}

fn save(db: &Path, changes: Vec<SC>) -> WriteReport {
    commit_structural(db, changes, U, "s", WriteOptions::default()).unwrap()
}

fn fresh(dir: &Path, file: &str) -> PathBuf {
    let db = dir.join(file);
    init_schema_with_default(&db, Some("Base")).unwrap();
    db
}

/// Every row of `sql`, each column rendered as text (NULL as "NULL").
fn rows(db: &Path, sql: &str) -> Vec<String> {
    let conn = Connection::open(db).unwrap();
    let mut stmt = conn.prepare(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let out: Vec<String> = stmt
        .query_map([], |r| {
            let n = r.as_ref().column_count();
            let cols: Vec<String> = (0..n)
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
                .collect::<Result<_, duckdb::Error>>()?;
            Ok(cols.join(" "))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    drop(stmt);
    conn.close().unwrap();
    out
}

/// The `default`-mode display of `class`: status order text fill outline.
fn display(db: &Path, class: &str) -> String {
    let r = rows(
        db,
        &format!(
            "SELECT display_status, display_order, font_color, background_color, outline_color \
             FROM entity_class_display('default') WHERE entity_class = '{class}'"
        ),
    );
    assert_eq!(r.len(), 1, "{class}: {r:?}");
    r[0].clone()
}

/// The `class_direction` rows of `class`: parameter kind text direction.
fn rule_of(db: &Path, class: &str) -> Vec<String> {
    rows(
        db,
        &format!(
            "SELECT parameter, value_kind, value_text, direction FROM class_direction \
             WHERE class = '{class}' ORDER BY value_kind, value_text"
        ),
    )
}

fn s(v: &[&str]) -> Vec<String> {
    v.iter().map(|x| x.to_string()).collect()
}

const CNN: &str = "connection__node__node";

fn cnn_rule() -> Vec<String> {
    s(&[
        "flow_mode default  both",
        "flow_mode string one_way forward",
        "flow_mode string two_way both",
    ])
}

fn colours(class: &str, font: Option<&str>, fill: Option<&str>, outline: Option<&str>) -> SC {
    let p = |c: Option<&str>| match c {
        Some(c) => Patch::Set(c.to_string()),
        None => Patch::Clear,
    };
    SC::SetClassDisplay {
        mode: "default".into(),
        class: class.into(),
        display_status: None,
        display_order: Patch::Keep,
        font_color: p(font),
        background_color: p(fill),
        outline_color: p(outline),
        shape: Patch::Keep,
        size: Patch::Keep,
        badge: Patch::Keep,
    }
}

fn fixed(class: &str, d: D) -> SC {
    SC::SetClassDirection {
        class: class.into(),
        direction: Some(ClassDirection {
            default: d,
            parameter: None,
            parameter_dimension: None,
            values: Vec::new(),
        }),
    }
}

// --- R6.1 / R6.6: the first apply -------------------------------------------

#[test]
fn an_apply_creates_the_mode_and_sets_colours_and_rules() {
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path(), "t.duckdb");
    assert_eq!(rows(&db, "SELECT count(*) FROM display_mode"), s(&["0"]));
    let p = plan(&db, &parse_str(V1).unwrap()).unwrap();
    let shown = p.to_string();
    for needle in [
        "create display mode default",
        "set colours of node (mode default): text #000000, fill #ffe0b0, outline #804000",
        "set colours of connection__node__node (mode default): fill #aabbcc",
        "set direction of unit__inputNode: default reverse",
        "set direction of connection__node__node: default both; flow_mode: \"one_way\" \
         forward, \"two_way\" both",
    ] {
        assert!(shown.contains(needle), "{needle:?} missing from:\n{shown}");
    }
    assert!(!shown.contains("set colours of unit "), "{shown}");
    assert!(!shown.contains("direction of unit__outputNode"), "{shown}");
    // R6.6: the rule's parameter is created by the same apply.
    let out = apply_text(&db, V1);
    assert!(out.converged);
    assert_eq!(display(&db, "node"), "visible NULL #000000 #ffe0b0 #804000");
    assert_eq!(display(&db, CNN), "visible NULL NULL #aabbcc NULL");
    assert_eq!(display(&db, "unit"), "visible NULL NULL NULL NULL");
    assert_eq!(rule_of(&db, CNN), cnn_rule());
    assert_eq!(
        rule_of(&db, "unit__inputNode"),
        s(&["NULL default  reverse"])
    );
    assert!(rule_of(&db, "unit__outputNode").is_empty());
    // R6.1: the same template again does nothing.
    let again = apply_text(&db, V1);
    assert!(again.no_op && again.commits.is_empty());
}

#[test]
fn a_template_without_colours_creates_no_mode() {
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path(), "t.duckdb");
    let plain = "template: {name: p, version: \"1\"}\nclasses:\n  - name: a\n    colors: {}\n  \
                 - name: b\n  - name: a__b\n    dimensions: [a, b]\n    direction: {default: none}\n";
    let p = plan(&db, &parse_str(plain).unwrap()).unwrap();
    assert!(!p.to_string().contains("display mode"), "{p}");
    assert!(!p.to_string().contains("direction of"), "{p}");
    apply_text(&db, plain);
    assert_eq!(rows(&db, "SELECT count(*) FROM display_mode"), s(&["0"]));
    assert_eq!(rows(&db, "SELECT count(*) FROM direction_rule"), s(&["0"]));
}

// --- R6.1: re-applying --------------------------------------------------------

/// After v1: the user recolours node (and hides it, with an order),
/// colours unit and the undeclared class `extra`, sets a direction on
/// unit__outputNode (no key) and on unit__inputNode (declared reverse).
fn user_edits(db: &Path) {
    save(
        db,
        vec![
            SC::CreateClass {
                name: "extra".into(),
                dims: vec!["unit".into(), "node".into()],
                description: None,
                role: None,
            },
            colours("node", Some("#111111"), None, Some("#222222")),
            SC::SetClassDisplay {
                mode: "default".into(),
                class: "node".into(),
                display_status: Some(DisplayStatus::Hidden),
                display_order: Patch::Set(5),
                font_color: Patch::Keep,
                background_color: Patch::Keep,
                outline_color: Patch::Keep,
                shape: Patch::Keep,
                size: Patch::Keep,
                badge: Patch::Keep,
            },
            colours("unit", Some("#333333"), None, None),
            colours("extra", None, Some("#444444"), None),
            fixed("unit__outputNode", D::Forward),
            fixed("unit__inputNode", D::Both),
            fixed("extra", D::Reverse),
        ],
    );
}

#[test]
fn the_same_template_keeps_the_users_values() {
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path(), "t.duckdb");
    apply_text(&db, V1);
    user_edits(&db);
    let out = apply_text(&db, V1);
    assert!(out.no_op, "content-hash short-circuit");
    assert_eq!(display(&db, "node"), "hidden 5 #111111 NULL #222222");
    assert_eq!(rule_of(&db, "unit__inputNode"), s(&["NULL default  both"]));
}

#[test]
fn a_changed_template_sets_declared_keys_and_leaves_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path(), "t.duckdb");
    apply_text(&db, V1);
    user_edits(&db);
    let v2 = bump(V1, "2");
    let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
    let shown = p.to_string();
    assert!(!shown.contains("create display mode"), "{shown}");
    assert!(!shown.contains("set colours of unit "), "{shown}");
    assert!(!shown.contains("extra"), "{shown}");
    assert!(!shown.contains("unit__outputNode"), "{shown}");
    assert!(!shown.contains("connection__node__node"), "{shown}");
    apply_text(&db, &v2);
    // Declared keys: exactly the declared values; status and order kept.
    assert_eq!(display(&db, "node"), "hidden 5 #000000 #ffe0b0 #804000");
    assert_eq!(
        rule_of(&db, "unit__inputNode"),
        s(&["NULL default  reverse"])
    );
    // No key: no opinion.
    assert_eq!(display(&db, "unit"), "visible NULL #333333 NULL NULL");
    assert_eq!(
        rule_of(&db, "unit__outputNode"),
        s(&["NULL default  forward"])
    );
    // Undeclared class: untouched.
    assert_eq!(display(&db, "extra"), "visible NULL NULL #444444 NULL");
    assert_eq!(rule_of(&db, "extra"), s(&["NULL default  reverse"]));
    assert_eq!(rule_of(&db, CNN), cnn_rule());
    assert!(apply_text(&db, &v2).no_op);
}

#[test]
fn explicit_declarations_remove_colours_and_rules() {
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path(), "t.duckdb");
    apply_text(&db, V1);
    user_edits(&db);
    let v3 = bump(V1, "3")
        .replace(
            r##"colors: {text: "#000000", fill: FFE0B0, outline: "#804000"}"##,
            "colors: {}",
        )
        .replace(
            "direction: {default: reverse}",
            "direction: {default: none}",
        )
        .replace("  - name: unit\n", "  - name: unit\n    colors: {}\n")
        .replace(
            "  - name: unit__outputNode\n",
            "  - name: unit__outputNode\n    direction: {default: none}\n",
        );
    let p = plan(&db, &parse_str(&v3).unwrap()).unwrap();
    let shown = p.to_string();
    for needle in [
        "set colours of node (mode default): none",
        "set colours of unit (mode default): none",
        "set direction of unit__inputNode: drop",
        "set direction of unit__outputNode: drop",
    ] {
        assert!(shown.contains(needle), "{needle:?} missing from:\n{shown}");
    }
    apply_text(&db, &v3);
    // node keeps its row (hidden, order 5) without colours.
    assert_eq!(display(&db, "node"), "hidden 5 NULL NULL NULL");
    assert_eq!(display(&db, "unit"), "visible NULL NULL NULL NULL");
    assert!(rule_of(&db, "unit__inputNode").is_empty());
    assert!(rule_of(&db, "unit__outputNode").is_empty());
    // Undeclared: untouched.
    assert_eq!(display(&db, "extra"), "visible NULL NULL #444444 NULL");
    assert_eq!(rule_of(&db, "extra"), s(&["NULL default  reverse"]));
    assert!(apply_text(&db, &v3).no_op);
}

#[test]
fn a_changed_rule_and_partial_colours_replace_exactly() {
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path(), "t.duckdb");
    apply_text(&db, V1);
    let v2 = bump(V1, "2")
        .replace(
            r##"colors: {text: "#000000", fill: FFE0B0, outline: "#804000"}"##,
            "colors: {outline: \"#010203\"}",
        )
        .replace("        - {value: two_way, direction: both}\n", "")
        .replace("      default: both\n", "      default: reverse\n");
    apply_text(&db, &v2);
    assert_eq!(display(&db, "node"), "visible NULL NULL NULL #010203");
    assert_eq!(
        rule_of(&db, CNN),
        s(&[
            "flow_mode default  reverse",
            "flow_mode string one_way forward"
        ])
    );
}

// --- R6.2: validation ---------------------------------------------------------

fn validation_error(text: &str) -> String {
    match parse_str(text) {
        Err(e) => e.to_string(),
        Ok(t) => match validate(&t) {
            Err(e) => e.to_string(),
            Ok(_) => panic!("accepted:\n{text}"),
        },
    }
}

#[test]
fn template_validation_refuses_bad_colours_and_rules() {
    let cnn_dir = "    direction:\n      default: both\n      parameter: flow_mode\n      values:\n        - {value: one_way, direction: forward}\n        - {value: two_way, direction: both}\n";
    let cases: Vec<(String, &str)> = vec![
        (
            V1.replace("fill: FFE0B0", "fill: red"),
            r#"class "node": colors.fill "red" is not a colour (expected RRGGBB or #RRGGBB"#,
        ),
        (
            V1.replace(r##"outline: "#804000""##, r##"outline: "#80400""##),
            r##"class "node": colors.outline "#80400" is not a colour"##,
        ),
        (
            V1.replace("fill: FFE0B0", "background: FFE0B0"),
            "background",
        ),
        // An explicit null is refused: absent is the only "no opinion".
        // A bare key (nothing after the colon) is a null too (final
        // review #1), not the explicit removal `{}`.
        (
            V1.replace(r##"colors: {fill: "#AABBCC"}"##, "colors: ~"),
            "colors: null is not allowed; use {} to remove",
        ),
        (
            V1.replace(r##"colors: {fill: "#AABBCC"}"##, "colors:"),
            "colors: null is not allowed; use {} to remove",
        ),
        (
            V1.replace("direction: {default: reverse}", "direction: ~"),
            "direction: null is not allowed; use {default: none} to remove",
        ),
        (
            V1.replace("direction: {default: reverse}", "direction:"),
            "direction: null is not allowed; use {default: none} to remove",
        ),
        (
            V1.replace(
                "direction: {default: reverse}",
                "direction: {default: sideways}",
            ),
            "sideways",
        ),
        (
            V1.replace(
                "  - name: unit\n",
                "  - name: unit\n    direction: {default: forward}\n",
            ),
            r#"class "unit": direction: has 0 dimension(s); a direction needs at least two dimensions"#,
        ),
        (
            V1.replace("parameter: flow_mode", "parameter: nope"),
            r#"class "connection__node__node": direction: parameter "nope" is not a parameter the template declares on the class"#,
        ),
        (
            V1.replace("      parameter: flow_mode\n", ""),
            "values are mapped without a parameter",
        ),
        (
            V1.replace(
                cnn_dir,
                "    direction: {default: both, parameter: flow_mode}\n",
            ),
            r#"parameter "flow_mode" has no values"#,
        ),
        (
            V1.replace(
                "{value: two_way, direction: both}",
                "{value: three_way, direction: both}",
            ),
            r#"the string value "three_way" is not in the value list "flow_modes" of parameter "flow_mode""#,
        ),
        (
            V1.replace(
                "{value: two_way, direction: both}",
                "{value: 2, direction: both}",
            ),
            r#"the int value 2: parameter "flow_mode" does not declare int as a scalar type"#,
        ),
        (
            V1.replace(
                "{value: two_way, direction: both}",
                "{value: one_way, direction: both}",
            ),
            r#"the string value "one_way" is mapped twice"#,
        ),
        (
            V1.replace(
                "{value: two_way, direction: both}",
                "{value: 1.5, direction: both}",
            ),
            "a float value cannot be mapped",
        ),
    ];
    for (text, needle) in cases {
        let err = validation_error(&text);
        assert!(err.contains(needle), "{needle:?} not in: {err}");
    }
    // A `none`-only rule on a 0-D class is accepted (it is no rule).
    let ok = V1.replace(
        "  - name: unit\n",
        "  - name: unit\n    direction: {default: none}\n",
    );
    validate(&parse_str(&ok).unwrap()).unwrap();
}

// --- R6.3 / R6.4: the content hash -------------------------------------------

/// The content hash of the sample fixture (no colours, no direction),
/// pinned before slice E: templates without the keys keep their hash.
const SAMPLE: &str = include_str!("fixtures/template_sample.yaml");
const SAMPLE_HASH: &str = "b0824ba926965c08";

#[test]
fn templates_without_the_keys_keep_their_hash() {
    let t = parse_str(SAMPLE).unwrap();
    assert_eq!(template_content_hash(&t), SAMPLE_HASH);
    let m = normalized_model(&t).to_string();
    assert!(
        !m.contains("\"colors\"") && !m.contains("\"direction\""),
        "{m}"
    );
}

#[test]
fn colour_spellings_and_value_order_hash_alike() {
    let h = |t: &str| template_content_hash(&parse_str(t).unwrap());
    let base = h(V1);
    assert_eq!(base, h(&V1.replace("fill: FFE0B0", r##"fill: "#ffe0b0""##)));
    assert_eq!(
        base,
        h(&V1.replace(r##"text: "#000000""##, "text: \"000000\""))
    );
    let swapped = V1.replace(
        "        - {value: one_way, direction: forward}\n        - {value: two_way, direction: both}\n",
        "        - {value: two_way, direction: both}\n        - {value: one_way, direction: forward}\n",
    );
    assert_eq!(base, h(&swapped));
    // The keys are part of the hash: absent, cleared and set all differ.
    let cleared = V1.replace(
        r##"colors: {text: "#000000", fill: FFE0B0, outline: "#804000"}"##,
        "colors: {}",
    );
    let absent = V1.replace(
        "    colors: {text: \"#000000\", fill: FFE0B0, outline: \"#804000\"}\n",
        "",
    );
    assert_ne!(base, h(&cleared));
    assert_ne!(base, h(&absent));
    assert_ne!(h(&cleared), h(&absent));
    let dropped = V1.replace(
        "direction: {default: reverse}",
        "direction: {default: none}",
    );
    assert_ne!(base, h(&dropped));
}

// --- R6.5: export -------------------------------------------------------------

#[test]
fn export_writes_both_keys_and_round_trips() {
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path(), "a.duckdb");
    apply_text(&db, V1);
    // A hand-set fixed rule and colours on a class the template does not
    // mention are exported too.
    user_edits(&db);
    let (t, _) = export(&db).unwrap();
    let node = t.classes.iter().find(|c| c.name == "node").unwrap();
    let colours = node.colors.as_ref().expect("node colours exported");
    assert_eq!(colours.text.as_deref(), Some("#111111"));
    assert_eq!(colours.fill, None);
    assert_eq!(colours.outline.as_deref(), Some("#222222"));
    let cnn = t.classes.iter().find(|c| c.name == CNN).unwrap();
    let d = cnn.direction.as_ref().expect("rule exported");
    assert_eq!(d.default, D::Both);
    assert_eq!(d.parameter.as_deref(), Some("flow_mode"));
    assert_eq!(d.values.len(), 2);
    let conn_class = t.classes.iter().find(|c| c.name == "connection").unwrap();
    assert!(conn_class.colors.is_none() && conn_class.direction.is_none());
    let yaml = nodal_db_core::template::to_yaml(&t).unwrap();
    assert!(
        yaml.contains("colors:") && yaml.contains("direction:"),
        "{yaml}"
    );
    let p = plan(&db, &t).unwrap();
    // The user's edits change the content hash, so only the stamp moves.
    assert!(
        p.blocked.is_empty()
            && p.actions
                .iter()
                .all(|a| a.to_string().starts_with("stamp identity")),
        "the export round-trips on its source: {p}"
    );
    // Apply the export to an empty file: the same colours and rules.
    let db2 = fresh(dir.path(), "b.duckdb");
    apply(
        &db2,
        &parse_str(&yaml).unwrap(),
        &MigrationRegistry::new(),
        U,
        "apply",
        &ApplyOptions::default(),
    )
    .unwrap();
    let colours_sql = "SELECT entity_class, font_color, background_color, outline_color \
                       FROM entity_class_display('default') ORDER BY entity_class";
    let rules_sql = "SELECT class, parameter, value_kind, value_text, direction \
                     FROM class_direction ORDER BY class, value_kind, value_text";
    assert_eq!(rows(&db, colours_sql), rows(&db2, colours_sql));
    assert_eq!(rows(&db, rules_sql), rows(&db2, rules_sql));
}

// --- R6.7: a migration step drops the direction parameter -------------------

#[test]
fn dropping_the_direction_parameter_closes_the_rule() {
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path(), "t.duckdb");
    apply_text(&db, V1);
    let v2 = bump(V1, "2")
        .replace(
            "    direction:\n      default: both\n      parameter: flow_mode\n      values:\n        - {value: one_way, direction: forward}\n        - {value: two_way, direction: both}\n",
            "",
        )
        .replace(
            "    parameters:\n      - name: flow_mode\n        value_list: flow_modes\n",
            "",
        )
        + "migrations:\n  - from: \"1\"\n    to: \"2\"\n    steps:\n      - drop_parameter: {class: connection__node__node, parameter: flow_mode}\n";
    // The plan simulates the step: the rule is gone after it, so an
    // explicit drop has nothing left to do.
    let v2_none = v2.replace(
        "    dimensions: [connection, node, node]\n",
        "    dimensions: [connection, node, node]\n    direction: {default: none}\n",
    );
    let p = plan(&db, &parse_str(&v2_none).unwrap()).unwrap();
    assert!(!p.to_string().contains("set direction"), "{p}");
    let out = apply_text(&db, &v2);
    assert!(out.converged, "{:?}", out.plan.to_string());
    assert!(rule_of(&db, CNN).is_empty());
    // A template that declares a fixed rule over the dropped one.
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path(), "t.duckdb");
    apply_text(&db, V1);
    let v2_fixed = v2.replace(
        "    dimensions: [connection, node, node]\n",
        "    dimensions: [connection, node, node]\n    direction: {default: forward}\n",
    );
    let p = plan(&db, &parse_str(&v2_fixed).unwrap()).unwrap();
    assert!(p.blocked.is_empty(), "{p}");
    apply_text(&db, &v2_fixed);
    assert_eq!(rule_of(&db, CNN), s(&["NULL default  forward"]));
}

#[test]
fn moving_the_direction_parameter_away_closes_the_rule() {
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path(), "t.duckdb");
    apply_text(&db, V1);
    let v2 = bump(V1, "2")
        .replace(
            "    direction:\n      default: both\n      parameter: flow_mode\n      values:\n        - {value: one_way, direction: forward}\n        - {value: two_way, direction: both}\n",
            "",
        )
        .replace(
            "    parameters:\n      - name: flow_mode\n        value_list: flow_modes\n",
            "",
        )
        .replace(
            "  - name: unit\n",
            "  - name: unit\n    parameters:\n      - name: flow_mode\n        value_list: flow_modes\n",
        )
        + "migrations:\n  - from: \"1\"\n    to: \"2\"\n    steps:\n      - move_parameter: {name: flow_mode, from_class: connection__node__node, to_class: unit}\n";
    let v2_none = v2.replace(
        "    dimensions: [connection, node, node]\n",
        "    dimensions: [connection, node, node]\n    direction: {default: none}\n",
    );
    let p = plan(&db, &parse_str(&v2_none).unwrap()).unwrap();
    assert!(!p.to_string().contains("set direction"), "{p}");
    let out = apply_text(&db, &v2);
    assert!(out.converged, "{}", out.plan);
    assert!(
        out.notes
            .iter()
            .any(|n| n.contains("closed the direction rule")),
        "{:?}",
        out.notes
    );
    assert!(rule_of(&db, CNN).is_empty());
    assert!(rule_of(&db, "unit").is_empty());
}

// --- R6.8: hand edits on a template-stamped file ------------------------------

#[test]
fn hand_edits_on_a_stamped_file_need_no_flag() {
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path(), "t.duckdb");
    apply_text(&db, V1);
    save(
        &db,
        vec![
            colours(CNN, Some("#123456"), None, None),
            fixed(CNN, D::Reverse),
        ],
    );
    assert_eq!(display(&db, CNN), "visible NULL #123456 NULL NULL");
    assert_eq!(rule_of(&db, CNN), s(&["NULL default  reverse"]));
}

// --- Slice D2 (owner Q5): `direction.dimension` ---------------------------------

/// FlexTool: connection__node__node reads connection.transfer_method at
/// dimension 1; `unidirectional` → forward, every other value → both.
const FLEX: &str = r##"
template: {name: flex, version: "1"}
value_lists:
  - name: transfer_methods
    members: [{value: unidirectional}, {value: regular}, {value: exact}]
class_sets:
  - {name: endpoint, members: [node, unit]}
classes:
  - name: connection
    parameters:
      - name: transfer_method
        value_list: transfer_methods
  - name: node
  - name: unit
  - name: connection__node__node
    dimensions: [connection, node, node]
    direction:
      default: both
      parameter: transfer_method
      dimension: 1
      values:
        - {value: unidirectional, direction: forward}
  - name: connection__endpoint
    dimensions: [connection, {class_set: endpoint}]
"##;

const FLEX_DIR: &str = "    direction:\n      default: both\n      parameter: transfer_method\n      dimension: 1\n      values:\n        - {value: unidirectional, direction: forward}\n";

/// The `class_direction` rows of `class` with the dimension: parameter kind
/// text direction parameter_dimension.
fn rule7_of(db: &Path, class: &str) -> Vec<String> {
    rows(
        db,
        &format!(
            "SELECT parameter, value_kind, value_text, direction, parameter_dimension \
             FROM class_direction WHERE class = '{class}' ORDER BY value_kind, value_text"
        ),
    )
}

fn flex_rule7() -> Vec<String> {
    s(&[
        "transfer_method default  both 1",
        "transfer_method string unidirectional forward 1",
    ])
}

/// Load, apply, re-apply, export and apply the export elsewhere: the rule
/// reads the element's parameter throughout.
#[test]
fn an_element_parameter_rule_applies_exports_and_round_trips() {
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path(), "t.duckdb");
    let p = plan(&db, &parse_str(FLEX).unwrap()).unwrap();
    assert!(
        p.to_string().contains(
            "set direction of connection__node__node: default both; transfer_method at \
             dimension 1: \"unidirectional\" forward"
        ),
        "{p}"
    );
    apply_text(&db, FLEX);
    assert_eq!(rule7_of(&db, CNN), flex_rule7());
    // The same rule under a new version: nothing to do for the rule.
    let p = plan(&db, &parse_str(&bump(FLEX, "2")).unwrap()).unwrap();
    assert!(!p.to_string().contains("set direction"), "{p}");
    // Export: `dimension` is written, and the export round-trips.
    let (t, warnings) = export(&db).unwrap();
    assert!(warnings.is_empty(), "{warnings:?}");
    let d = t
        .classes
        .iter()
        .find(|c| c.name == CNN)
        .and_then(|c| c.direction.as_ref())
        .expect("rule exported");
    assert_eq!(d.parameter.as_deref(), Some("transfer_method"));
    assert_eq!(d.dimension, Some(1));
    let yaml = nodal_db_core::template::to_yaml(&t).unwrap();
    assert!(yaml.contains("dimension: 1"), "{yaml}");
    let p = plan(&db, &t).unwrap();
    assert!(
        p.blocked.is_empty()
            && p.actions
                .iter()
                .all(|a| a.to_string().starts_with("stamp identity")),
        "the export round-trips on its source: {p}"
    );
    let other = fresh(dir.path(), "o.duckdb");
    apply_text(&other, &yaml);
    assert_eq!(rule7_of(&other, CNN), flex_rule7());
    // A template moving the rule to a fixed one: the dimension goes too.
    let fixed_v = bump(FLEX, "3").replace(FLEX_DIR, "    direction: {default: forward}\n");
    apply_text(&db, &fixed_v);
    assert_eq!(rule7_of(&db, CNN), s(&["NULL default  forward NULL"]));
}

#[test]
fn template_validation_refuses_bad_element_parameter_rules() {
    let cases: Vec<(String, &str)> = vec![
        (
            FLEX.replace("dimension: 1", "dimension: 0"),
            r#"class "connection__node__node": direction: parameter dimension 0: dimensions count from 1"#,
        ),
        (
            FLEX.replace("dimension: 1", "dimension: 4"),
            "parameter dimension 4: the class has 3 dimensions",
        ),
        (
            FLEX.replace("dimension: 1", "dimension: 2"),
            r#"parameter "transfer_method" is not a parameter the template declares on class "node" (dimension 2)"#,
        ),
        (
            FLEX.replace("      dimension: 1\n", ""),
            r#"parameter "transfer_method" is not a parameter the template declares on the class"#,
        ),
        (
            FLEX.replace(FLEX_DIR, "    direction: {default: both, dimension: 1}\n"),
            "the parameter dimension 1 is given without a parameter",
        ),
        (
            FLEX.replace(
                "{value: unidirectional, direction: forward}",
                "{value: one_way, direction: forward}",
            ),
            r#"the string value "one_way" is not in the value list "transfer_methods" of parameter "transfer_method""#,
        ),
        (
            FLEX.replace(FLEX_DIR, "").replace(
                "    dimensions: [connection, {class_set: endpoint}]\n",
                &format!(
                    "    dimensions: [connection, {{class_set: endpoint}}]\n{}",
                    FLEX_DIR.replace("dimension: 1", "dimension: 2")
                ),
            ),
            r#"class "connection__endpoint": direction: dimension 2 is the class set "endpoint", not a class"#,
        ),
    ];
    for (text, needle) in cases {
        let err = validation_error(&text);
        assert!(err.contains(needle), "{needle:?} not in: {err}");
    }
}

/// `dimension` enters the hash only when present.
#[test]
fn the_dimension_enters_the_hash_only_when_present() {
    let m = normalized_model(&parse_str(FLEX).unwrap()).to_string();
    assert!(m.contains("\"dimension\":1"), "{m}");
    let m = normalized_model(&parse_str(V1).unwrap()).to_string();
    assert!(!m.contains("\"dimension\""), "{m}");
}

/// Dropping or moving the element's parameter in a migration closes the
/// rule that reads it (the plan simulates it).
#[test]
fn dropping_or_moving_the_element_parameter_closes_the_rule() {
    let no_param = |v: &str| {
        bump(FLEX, v).replace(FLEX_DIR, "").replace(
            "    parameters:\n      - name: transfer_method\n        value_list: transfer_methods\n",
            "",
        )
    };
    let with_none = |t: &str| {
        t.replace(
            "    dimensions: [connection, node, node]\n",
            "    dimensions: [connection, node, node]\n    direction: {default: none}\n",
        )
    };
    let dir = tempfile::tempdir().unwrap();

    let db = fresh(dir.path(), "drop.duckdb");
    apply_text(&db, FLEX);
    let v2 = no_param("2")
        + "migrations:\n  - from: \"1\"\n    to: \"2\"\n    steps:\n      - drop_parameter: {class: connection, parameter: transfer_method}\n";
    let p = plan(&db, &parse_str(&with_none(&v2)).unwrap()).unwrap();
    assert!(!p.to_string().contains("set direction"), "{p}");
    let out = apply_text(&db, &v2);
    assert!(out.converged, "{}", out.plan);
    assert!(rule_of(&db, CNN).is_empty());

    let db = fresh(dir.path(), "move.duckdb");
    apply_text(&db, FLEX);
    let v2 = no_param("2").replace(
        "  - name: unit\n",
        "  - name: unit\n    parameters:\n      - name: transfer_method\n        value_list: transfer_methods\n",
    ) + "migrations:\n  - from: \"1\"\n    to: \"2\"\n    steps:\n      - move_parameter: {name: transfer_method, from_class: connection, to_class: unit}\n";
    let p = plan(&db, &parse_str(&with_none(&v2)).unwrap()).unwrap();
    assert!(!p.to_string().contains("set direction"), "{p}");
    let out = apply_text(&db, &v2);
    assert!(out.converged, "{}", out.plan);
    assert!(
        out.notes
            .iter()
            .any(|n| n.contains("closed the direction rule of connection__node__node")),
        "{:?}",
        out.notes
    );
    assert!(rule_of(&db, CNN).is_empty());
}

// --- Final review round -------------------------------------------------------

/// Final review #2: `rename_parameter` with `on_collision: drop_source`
/// closes the source parameter and with it the rule reading it; the plan
/// simulates that, so plan and apply agree.
#[test]
fn a_collision_rename_closing_the_direction_parameter_closes_the_rule() {
    let v1 = r##"
template: {name: r, version: "1"}
value_lists:
  - name: modes
    members: [{value: x}, {value: y}]
classes:
  - name: node
  - name: link
    dimensions: [node, node]
    parameters:
      - {name: a, value_list: modes}
      - {name: b, value_list: modes}
"##;
    let v2 = bump(v1, "2").replace("      - {name: a, value_list: modes}\n", "")
        + "migrations:\n  - from: \"1\"\n    to: \"2\"\n    steps:\n      - rename_parameter: {class: link, from: a, to: b, on_collision: drop_source}\n";
    let v2_none = v2.replace(
        "    dimensions: [node, node]\n",
        "    dimensions: [node, node]\n    direction: {default: none}\n",
    );
    let user_rule = SC::SetClassDirection {
        class: "link".into(),
        direction: Some(ClassDirection {
            default: D::Both,
            parameter: Some("a".into()),
            parameter_dimension: None,
            values: vec![(
                nodal_db_core::types::ScalarValue::Str("x".into()),
                D::Forward,
            )],
        }),
    };
    let dir = tempfile::tempdir().unwrap();
    for (file, text) in [("none.duckdb", &v2_none), ("absent.duckdb", &v2)] {
        let db = fresh(dir.path(), file);
        apply_text(&db, v1);
        save(&db, vec![user_rule.clone()]);
        assert_eq!(rule_of(&db, "link").len(), 2);
        let p = plan(&db, &parse_str(text).unwrap()).unwrap();
        assert!(!p.to_string().contains("set direction"), "{file}: {p}");
        let out = apply_text(&db, text);
        assert!(out.converged, "{file}: {}", out.plan);
        assert!(
            !out.plan.to_string().contains("set direction"),
            "{file}: the apply's plan agrees: {}",
            out.plan
        );
        assert!(rule_of(&db, "link").is_empty(), "{file}");
    }
}

/// Final review #4: `rename_list_member` rewrites the mapped value of every
/// direction rule whose parameter uses the list (the class's own parameter
/// or an element's), versioned (the old row closed, a successor written);
/// the plan shows it and simulates it.
#[test]
fn a_list_member_rename_rewrites_direction_mappings() {
    let dir = tempfile::tempdir().unwrap();

    // An element-parameter rule the template has no opinion on (Q1).
    let v1 = FLEX.replace(FLEX_DIR, "");
    let db = fresh(dir.path(), "el.duckdb");
    apply_text(&db, &v1);
    save(
        &db,
        vec![SC::SetClassDirection {
            class: CNN.into(),
            direction: Some(ClassDirection {
                default: D::Both,
                parameter: Some("transfer_method".into()),
                parameter_dimension: Some(1),
                values: vec![(
                    nodal_db_core::types::ScalarValue::Str("unidirectional".into()),
                    D::Forward,
                )],
            }),
        }],
    );
    let v2 = bump(&v1, "2").replace("{value: unidirectional}", "{value: one_way}")
        + "migrations:\n  - from: \"1\"\n    to: \"2\"\n    steps:\n      - rename_list_member: {list: transfer_methods, from: unidirectional, to: one_way}\n";
    let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
    assert!(
        p.to_string()
            .contains("remaps the direction rule of connection__node__node"),
        "{p}"
    );
    let out = apply_text(&db, &v2);
    assert!(out.converged, "{}", out.plan);
    assert!(
        out.notes
            .iter()
            .any(|n| n.contains("direction rule of connection__node__node")),
        "{:?}",
        out.notes
    );
    assert_eq!(
        rule7_of(&db, CNN),
        s(&[
            "transfer_method default  both 1",
            "transfer_method string one_way forward 1",
        ])
    );
    // Versioned: the old mapping is closed, not rewritten in place.
    assert_eq!(
        rows(
            &db,
            "SELECT value_text, CASE WHEN valid_to_commit IS NULL THEN 'live' ELSE 'closed' END \
             FROM direction_rule WHERE value_kind = 'string' ORDER BY valid_from_commit"
        ),
        s(&["unidirectional closed", "one_way live"])
    );

    // A template-declared own-parameter rule: the template maps the new
    // member, and the simulation remaps the old one, so the plan has no
    // direction action and the apply converges on the same rows.
    let db = fresh(dir.path(), "own.duckdb");
    apply_text(&db, V1);
    let v2 = bump(V1, "2").replace("one_way", "single")
        + "migrations:\n  - from: \"1\"\n    to: \"2\"\n    steps:\n      - rename_list_member: {list: flow_modes, from: one_way, to: single}\n";
    let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
    assert!(!p.to_string().contains("+ set direction"), "{p}");
    assert!(
        p.to_string()
            .contains("remaps the direction rule of connection__node__node"),
        "{p}"
    );
    let out = apply_text(&db, &v2);
    assert!(out.converged, "{}", out.plan);
    assert!(
        !out.plan.to_string().contains("+ set direction"),
        "{}",
        out.plan
    );
    assert_eq!(
        rule_of(&db, CNN),
        s(&[
            "flow_mode default  both",
            "flow_mode string single forward",
            "flow_mode string two_way both",
        ])
    );
}

// --- the class shape (core request 2026-12-28, S5) --------------------------

/// connection is drawn as a dot; node has colours; unit has neither key.
const SH: &str = r##"
template: {name: shapes, version: "1"}
classes:
  - name: node
    colors: {fill: "#ffe0b0"}
  - name: connection
    shape: dot
  - name: unit
"##;

/// The `default`-mode shape of `class`.
fn shape_of(db: &Path, class: &str) -> String {
    let r = rows(
        db,
        &format!(
            "SELECT shape FROM entity_class_display('default') WHERE entity_class = '{class}'"
        ),
    );
    assert_eq!(r.len(), 1, "{class}: {r:?}");
    r[0].clone()
}

fn set_shape(class: &str, v: &str) -> SC {
    SC::SetClassDisplay {
        mode: "default".into(),
        class: class.into(),
        display_status: None,
        display_order: Patch::Keep,
        font_color: Patch::Keep,
        background_color: Patch::Keep,
        outline_color: Patch::Keep,
        shape: Patch::Set(v.into()),
        size: Patch::Keep,
        badge: Patch::Keep,
    }
}

/// S5.3, S5.4: the first apply creates the mode for a declared shape and
/// sets it (plan line); the same template again does nothing.
#[test]
fn an_apply_sets_declared_shapes() {
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path(), "t.duckdb");
    let p = plan(&db, &parse_str(SH).unwrap()).unwrap();
    let shown = p.to_string();
    assert!(shown.contains("create display mode default"), "{shown}");
    assert!(
        shown.contains("set shape of connection (mode default): dot"),
        "{shown}"
    );
    assert!(!shown.contains("set shape of node"), "{shown}");
    assert!(!shown.contains("set shape of unit"), "{shown}");
    apply_text(&db, SH);
    assert_eq!(shape_of(&db, "connection"), "dot");
    assert_eq!(shape_of(&db, "node"), "NULL");
    assert_eq!(display(&db, "node"), "visible NULL NULL #ffe0b0 NULL");
    let again = apply_text(&db, SH);
    assert!(again.no_op && again.commits.is_empty());
}

/// S5.3: a shape alone creates the mode; `shape: none` never does.
#[test]
fn a_shape_creates_the_mode_and_none_does_not() {
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path(), "a.duckdb");
    let only = "template: {name: p, version: \"1\"}\nclasses:\n  - name: a\n    shape: Dot\n";
    let p = plan(&db, &parse_str(only).unwrap()).unwrap();
    assert!(p.to_string().contains("create display mode default"), "{p}");
    apply_text(&db, only);
    assert_eq!(shape_of(&db, "a"), "dot");
    let db = fresh(dir.path(), "b.duckdb");
    let none = "template: {name: p, version: \"1\"}\nclasses:\n  - name: a\n    shape: none\n";
    let p = plan(&db, &parse_str(none).unwrap()).unwrap();
    assert!(!p.to_string().contains("display mode"), "{p}");
    assert!(!p.to_string().contains("set shape"), "{p}");
    apply_text(&db, none);
    assert_eq!(rows(&db, "SELECT count(*) FROM display_mode"), s(&["0"]));
}

/// S5.1, S5.2, S5.4: on a file where the user set shapes (and a status and
/// order), a changed template keeps a class without the key, sets a declared
/// shape, removes on `none`; `colors: {}` keeps the shape and `shape: none`
/// keeps the colours; status and order stay. Undeclared classes untouched.
#[test]
fn a_changed_template_sets_keeps_and_removes_shapes() {
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path(), "t.duckdb");
    apply_text(&db, SH);
    save(
        &db,
        vec![
            SC::CreateClass {
                name: "extra".into(),
                dims: Vec::new(),
                description: None,
                role: None,
            },
            set_shape("unit", "hexagon"),
            set_shape("connection", "hexagon"),
            set_shape("node", "dot"),
            set_shape("extra", "dot"),
            SC::SetClassDisplay {
                mode: "default".into(),
                class: "node".into(),
                display_status: Some(DisplayStatus::Hidden),
                display_order: Patch::Set(5),
                font_color: Patch::Keep,
                background_color: Patch::Keep,
                outline_color: Patch::Keep,
                shape: Patch::Keep,
                size: Patch::Keep,
                badge: Patch::Keep,
            },
            colours("connection", Some("#010101"), None, None),
        ],
    );
    // node: shape none (colours kept); connection: dot again, colours: {}
    // (shape set, colours removed); unit: no key.
    let v2 = bump(SH, "2")
        .replace(
            "    colors: {fill: \"#ffe0b0\"}\n",
            "    colors: {fill: \"#ffe0b0\"}\n    shape: none\n",
        )
        .replace("    shape: dot\n", "    shape: dot\n    colors: {}\n");
    let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
    let shown = p.to_string();
    for needle in [
        "set shape of node (mode default): none",
        "set shape of connection (mode default): dot",
        "set colours of connection (mode default): none",
    ] {
        assert!(shown.contains(needle), "{needle:?} missing from:\n{shown}");
    }
    assert!(!shown.contains("of unit"), "{shown}");
    assert!(!shown.contains("extra"), "{shown}");
    assert!(!shown.contains("set colours of node"), "{shown}");
    apply_text(&db, &v2);
    assert_eq!(shape_of(&db, "node"), "NULL");
    assert_eq!(display(&db, "node"), "hidden 5 NULL #ffe0b0 NULL");
    assert_eq!(shape_of(&db, "connection"), "dot");
    assert_eq!(display(&db, "connection"), "visible NULL NULL NULL NULL");
    assert_eq!(shape_of(&db, "unit"), "hexagon");
    assert_eq!(shape_of(&db, "extra"), "dot");
    assert!(apply_text(&db, &v2).no_op);
    // A changed template (a new class) sets the declared shape again; one
    // with `colors: {}` and no `shape` key keeps the user's shape. (The same
    // content under a new version is a content-hash no-op.)
    let v3 = v2.replace(r#"version: "2""#, r#"version: "3""#) + "  - name: other\n";
    save(&db, vec![set_shape("connection", "hexagon")]);
    apply_text(&db, &v3);
    assert_eq!(shape_of(&db, "connection"), "dot");
    let v4 = v3
        .replace(r#"version: "3""#, r#"version: "4""#)
        .replace("    shape: dot\n", "");
    save(&db, vec![set_shape("connection", "hexagon")]);
    apply_text(&db, &v4);
    assert_eq!(
        shape_of(&db, "connection"),
        "hexagon",
        "colors: {{}} keeps it"
    );
}

/// S5 table rows 4, S5.5: null and a bare key are refused; an unknown word
/// names the class and the words.
#[test]
fn template_validation_refuses_bad_shapes() {
    let cases: Vec<(String, &str)> = vec![
        (
            SH.replace("shape: dot", "shape: ~"),
            "shape: null is not allowed; use none to remove",
        ),
        (
            SH.replace("shape: dot", "shape:"),
            "shape: null is not allowed; use none to remove",
        ),
        (
            SH.replace("shape: dot", "shape: null"),
            "shape: null is not allowed; use none to remove",
        ),
        (
            SH.replace("shape: dot", "shape: blob"),
            r#"class "connection": shape "blob" is not a shape (expected hexagon, dot or hidden, or none to remove)"#,
        ),
        (
            SH.replace("shape: dot", "shape: \"\""),
            r#"class "connection": shape "" is not a shape"#,
        ),
    ];
    for (text, needle) in cases {
        let err = validation_error(&text);
        assert!(err.contains(needle), "{needle:?} not in: {err}");
    }
}

/// S5.6: a template without the key keeps its hash; `Dot` and `dot` hash
/// alike; `shape: none` is in the hash.
#[test]
fn shape_spellings_hash_alike_and_none_counts() {
    let h = |t: &str| template_content_hash(&parse_str(t).unwrap());
    let base = h(SH);
    assert_eq!(base, h(&SH.replace("shape: dot", "shape: Dot")));
    assert_eq!(base, h(&SH.replace("shape: dot", "shape: DOT")));
    let absent = h(&SH.replace("    shape: dot\n", ""));
    let none = h(&SH.replace("shape: dot", "shape: none"));
    let hex = h(&SH.replace("shape: dot", "shape: hexagon"));
    assert_ne!(base, absent);
    assert_ne!(base, none);
    assert_ne!(none, absent);
    assert_ne!(base, hex);
    assert_eq!(none, h(&SH.replace("shape: dot", "shape: None")));
    let m = normalized_model(&parse_str(SAMPLE).unwrap()).to_string();
    assert!(!m.contains("\"shape\""), "{m}");
}

/// S5.7: export writes `shape` when set and leaves it out when not; an
/// unknown stored word is left out with a warning; the export applied to
/// an empty file gives the same shapes.
#[test]
fn export_writes_shapes_and_round_trips() {
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path(), "a.duckdb");
    apply_text(&db, SH);
    save(&db, vec![set_shape("node", "hexagon")]);
    let (t, warnings) = export(&db).unwrap();
    let get = |t: &nodal_db_core::template::ir::Template, n: &str| {
        t.classes
            .iter()
            .find(|c| c.name == n)
            .unwrap()
            .shape
            .clone()
    };
    assert_eq!(get(&t, "connection").as_deref(), Some("dot"));
    assert_eq!(get(&t, "node").as_deref(), Some("hexagon"));
    assert_eq!(get(&t, "unit"), None);
    assert!(
        !warnings.iter().any(|w| w.contains("shape")),
        "{warnings:?}"
    );
    let yaml = nodal_db_core::template::to_yaml(&t).unwrap();
    assert!(yaml.contains("shape: dot"), "{yaml}");
    let db2 = fresh(dir.path(), "b.duckdb");
    apply_text(&db2, &yaml);
    let sql = "SELECT entity_class, shape FROM entity_class_display('default') \
               ORDER BY entity_class";
    assert_eq!(rows(&db, sql), rows(&db2, sql));
    // An unknown stored word: left out with a warning; the export applies.
    let conn = Connection::open(&db).unwrap();
    conn.execute_batch(
        "UPDATE entity_class_display_mode SET shape = 'star' \
         WHERE valid_to_commit IS NULL AND entity_class_id = \
           (SELECT id FROM entity_class WHERE cur_name = 'node')",
    )
    .unwrap();
    conn.close().unwrap();
    let (t, warnings) = export(&db).unwrap();
    assert_eq!(get(&t, "node"), None);
    assert!(
        warnings
            .iter()
            .any(|w| w.contains("node") && w.contains("\"star\"")),
        "{warnings:?}"
    );
    let yaml = nodal_db_core::template::to_yaml(&t).unwrap();
    let db3 = fresh(dir.path(), "c.duckdb");
    apply_text(&db3, &yaml);
    assert_eq!(shape_of(&db3, "node"), "NULL");
    assert_eq!(shape_of(&db3, "connection"), "dot");
}

/// S5.8: a hand-set shape on a template-stamped file needs no flag.
#[test]
fn a_hand_set_shape_on_a_stamped_file_needs_no_flag() {
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path(), "t.duckdb");
    apply_text(&db, SH);
    save(&db, vec![set_shape("connection", "hexagon")]);
    assert_eq!(shape_of(&db, "connection"), "hexagon");
}

/// Size (owner add-on), the rules of `shape`: a declared size sets it (and
/// creates the mode), absent keeps, `none` removes, independent of the
/// shape; null and unknown words are refused; spellings hash alike; export
/// writes it and leaves an unknown stored size out with a warning.
#[test]
fn template_sizes_follow_the_shape_rules() {
    let sized = "template: {name: z, version: \"1\"}\nclasses:\n  - name: node\n    \
                 size: Large\n    shape: dot\n  - name: unit\n";
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path(), "t.duckdb");
    let p = plan(&db, &parse_str(sized).unwrap()).unwrap();
    let shown = p.to_string();
    for needle in [
        "create display mode default",
        "set size of node (mode default): large",
        "set shape of node (mode default): dot",
    ] {
        assert!(shown.contains(needle), "{needle:?} missing from:\n{shown}");
    }
    apply_text(&db, sized);
    let size_of = |class: &str| {
        rows(
            &db,
            &format!(
                "SELECT size FROM entity_class_display('default') WHERE entity_class = '{class}'"
            ),
        )
    };
    assert_eq!(size_of("node"), s(&["large"]));
    assert_eq!(shape_of(&db, "node"), "dot");
    // The user sizes unit; a changed template removes node's size only.
    save(
        &db,
        vec![SC::SetClassDisplay {
            mode: "default".into(),
            class: "unit".into(),
            display_status: None,
            display_order: Patch::Keep,
            font_color: Patch::Keep,
            background_color: Patch::Keep,
            outline_color: Patch::Keep,
            shape: Patch::Keep,
            size: Patch::Set("small".into()),
            badge: Patch::Keep,
        }],
    );
    let v2 = sized
        .replace("version: \"1\"", "version: \"2\"")
        .replace("size: Large", "size: none");
    let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
    assert!(
        p.to_string()
            .contains("set size of node (mode default): none"),
        "{p}"
    );
    assert!(!p.to_string().contains("shape of"), "{p}");
    apply_text(&db, &v2);
    assert_eq!(size_of("node"), s(&["NULL"]));
    assert_eq!(shape_of(&db, "node"), "dot", "the shape stays");
    assert_eq!(size_of("unit"), s(&["small"]), "no key: kept");
    // Refusals.
    for (text, needle) in [
        (
            sized.replace("size: Large", "size: ~"),
            "size: null is not allowed; use none to remove",
        ),
        (
            sized.replace("size: Large", "size:"),
            "size: null is not allowed; use none to remove",
        ),
        (
            sized.replace("size: Large", "size: huge"),
            r#"class "node": size "huge" is not a size (expected small, normal or large"#,
        ),
        (
            sized.replace("size: Large", "size: dot"),
            r#"size "dot" is not a size"#,
        ),
    ] {
        let err = validation_error(&text);
        assert!(err.contains(needle), "{needle:?} not in: {err}");
    }
    // Hash.
    let h = |t: &str| template_content_hash(&parse_str(t).unwrap());
    assert_eq!(h(sized), h(&sized.replace("size: Large", "size: large")));
    assert_ne!(h(sized), h(&sized.replace("    size: Large\n", "")));
    assert_ne!(h(sized), h(&sized.replace("size: Large", "size: none")));
    // Export: written; an unknown stored size left out with a warning.
    save(
        &db,
        vec![SC::SetClassDisplay {
            mode: "default".into(),
            class: "node".into(),
            display_status: None,
            display_order: Patch::Keep,
            font_color: Patch::Keep,
            background_color: Patch::Keep,
            outline_color: Patch::Keep,
            shape: Patch::Keep,
            size: Patch::Set("normal".into()),
            badge: Patch::Keep,
        }],
    );
    let (t, warnings) = export(&db).unwrap();
    let size = |n: &str| t.classes.iter().find(|c| c.name == n).unwrap().size.clone();
    assert_eq!(size("node").as_deref(), Some("normal"));
    assert_eq!(size("unit").as_deref(), Some("small"));
    assert!(!warnings.iter().any(|w| w.contains("size")), "{warnings:?}");
    let yaml = nodal_db_core::template::to_yaml(&t).unwrap();
    let other = fresh(dir.path(), "o.duckdb");
    apply_text(&other, &yaml);
    let sql = "SELECT entity_class, shape, size FROM entity_class_display('default') \
               ORDER BY entity_class";
    assert_eq!(rows(&db, sql), rows(&other, sql));
    let conn = Connection::open(&db).unwrap();
    conn.execute_batch(
        "UPDATE entity_class_display_mode SET size = 'huge' WHERE valid_to_commit IS NULL",
    )
    .unwrap();
    conn.close().unwrap();
    let (t, warnings) = export(&db).unwrap();
    assert!(t.classes.iter().all(|c| c.size.is_none()));
    assert!(
        warnings.iter().any(|w| w.contains("size \"huge\"")),
        "{warnings:?}"
    );
}

// --- schema 13: the shape `hidden` and the class badge ---------------------------

/// `shape: hidden` is a shape like the others: any case, set by the apply,
/// hashed like `hidden`, exported, `none` removes it; it never touches the
/// display status.
#[test]
fn a_template_shape_can_be_hidden() {
    let hid = SH.replace("shape: dot", "shape: Hidden");
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path(), "t.duckdb");
    let p = plan(&db, &parse_str(&hid).unwrap()).unwrap();
    assert!(
        p.to_string()
            .contains("set shape of connection (mode default): hidden"),
        "{p}"
    );
    apply_text(&db, &hid);
    assert_eq!(shape_of(&db, "connection"), "hidden");
    assert_eq!(display(&db, "connection"), "visible NULL NULL NULL NULL");
    let h = |t: &str| template_content_hash(&parse_str(t).unwrap());
    assert_eq!(h(&hid), h(&SH.replace("shape: dot", "shape: hidden")));
    assert_ne!(h(&hid), h(SH));
    let (t, _) = export(&db).unwrap();
    let c = t.classes.iter().find(|c| c.name == "connection").unwrap();
    assert_eq!(c.shape.as_deref(), Some("hidden"));
    let v2 = bump(&hid, "2").replace("shape: Hidden", "shape: none");
    apply_text(&db, &v2);
    assert_eq!(shape_of(&db, "connection"), "NULL");
}

/// Badge (schema 13), the rules of `size`: a declared badge sets it (and
/// creates the mode), absent keeps, `none` removes, independent of the
/// shape and the size; null and unknown words are refused; spellings hash
/// alike, absent and `none` differ; export writes it and leaves an unknown
/// stored badge out with a warning; its own plan line.
#[test]
fn template_badges_follow_the_size_rules() {
    let badged = "template: {name: b, version: \"1\"}\nclasses:\n  - name: node\n    \
                  badge: On\n    size: large\n  - name: unit\n";
    let dir = tempfile::tempdir().unwrap();
    let db = fresh(dir.path(), "t.duckdb");
    let p = plan(&db, &parse_str(badged).unwrap()).unwrap();
    let shown = p.to_string();
    for needle in [
        "create display mode default",
        "set badge of node (mode default): on",
        "set size of node (mode default): large",
    ] {
        assert!(shown.contains(needle), "{needle:?} missing from:\n{shown}");
    }
    assert!(!shown.contains("of unit"), "{shown}");
    apply_text(&db, badged);
    let col = |class: &str, column: &str| {
        rows(
            &db,
            &format!(
                "SELECT {column} FROM entity_class_display('default') \
                 WHERE entity_class = '{class}'"
            ),
        )
    };
    assert_eq!(col("node", "badge"), s(&["on"]));
    assert_eq!(col("node", "size"), s(&["large"]));
    assert!(apply_text(&db, badged).no_op);
    // A badge alone creates the mode; `badge: none` never does.
    let alone = "template: {name: p, version: \"1\"}\nclasses:\n  - name: a\n    badge: off\n";
    let db_a = fresh(dir.path(), "a.duckdb");
    assert!(plan(&db_a, &parse_str(alone).unwrap())
        .unwrap()
        .to_string()
        .contains("create display mode default"));
    apply_text(&db_a, alone);
    assert_eq!(
        rows(
            &db_a,
            "SELECT badge FROM entity_class_display('default') WHERE entity_class = 'a'"
        ),
        s(&["off"])
    );
    let db_b = fresh(dir.path(), "b.duckdb");
    let none = alone.replace("badge: off", "badge: none");
    let p = plan(&db_b, &parse_str(&none).unwrap()).unwrap();
    assert!(!p.to_string().contains("display mode"), "{p}");
    assert!(!p.to_string().contains("set badge"), "{p}");
    // The user badges unit; a changed template removes node's badge only.
    save(
        &db,
        vec![SC::SetClassDisplay {
            mode: "default".into(),
            class: "unit".into(),
            display_status: None,
            display_order: Patch::Keep,
            font_color: Patch::Keep,
            background_color: Patch::Keep,
            outline_color: Patch::Keep,
            shape: Patch::Keep,
            size: Patch::Keep,
            badge: Patch::Set("off".into()),
        }],
    );
    let v2 = badged
        .replace("version: \"1\"", "version: \"2\"")
        .replace("badge: On", "badge: none");
    let p = plan(&db, &parse_str(&v2).unwrap()).unwrap();
    assert!(
        p.to_string()
            .contains("set badge of node (mode default): none"),
        "{p}"
    );
    assert!(!p.to_string().contains("size of"), "{p}");
    apply_text(&db, &v2);
    assert_eq!(col("node", "badge"), s(&["NULL"]));
    assert_eq!(col("node", "size"), s(&["large"]), "the size stays");
    assert_eq!(col("unit", "badge"), s(&["off"]), "no key: kept");
    // Refusals.
    for (text, needle) in [
        (
            badged.replace("badge: On", "badge: ~"),
            "badge: null is not allowed; use none to remove",
        ),
        (
            badged.replace("badge: On", "badge:"),
            "badge: null is not allowed; use none to remove",
        ),
        (
            badged.replace("badge: On", "badge: yes"),
            r#"class "node": badge "yes" is not a badge (expected on or off, or none to remove)"#,
        ),
        (
            badged.replace("badge: On", "badge: hidden"),
            r#"badge "hidden" is not a badge"#,
        ),
    ] {
        let err = validation_error(&text);
        assert!(err.contains(needle), "{needle:?} not in: {err}");
    }
    // Hash: spellings alike; absent, `none` and `off` all differ.
    let h = |t: &str| template_content_hash(&parse_str(t).unwrap());
    assert_eq!(h(badged), h(&badged.replace("badge: On", "badge: on")));
    let absent = h(&badged.replace("    badge: On\n", ""));
    let none = h(&badged.replace("badge: On", "badge: none"));
    let off = h(&badged.replace("badge: On", "badge: off"));
    assert_ne!(h(badged), absent);
    assert_ne!(h(badged), none);
    assert_ne!(none, absent);
    assert_ne!(off, absent);
    assert_ne!(off, h(badged));
    let m = normalized_model(&parse_str(SAMPLE).unwrap()).to_string();
    assert!(!m.contains("\"badge\""), "{m}");
    // Export: written; round-trips; an unknown stored badge left out with a
    // warning.
    let (t, warnings) = export(&db).unwrap();
    let badge = |n: &str| {
        t.classes
            .iter()
            .find(|c| c.name == n)
            .unwrap()
            .badge
            .clone()
    };
    assert_eq!(badge("node"), None);
    assert_eq!(badge("unit").as_deref(), Some("off"));
    assert!(
        !warnings.iter().any(|w| w.contains("badge")),
        "{warnings:?}"
    );
    let yaml = nodal_db_core::template::to_yaml(&t).unwrap();
    // Written plain; the loader reads `off` into the string field as the
    // word (a YAML 1.1 reader would take it for a boolean: see the
    // round-trip below, which is what nodal-db promises).
    assert!(yaml.contains("badge: off"), "{yaml}");
    let other = fresh(dir.path(), "o.duckdb");
    apply_text(&other, &yaml);
    let sql = "SELECT entity_class, shape, size, badge FROM entity_class_display('default') \
               ORDER BY entity_class";
    assert_eq!(rows(&db, sql), rows(&other, sql));
    let conn = Connection::open(&db).unwrap();
    conn.execute_batch(
        "UPDATE entity_class_display_mode SET badge = 'blink' WHERE valid_to_commit IS NULL",
    )
    .unwrap();
    conn.close().unwrap();
    let (t, warnings) = export(&db).unwrap();
    assert!(t.classes.iter().all(|c| c.badge.is_none()));
    assert!(
        warnings
            .iter()
            .any(|w| w.contains("badge \"blink\" is not a badge this build knows")),
        "{warnings:?}"
    );
}
