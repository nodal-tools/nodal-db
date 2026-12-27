//! Writing class colours (editor layout and display, slice C; REQ R4, R7.6,
//! R7.8): `StructuralChange::CreateDisplayMode` and
//! `StructuralChange::SetClassDisplay`, their effects, the colour form,
//! versioning, refusals, same-call ordering (creates and renames), the
//! read macro `entity_class_display`, the same-call guards against an
//! object delete, the purge survivors, and the own-commit verbs.

use std::path::{Path, PathBuf};

use duckdb::Connection;

use nodal_db_core::api::{commit, commit_structural, head_commit, ChangeSet};
use nodal_db_core::error::DbError;
use nodal_db_core::schema_init::init_schema_with_default;
use nodal_db_core::types::{
    DisplayStatus, ObjectDeleteKey, ObjectDeleteOpts, ObjectKind, ObjectRef, Patch, PurgeRequest,
    PurgeScope, StructuralChange as SC, StructuralEffect as E, StructuralKind, WarningKind,
    WriteOptions, WriteReport,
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

fn mode(name: &str) -> SC {
    SC::CreateDisplayMode {
        name: name.into(),
        description: None,
    }
}

/// A display change with every field given.
fn disp(
    mode: &str,
    class: &str,
    display_status: Option<DisplayStatus>,
    display_order: Patch<i64>,
    font_color: Patch<String>,
    background_color: Patch<String>,
    outline_color: Patch<String>,
) -> SC {
    SC::SetClassDisplay {
        mode: mode.into(),
        class: class.into(),
        display_status,
        display_order,
        font_color,
        background_color,
        outline_color,
    }
}

/// Set the three colours of `class` in mode `default`, keep the rest.
fn colors(class: &str, text: &str, fill: &str, outline: &str) -> SC {
    disp(
        "default",
        class,
        None,
        Patch::Keep,
        Patch::Set(text.into()),
        Patch::Set(fill.into()),
        Patch::Set(outline.into()),
    )
}

/// Set one colour column (`font_color`, `background_color` or
/// `outline_color`) of `class` in mode `default`, keep the rest.
fn one_color(class: &str, column: &str, v: Patch<String>) -> SC {
    let k = || Patch::<String>::Keep;
    let o = Patch::<i64>::Keep;
    match column {
        "font_color" => disp("default", class, None, o, v, k(), k()),
        "background_color" => disp("default", class, None, o, k(), v, k()),
        "outline_color" => disp("default", class, None, o, k(), k(), v),
        other => panic!("{other}"),
    }
}

/// Clear every colour and the order of `class` in mode `default`, and make
/// it visible.
fn clear_disp(class: &str) -> SC {
    disp(
        "default",
        class,
        Some(DisplayStatus::Visible),
        Patch::Clear,
        Patch::Clear,
        Patch::Clear,
        Patch::Clear,
    )
}

/// Classes node, unit, link [node, unit]; display mode `default`.
fn fixture(dir: &Path) -> PathBuf {
    fixture_named(dir, "t.duckdb")
}

fn fixture_named(dir: &Path, file: &str) -> PathBuf {
    let db = dir.join(file);
    init_schema_with_default(&db, Some("Base")).unwrap();
    save(
        &db,
        vec![
            class("node", &[]),
            class("unit", &[]),
            class("link", &["node", "unit"]),
            mode("default"),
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

/// `entity_class_display('default')` of `class`: display_status,
/// display_order, font_color, background_color, outline_color.
fn display_of(db: &Path, class: &str) -> Vec<String> {
    let r = rows(
        db,
        &format!(
            "SELECT display_status, display_order, font_color, background_color, \
                    outline_color \
             FROM entity_class_display('default') WHERE entity_class = '{class}'"
        ),
    );
    assert_eq!(r.len(), 1, "{class}: {r:?}");
    r[0].clone()
}

/// Every `entity_class_display_mode` row (closed ones too) of `class`:
/// version, valid_from, valid_to, status, order, colours; oldest first.
fn history(db: &Path, class: &str) -> Vec<Vec<String>> {
    rows(
        db,
        &format!(
            "SELECT version::VARCHAR, valid_from_commit::VARCHAR, valid_to_commit::VARCHAR, \
                    display_status, display_order::VARCHAR, font_color, background_color, \
                    outline_color \
             FROM entity_class_display_mode \
             WHERE entity_class_id = (SELECT id FROM entity_class WHERE cur_name = lower('{class}')) \
             ORDER BY valid_from_commit, version"
        ),
    )
}

fn current_rows(db: &Path) -> i64 {
    q_i64(
        db,
        "SELECT count(*) FROM entity_class_display_mode WHERE valid_to_commit IS NULL",
    )
}

/// The (kind, effect) of every structural outcome.
fn outcomes(r: &WriteReport) -> Vec<(StructuralKind, E)> {
    r.structural.iter().map(|o| (o.kind, o.effect)).collect()
}

fn class_id(db: &Path, name: &str) -> i64 {
    q_i64(
        db,
        &format!("SELECT id FROM entity_class WHERE cur_name = lower('{name}')"),
    )
}

fn mode_id(db: &Path, name: &str) -> i64 {
    q_i64(
        db,
        &format!("SELECT id FROM display_mode WHERE cur_name = lower('{name}')"),
    )
}

fn api_msg(e: DbError) -> String {
    match e {
        DbError::Api(m) => m,
        other => panic!("expected DbError::Api, got {other:?}"),
    }
}

// --- R4.1: display modes ----------------------------------------------------------

/// R4.1: `CreateDisplayMode` is idempotent and unique by fold (two
/// spellings give one mode, with a `NameFolded` warning); an empty name is
/// refused; outcome `DisplayMode` with the mode id. The description
/// applies on creation only.
#[test]
fn a_display_mode_is_created_once_per_fold() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("m.duckdb");
    init_schema_with_default(&db, Some("Base")).unwrap();
    let r = save(
        &db,
        vec![SC::CreateDisplayMode {
            name: "Default".into(),
            description: Some("the editor's colours".into()),
        }],
    );
    assert_eq!(outcomes(&r), [(StructuralKind::DisplayMode, E::Created)]);
    let id = mode_id(&db, "default");
    assert_eq!(r.structural[0].id, id);
    let head = head_commit(&db).unwrap();
    let r = save(&db, vec![mode("DEFAULT"), mode("Default")]);
    assert_eq!(
        outcomes(&r),
        [
            (StructuralKind::DisplayMode, E::NoOp),
            (StructuralKind::DisplayMode, E::NoOp)
        ]
    );
    assert!(r.structural.iter().all(|o| o.id == id));
    assert_eq!(
        head_commit(&db).unwrap(),
        head,
        "a NoOp save makes no commit"
    );
    assert!(
        r.warnings
            .iter()
            .any(|w| matches!(w.kind, WarningKind::NameFolded { .. })),
        "{:?}",
        r.warnings
    );
    // Two spellings in one call: one mode.
    let r = save(&db, vec![mode("other"), mode("OTHER")]);
    assert_eq!(
        outcomes(&r),
        [
            (StructuralKind::DisplayMode, E::Created),
            (StructuralKind::DisplayMode, E::NoOp)
        ]
    );
    assert_eq!(
        rows(
            &db,
            "SELECT name, description FROM display_mode ORDER BY id"
        ),
        [
            s(&["Default", "the editor's colours"]),
            s(&["other", "NULL"])
        ]
    );
    for bad in ["", "  "] {
        let m = api_msg(try_save(&db, vec![mode(bad)]).unwrap_err());
        assert!(m.contains("display mode") && m.contains("non-empty"), "{m}");
    }
    // NFC: a decomposed spelling is the composed name.
    let r = save(&db, vec![mode("cafe\u{301}"), mode("caf\u{e9}")]);
    assert_eq!(
        outcomes(&r),
        [
            (StructuralKind::DisplayMode, E::Created),
            (StructuralKind::DisplayMode, E::NoOp)
        ]
    );
}

// --- R4.2: strict referents -------------------------------------------------------

/// R4.2: `SetClassDisplay` never creates the mode (nor the class); a mode
/// and a class created earlier in the same call work. Outcome
/// `ClassDisplay` with the class id.
#[test]
fn set_class_display_needs_the_mode_and_the_class() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("r.duckdb");
    init_schema_with_default(&db, Some("Base")).unwrap();
    save(&db, vec![class("node", &[])]);
    let m = api_msg(try_save(&db, vec![colors("node", "000000", "ffffff", "808080")]).unwrap_err());
    assert!(
        m.contains("display mode") && m.contains("\"default\"") && m.contains("not found"),
        "{m}"
    );
    assert_eq!(q_i64(&db, "SELECT count(*) FROM display_mode"), 0);
    save(&db, vec![mode("default")]);
    let m =
        api_msg(try_save(&db, vec![colors("nodes", "000000", "ffffff", "808080")]).unwrap_err());
    assert!(m.contains("\"nodes\"") && m.contains("not found"), "{m}");
    assert_eq!(q_i64(&db, "SELECT count(*) FROM entity_class"), 1);
    // Created earlier in the same call: both work.
    let r = save(
        &db,
        vec![
            mode("result"),
            class("unit", &[]),
            disp(
                "result",
                "unit",
                Some(DisplayStatus::GreyedOut),
                Patch::Set(3),
                Patch::Keep,
                Patch::Keep,
                Patch::Keep,
            ),
        ],
    );
    assert_eq!(
        outcomes(&r),
        [
            (StructuralKind::DisplayMode, E::Created),
            (StructuralKind::Class, E::Created),
            (StructuralKind::ClassDisplay, E::Created)
        ]
    );
    assert_eq!(r.structural[2].id, class_id(&db, "unit"));
    assert_eq!(
        rows(
            &db,
            "SELECT display_status, display_order FROM entity_class_display('result') \
             WHERE entity_class = 'unit'"
        ),
        [s(&["greyed_out", "3"])]
    );
}

/// Names go through NFC and the fold: a case difference resolves with a
/// `NameFolded` warning.
#[test]
fn display_names_fold_with_a_warning() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let r = save(
        &db,
        vec![disp(
            "DEFAULT",
            "Node",
            None,
            Patch::Keep,
            Patch::Set("#000000".into()),
            Patch::Keep,
            Patch::Keep,
        )],
    );
    let folded: Vec<&str> = r
        .warnings
        .iter()
        .filter(|w| matches!(w.kind, WarningKind::NameFolded { .. }))
        .map(|w| w.object_type.as_str())
        .collect();
    assert!(
        folded.contains(&"display_mode") && folded.contains(&"class"),
        "{:?}",
        r.warnings
    );
    assert_eq!(display_of(&db, "node")[2], "#000000");
}

// --- R4.3: colours ----------------------------------------------------------------

/// R4.3: `RRGGBB` and `#RRGGBB` in any case are stored as `#rrggbb`; the
/// same colour in another spelling is a NoOp.
#[test]
fn colours_are_stored_as_lowercase_hash_rrggbb() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let r = save(&db, vec![colors("node", "FFE0B0", "#AbCdEf", "804000")]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Created)]);
    assert_eq!(
        display_of(&db, "node"),
        s(&["visible", "NULL", "#ffe0b0", "#abcdef", "#804000"])
    );
    let head = head_commit(&db).unwrap();
    let r = save(&db, vec![colors("node", "#ffe0b0", "ABCDEF", "#804000")]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::NoOp)]);
    assert_eq!(head_commit(&db).unwrap(), head);
}

/// R4.3: anything else is refused before any lookup, naming the class and
/// the column; nothing is written.
#[test]
fn a_malformed_colour_is_refused_naming_class_and_column() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let head = head_commit(&db).unwrap();
    for column in ["font_color", "background_color", "outline_color"] {
        for bad in [
            "",
            "#fff",
            "fff",
            "red",
            "#gggggg",
            "##ffffff",
            " ffffff",
            "ffffff ",
            "#ffffff0",
            "0xffffff",
            "#ff ff ff",
            "\u{ff10}fffff",
        ] {
            // An unknown class: the form is checked before the lookup.
            let m = api_msg(
                try_save(
                    &db,
                    vec![one_color("nosuch", column, Patch::Set(bad.into()))],
                )
                .unwrap_err(),
            );
            assert!(
                m.contains("\"nosuch\"") && m.contains(column) && !m.contains("not found"),
                "{column} {bad:?}: {m}"
            );
        }
    }
    assert_eq!(head_commit(&db).unwrap(), head);
    assert_eq!(current_rows(&db), 0);
}

/// `display_order` is an INTEGER column: an i64 outside its range is
/// refused, naming class and column.
#[test]
fn a_display_order_outside_integer_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    for bad in [i64::from(i32::MAX) + 1, i64::from(i32::MIN) - 1] {
        let m = api_msg(
            try_save(
                &db,
                vec![disp(
                    "default",
                    "node",
                    None,
                    Patch::Set(bad),
                    Patch::Keep,
                    Patch::Keep,
                    Patch::Keep,
                )],
            )
            .unwrap_err(),
        );
        assert!(m.contains("\"node\"") && m.contains("display_order"), "{m}");
    }
    save(
        &db,
        vec![disp(
            "default",
            "node",
            None,
            Patch::Set(i64::from(i32::MIN)),
            Patch::Keep,
            Patch::Keep,
            Patch::Keep,
        )],
    );
    assert_eq!(display_of(&db, "node")[1], i32::MIN.to_string());
}

// --- R4.4, R4.5: patches and effects ---------------------------------------------

/// R4.4: a patch keeps the other fields; R4.5: a row left visible with no
/// order and no colour is closed (`Cleared`), and with no row before it is a
/// `NoOp`; a hidden row with nothing else is a row.
#[test]
fn a_patch_keeps_other_fields_and_an_empty_row_closes() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    // Nothing to clear: NoOp, no commit.
    let head = head_commit(&db).unwrap();
    let r = save(&db, vec![clear_disp("node")]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::NoOp)]);
    assert_eq!(head_commit(&db).unwrap(), head);
    // Visible + Keep everything, no row: NoOp too.
    let r = save(
        &db,
        vec![disp(
            "default",
            "node",
            Some(DisplayStatus::Visible),
            Patch::Keep,
            Patch::Keep,
            Patch::Keep,
            Patch::Keep,
        )],
    );
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::NoOp)]);

    save(&db, vec![colors("node", "111111", "222222", "333333")]);
    // Patch the fill only.
    let r = save(
        &db,
        vec![one_color(
            "node",
            "background_color",
            Patch::Set("444444".into()),
        )],
    );
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Updated)]);
    assert_eq!(
        display_of(&db, "node"),
        s(&["visible", "NULL", "#111111", "#444444", "#333333"])
    );
    // Status and order; colours kept.
    save(
        &db,
        vec![disp(
            "default",
            "node",
            Some(DisplayStatus::Hidden),
            Patch::Set(7),
            Patch::Keep,
            Patch::Keep,
            Patch::Keep,
        )],
    );
    assert_eq!(
        display_of(&db, "node"),
        s(&["hidden", "7", "#111111", "#444444", "#333333"])
    );
    // Clear the outline only.
    save(&db, vec![one_color("node", "outline_color", Patch::Clear)]);
    assert_eq!(
        display_of(&db, "node"),
        s(&["hidden", "7", "#111111", "#444444", "NULL"])
    );
    // Clear the colours and the order: still hidden, so a row stays.
    let r = save(
        &db,
        vec![disp(
            "default",
            "node",
            None,
            Patch::Clear,
            Patch::Clear,
            Patch::Clear,
            Patch::Clear,
        )],
    );
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Updated)]);
    assert_eq!(current_rows(&db), 1);
    // Visible: the row closes.
    let r = save(
        &db,
        vec![disp(
            "default",
            "node",
            Some(DisplayStatus::Visible),
            Patch::Keep,
            Patch::Keep,
            Patch::Keep,
            Patch::Keep,
        )],
    );
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Cleared)]);
    assert_eq!(current_rows(&db), 0);
    assert_eq!(
        display_of(&db, "node"),
        s(&["visible", "NULL", "NULL", "NULL", "NULL"])
    );
    // A hidden status alone is a row.
    let r = save(
        &db,
        vec![disp(
            "default",
            "unit",
            Some(DisplayStatus::Hidden),
            Patch::Keep,
            Patch::Keep,
            Patch::Keep,
            Patch::Keep,
        )],
    );
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Created)]);
    assert_eq!(
        display_of(&db, "unit"),
        s(&["hidden", "NULL", "NULL", "NULL", "NULL"])
    );
}

/// Versioning: close + successor (version + 1); after a clear the next row
/// continues the versions; a row of this commit is edited in place, or
/// removed by a clear.
#[test]
fn display_rows_are_versioned_and_same_commit_rows_edited_in_place() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let c1 = save(&db, vec![colors("node", "111111", "222222", "333333")]).commit_id;
    let c2 = save(
        &db,
        vec![one_color("node", "font_color", Patch::Set("aaaaaa".into()))],
    )
    .commit_id;
    let c3 = save(&db, vec![clear_disp("node")]).commit_id;
    let c4 = save(
        &db,
        vec![one_color(
            "node",
            "outline_color",
            Patch::Set("bbbbbb".into()),
        )],
    )
    .commit_id;
    let (c1, c2, c3, c4) = (
        c1.to_string(),
        c2.to_string(),
        c3.to_string(),
        c4.to_string(),
    );
    assert_eq!(
        history(&db, "node"),
        [
            s(&["1", &c1, &c2, "visible", "NULL", "#111111", "#222222", "#333333"]),
            s(&["2", &c2, &c3, "visible", "NULL", "#aaaaaa", "#222222", "#333333"]),
            s(&["3", &c4, "NULL", "visible", "NULL", "NULL", "NULL", "#bbbbbb"]),
        ]
    );
    // Same commit: create, patch, patch -> one row; a later clear removes it.
    let r = save(
        &db,
        vec![
            colors("unit", "111111", "222222", "333333"),
            one_color("unit", "font_color", Patch::Set("cccccc".into())),
            disp(
                "default",
                "unit",
                Some(DisplayStatus::GreyedOut),
                Patch::Keep,
                Patch::Keep,
                Patch::Keep,
                Patch::Keep,
            ),
        ],
    );
    assert_eq!(
        outcomes(&r),
        [
            (StructuralKind::ClassDisplay, E::Created),
            (StructuralKind::ClassDisplay, E::Updated),
            (StructuralKind::ClassDisplay, E::Updated)
        ]
    );
    let c = r.commit_id.to_string();
    assert_eq!(
        history(&db, "unit"),
        [s(&[
            "1",
            &c,
            "NULL",
            "greyed_out",
            "NULL",
            "#cccccc",
            "#222222",
            "#333333"
        ])]
    );
    let r = save(
        &db,
        vec![
            colors("link", "111111", "222222", "333333"),
            clear_disp("link"),
        ],
    );
    assert_eq!(
        outcomes(&r),
        [
            (StructuralKind::ClassDisplay, E::Created),
            (StructuralKind::ClassDisplay, E::Cleared)
        ]
    );
    assert!(history(&db, "link").is_empty());
    // An update of a pre-call row, then a second update in the same call.
    let r = save(
        &db,
        vec![
            one_color("unit", "font_color", Patch::Set("dddddd".into())),
            one_color("unit", "font_color", Patch::Set("eeeeee".into())),
        ],
    );
    let c2 = r.commit_id.to_string();
    assert_eq!(
        history(&db, "unit"),
        [
            s(&[
                "1",
                &c,
                &c2,
                "greyed_out",
                "NULL",
                "#cccccc",
                "#222222",
                "#333333"
            ]),
            s(&[
                "2",
                &c2,
                "NULL",
                "greyed_out",
                "NULL",
                "#eeeeee",
                "#222222",
                "#333333"
            ]),
        ]
    );
}

/// Two modes keep separate rows for one class.
#[test]
fn each_mode_has_its_own_row() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(
        &db,
        vec![
            mode("result"),
            colors("node", "111111", "222222", "333333"),
            disp(
                "result",
                "node",
                Some(DisplayStatus::Hidden),
                Patch::Keep,
                Patch::Set("444444".into()),
                Patch::Keep,
                Patch::Keep,
            ),
        ],
    );
    assert_eq!(
        rows(
            &db,
            "SELECT display_mode, display_status, font_color, background_color \
             FROM entity_class_display('result') WHERE entity_class = 'node'"
        ),
        [s(&["result", "hidden", "#444444", "NULL"])]
    );
    assert_eq!(
        display_of(&db, "node"),
        s(&["visible", "NULL", "#111111", "#222222", "#333333"])
    );
}

// --- R4.6, R4.7: reads and renames ---------------------------------------------

/// R4.6: `entity_class_display('default')` returns every current class with
/// its colours or NULL; with no mode `default` it returns no rows.
#[test]
fn the_macro_returns_every_class_with_its_colours() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(&db, vec![colors("link", "000000", "FFE0B0", "804000")]);
    assert_eq!(
        rows(
            &db,
            "SELECT entity_class, font_color, background_color, outline_color \
             FROM entity_class_display('default') ORDER BY entity_class"
        ),
        [
            s(&["link", "#000000", "#ffe0b0", "#804000"]),
            s(&["node", "NULL", "NULL", "NULL"]),
            s(&["unit", "NULL", "NULL", "NULL"]),
        ]
    );
    let empty = dir.path().join("e.duckdb");
    init_schema_with_default(&empty, Some("Base")).unwrap();
    save(&empty, vec![class("node", &[])]);
    assert!(rows(&empty, "SELECT * FROM entity_class_display('default')").is_empty());
}

/// R4.7: colours follow a class rename; within the call the new name
/// addresses the class and the old one is refused.
#[test]
fn colours_follow_a_class_rename() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(&db, vec![colors("node", "111111", "222222", "333333")]);
    let ren = |cur: &str, new: &str| SC::RenameClass {
        current: cur.into(),
        new_name: new.into(),
        description: None,
        allow_on_template: false,
    };
    save(&db, vec![ren("node", "hub")]);
    assert_eq!(
        display_of(&db, "hub"),
        s(&["visible", "NULL", "#111111", "#222222", "#333333"])
    );
    let r = save(
        &db,
        vec![
            ren("hub", "bus"),
            one_color("bus", "font_color", Patch::Set("999999".into())),
        ],
    );
    assert_eq!(r.structural[1].effect, E::Updated);
    assert_eq!(display_of(&db, "bus")[2], "#999999");
    let head = head_commit(&db).unwrap();
    let m = api_msg(
        try_save(
            &db,
            vec![
                ren("bus", "bar"),
                one_color("bus", "font_color", Patch::Set("888888".into())),
            ],
        )
        .unwrap_err(),
    );
    assert!(m.contains("\"bus\"") && m.contains("not found"), "{m}");
    assert_eq!(head_commit(&db).unwrap(), head);
}

// --- R7.6: a set and a delete of the class in one call ---------------------------

fn okey(kind: ObjectKind, class: Option<&str>, target: ObjectRef) -> ObjectDeleteKey {
    ObjectDeleteKey {
        kind,
        class: class.map(Into::into),
        target,
    }
}

fn name(n: &str) -> ObjectRef {
    ObjectRef::Name(n.into())
}

/// A set plus a delete that reaches its class (by name, or through a
/// dimension class of the N-D class) is refused under both `cascade`
/// values, with nothing committed. A clear of a class deleted by name is
/// refused too (the name-level guard, as for activations).
#[test]
fn a_set_and_a_delete_reaching_the_class_are_refused() {
    type MakeSet = fn(&str) -> SC;
    let sets: Vec<(&str, MakeSet)> = vec![
        ("colours", |c| colors(c, "010101", "020202", "030303")),
        ("status", |c| {
            disp(
                "default",
                c,
                Some(DisplayStatus::Hidden),
                Patch::Keep,
                Patch::Keep,
                Patch::Keep,
                Patch::Keep,
            )
        }),
        ("clear", clear_disp),
    ];
    // (label, class set, delete, applies to a clear too)
    let cases: Vec<(&str, &str, ObjectDeleteKey, bool)> = vec![
        (
            "node + delete class node",
            "node",
            okey(ObjectKind::Class, None, name("node")),
            true,
        ),
        (
            "link + delete class link",
            "link",
            okey(ObjectKind::Class, None, name("link")),
            true,
        ),
        (
            "link + delete dimension class node",
            "link",
            okey(ObjectKind::Class, None, name("node")),
            false,
        ),
    ];
    let dir = tempfile::tempdir().unwrap();
    let mut n = 0;
    for (what, set) in &sets {
        for (label, class, key, clears_too) in &cases {
            if *what == "clear" && !clears_too {
                continue;
            }
            for cascade in [false, true] {
                n += 1;
                let db = fixture_named(dir.path(), &format!("g{n}.duckdb"));
                // A row before the call, so a clear has something to clear.
                save(&db, vec![colors(class, "090909", "090909", "090909")]);
                let head = head_commit(&db).unwrap();
                let err = commit(
                    &db,
                    ChangeSet {
                        structural: vec![set(class)],
                        object_deletes: vec![(key.clone(), ObjectDeleteOpts { cascade })],
                        ..Default::default()
                    },
                    U,
                    "m",
                    WriteOptions::default(),
                )
                .expect_err(&format!("{what}: {label}, cascade {cascade}"));
                assert!(
                    matches!(&err, DbError::Api(m)
                        if m.contains("structurally referenced and object-deleted")
                            || m.contains("structural change of this call creates or revises")),
                    "{what}: {label}, cascade {cascade}: {err:?}"
                );
                assert_eq!(
                    head_commit(&db).unwrap(),
                    head,
                    "{what}: {label}, cascade {cascade}: nothing committed"
                );
            }
        }
    }
}

/// The resolved-id guard counts only rows the call leaves written: a NoOp
/// or a cleared row does not stop a delete that reaches the class through
/// a dimension, and the delete then closes the pre-call rows.
#[test]
fn a_noop_or_cleared_display_row_does_not_block_a_cascade() {
    let dir = tempfile::tempdir().unwrap();
    for (label, change, effect) in [
        (
            "noop",
            colors("link", "090909", "090909", "090909"),
            E::NoOp,
        ),
        ("cleared", clear_disp("link"), E::Cleared),
    ] {
        let db = fixture_named(dir.path(), &format!("{label}.duckdb"));
        save(&db, vec![colors("link", "090909", "090909", "090909")]);
        let r = commit(
            &db,
            ChangeSet {
                structural: vec![change],
                object_deletes: vec![(
                    okey(ObjectKind::Class, None, name("node")),
                    ObjectDeleteOpts { cascade: true },
                )],
                ..Default::default()
            },
            U,
            "m",
            WriteOptions::default(),
        )
        .unwrap_or_else(|e| panic!("{label}: {e:?}"));
        assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, effect)]);
        assert_eq!(current_rows(&db), 0, "{label}");
    }
}

// --- R7.8: purge survivors -----------------------------------------------------

/// A class named by a display change of the call (a NoOp included) counts
/// as spared by a classes purge, with its display row; the others close.
#[test]
fn a_class_set_in_the_call_survives_a_classes_purge() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(
        &db,
        vec![
            colors("node", "010101", "010101", "010101"),
            colors("unit", "020202", "020202", "020202"),
        ],
    );
    let r = commit(
        &db,
        ChangeSet {
            structural: vec![colors("unit", "020202", "020202", "020202")], // NoOp
            purges: vec![PurgeRequest {
                allow_outside_scope: true,
                ..PurgeRequest::new(PurgeScope::Classes { except: Vec::new() })
            }],
            ..Default::default()
        },
        U,
        "purge",
        WriteOptions::default(),
    )
    .unwrap();
    assert!(r.commit_id > 0);
    assert_eq!(
        rows(
            &db,
            "SELECT entity_class, font_color FROM entity_class_display('default')"
        ),
        [s(&["unit", "#020202"])]
    );
    assert_eq!(current_rows(&db), 1);
}

// --- verbs ---------------------------------------------------------------------------

#[test]
fn the_verbs_write_in_their_own_commit() {
    use nodal_db_core::verbs::{create_display_mode, set_class_display};
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("v.duckdb");
    init_schema_with_default(&db, Some("Base")).unwrap();
    save(&db, vec![class("node", &[])]);
    let m = api_msg(
        set_class_display(
            &db,
            "default",
            "node",
            None,
            Patch::Keep,
            Patch::Set("000000".into()),
            Patch::Keep,
            Patch::Keep,
            U,
        )
        .unwrap_err(),
    );
    assert!(m.contains("not found"), "{m}");
    let id = create_display_mode(&db, "default", Some("colours"), U).unwrap();
    assert_eq!(id, mode_id(&db, "default"));
    let head = head_commit(&db).unwrap();
    assert_eq!(create_display_mode(&db, "DEFAULT", None, U).unwrap(), id);
    assert_eq!(
        head_commit(&db).unwrap(),
        head,
        "an existing mode burns no commit"
    );
    set_class_display(
        &db,
        "default",
        "node",
        Some(DisplayStatus::GreyedOut),
        Patch::Set(2),
        Patch::Set("ABCDEF".into()),
        Patch::Keep,
        Patch::Set("#123456".into()),
        U,
    )
    .unwrap();
    let head = head_commit(&db).unwrap();
    set_class_display(
        &db,
        "default",
        "node",
        None,
        Patch::Keep,
        Patch::Set("#abcdef".into()),
        Patch::Keep,
        Patch::Keep,
        U,
    )
    .unwrap();
    assert_eq!(head_commit(&db).unwrap(), head, "a no-op burns no commit");
    let m = api_msg(
        set_class_display(
            &db,
            "default",
            "node",
            None,
            Patch::Keep,
            Patch::Keep,
            Patch::Set("blue".into()),
            Patch::Keep,
            U,
        )
        .unwrap_err(),
    );
    assert!(m.contains("background_color"), "{m}");
    assert_eq!(
        display_of(&db, "node"),
        s(&["greyed_out", "2", "#abcdef", "NULL", "#123456"])
    );
}
