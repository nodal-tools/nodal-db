//! Writing class colours (editor layout and display, slice C; REQ R4, R7.6,
//! R7.8): `StructuralChange::CreateDisplayMode` and
//! `StructuralChange::SetClassDisplay`, their effects, the colour form,
//! versioning, refusals, same-call ordering (creates and renames), the
//! read macro `entity_class_display`, the same-call guards against an
//! object delete, the purge survivors, and the own-commit verbs. The
//! class shape (`shape`, the 2026-12-28 core request S2, S3, S7) and the
//! class size (`size`, the owner's add-on to it, built the same way):
//! effects, the word lists, columns 9 and 10 of the macro, renames,
//! deletes, compaction and extract. Schema 13 (2026-12-28): the shape
//! `hidden`, and the class badge (`badge`, built like the size, column 11).

use std::path::{Path, PathBuf};

use duckdb::Connection;

use nodal_db_core::api::{
    commit, commit_structural, delete_objects, head_commit, preview_object_deletes, ChangeSet,
};
use nodal_db_core::compaction::compact;
use nodal_db_core::error::DbError;
use nodal_db_core::extract::{extract, ExtractOpts};
use nodal_db_core::schema_init::init_schema_with_default;
use nodal_db_core::types::{
    DisplayStatus, ObjectDeleteKey, ObjectDeleteOpts, ObjectDeleteResult, ObjectKind, ObjectRef,
    Patch, PurgeRequest, PurgeScope, StructuralChange as SC, StructuralEffect as E, StructuralKind,
    WarningKind, WriteOptions, WriteReport, CLASS_BADGES, CLASS_SHAPES, CLASS_SIZES,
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
        shape: Patch::Keep,
        size: Patch::Keep,
        badge: Patch::Keep,
    }
}

/// Set (or clear) only the shape of `class` in mode `default`.
fn shape(class: &str, v: Patch<String>) -> SC {
    SC::SetClassDisplay {
        mode: "default".into(),
        class: class.into(),
        display_status: None,
        display_order: Patch::Keep,
        font_color: Patch::Keep,
        background_color: Patch::Keep,
        outline_color: Patch::Keep,
        shape: v,
        size: Patch::Keep,
        badge: Patch::Keep,
    }
}

fn set_shape(class: &str, v: &str) -> SC {
    shape(class, Patch::Set(v.into()))
}

/// Set (or clear) only the size of `class` in mode `default`.
fn size(class: &str, v: Patch<String>) -> SC {
    SC::SetClassDisplay {
        mode: "default".into(),
        class: class.into(),
        display_status: None,
        display_order: Patch::Keep,
        font_color: Patch::Keep,
        background_color: Patch::Keep,
        outline_color: Patch::Keep,
        shape: Patch::Keep,
        size: v,
        badge: Patch::Keep,
    }
}

fn set_size(class: &str, v: &str) -> SC {
    size(class, Patch::Set(v.into()))
}

/// Set (or clear) only the badge of `class` in mode `default`.
fn badge(class: &str, v: Patch<String>) -> SC {
    SC::SetClassDisplay {
        mode: "default".into(),
        class: class.into(),
        display_status: None,
        display_order: Patch::Keep,
        font_color: Patch::Keep,
        background_color: Patch::Keep,
        outline_color: Patch::Keep,
        shape: Patch::Keep,
        size: Patch::Keep,
        badge: v,
    }
}

fn set_badge(class: &str, v: &str) -> SC {
    badge(class, Patch::Set(v.into()))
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

// --- the class shape (core request 2026-12-28, S2, S3, S7) ---------------------

/// The `shape` column of `entity_class_display('default')` for `class`.
fn shape_col(db: &Path, class: &str) -> String {
    let r = rows(
        db,
        &format!(
            "SELECT shape FROM entity_class_display('default') WHERE entity_class = '{class}'"
        ),
    );
    assert_eq!(r.len(), 1, "{class}: {r:?}");
    r[0][0].clone()
}

/// The `size` column of `entity_class_display('default')` for `class`.
fn size_col(db: &Path, class: &str) -> String {
    let r = rows(
        db,
        &format!("SELECT size FROM entity_class_display('default') WHERE entity_class = '{class}'"),
    );
    assert_eq!(r.len(), 1, "{class}: {r:?}");
    r[0][0].clone()
}

/// The `badge` column of `entity_class_display('default')` for `class`.
fn badge_col(db: &Path, class: &str) -> String {
    let r = rows(
        db,
        &format!(
            "SELECT badge FROM entity_class_display('default') WHERE entity_class = '{class}'"
        ),
    );
    assert_eq!(r.len(), 1, "{class}: {r:?}");
    r[0][0].clone()
}

/// S2.1, S2.5, S2.7: a shape on a class without a row is `Created` (a row
/// with only a shape is a real row), the same shape again a `NoOp` that
/// burns no commit; clearing it closes the row (`Cleared`). An N-D class
/// takes a shape too. The editor's menu list is exactly hexagon, dot,
/// hidden (schema 13 added hidden).
#[test]
fn a_shape_is_a_row_of_its_own() {
    assert_eq!(CLASS_SHAPES, ["hexagon", "dot", "hidden"]);
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let r = save(&db, vec![set_shape("node", "dot")]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Created)]);
    assert_eq!(r.structural[0].id, class_id(&db, "node"));
    assert_eq!(shape_col(&db, "node"), "dot");
    assert_eq!(
        display_of(&db, "node"),
        s(&["visible", "NULL", "NULL", "NULL", "NULL"])
    );
    let head = head_commit(&db).unwrap();
    let r = save(&db, vec![set_shape("node", "dot")]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::NoOp)]);
    assert_eq!(head_commit(&db).unwrap(), head, "a no-op burns no commit");
    // A set hexagon is stored as hexagon, not as NULL.
    let r = save(&db, vec![set_shape("node", "hexagon")]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Updated)]);
    assert_eq!(shape_col(&db, "node"), "hexagon");
    let r = save(&db, vec![shape("node", Patch::Clear)]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Cleared)]);
    assert_eq!(current_rows(&db), 0);
    assert_eq!(shape_col(&db, "node"), "NULL");
    // Clearing again: nothing to clear.
    let r = save(&db, vec![shape("node", Patch::Clear)]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::NoOp)]);
    // S2.7: an N-D class.
    let r = save(&db, vec![set_shape("link", "dot")]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Created)]);
    assert_eq!(shape_col(&db, "link"), "dot");
    assert_eq!(
        history(&db, "node").len(),
        2,
        "dot (closed), hexagon (closed)"
    );
}

/// S2.2: the shape and the other fields are independent; one change sets
/// any subset.
#[test]
fn a_shape_keeps_the_other_fields_and_the_reverse() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(
        &db,
        vec![disp(
            "default",
            "node",
            Some(DisplayStatus::GreyedOut),
            Patch::Set(3),
            Patch::Set("111111".into()),
            Patch::Set("222222".into()),
            Patch::Set("333333".into()),
        )],
    );
    save(&db, vec![set_shape("node", "dot")]);
    assert_eq!(
        display_of(&db, "node"),
        s(&["greyed_out", "3", "#111111", "#222222", "#333333"])
    );
    assert_eq!(shape_col(&db, "node"), "dot");
    // The reverse: a colour change keeps the shape; a full clear of the
    // other fields leaves the row (it still has a shape).
    save(&db, vec![one_color("node", "font_color", Patch::Clear)]);
    assert_eq!(shape_col(&db, "node"), "dot");
    let r = save(
        &db,
        vec![disp(
            "default",
            "node",
            Some(DisplayStatus::Visible),
            Patch::Clear,
            Patch::Clear,
            Patch::Clear,
            Patch::Clear,
        )],
    );
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Updated)]);
    assert_eq!(current_rows(&db), 1, "the shape keeps the row");
    assert_eq!(
        display_of(&db, "node"),
        s(&["visible", "NULL", "NULL", "NULL", "NULL"])
    );
    assert_eq!(shape_col(&db, "node"), "dot");
    // A subset in one change: status, fill and shape.
    save(
        &db,
        vec![SC::SetClassDisplay {
            mode: "default".into(),
            class: "unit".into(),
            display_status: Some(DisplayStatus::Hidden),
            display_order: Patch::Keep,
            font_color: Patch::Keep,
            background_color: Patch::Set("ABCDEF".into()),
            outline_color: Patch::Keep,
            shape: Patch::Set("hexagon".into()),
            size: Patch::Keep,
            badge: Patch::Keep,
        }],
    );
    assert_eq!(
        display_of(&db, "unit"),
        s(&["hidden", "NULL", "NULL", "#abcdef", "NULL"])
    );
    assert_eq!(shape_col(&db, "unit"), "hexagon");
}

/// S2.3, S2.4: any case is stored in lower case (another case of the
/// stored word is a `NoOp`); any other word, `""`, `none` and a word with
/// blanks are refused before any write, naming class, column and words.
#[test]
fn shape_words_fold_case_and_others_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let r = save(&db, vec![set_shape("node", "Dot")]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Created)]);
    assert_eq!(shape_col(&db, "node"), "dot");
    let r = save(&db, vec![set_shape("node", "DOT")]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::NoOp)]);
    save(&db, vec![set_shape("unit", "HeXaGoN")]);
    assert_eq!(shape_col(&db, "unit"), "hexagon");
    let head = head_commit(&db).unwrap();
    for bad in [
        "blob", "", "none", "None", " dot", "dot ", "hex agon", "circle",
    ] {
        // In a call with a valid change first: the whole call is refused.
        let m = api_msg(
            try_save(
                &db,
                vec![
                    colors("link", "010101", "010101", "010101"),
                    set_shape("node", bad),
                ],
            )
            .unwrap_err(),
        );
        assert_eq!(
            m,
            format!(
                "set_class_display: class \"node\": shape {bad:?} is not a shape \
                 (expected hexagon, dot or hidden)"
            ),
            "{bad:?}"
        );
    }
    assert_eq!(head_commit(&db).unwrap(), head, "nothing written");
    assert_eq!(shape_col(&db, "link"), "NULL");
}

/// Size (owner add-on): the same effects as a shape; `normal` set is
/// stored as `normal`, not as NULL; any case is stored in lower case;
/// other words are refused naming class, column and words; a size and a
/// shape are independent (both stored, no cross-check, a `dot` may have a
/// size); an unknown stored size survives other changes.
#[test]
fn a_size_works_like_a_shape_and_independently() {
    assert_eq!(CLASS_SIZES, ["small", "normal", "large"]);
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let r = save(&db, vec![set_size("node", "Large")]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Created)]);
    assert_eq!(size_col(&db, "node"), "large");
    assert_eq!(shape_col(&db, "node"), "NULL");
    let head = head_commit(&db).unwrap();
    let r = save(&db, vec![set_size("node", "LARGE")]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::NoOp)]);
    assert_eq!(head_commit(&db).unwrap(), head, "a no-op burns no commit");
    let r = save(&db, vec![set_size("node", "normal")]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Updated)]);
    assert_eq!(size_col(&db, "node"), "normal");
    // Independent of the shape: a dot with a size.
    save(&db, vec![set_shape("node", "dot")]);
    save(&db, vec![set_size("node", "small")]);
    assert_eq!(
        (shape_col(&db, "node"), size_col(&db, "node")),
        ("dot".into(), "small".into())
    );
    let r = save(&db, vec![shape("node", Patch::Clear)]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Updated)]);
    assert_eq!(
        size_col(&db, "node"),
        "small",
        "clearing the shape keeps the size"
    );
    let r = save(&db, vec![size("node", Patch::Clear)]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Cleared)]);
    assert_eq!(current_rows(&db), 0);
    // N-D class.
    let r = save(&db, vec![set_size("link", "small")]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Created)]);
    // Refusals.
    let head = head_commit(&db).unwrap();
    for bad in ["huge", "", "none", " small", "medium", "dot"] {
        let m = api_msg(try_save(&db, vec![set_size("node", bad)]).unwrap_err());
        assert_eq!(
            m,
            format!(
                "set_class_display: class \"node\": size {bad:?} is not a size \
                 (expected small, normal or large)"
            ),
            "{bad:?}"
        );
    }
    let m = api_msg(try_save(&db, vec![set_shape("node", "large")]).unwrap_err());
    assert!(m.contains("shape \"large\" is not a shape"), "{m}");
    assert_eq!(head_commit(&db).unwrap(), head, "nothing written");
    // An unknown stored size survives a change of another field.
    let conn = Connection::open(&db).unwrap();
    conn.execute_batch(
        "UPDATE entity_class_display_mode SET size = 'huge' WHERE valid_to_commit IS NULL",
    )
    .unwrap();
    conn.close().unwrap();
    save(&db, vec![set_shape("link", "dot")]);
    assert_eq!(size_col(&db, "link"), "huge");
    assert_eq!(shape_col(&db, "link"), "dot");
}

/// Schema 13: `hidden` is a shape like the others (any case, stored in
/// lower case, a row of its own, cleared by `Clear`), and it is not the
/// display status `hidden`: the status stays `visible`, and a hidden
/// status keeps a shape.
#[test]
fn hidden_is_a_shape_not_a_status() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let r = save(&db, vec![set_shape("node", "Hidden")]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Created)]);
    assert_eq!(shape_col(&db, "node"), "hidden");
    assert_eq!(display_of(&db, "node")[0], "visible", "status untouched");
    let r = save(&db, vec![set_shape("node", "HIDDEN")]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::NoOp)]);
    // The status hidden and the shape dot: both stored, independently.
    save(
        &db,
        vec![SC::SetClassDisplay {
            mode: "default".into(),
            class: "unit".into(),
            display_status: Some(DisplayStatus::Hidden),
            display_order: Patch::Keep,
            font_color: Patch::Keep,
            background_color: Patch::Keep,
            outline_color: Patch::Keep,
            shape: Patch::Set("dot".into()),
            size: Patch::Keep,
            badge: Patch::Keep,
        }],
    );
    assert_eq!(display_of(&db, "unit")[0], "hidden");
    assert_eq!(shape_col(&db, "unit"), "dot");
    // A dot becomes hidden in place; clearing the shape closes the row.
    let r = save(
        &db,
        vec![set_shape("node", "dot"), set_shape("node", "hidden")],
    );
    assert_eq!(
        outcomes(&r),
        [
            (StructuralKind::ClassDisplay, E::Updated),
            (StructuralKind::ClassDisplay, E::Updated)
        ]
    );
    assert_eq!(shape_col(&db, "node"), "hidden");
    let r = save(&db, vec![shape("node", Patch::Clear)]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Cleared)]);
    // `hidden` is not a size or a badge.
    let m = api_msg(try_save(&db, vec![set_size("node", "hidden")]).unwrap_err());
    assert!(m.contains("size \"hidden\" is not a size"), "{m}");
    let m = api_msg(try_save(&db, vec![set_badge("node", "hidden")]).unwrap_err());
    assert!(m.contains("badge \"hidden\" is not a badge"), "{m}");
}

/// Badge (schema 13), built like the size: a row of its own, `off` set is
/// stored as `off` (not NULL), any case stored in lower case, other words
/// refused naming class, column and words; independent of the shape, the
/// size and the colours (no cross-check: a hidden shape may have a badge);
/// an unknown stored badge survives other changes.
#[test]
fn a_badge_works_like_a_size_and_independently() {
    assert_eq!(CLASS_BADGES, ["on", "off"]);
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let r = save(&db, vec![set_badge("node", "On")]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Created)]);
    assert_eq!(badge_col(&db, "node"), "on");
    assert_eq!(shape_col(&db, "node"), "NULL");
    assert_eq!(size_col(&db, "node"), "NULL");
    let head = head_commit(&db).unwrap();
    let r = save(&db, vec![set_badge("node", "ON")]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::NoOp)]);
    assert_eq!(head_commit(&db).unwrap(), head, "a no-op burns no commit");
    let r = save(&db, vec![set_badge("node", "OFF")]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Updated)]);
    assert_eq!(badge_col(&db, "node"), "off", "off set is off, not NULL");
    // Independent: a hidden shape, a large size and a badge on.
    save(
        &db,
        vec![
            set_shape("node", "hidden"),
            set_size("node", "large"),
            set_badge("node", "on"),
        ],
    );
    assert_eq!(
        (
            shape_col(&db, "node"),
            size_col(&db, "node"),
            badge_col(&db, "node")
        ),
        ("hidden".into(), "large".into(), "on".into())
    );
    save(
        &db,
        vec![shape("node", Patch::Clear), size("node", Patch::Clear)],
    );
    assert_eq!(badge_col(&db, "node"), "on", "the badge keeps the row");
    assert_eq!(current_rows(&db), 1);
    save(
        &db,
        vec![one_color("node", "font_color", Patch::Set("010203".into()))],
    );
    let r = save(&db, vec![badge("node", Patch::Clear)]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Updated)]);
    assert_eq!(badge_col(&db, "node"), "NULL");
    assert_eq!(display_of(&db, "node")[2], "#010203", "the colour stays");
    save(&db, vec![one_color("node", "font_color", Patch::Clear)]);
    assert_eq!(current_rows(&db), 0);
    // A badge alone, cleared: the row closes.
    save(&db, vec![set_badge("link", "off")]);
    let r = save(&db, vec![badge("link", Patch::Clear)]);
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Cleared)]);
    // Refusals, before any write.
    let head = head_commit(&db).unwrap();
    for bad in [
        "yes", "", "none", "None", " on", "on ", "true", "1", "dot", "large",
    ] {
        let m = api_msg(
            try_save(
                &db,
                vec![
                    colors("unit", "010101", "010101", "010101"),
                    set_badge("node", bad),
                ],
            )
            .unwrap_err(),
        );
        assert_eq!(
            m,
            format!(
                "set_class_display: class \"node\": badge {bad:?} is not a badge \
                 (expected on or off)"
            ),
            "{bad:?}"
        );
    }
    let m = api_msg(try_save(&db, vec![set_shape("node", "on")]).unwrap_err());
    assert!(m.contains("shape \"on\" is not a shape"), "{m}");
    assert_eq!(head_commit(&db).unwrap(), head, "nothing written");
    // An unknown stored badge survives a change of another field.
    save(&db, vec![set_badge("link", "on")]);
    let conn = Connection::open(&db).unwrap();
    conn.execute_batch(
        "UPDATE entity_class_display_mode SET badge = 'blink' WHERE valid_to_commit IS NULL",
    )
    .unwrap();
    conn.close().unwrap();
    save(&db, vec![set_shape("link", "dot")]);
    assert_eq!(badge_col(&db, "link"), "blink");
    assert_eq!(shape_col(&db, "link"), "dot");
}

/// A class whose only dependent is a display row with only a badge is
/// deleted with `cascade: false`: the row is closed, never a blocker.
#[test]
fn a_badge_never_blocks_a_class_delete() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(&db, vec![set_badge("link", "on")]);
    let key = ObjectDeleteKey {
        kind: ObjectKind::Class,
        class: None,
        target: ObjectRef::Name("link".into()),
    };
    let p = preview_object_deletes(&db, vec![key.clone()]).unwrap();
    assert!(p[0].blockers.is_empty(), "{:?}", p[0].blockers);
    let r = delete_objects(
        &db,
        vec![(key, ObjectDeleteOpts { cascade: false })],
        U,
        "delete",
        WriteOptions::default(),
    )
    .unwrap();
    match &r.object_deletes[0].result {
        ObjectDeleteResult::Deleted { closed_out } => {
            let per: Vec<(String, usize)> = closed_out
                .per_table
                .iter()
                .map(|t| (t.table.clone(), t.rows))
                .collect();
            assert_eq!(per, [("entity_class_display_mode".to_string(), 1)]);
        }
        other => panic!("expected Deleted, got {other:?}"),
    }
    assert_eq!(current_rows(&db), 0);
    assert_eq!(
        rows(&db, "SELECT badge FROM entity_class_display_mode"),
        [s(&["on"])],
        "closed, not removed"
    );
}

/// S2.6: a second change of the same call edits the row of this commit in
/// place (one row, version 1), or removes it when the result is empty.
#[test]
fn shape_changes_in_one_call_edit_the_row_in_place() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let r = save(
        &db,
        vec![set_shape("node", "dot"), set_shape("node", "hexagon")],
    );
    assert_eq!(
        outcomes(&r),
        [
            (StructuralKind::ClassDisplay, E::Created),
            (StructuralKind::ClassDisplay, E::Updated)
        ]
    );
    let h = rows(
        &db,
        "SELECT version, shape FROM entity_class_display_mode ORDER BY version",
    );
    assert_eq!(h, [s(&["1", "hexagon"])]);
    let r = save(
        &db,
        vec![set_shape("unit", "dot"), shape("unit", Patch::Clear)],
    );
    assert_eq!(
        outcomes(&r),
        [
            (StructuralKind::ClassDisplay, E::Created),
            (StructuralKind::ClassDisplay, E::Cleared)
        ]
    );
    assert!(history(&db, "unit").is_empty(), "removed, never closed");
}

/// S2.8: a stored word this build does not know (raw SQL, or a newer
/// build) survives a change of another field.
#[test]
fn an_unknown_stored_shape_survives_other_changes() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(&db, vec![set_shape("node", "dot")]);
    let conn = Connection::open(&db).unwrap();
    conn.execute_batch(
        "UPDATE entity_class_display_mode SET shape = 'star' WHERE valid_to_commit IS NULL",
    )
    .unwrap();
    conn.close().unwrap();
    let r = save(
        &db,
        vec![one_color("node", "font_color", Patch::Set("123456".into()))],
    );
    assert_eq!(outcomes(&r), [(StructuralKind::ClassDisplay, E::Updated)]);
    assert_eq!(shape_col(&db, "node"), "star");
    assert_eq!(display_of(&db, "node")[2], "#123456");
    // Clearing the colour again keeps the unknown word, and the row.
    save(&db, vec![one_color("node", "font_color", Patch::Clear)]);
    assert_eq!(shape_col(&db, "node"), "star");
    assert_eq!(current_rows(&db), 1);
}

/// S3.1, S3.3, S3.5: shape is column 9 of the macro, size column 10 and
/// badge column 11 (schema 13), after columns 1-8 unchanged; NULL where
/// undeclared; the mirrors show them; they follow a class rename.
#[test]
fn the_macro_has_shape_size_and_badge_as_columns_9_to_11() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(
        &db,
        vec![
            set_shape("link", "dot"),
            set_size("link", "small"),
            set_badge("link", "on"),
        ],
    );
    let cols: Vec<String> = rows(
        &db,
        "DESCRIBE SELECT * FROM entity_class_display('default')",
    )
    .into_iter()
    .map(|r| r[0].clone())
    .collect();
    assert_eq!(
        cols,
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
    assert_eq!(
        rows(
            &db,
            "SELECT entity_class, shape, size, badge FROM entity_class_display('default') \
             ORDER BY entity_class"
        ),
        [
            s(&["link", "dot", "small", "on"]),
            s(&["node", "NULL", "NULL", "NULL"]),
            s(&["unit", "NULL", "NULL", "NULL"])
        ]
    );
    let c = head_commit(&db).unwrap();
    for mirror in [
        "entity_class_display_mode_current".to_string(),
        format!("entity_class_display_mode_asof({c})"),
    ] {
        assert_eq!(
            rows(&db, &format!("SELECT shape, size, badge FROM {mirror}")),
            [s(&["dot", "small", "on"])],
            "{mirror}"
        );
    }
    save(
        &db,
        vec![SC::RenameClass {
            current: "link".into(),
            new_name: "arc".into(),
            description: None,
            allow_on_template: false,
        }],
    );
    assert_eq!(shape_col(&db, "arc"), "dot");
    assert_eq!(size_col(&db, "arc"), "small");
    assert_eq!(badge_col(&db, "arc"), "on");
}

/// S7: a class whose only dependent is a display row with a shape and a
/// size is
/// deleted with `cascade: false`; the row is counted in
/// `closed_out.per_table` and is not a blocker.
#[test]
fn a_shape_never_blocks_a_class_delete() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(
        &db,
        vec![set_shape("link", "dot"), set_size("link", "large")],
    );
    let key = ObjectDeleteKey {
        kind: ObjectKind::Class,
        class: None,
        target: ObjectRef::Name("link".into()),
    };
    let p = preview_object_deletes(&db, vec![key.clone()]).unwrap();
    assert!(p[0].blockers.is_empty(), "{:?}", p[0].blockers);
    let r = delete_objects(
        &db,
        vec![(key, ObjectDeleteOpts { cascade: false })],
        U,
        "delete",
        WriteOptions::default(),
    )
    .unwrap();
    match &r.object_deletes[0].result {
        ObjectDeleteResult::Deleted { closed_out } => {
            let per: Vec<(String, usize)> = closed_out
                .per_table
                .iter()
                .map(|t| (t.table.clone(), t.rows))
                .collect();
            assert_eq!(per, [("entity_class_display_mode".to_string(), 1)]);
        }
        other => panic!("expected Deleted, got {other:?}"),
    }
    assert_eq!(current_rows(&db), 0);
}

/// S3.4: compaction and the history-free extract keep the shape, size and
/// badge.
#[test]
fn compaction_and_extract_keep_shape_size_and_badge() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(&db, vec![set_shape("node", "hexagon")]);
    save(
        &db,
        vec![
            set_shape("node", "dot"),
            set_shape("link", "hexagon"),
            set_size("link", "large"),
            set_badge("link", "off"),
            set_shape("unit", "hidden"),
            set_badge("unit", "on"),
        ],
    );
    let read = |p: &Path| {
        rows(
            p,
            "SELECT entity_class, shape, size, badge FROM entity_class_display('default') \
             ORDER BY entity_class",
        )
    };
    let all = "SELECT version, shape, size, badge FROM entity_class_display_mode \
               ORDER BY entity_class_id, version";
    let want = read(&db);
    assert_eq!(
        want,
        [
            s(&["link", "hexagon", "large", "off"]),
            s(&["node", "dot", "NULL", "NULL"]),
            s(&["unit", "hidden", "NULL", "on"])
        ]
    );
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
    assert_eq!(read(&dest), want, "history-free extract");
    let before = rows(&db, all);
    assert_eq!(
        before.len(),
        4,
        "node v1 (closed), node v2, link v1, unit v1"
    );
    compact(&db).unwrap();
    assert_eq!(read(&db), want, "compaction");
    assert_eq!(rows(&db, all), before, "compaction keeps the history");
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
            Patch::Keep,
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
        Patch::Set("Dot".into()),
        Patch::Set("Large".into()),
        Patch::Set("On".into()),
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
        Patch::Keep,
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
            Patch::Keep,
            Patch::Keep,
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
    assert_eq!(shape_col(&db, "node"), "dot");
    assert_eq!(size_col(&db, "node"), "large");
    let m = api_msg(
        set_class_display(
            &db,
            "default",
            "node",
            None,
            Patch::Keep,
            Patch::Keep,
            Patch::Keep,
            Patch::Keep,
            Patch::Set("star".into()),
            Patch::Keep,
            Patch::Keep,
            U,
        )
        .unwrap_err(),
    );
    assert!(m.contains("shape \"star\" is not a shape"), "{m}");
    let m = api_msg(
        set_class_display(
            &db,
            "default",
            "node",
            None,
            Patch::Keep,
            Patch::Keep,
            Patch::Keep,
            Patch::Keep,
            Patch::Keep,
            Patch::Set("huge".into()),
            Patch::Keep,
            U,
        )
        .unwrap_err(),
    );
    assert!(m.contains("size \"huge\" is not a size"), "{m}");
    assert_eq!(badge_col(&db, "node"), "on");
    let m = api_msg(
        set_class_display(
            &db,
            "default",
            "node",
            None,
            Patch::Keep,
            Patch::Keep,
            Patch::Keep,
            Patch::Keep,
            Patch::Keep,
            Patch::Keep,
            Patch::Set("maybe".into()),
            U,
        )
        .unwrap_err(),
    );
    assert!(m.contains("badge \"maybe\" is not a badge"), "{m}");
}
