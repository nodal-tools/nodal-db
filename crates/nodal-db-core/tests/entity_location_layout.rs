//! Writing entity locations and graph positions (editor layout and display,
//! slice B; REQ R1, R2, R7.6, R7.8, R8): `StructuralChange::SetEntityLocation`
//! and `StructuralChange::SetEntityLayout`, their effects, versioning, refusals,
//! same-call ordering (creates and renames), the same-call guards against an
//! object delete, the purge survivors, and the timing of a 1000-item layout
//! save (ignored, release).

use std::path::{Path, PathBuf};
use std::time::Instant;

use duckdb::Connection;

use nodal_db_core::api::{commit, commit_structural, head_commit, ChangeSet};
use nodal_db_core::error::DbError;
use nodal_db_core::schema_init::init_schema_with_default;
use nodal_db_core::types::{
    ObjectDeleteKey, ObjectDeleteOpts, ObjectKind, ObjectRef, Patch, PurgeRequest, PurgeScope,
    StructuralChange as SC, StructuralEffect as E, StructuralKind, WarningKind, WriteOptions,
    WriteReport,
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

fn rename(class: &str, current: &str, new_name: &str) -> SC {
    SC::RenameEntity {
        class: class.into(),
        current: current.into(),
        new_name: new_name.into(),
        description: None,
    }
}

/// node n1, n2, n3; unit u1; link [node, unit] n1__u1, n2__u1.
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
            entity("node", "n1"),
            entity("node", "n2"),
            entity("node", "n3"),
            entity("unit", "u1"),
            link("link", &["n1", "u1"]),
            link("link", &["n2", "u1"]),
        ],
    );
    db
}

/// A location change with every field given.
fn loc(
    class: &str,
    entity: &str,
    lat: Patch<f64>,
    lon: Patch<f64>,
    alt: Patch<f64>,
    shape: Patch<String>,
) -> SC {
    SC::SetEntityLocation {
        class: class.into(),
        entity: entity.into(),
        lat,
        lon,
        alt,
        shape,
    }
}

/// Set lat and lon, keep alt and shape.
fn latlon(class: &str, entity: &str, lat: f64, lon: f64) -> SC {
    loc(
        class,
        entity,
        Patch::Set(lat),
        Patch::Set(lon),
        Patch::Keep,
        Patch::Keep,
    )
}

/// Clear all four fields.
fn clear_loc(class: &str, entity: &str) -> SC {
    loc(
        class,
        entity,
        Patch::Clear,
        Patch::Clear,
        Patch::Clear,
        Patch::Clear,
    )
}

fn lay(class: &str, entity: &str, position: Option<(f64, f64)>) -> SC {
    SC::SetEntityLayout {
        class: class.into(),
        entity: entity.into(),
        position,
    }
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
                        duckdb::types::Value::Double(d) => format!("{d:?}"),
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

/// `entity_details` location columns of `class`.`entity`: lat, lon, alt,
/// shape.
fn location_of(db: &Path, class: &str, entity: &str) -> Vec<String> {
    let r = rows(
        db,
        &format!(
            "SELECT lat, lon, alt, shape FROM entity_details \
             WHERE class = '{class}' AND entity = '{entity}'"
        ),
    );
    assert_eq!(r.len(), 1, "{class}.{entity}: {r:?}");
    r[0].clone()
}

fn layout_of(db: &Path, class: &str, entity: &str) -> Vec<String> {
    let r = rows(
        db,
        &format!(
            "SELECT graph_x, graph_y FROM entity_details \
             WHERE class = '{class}' AND entity = '{entity}'"
        ),
    );
    assert_eq!(r.len(), 1, "{class}.{entity}: {r:?}");
    r[0].clone()
}

/// Every row (closed ones too) of `table` for the entity `name`: version,
/// valid_from, valid_to, and `cols`, oldest first.
fn history(db: &Path, table: &str, cols: &str, name: &str) -> Vec<Vec<String>> {
    rows(
        db,
        &format!(
            "SELECT version::VARCHAR, valid_from_commit::VARCHAR, valid_to_commit::VARCHAR, {cols} \
             FROM {table} \
             WHERE entity_id = (SELECT id FROM entity WHERE cur_name = lower('{name}')) \
             ORDER BY valid_from_commit, version"
        ),
    )
}

/// The (kind, effect) of every structural outcome.
fn outcomes(r: &WriteReport) -> Vec<(StructuralKind, E)> {
    r.structural.iter().map(|o| (o.kind, o.effect)).collect()
}

fn entity_id(db: &Path, name: &str) -> i64 {
    q_i64(
        db,
        &format!("SELECT id FROM entity WHERE cur_name = lower('{name}')"),
    )
}

fn api_msg(e: DbError) -> String {
    match e {
        DbError::Api(m) => m,
        other => panic!("expected DbError::Api, got {other:?}"),
    }
}

// --- R1: locations --------------------------------------------------------------

/// R1.1: 0-D, N-D and an entity created earlier in the same call; the
/// outcome is `Location` with the entity id.
#[test]
fn a_location_is_written_for_0d_nd_and_same_call_entities() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let r = save(
        &db,
        vec![
            latlon("node", "n1", 60.5, 25.0),
            latlon("link", "n1__u1", 61.0, 24.0),
            entity("node", "n9"),
            latlon("node", "n9", -33.0, 151.0),
        ],
    );
    assert_eq!(
        outcomes(&r),
        [
            (StructuralKind::Location, E::Created),
            (StructuralKind::Location, E::Created),
            (StructuralKind::Entity, E::Created),
            (StructuralKind::Location, E::Created),
        ]
    );
    assert_eq!(r.structural[0].id, entity_id(&db, "n1"));
    assert_eq!(r.structural[1].id, entity_id(&db, "n1__u1"));
    assert_eq!(
        location_of(&db, "node", "n1"),
        s(&["60.5", "25.0", "NULL", "NULL"])
    );
    assert_eq!(
        location_of(&db, "link", "n1__u1"),
        s(&["61.0", "24.0", "NULL", "NULL"])
    );
    assert_eq!(
        location_of(&db, "node", "n9"),
        s(&["-33.0", "151.0", "NULL", "NULL"])
    );
    assert_eq!(
        history(&db, "entity_location", "lat", "n1"),
        [s(&["1", &r.commit_id.to_string(), "NULL", "60.5"])]
    );
}

/// R1.2: a patch of lat and lon keeps alt and shape; R1.5: `Updated`, and
/// the old row closes into history (version 2).
#[test]
fn a_lat_lon_patch_keeps_alt_and_shape() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let c1 = save(
        &db,
        vec![loc(
            "node",
            "n1",
            Patch::Set(60.0),
            Patch::Set(25.0),
            Patch::Set(12.5),
            Patch::Set("{\"type\":\"Point\"}".into()),
        )],
    )
    .commit_id;
    let r = save(&db, vec![latlon("node", "n1", 61.0, 26.0)]);
    assert_eq!(outcomes(&r), [(StructuralKind::Location, E::Updated)]);
    assert_eq!(
        location_of(&db, "node", "n1"),
        s(&["61.0", "26.0", "12.5", "{\"type\":\"Point\"}"])
    );
    let c2 = r.commit_id.to_string();
    assert_eq!(
        history(&db, "entity_location", "lat, alt", "n1"),
        [
            s(&["1", &c1.to_string(), &c2, "60.0", "12.5"]),
            s(&["2", &c2, "NULL", "61.0", "12.5"]),
        ]
    );
    // Only alt: keeps lat, lon and shape.
    let r = save(
        &db,
        vec![loc(
            "node",
            "n1",
            Patch::Keep,
            Patch::Keep,
            Patch::Clear,
            Patch::Keep,
        )],
    );
    assert_eq!(outcomes(&r), [(StructuralKind::Location, E::Updated)]);
    assert_eq!(
        location_of(&db, "node", "n1"),
        s(&["61.0", "26.0", "NULL", "{\"type\":\"Point\"}"])
    );
}

/// R1.3: the refused results, each naming the entity, with nothing
/// committed; `shape` alone is allowed.
#[test]
fn incomplete_or_out_of_range_locations_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    // n2 has lat/lon/alt already.
    save(
        &db,
        vec![loc(
            "node",
            "n2",
            Patch::Set(1.0),
            Patch::Set(2.0),
            Patch::Set(3.0),
            Patch::Keep,
        )],
    );
    let k = Patch::Keep;
    let c = Patch::Clear;
    let st = Patch::Set;
    let cases: Vec<(&str, SC, &str)> = vec![
        (
            "only lat",
            loc("node", "n1", st(1.0), k.clone(), k.clone(), Patch::Keep),
            "lat",
        ),
        (
            "only lon",
            loc("node", "n1", k.clone(), st(1.0), k.clone(), Patch::Keep),
            "lon",
        ),
        (
            "lat set, lon cleared",
            loc("node", "n1", st(1.0), c.clone(), k.clone(), Patch::Keep),
            "lon",
        ),
        (
            "alt alone",
            loc("node", "n1", k.clone(), k.clone(), st(5.0), Patch::Keep),
            "alt",
        ),
        (
            "clear lon of a full row",
            loc("node", "n2", k.clone(), c.clone(), k.clone(), Patch::Keep),
            "lon",
        ),
        (
            "clear lat, lon, keep alt",
            loc("node", "n2", c.clone(), c.clone(), k.clone(), Patch::Keep),
            "alt",
        ),
        ("lat NaN", latlon("node", "n1", f64::NAN, 1.0), "finite"),
        (
            "lon infinite",
            latlon("node", "n1", 1.0, f64::INFINITY),
            "finite",
        ),
        (
            "alt -inf",
            loc(
                "node",
                "n2",
                k.clone(),
                k.clone(),
                st(f64::NEG_INFINITY),
                Patch::Keep,
            ),
            "finite",
        ),
        ("lat 90.5", latlon("node", "n1", 90.5, 1.0), "lat"),
        ("lat -91", latlon("node", "n1", -91.0, 1.0), "lat"),
        ("lon 180.01", latlon("node", "n1", 1.0, 180.01), "lon"),
        ("lon -181", latlon("node", "n1", 1.0, -181.0), "lon"),
    ];
    let head = head_commit(&db).unwrap();
    for (label, change, word) in cases {
        let m = api_msg(try_save(&db, vec![change]).expect_err(label));
        assert!(m.contains(word), "{label}: {m}");
        assert!(
            m.contains("n1") || m.contains("n2"),
            "{label}: names the entity: {m}"
        );
        assert_eq!(
            head_commit(&db).unwrap(),
            head,
            "{label}: nothing committed"
        );
    }
    // The bounds themselves are allowed; so is a shape alone.
    save(&db, vec![latlon("node", "n1", -90.0, 180.0)]);
    save(&db, vec![latlon("node", "n3", 90.0, -180.0)]);
    let r = save(
        &db,
        vec![loc(
            "link",
            "n1__u1",
            k.clone(),
            k.clone(),
            k,
            Patch::Set("LINESTRING".into()),
        )],
    );
    assert_eq!(outcomes(&r), [(StructuralKind::Location, E::Created)]);
    assert_eq!(
        location_of(&db, "link", "n1__u1"),
        s(&["NULL", "NULL", "NULL", "LINESTRING"])
    );
}

/// The checks that need no database refuse the save before anything is
/// looked up: an unknown entity with a NaN reports the NaN.
#[test]
fn a_non_finite_number_is_refused_before_any_lookup() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let m = api_msg(try_save(&db, vec![latlon("node", "nope", f64::NAN, 1.0)]).unwrap_err());
    assert!(m.contains("finite"), "{m}");
    let m = api_msg(try_save(&db, vec![lay("node", "nope", Some((f64::NAN, 1.0)))]).unwrap_err());
    assert!(m.contains("finite"), "{m}");
}

/// R1.4: -0.0 is stored as 0.0; `shape` byte for byte (whitespace, a
/// non-NFC sequence).
#[test]
fn negative_zero_is_stored_as_zero_and_shape_byte_for_byte() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let shape = "  {\"name\": \"Cafe\u{301}\" }\n";
    save(
        &db,
        vec![loc(
            "node",
            "n1",
            Patch::Set(-0.0),
            Patch::Set(-0.0),
            Patch::Set(-0.0),
            Patch::Set(shape.into()),
        )],
    );
    let conn = Connection::open(&db).unwrap();
    let (lat, lon, alt, got): (f64, f64, f64, String) = conn
        .query_row(
            "SELECT lat, lon, alt, shape FROM entity_location WHERE valid_to_commit IS NULL",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    conn.close().unwrap();
    for (what, v) in [("lat", lat), ("lon", lon), ("alt", alt)] {
        assert!(v == 0.0 && v.is_sign_positive(), "{what}: {v:?}");
    }
    assert_eq!(got.as_bytes(), shape.as_bytes());
    // The same content again (with -0.0 or 0.0) is a NoOp, and no commit.
    let head = head_commit(&db).unwrap();
    let r = save(
        &db,
        vec![loc(
            "node",
            "n1",
            Patch::Set(0.0),
            Patch::Set(-0.0),
            Patch::Keep,
            Patch::Set(shape.into()),
        )],
    );
    assert_eq!(outcomes(&r), [(StructuralKind::Location, E::NoOp)]);
    assert_eq!(r.commit_id, 0);
    assert_eq!(head_commit(&db).unwrap(), head);
}

/// R1.5: the effects; a save of only no-ops makes no commit.
#[test]
fn location_effects_created_updated_cleared_noop() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let head = head_commit(&db).unwrap();
    // Clearing with no row, and keeping everything: NoOp, no commit.
    let r = save(
        &db,
        vec![
            clear_loc("node", "n1"),
            loc(
                "node",
                "n2",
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
            (StructuralKind::Location, E::NoOp),
            (StructuralKind::Location, E::NoOp)
        ]
    );
    assert_eq!(r.commit_id, 0);
    assert_eq!(head_commit(&db).unwrap(), head);

    let c1 = save(&db, vec![latlon("node", "n1", 1.0, 2.0)]).commit_id;
    let r = save(&db, vec![latlon("node", "n1", 1.0, 2.0)]);
    assert_eq!(outcomes(&r), [(StructuralKind::Location, E::NoOp)]);
    assert_eq!(r.commit_id, 0);
    // Clearing the last fields closes the row: Cleared.
    let r = save(&db, vec![clear_loc("node", "n1")]);
    assert_eq!(outcomes(&r), [(StructuralKind::Location, E::Cleared)]);
    assert_eq!(location_of(&db, "node", "n1"), s(&["NULL"; 4]));
    assert_eq!(
        history(&db, "entity_location", "lat", "n1"),
        [s(&["1", &c1.to_string(), &r.commit_id.to_string(), "1.0"])]
    );
    // A shape-only row loses its shape: Cleared too.
    save(
        &db,
        vec![loc(
            "node",
            "n2",
            Patch::Keep,
            Patch::Keep,
            Patch::Keep,
            Patch::Set("x".into()),
        )],
    );
    let r = save(
        &db,
        vec![loc(
            "node",
            "n2",
            Patch::Keep,
            Patch::Keep,
            Patch::Keep,
            Patch::Clear,
        )],
    );
    assert_eq!(outcomes(&r), [(StructuralKind::Location, E::Cleared)]);
}

/// Versioning within one commit: a row this commit wrote is edited in place
/// (one row, its version kept) or removed (a clear), never closed.
#[test]
fn rows_of_the_same_commit_are_edited_in_place_or_removed() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let c1 = save(&db, vec![latlon("node", "n2", 5.0, 5.0)]).commit_id;
    let r = save(
        &db,
        vec![
            latlon("node", "n1", 1.0, 2.0),
            latlon("node", "n1", 3.0, 4.0),
            latlon("node", "n2", 6.0, 6.0),
            latlon("node", "n2", 7.0, 7.0),
            latlon("node", "n3", 1.0, 1.0),
            clear_loc("node", "n3"),
        ],
    );
    let c2 = r.commit_id.to_string();
    assert_eq!(
        outcomes(&r),
        [
            (StructuralKind::Location, E::Created),
            (StructuralKind::Location, E::Updated),
            (StructuralKind::Location, E::Updated),
            (StructuralKind::Location, E::Updated),
            (StructuralKind::Location, E::Created),
            (StructuralKind::Location, E::Cleared),
        ]
    );
    assert_eq!(
        history(&db, "entity_location", "lat", "n1"),
        [s(&["1", &c2, "NULL", "3.0"])]
    );
    assert_eq!(
        history(&db, "entity_location", "lat", "n2"),
        [
            s(&["1", &c1.to_string(), &c2, "5.0"]),
            s(&["2", &c2, "NULL", "7.0"]),
        ]
    );
    assert!(history(&db, "entity_location", "lat", "n3").is_empty());
    // A set then a clear of an older row: the old row closes, nothing live.
    let r = save(
        &db,
        vec![latlon("node", "n2", 8.0, 8.0), clear_loc("node", "n2")],
    );
    assert_eq!(
        outcomes(&r),
        [
            (StructuralKind::Location, E::Updated),
            (StructuralKind::Location, E::Cleared)
        ]
    );
    let h = history(&db, "entity_location", "lat", "n2");
    assert_eq!(h.len(), 2, "{h:?}");
    assert_eq!(h[1][2], r.commit_id.to_string());
}

/// Strict names: an unknown class or entity is refused by name, never
/// created; a case difference resolves with a `NameFolded` warning.
#[test]
fn names_are_strict_and_fold_with_a_warning() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let m = api_msg(try_save(&db, vec![latlon("nodes", "n1", 1.0, 1.0)]).unwrap_err());
    assert!(m.contains("nodes") && m.contains("not found"), "{m}");
    let m = api_msg(try_save(&db, vec![latlon("node", "n7", 1.0, 1.0)]).unwrap_err());
    assert!(m.contains("n7") && m.contains("not found"), "{m}");
    let m = api_msg(try_save(&db, vec![lay("node", "n7", Some((1.0, 1.0)))]).unwrap_err());
    assert!(m.contains("n7") && m.contains("not found"), "{m}");
    assert_eq!(
        q_i64(&db, "SELECT count(*) FROM entity WHERE name = 'n7'"),
        0
    );
    let r = save(
        &db,
        vec![
            latlon("Node", "N1", 1.0, 1.0),
            lay("NODE", "n1", Some((1.0, 1.0))),
        ],
    );
    assert!(
        r.warnings
            .iter()
            .any(|w| matches!(w.kind, WarningKind::NameFolded { .. })),
        "{:?}",
        r.warnings
    );
    assert_eq!(
        location_of(&db, "node", "n1"),
        s(&["1.0", "1.0", "NULL", "NULL"])
    );
}

/// R1.6, R2.5: the location and position follow a rename; within the call,
/// the new name addresses the entity and the old one is refused with the
/// "renamed to" note.
#[test]
fn location_and_position_follow_a_rename() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(
        &db,
        vec![
            latlon("node", "n1", 1.0, 2.0),
            lay("node", "n1", Some((10.0, 20.0))),
        ],
    );
    save(&db, vec![rename("node", "n1", "alpha")]);
    assert_eq!(
        location_of(&db, "node", "alpha"),
        s(&["1.0", "2.0", "NULL", "NULL"])
    );
    assert_eq!(layout_of(&db, "node", "alpha"), s(&["10.0", "20.0"]));
    // Same call: rename, then the new name.
    let r = save(
        &db,
        vec![
            rename("node", "alpha", "beta"),
            latlon("node", "beta", 3.0, 4.0),
            lay("node", "beta", Some((30.0, 40.0))),
        ],
    );
    assert_eq!(r.structural[1].effect, E::Updated);
    assert_eq!(
        location_of(&db, "node", "beta"),
        s(&["3.0", "4.0", "NULL", "NULL"])
    );
    assert_eq!(layout_of(&db, "node", "beta"), s(&["30.0", "40.0"]));
    // Same call: the old name is refused with the note.
    for change in [
        latlon("node", "beta", 5.0, 5.0),
        lay("node", "beta", Some((5.0, 5.0))),
    ] {
        let head = head_commit(&db).unwrap();
        let m = api_msg(try_save(&db, vec![rename("node", "beta", "gamma"), change]).unwrap_err());
        assert!(m.contains("renamed to \"gamma\""), "{m}");
        assert_eq!(head_commit(&db).unwrap(), head);
    }
}

// --- R2: graph positions --------------------------------------------------------

/// R2.1, R2.3: 0-D, N-D, same-call entity; Created, Updated, Cleared,
/// NoOp; versions.
#[test]
fn a_position_is_written_with_every_effect() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let r = save(
        &db,
        vec![
            lay("node", "n1", Some((1.0, 2.0))),
            lay("link", "n2__u1", Some((-5.5, 1e300))),
            entity("unit", "u9"),
            lay("unit", "u9", Some((0.25, -0.25))),
            lay("node", "n2", None),
        ],
    );
    assert_eq!(
        outcomes(&r),
        [
            (StructuralKind::Layout, E::Created),
            (StructuralKind::Layout, E::Created),
            (StructuralKind::Entity, E::Created),
            (StructuralKind::Layout, E::Created),
            (StructuralKind::Layout, E::NoOp),
        ]
    );
    assert_eq!(r.structural[1].id, entity_id(&db, "n2__u1"));
    let c1 = r.commit_id.to_string();
    assert_eq!(layout_of(&db, "node", "n1"), s(&["1.0", "2.0"]));
    assert_eq!(layout_of(&db, "link", "n2__u1"), s(&["-5.5", "1e300"]));
    assert_eq!(layout_of(&db, "unit", "u9"), s(&["0.25", "-0.25"]));
    assert_eq!(layout_of(&db, "node", "n2"), s(&["NULL", "NULL"]));

    let r = save(&db, vec![lay("node", "n1", Some((1.0, 2.0)))]);
    assert_eq!(outcomes(&r), [(StructuralKind::Layout, E::NoOp)]);
    assert_eq!(r.commit_id, 0);
    let r = save(&db, vec![lay("node", "n1", Some((3.0, 2.0)))]);
    assert_eq!(outcomes(&r), [(StructuralKind::Layout, E::Updated)]);
    let c2 = r.commit_id.to_string();
    let r = save(&db, vec![lay("node", "n1", None)]);
    assert_eq!(outcomes(&r), [(StructuralKind::Layout, E::Cleared)]);
    let c3 = r.commit_id.to_string();
    assert_eq!(
        history(&db, "entity_layout", "graph_x", "n1"),
        [s(&["1", &c1, &c2, "1.0"]), s(&["2", &c2, &c3, "3.0"]),]
    );
    // Same commit: in place, then removed.
    let r = save(
        &db,
        vec![
            lay("node", "n3", Some((1.0, 1.0))),
            lay("node", "n3", Some((2.0, 2.0))),
            lay("unit", "u1", Some((1.0, 1.0))),
            lay("unit", "u1", None),
        ],
    );
    assert_eq!(
        outcomes(&r),
        [
            (StructuralKind::Layout, E::Created),
            (StructuralKind::Layout, E::Updated),
            (StructuralKind::Layout, E::Created),
            (StructuralKind::Layout, E::Cleared),
        ]
    );
    assert_eq!(
        history(&db, "entity_layout", "graph_x", "n3"),
        [s(&["1", &r.commit_id.to_string(), "NULL", "2.0"])]
    );
    assert!(history(&db, "entity_layout", "graph_x", "u1").is_empty());
}

/// R2.2: non-finite numbers refused; -0.0 stored as 0.0; no range limit.
#[test]
fn positions_must_be_finite_and_negative_zero_is_zero() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    let head = head_commit(&db).unwrap();
    for (x, y) in [
        (f64::NAN, 0.0),
        (0.0, f64::INFINITY),
        (f64::NEG_INFINITY, 0.0),
    ] {
        let m = api_msg(try_save(&db, vec![lay("node", "n1", Some((x, y)))]).unwrap_err());
        assert!(m.contains("finite") && m.contains("n1"), "{m}");
    }
    assert_eq!(head_commit(&db).unwrap(), head);
    save(&db, vec![lay("node", "n1", Some((-0.0, -0.0)))]);
    let (x, y): (f64, f64) = {
        let conn = Connection::open(&db).unwrap();
        let v = conn
            .query_row(
                "SELECT graph_x, graph_y FROM entity_layout WHERE valid_to_commit IS NULL",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        conn.close().unwrap();
        v
    };
    assert!(x.is_sign_positive() && y.is_sign_positive(), "{x:?} {y:?}");
    save(&db, vec![lay("node", "n2", Some((-1e308, f64::MAX)))]);
}

/// R2.4: a layout write never touches `entity` or `entity_location`.
#[test]
fn a_layout_write_touches_only_entity_layout() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(&db, vec![latlon("node", "n1", 1.0, 1.0)]);
    let census = |db: &Path| {
        rows(
            db,
            "SELECT (SELECT count(*) FROM entity), (SELECT max(valid_from_commit) FROM entity), \
                    (SELECT count(*) FROM entity WHERE valid_to_commit IS NOT NULL), \
                    (SELECT count(*) FROM entity_location), \
                    (SELECT max(valid_from_commit) FROM entity_location), \
                    (SELECT count(*) FROM entity_location WHERE valid_to_commit IS NOT NULL)",
        )
    };
    let before = census(&db);
    save(
        &db,
        vec![
            lay("node", "n1", Some((1.0, 1.0))),
            lay("link", "n1__u1", Some((1.0, 1.0))),
        ],
    );
    save(&db, vec![lay("node", "n1", Some((2.0, 1.0)))]);
    save(&db, vec![lay("node", "n1", None)]);
    assert_eq!(census(&db), before);
}

// --- R7.6: a set and a delete of the same object in one call ---------------------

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

/// For both changes: a set plus a delete that reaches its entity (by
/// name, through its class, through an element of the N-D entity, by
/// element tuple) is refused under both `cascade` values, with nothing
/// committed. So is a clear of an entity deleted by name (the name-level
/// guard, as for activations).
#[test]
fn a_set_and_a_delete_reaching_the_entity_are_refused() {
    type MakeSet = fn(&str, &str) -> SC;
    let sets: Vec<(&str, MakeSet)> = vec![
        ("location", |c, e| latlon(c, e, 1.0, 1.0)),
        ("layout", |c, e| lay(c, e, Some((1.0, 1.0)))),
        ("location clear", clear_loc),
        ("layout clear", |c, e| lay(c, e, None)),
    ];
    let cases: Vec<(&str, &str, &str, ObjectDeleteKey, bool)> = vec![
        // (label, class, entity, delete, applies to a clear too)
        (
            "n1 + delete n1",
            "node",
            "n1",
            okey(ObjectKind::Entity, Some("node"), name("n1")),
            true,
        ),
        (
            "n1 + delete class node",
            "node",
            "n1",
            okey(ObjectKind::Class, None, name("node")),
            true,
        ),
        (
            "link + delete element n1",
            "link",
            "n1__u1",
            okey(ObjectKind::Entity, Some("node"), name("n1")),
            false,
        ),
        (
            "link + delete by elements",
            "link",
            "n1__u1",
            okey(
                ObjectKind::Entity,
                Some("link"),
                ObjectRef::Elements(vec!["n1".into(), "u1".into()]),
            ),
            false,
        ),
        (
            "link + delete class link",
            "link",
            "n1__u1",
            okey(ObjectKind::Class, None, name("link")),
            true,
        ),
    ];
    let dir = tempfile::tempdir().unwrap();
    let mut n = 0;
    for (what, set) in &sets {
        for (label, class, entity, key, clears_too) in &cases {
            let is_clear = what.ends_with("clear");
            if is_clear && !clears_too {
                continue;
            }
            for cascade in [false, true] {
                n += 1;
                let db = fixture_named(dir.path(), &format!("g{n}.duckdb"));
                // A row before the call, so a clear has something to clear.
                save(
                    &db,
                    vec![
                        latlon(class, entity, 2.0, 2.0),
                        lay(class, entity, Some((2.0, 2.0))),
                    ],
                );
                let head = head_commit(&db).unwrap();
                let err = commit(
                    &db,
                    ChangeSet {
                        structural: vec![set(class, entity)],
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
/// or a cleared row does not stop a delete that reaches the entity through
/// an element, and the delete then closes the pre-call rows.
#[test]
fn a_noop_or_cleared_row_does_not_block_a_cascade() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(
        &db,
        vec![
            latlon("link", "n1__u1", 2.0, 2.0),
            lay("link", "n1__u1", Some((2.0, 2.0))),
        ],
    );
    let r = commit(
        &db,
        ChangeSet {
            structural: vec![
                latlon("link", "n1__u1", 2.0, 2.0),
                lay("link", "n1__u1", None),
            ],
            object_deletes: vec![(
                okey(ObjectKind::Entity, Some("node"), name("n1")),
                ObjectDeleteOpts { cascade: true },
            )],
            ..Default::default()
        },
        U,
        "m",
        WriteOptions::default(),
    )
    .unwrap();
    assert_eq!(
        outcomes(&r),
        [
            (StructuralKind::Location, E::NoOp),
            (StructuralKind::Layout, E::Cleared)
        ]
    );
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM entity_location WHERE valid_to_commit IS NULL"
        ),
        0
    );
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM entity_layout WHERE valid_to_commit IS NULL"
        ),
        0
    );
}

// --- R7.8: purge survivors -----------------------------------------------------

/// An entity named by a location or layout change of the call counts as
/// spared by an entities purge (with its rows); the others close.
#[test]
fn an_entity_set_in_the_call_survives_an_entities_purge() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    save(
        &db,
        vec![
            latlon("node", "n1", 1.0, 1.0),
            lay("node", "n2", Some((1.0, 1.0))),
            lay("node", "n3", Some((1.0, 1.0))),
        ],
    );
    let r = commit(
        &db,
        ChangeSet {
            structural: vec![
                latlon("node", "n1", 1.0, 1.0),      // NoOp still names n1
                lay("node", "n2", Some((5.0, 5.0))), // Updated
            ],
            purges: vec![PurgeRequest {
                allow_outside_scope: true,
                ..PurgeRequest::new(PurgeScope::Entities {
                    class: Some("node".into()),
                })
            }],
            ..Default::default()
        },
        U,
        "purge",
        WriteOptions::default(),
    )
    .unwrap();
    assert!(r.commit_id > 0);
    let live: Vec<String> = rows(
        &db,
        "SELECT entity FROM entity_details WHERE class = 'node' ORDER BY 1",
    )
    .into_iter()
    .map(|r| r[0].clone())
    .collect();
    assert_eq!(live, ["n1", "n2"]);
    assert_eq!(
        location_of(&db, "node", "n1"),
        s(&["1.0", "1.0", "NULL", "NULL"])
    );
    assert_eq!(layout_of(&db, "node", "n2"), s(&["5.0", "5.0"]));
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM entity_layout WHERE valid_to_commit IS NULL"
        ),
        1
    );
}

// --- R8: a 1000-item layout save --------------------------------------------------

/// R8.1: a commit of 1000 `SetEntityLayout` on a file of 10^4 entities,
/// with no earlier layout rows and with 10 earlier versions of each row.
/// Bound: 1 s each, in a release build. Run with
/// `cargo test --release -p nodal-db-core --test entity_location_layout
/// -- --ignored --nocapture`.
#[test]
#[ignore = "slow: pre-release tier"]
fn a_1000_item_layout_save_on_10k_entities_takes_under_a_second() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("big.duckdb");
    init_schema_with_default(&db, Some("Base")).unwrap();
    let mut changes = vec![class("node", &[])];
    changes.extend((0..10_000).map(|i| entity("node", &format!("n{i}"))));
    save(&db, changes);
    let moves = |round: u32| -> Vec<SC> {
        (0..1000)
            .map(|i| {
                lay(
                    "node",
                    &format!("n{}", i * 7),
                    Some((f64::from(i) + f64::from(round), f64::from(round))),
                )
            })
            .collect()
    };
    let timed = |round: u32| -> f64 {
        let t = Instant::now();
        let r = save(&db, moves(round));
        let secs = t.elapsed().as_secs_f64();
        assert_eq!(r.structural.len(), 1000);
        secs
    };
    let first = timed(0);
    for round in 1..=9 {
        timed(round);
    }
    let eleventh = timed(10);
    assert_eq!(
        q_i64(&db, "SELECT count(*) FROM entity_layout"),
        11_000,
        "1000 rows with 10 earlier versions each"
    );
    eprintln!(
        "R8: 1000 SetEntityLayout on 10^4 entities: no earlier rows {first:.3} s; \
         10 earlier versions {eleventh:.3} s"
    );
    if cfg!(debug_assertions) {
        eprintln!("R8: debug build, bound not checked");
    } else {
        assert!(first <= 1.0, "no earlier rows: {first:.3} s > 1 s");
        assert!(
            eleventh <= 1.0,
            "10 earlier versions: {eleventh:.3} s > 1 s"
        );
    }
}

// --- the own-commit verbs ---------------------------------------------------------

/// The verbs write through the same appliers; an equal value burns no
/// commit, a refusal commits nothing.
#[test]
fn the_verbs_write_in_their_own_commit() {
    use nodal_db_core::verbs::{set_entity_layout, set_entity_location};
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path());
    set_entity_location(
        &db,
        "node",
        "n1",
        Patch::Set(60.0),
        Patch::Set(25.0),
        Patch::Keep,
        Patch::Set("s".into()),
        U,
    )
    .unwrap();
    set_entity_layout(&db, "link", "n1__u1", Some((1.0, 2.0)), U).unwrap();
    let head = head_commit(&db).unwrap();
    set_entity_layout(&db, "link", "n1__u1", Some((1.0, 2.0)), U).unwrap();
    set_entity_location(
        &db,
        "node",
        "n1",
        Patch::Keep,
        Patch::Set(25.0),
        Patch::Keep,
        Patch::Keep,
        U,
    )
    .unwrap();
    assert_eq!(head_commit(&db).unwrap(), head, "no-ops burn no commit");
    let m = api_msg(
        set_entity_location(
            &db,
            "node",
            "n1",
            Patch::Keep,
            Patch::Clear,
            Patch::Keep,
            Patch::Keep,
            U,
        )
        .unwrap_err(),
    );
    assert!(m.contains("lat and lon"), "{m}");
    assert_eq!(head_commit(&db).unwrap(), head);
    assert_eq!(
        location_of(&db, "node", "n1"),
        s(&["60.0", "25.0", "NULL", "s"])
    );
    assert_eq!(layout_of(&db, "link", "n1__u1"), s(&["1.0", "2.0"]));
    set_entity_layout(&db, "link", "n1__u1", None, U).unwrap();
    assert_eq!(layout_of(&db, "link", "n1__u1"), s(&["NULL", "NULL"]));
}
