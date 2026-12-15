//! End-to-end CLI test for `nodal-db class set-group` (the core behaviour is
//! covered by the core's `tests/group_classes.rs`; this pins the CLI
//! surface: arguments, the refusal and the report).

use std::path::Path;
use std::process::Command;

use nodal_db_core::api::commit_structural;
use nodal_db_core::duckdb::Connection;
use nodal_db_core::types::{EntityAddr, StructuralChange, WriteOptions};
use nodal_db_core::verbs::{ensure_class, ensure_entity};

fn bin() -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_nodal-db"));
    c.env("USER", "cli_tester");
    c
}

fn run(c: &mut Command) -> (bool, String, String) {
    let out = c.output().expect("spawn nodal-db");
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

fn group_classes(db: &Path) -> Vec<String> {
    let conn = Connection::open(db).unwrap();
    let mut stmt = conn
        .prepare("SELECT class_name FROM group_classes ORDER BY 1")
        .unwrap();
    let v = stmt
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    v
}

#[test]
fn set_group_marks_unmarks_and_refuses_with_membership() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("c.duckdb");
    let (ok, _, err) = run(bin().arg("init").arg(&db));
    assert!(ok, "{err}");
    ensure_class(&db, "region", &[], "t").unwrap();
    ensure_class(&db, "node", &[], "t").unwrap();
    ensure_class(&db, "pair", &["node".into(), "node".into()], "t").unwrap();
    ensure_entity(&db, "region", Some("r1"), &[], "t").unwrap();
    ensure_entity(&db, "node", Some("n1"), &[], "t").unwrap();

    let (ok, out, err) = run(bin().args(["class", "set-group"]).arg(&db).arg("region"));
    assert!(ok, "{err}");
    assert!(out.contains("class 'region' is a group class"), "{out}");
    assert_eq!(group_classes(&db), vec!["region".to_string()]);

    // An N-D class is refused.
    let (ok, _, err) = run(bin().args(["class", "set-group"]).arg(&db).arg("pair"));
    assert!(!ok);
    assert!(err.contains("only a 0-D class"), "{err}");

    // With membership, --unset needs --allow-non-group-class.
    commit_structural(
        &db,
        vec![StructuralChange::SetMembership {
            group: EntityAddr {
                class: "region".into(),
                name: "r1".into(),
            },
            member: EntityAddr {
                class: "node".into(),
                name: "n1".into(),
            },
            alternative: None,
            included: Some(true),
            allow_non_group_class: false,
        }],
        "t",
        "m",
        WriteOptions::default(),
    )
    .unwrap();
    let (ok, _, err) = run(bin()
        .args(["class", "set-group"])
        .arg(&db)
        .args(["region", "--unset"]));
    assert!(!ok);
    assert!(err.contains("allow_non_group_class"), "{err}");
    assert_eq!(group_classes(&db), vec!["region".to_string()]);
    let (ok, out, err) = run(bin().args(["class", "set-group"]).arg(&db).args([
        "region",
        "--unset",
        "--allow-non-group-class",
    ]));
    assert!(ok, "{err}");
    assert!(out.contains("is not a group class"), "{out}");
    assert!(group_classes(&db).is_empty());

    // --allow-non-group-class only goes with --unset (a usage error).
    let out = bin()
        .args(["class", "set-group"])
        .arg(&db)
        .args(["region", "--allow-non-group-class"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
}
