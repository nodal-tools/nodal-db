//! End-to-end CLI test for `nodal-db class set-role` (the core behaviour is
//! covered by the core's `tests/membership_roles.rs` and
//! `tests/link_roles.rs`; this pins the CLI surface: arguments, the
//! refusals and the report).

use std::path::Path;
use std::process::Command;

use nodal_db_core::duckdb::Connection;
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

fn role(db: &Path, class: &str) -> String {
    let conn = Connection::open(db).unwrap();
    conn.query_row(
        "SELECT role FROM entity_class_current WHERE name = ?",
        [class],
        |r| r.get(0),
    )
    .unwrap()
}

fn set_role(db: &Path, args: &[&str]) -> (bool, String, String) {
    run(bin().args(["class", "set-role"]).arg(db).args(args))
}

#[test]
fn set_role_sets_group_and_link_roles_and_refuses_bad_shapes() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("c.duckdb");
    let (ok, _, err) = run(bin().arg("init").arg(&db));
    assert!(ok, "{err}");
    ensure_class(&db, "region", &[], "t").unwrap();
    ensure_class(&db, "node", &[], "t").unwrap();
    ensure_class(&db, "pair", &["node".into(), "node".into()], "t").unwrap();
    ensure_entity(&db, "region", Some("r1"), &[], "t").unwrap();
    ensure_entity(&db, "node", Some("n1"), &[], "t").unwrap();

    let (ok, out, err) = set_role(&db, &["region", "group"]);
    assert!(ok, "{err}");
    assert!(out.contains("class 'region' has role group"), "{out}");
    assert_eq!(role(&db, "region"), "group");

    let (ok, out, err) = set_role(&db, &["pair", "requires"]);
    assert!(ok, "{err}");
    assert!(out.contains("has role requires"), "{out}");
    assert_eq!(role(&db, "pair"), "requires");
    // An empty link class changes link role freely.
    let (ok, out, err) = set_role(&db, &["pair", "EXCLUDES"]);
    assert!(ok, "{err}");
    assert!(out.contains("has role excludes"), "{out}");
    assert_eq!(role(&db, "pair"), "excludes");

    // Shapes: a 2-D group, a 0-D link class; an unknown role.
    let (ok, _, err) = set_role(&db, &["pair", "group"]);
    assert!(!ok);
    assert!(err.contains("role group needs 0"), "{err}");
    let (ok, _, err) = set_role(&db, &["node", "requires"]);
    assert!(!ok);
    assert!(err.contains("role requires needs 2"), "{err}");
    let (ok, _, err) = set_role(&db, &["node", "refinement"]);
    assert!(!ok);
    assert!(
        err.contains("plain, group, requires, excludes, membership or membership_param"),
        "{err}"
    );
    let (ok, _, err) = set_role(&db, &["node", "grouping"]);
    assert!(!ok);
    assert!(
        err.contains("plain, group, requires, excludes, membership or membership_param"),
        "{err}"
    );

    // The membership roles: dimension 1 a group class; the group class
    // leaves `group` only after its membership classes (no override).
    ensure_class(&db, "region__node", &["region".into(), "node".into()], "t").unwrap();
    let (ok, _, err) = set_role(&db, &["pair", "membership"]);
    assert!(!ok);
    assert!(err.contains("dimension 1 (node) has role plain"), "{err}");
    let (ok, out, err) = set_role(&db, &["region__node", "membership_param"]);
    assert!(ok, "{err}");
    assert!(out.contains("has role membership_param"), "{out}");
    let (ok, _, err) = set_role(&db, &["region", "plain", "--allow-role-mismatch"]);
    assert!(!ok);
    assert!(
        err.contains("is dimension 1 of membership class(es) \"region__node\""),
        "{err}"
    );
    let (ok, _, err) = set_role(&db, &["region__node", "plain"]);
    assert!(ok, "{err}");

    // Leaving group needs no flag (a group's members are N-D entities).
    let (ok, out, err) = set_role(&db, &["region", "plain"]);
    assert!(ok, "{err}");
    assert!(out.contains("has role plain"), "{out}");
    assert_eq!(role(&db, "region"), "plain");

    // With a link, leaving the link role (also for the other link role)
    // needs --allow-role-mismatch.
    ensure_entity(&db, "node", Some("n2"), &[], "t").unwrap();
    ensure_entity(&db, "pair", None, &["n1".into(), "n2".into()], "t").unwrap();
    let (ok, _, err) = set_role(&db, &["pair", "requires"]);
    assert!(!ok);
    assert!(
        err.contains("excludes class with 1") && err.contains("allow_role_mismatch"),
        "{err}"
    );
    assert_eq!(role(&db, "pair"), "excludes");
    let (ok, _, err) = set_role(&db, &["pair", "requires", "--allow-role-mismatch"]);
    assert!(ok, "{err}");
    assert_eq!(role(&db, "pair"), "requires");
}
