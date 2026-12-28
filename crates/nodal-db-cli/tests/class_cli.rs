//! End-to-end CLI tests for `nodal-db class set-role`, `set-relevance`,
//! `set-display` and `set-direction` (the core behaviour is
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

#[test]
fn set_relevance_sets_and_drops_a_rule_and_reports_violations() {
    use nodal_db_core::verbs::set_class_role;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("r.duckdb");
    let (ok, _, err) = run(bin().arg("init").arg(&db));
    assert!(ok, "{err}");
    for c in ["unit", "node", "flowGroup"] {
        ensure_class(&db, c, &[], "t").unwrap();
    }
    set_class_role(
        &db,
        "flowGroup",
        nodal_db_core::types::ClassRole::Group,
        false,
        "t",
    )
    .unwrap();
    ensure_class(&db, "unit__inputNode", &["unit".into(), "node".into()], "t").unwrap();
    ensure_class(
        &db,
        "flowGroup__unit__node",
        &["flowGroup".into(), "unit".into(), "node".into()],
        "t",
    )
    .unwrap();
    for (c, e) in [
        ("unit", "u1"),
        ("unit", "u9"),
        ("node", "n1"),
        ("flowGroup", "fg"),
    ] {
        ensure_entity(&db, c, Some(e), &[], "t").unwrap();
    }
    ensure_entity(
        &db,
        "unit__inputNode",
        None,
        &["u1".into(), "n1".into()],
        "t",
    )
    .unwrap();
    let rel = |args: &[&str]| {
        run(bin()
            .args(["class", "set-relevance"])
            .arg(&db)
            .arg("flowGroup__unit__node")
            .args(args))
    };
    let (ok, out, err) = rel(&["--positions", "2,3", "--within", "unit__inputNode:1,2"]);
    assert!(ok, "{err}");
    assert!(
        out.contains("relevance rule set on positions [2, 3]"),
        "{out}"
    );
    let conn = Connection::open(&db).unwrap();
    let n: i64 = conn
        .query_row("SELECT count(*) FROM class_relevance", [], |r| r.get(0))
        .unwrap();
    conn.close().unwrap();
    assert_eq!(n, 1);

    // A member without support: the API error, with the violation listed.
    let err = ensure_entity(
        &db,
        "flowGroup__unit__node",
        None,
        &["fg".into(), "u9".into(), "n1".into()],
        "t",
    )
    .unwrap_err();
    assert!(err.to_string().contains("(u9, n1)"), "{err}");

    // Refusals: a malformed --within, a static check.
    let (ok, _, err) = rel(&["--positions", "2,3", "--within", "unit__inputNode"]);
    assert!(!ok);
    assert!(err.contains("expected CLASS:POSITIONS"), "{err}");
    let (ok, _, err) = rel(&["--positions", "2,3", "--within", "unit__inputNode:2,1"]);
    assert!(!ok);
    assert!(err.contains("can never equal"), "{err}");

    // Purging the support of a member is refused (exit 1).
    ensure_entity(
        &db,
        "unit__inputNode",
        None,
        &["u9".into(), "n1".into()],
        "t",
    )
    .unwrap();
    ensure_entity(
        &db,
        "flowGroup__unit__node",
        None,
        &["fg".into(), "u9".into(), "n1".into()],
        "t",
    )
    .unwrap();
    let out = bin()
        .args(["purge"])
        .arg(&db)
        .args(["--scope", "entities", "--class", "unit__inputNode"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("relevance rule refused the save: 1 entit(y/ies) without support"),
        "{err}"
    );

    // --delete-dependents closes the member too, and says so.
    let (ok, out, err) = run(bin().args(["purge"]).arg(&db).args([
        "--scope",
        "entities",
        "--class",
        "unit__inputNode",
        "--delete-dependents",
    ]));
    assert!(ok, "{err}");
    assert!(
        out.contains(
            "also deleted flowGroup__unit__node \"fg__u9__n1\" (its support unit__inputNode \"u9__n1\" was purged)"
        ),
        "{out}"
    );

    // No --within drops the rule.
    let (ok, out, err) = rel(&["--positions", "2,3"]);
    assert!(ok, "{err}");
    assert!(
        out.contains("no relevance rule on positions [2, 3]"),
        "{out}"
    );
}

#[test]
fn set_display_sets_and_clears_colours() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("d.duckdb");
    let (ok, _, err) = run(bin().arg("init").arg(&db));
    assert!(ok, "{err}");
    ensure_class(&db, "node", &[], "t").unwrap();
    let disp = |args: &[&str]| run(bin().args(["class", "set-display"]).arg(&db).args(args));
    let read = || -> Vec<Option<String>> {
        let conn = Connection::open(&db).unwrap();
        let r = conn
            .query_row(
                "SELECT display_status, display_order::VARCHAR, font_color, \
                        background_color, outline_color \
                 FROM entity_class_display('default') WHERE entity_class = 'node'",
                [],
                |r| Ok((0..5).map(|i| r.get(i).unwrap()).collect()),
            )
            .unwrap();
        conn.close().unwrap();
        r
    };
    // No mode yet: refused, naming it.
    let (ok, _, err) = disp(&["node", "--font-color", "000000"]);
    assert!(
        !ok && err.contains("display mode") && err.contains("not found"),
        "{err}"
    );
    let (ok, out, err) = disp(&[
        "node",
        "--create-mode",
        "--font-color",
        "FFE0B0",
        "--outline-color",
        "#804000",
        "--display-order",
        "2",
    ]);
    assert!(ok, "{err}");
    assert!(
        out.contains("class 'node' in display mode 'default': set"),
        "{out}"
    );
    let some = |s: &str| Some(s.to_string());
    assert_eq!(
        read(),
        [
            some("visible"),
            some("2"),
            some("#ffe0b0"),
            None,
            some("#804000")
        ]
    );
    let (ok, out, err) = disp(&["node", "--create-mode", "--font-color", "#ffe0b0"]);
    assert!(ok && out.contains(": unchanged"), "{out}{err}");
    let (ok, _, err) = disp(&["node", "--outline-color", "blue"]);
    assert!(!ok && err.contains("outline_color"), "{err}");
    let (ok, _, err) = disp(&["node", "--display-status", "shown"]);
    assert!(!ok && err.contains("--display-status"), "{err}");
    let (ok, out, err) = disp(&[
        "node",
        "--font-color",
        "none",
        "--outline-color",
        "none",
        "--display-order",
        "none",
    ]);
    assert!(ok && out.contains(": cleared"), "{out}{err}");
    assert_eq!(read(), [some("visible"), None, None, None, None]);
}

/// `--shape hexagon|dot|none` and `--size small|normal|large|none`: left
/// out keeps, `none` clears, any case, other words refused.
#[test]
fn set_display_sets_and_clears_shape_and_size() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("d.duckdb");
    let (ok, _, err) = run(bin().arg("init").arg(&db));
    assert!(ok, "{err}");
    ensure_class(&db, "connection", &[], "t").unwrap();
    let disp = |args: &[&str]| run(bin().args(["class", "set-display"]).arg(&db).args(args));
    let read = || -> (Option<String>, Option<String>) {
        let conn = Connection::open(&db).unwrap();
        let r = conn
            .query_row(
                "SELECT shape, size FROM entity_class_display('default') \
                 WHERE entity_class = 'connection'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        conn.close().unwrap();
        r
    };
    let some = |s: &str| Some(s.to_string());
    let (ok, out, err) = disp(&["connection", "--create-mode", "--shape", "Dot"]);
    assert!(ok && out.contains(": set"), "{out}{err}");
    assert_eq!(read(), (some("dot"), None));
    let (ok, out, err) = disp(&["connection", "--size", "large"]);
    assert!(ok && out.contains(": set"), "{out}{err}");
    assert_eq!(read(), (some("dot"), some("large")));
    let (ok, out, err) = disp(&["connection", "--shape", "dot"]);
    assert!(ok && out.contains(": unchanged"), "{out}{err}");
    let (ok, _, err) = disp(&["connection", "--shape", "blob"]);
    assert!(
        !ok && err.contains("shape \"blob\" is not a shape (expected hexagon, dot or hidden)"),
        "{err}"
    );
    let (ok, _, err) = disp(&["connection", "--size", "huge"]);
    assert!(
        !ok && err.contains("size \"huge\" is not a size (expected small, normal or large)"),
        "{err}"
    );
    let (ok, out, err) = disp(&["connection", "--shape", "NONE"]);
    assert!(ok && out.contains(": set"), "{out}{err}");
    assert_eq!(read(), (None, some("large")));
    let (ok, out, err) = disp(&["connection", "--size", "none"]);
    assert!(ok && out.contains(": cleared"), "{out}{err}");
    assert_eq!(read(), (None, None));
}

/// Schema 13: `--shape hidden` and `--badge on|off|none`: left out keeps,
/// `none` (any case) clears, any case, other words refused naming the
/// words.
#[test]
fn set_display_sets_a_hidden_shape_and_a_badge() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("d.duckdb");
    let (ok, _, err) = run(bin().arg("init").arg(&db));
    assert!(ok, "{err}");
    ensure_class(&db, "connection", &[], "t").unwrap();
    let disp = |args: &[&str]| run(bin().args(["class", "set-display"]).arg(&db).args(args));
    let read = || -> (Option<String>, Option<String>) {
        let conn = Connection::open(&db).unwrap();
        let r = conn
            .query_row(
                "SELECT shape, badge FROM entity_class_display('default') \
                 WHERE entity_class = 'connection'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        conn.close().unwrap();
        r
    };
    let some = |s: &str| Some(s.to_string());
    let (ok, out, err) = disp(&["connection", "--create-mode", "--shape", "Hidden"]);
    assert!(ok && out.contains(": set"), "{out}{err}");
    assert_eq!(read(), (some("hidden"), None));
    let (ok, out, err) = disp(&["connection", "--badge", "ON"]);
    assert!(ok && out.contains(": set"), "{out}{err}");
    assert_eq!(read(), (some("hidden"), some("on")));
    let (ok, out, err) = disp(&["connection", "--badge", "on"]);
    assert!(ok && out.contains(": unchanged"), "{out}{err}");
    let (ok, out, err) = disp(&["connection", "--badge", "off"]);
    assert!(ok && out.contains(": set"), "{out}{err}");
    assert_eq!(read(), (some("hidden"), some("off")));
    let (ok, _, err) = disp(&["connection", "--badge", "yes"]);
    assert!(
        !ok && err.contains("badge \"yes\" is not a badge (expected on or off)"),
        "{err}"
    );
    let (ok, out, err) = disp(&["connection", "--shape", "none"]);
    assert!(ok && out.contains(": set"), "{out}{err}");
    assert_eq!(read(), (None, some("off")));
    let (ok, out, err) = disp(&["connection", "--badge", "None"]);
    assert!(ok && out.contains(": cleared"), "{out}{err}");
    assert_eq!(read(), (None, None));
}

#[test]
fn set_direction_declares_fixed_and_mapped_rules() {
    use nodal_db_core::template::ir::TypeDecl;
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("d.duckdb");
    let (ok, _, err) = run(bin().arg("init").arg(&db));
    assert!(ok, "{err}");
    ensure_class(&db, "node", &[], "t").unwrap();
    ensure_class(&db, "unit", &[], "t").unwrap();
    ensure_class(&db, "flow", &["unit".into(), "node".into()], "t").unwrap();
    for (name, kind) in [("mode", "string"), ("on", "bool"), ("n", "int")] {
        nodal_db_core::api::commit_structural(
            &db,
            vec![nodal_db_core::types::StructuralChange::CreateParameter {
                class: "flow".into(),
                name: name.into(),
                types: vec![TypeDecl {
                    kind: kind.into(),
                    dims: None,
                }],
                value_list: None,
                description: None,
            }],
            "t",
            "p",
            nodal_db_core::types::WriteOptions::default(),
        )
        .unwrap();
    }
    let set = |args: &[&str]| run(bin().args(["class", "set-direction"]).arg(&db).args(args));
    let read = || -> Vec<String> {
        let conn = Connection::open(&db).unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT coalesce(parameter, '-') || ' ' || value_kind || ' ' || value_text \
                        || ' ' || direction \
                 FROM class_direction ORDER BY value_kind, value_text",
            )
            .unwrap();
        let v = stmt
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<Vec<String>, _>>()
            .unwrap();
        drop(stmt);
        conn.close().unwrap();
        v
    };
    let (ok, out, err) = set(&["flow", "--default", "reverse"]);
    assert!(ok, "{err}");
    assert!(out.contains("class 'flow': direction set"), "{out}");
    assert_eq!(read(), ["- default  reverse"]);
    let (ok, out, err) = set(&[
        "flow",
        "--default",
        "both",
        "--parameter",
        "mode",
        "--map",
        "string:a=b:c=forward",
        "--map",
        "string:off=none",
    ]);
    assert!(ok && out.contains("direction set"), "{out}{err}");
    assert_eq!(
        read(),
        [
            "mode default  both",
            "mode string a=b:c forward",
            "mode string off none"
        ]
    );
    let (ok, out, err) = set(&["flow", "--parameter", "on", "--map", "bool:true=reverse"]);
    assert!(ok, "{out}{err}");
    assert_eq!(read(), ["on bool true reverse", "on default  none"]);
    let (ok, _, err) = set(&["flow", "--parameter", "n", "--map", "int:-4=both"]);
    assert!(ok, "{err}");
    assert_eq!(read(), ["n default  none", "n int -4 both"]);
    let (ok, out, err) = set(&["flow", "--parameter", "n", "--map", "int:-4=both"]);
    assert!(ok && out.contains("direction unchanged"), "{out}{err}");
    // --dimension: a parameter of the class at that dimension (node's
    // `kind` at 2), carried in class_direction's parameter_dimension.
    nodal_db_core::api::commit_structural(
        &db,
        vec![nodal_db_core::types::StructuralChange::CreateParameter {
            class: "node".into(),
            name: "kind".into(),
            types: vec![TypeDecl {
                kind: "string".into(),
                dims: None,
            }],
            value_list: None,
            description: None,
        }],
        "t",
        "p",
        nodal_db_core::types::WriteOptions::default(),
    )
    .unwrap();
    let (ok, out, err) = set(&[
        "flow",
        "--default",
        "both",
        "--parameter",
        "kind",
        "--dimension",
        "2",
        "--map",
        "string:hub=forward",
    ]);
    assert!(ok && out.contains("direction set"), "{out}{err}");
    assert_eq!(read(), ["kind default  both", "kind string hub forward"]);
    let conn = Connection::open(&db).unwrap();
    let dims: Vec<i32> = conn
        .prepare("SELECT parameter_dimension FROM class_direction")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    conn.close().unwrap();
    assert_eq!(dims, [2, 2]);
    let (ok, _, err) = set(&[
        "flow",
        "--parameter",
        "kind",
        "--dimension",
        "3",
        "--map",
        "string:hub=forward",
    ]);
    assert!(!ok && err.contains("the class has 2 dimensions"), "{err}");
    // Refusals: the CLI's own parsing, then the core's.
    let (ok, _, err) = set(&["flow", "--default", "up"]);
    assert!(!ok && err.contains("--default"), "{err}");
    let (ok, _, err) = set(&["flow", "--parameter", "n", "--map", "float:1=both"]);
    assert!(!ok && err.contains("--map"), "{err}");
    let (ok, _, err) = set(&["flow", "--parameter", "n", "--map", "int:x=both"]);
    assert!(!ok && err.contains("--map"), "{err}");
    let (ok, _, err) = set(&["node", "--default", "forward"]);
    assert!(!ok && err.contains("two dimensions"), "{err}");
    // A rule of only none drops it.
    let (ok, out, err) = set(&["flow"]);
    assert!(ok && out.contains("direction cleared"), "{out}{err}");
    assert!(read().is_empty());
}
