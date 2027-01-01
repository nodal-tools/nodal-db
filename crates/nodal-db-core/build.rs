//! Finds the schema folder that `schema_init` embeds ([`schema_dir`]).
//!
//! Passes the release build's git commit to the `created_by` database
//! property (`schema_init::created_by`), so a file from a 0.x test user can
//! be traced to the build that made it.
//!
//! Only a build that sets `NODAL_DB_GIT_COMMIT` records a commit: release
//! and CI builds export it (e.g. `NODAL_DB_GIT_COMMIT=$(git rev-parse
//! --short=12 HEAD) cargo build --release`, or `maturin build` with the same
//! variable). Every other build records `(dev)`. Nothing here runs git, so a commit in a dev checkout does not rebuild the core.

use std::path::{Path, PathBuf};

/// `schema` beside this script: a link to the repository's folder in a
/// checkout, a real folder in a source package. Git for Windows makes a text
/// file of a link unless it is told otherwise; then the repository's folder
/// itself.
fn schema_dir() -> PathBuf {
    let here = PathBuf::from(std::env::var_os("CARGO_MANIFEST_DIR").expect("set by cargo"));
    let linked = here.join("schema");
    if linked.is_dir() {
        return linked;
    }
    here.ancestors()
        .nth(2)
        .unwrap_or(Path::new(""))
        .join("schema")
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=schema");
    println!(
        "cargo:rustc-env=NODAL_DB_SCHEMA_DIR={}",
        schema_dir().display()
    );
    println!("cargo:rerun-if-env-changed=NODAL_DB_GIT_COMMIT");
    let commit = std::env::var("NODAL_DB_GIT_COMMIT")
        .map(|c| c.trim().to_string())
        .unwrap_or_default();
    // A git commit id, abbreviated or full: 7 to 40 lowercase hex digits.
    // Anything else (a newline would inject `cargo:` directives below) fails
    // the build.
    let hex = commit
        .bytes()
        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    if !commit.is_empty() && !(hex && (7..=40).contains(&commit.len())) {
        panic!(
            "NODAL_DB_GIT_COMMIT must be a git commit id (7 to 40 lowercase hex \
             digits, e.g. `git rev-parse --short=12 HEAD`), got {commit:?}"
        );
    }
    println!("cargo:rustc-env=NODAL_DB_GIT_COMMIT={commit}");
}
