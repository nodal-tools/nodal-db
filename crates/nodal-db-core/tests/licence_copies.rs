//! Each crate carries the licence text as a file of its own, so that its
//! package has it whatever the checkout makes of links.

use std::path::Path;

#[test]
fn every_crate_has_the_repositorys_licence() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let text = std::fs::read(root.join("LICENSE")).unwrap();
    for name in ["nodal-db-core", "nodal-db-cli", "nodal-db-py"] {
        let copy = std::fs::read(root.join("crates").join(name).join("LICENSE")).unwrap();
        assert!(
            copy == text,
            "crates/{name}/LICENSE is not a copy of LICENSE"
        );
    }
}
