//! Work bounds of the activation resolution (membership_resolution_perf;
//! docs/dev/engine_rules.md §13-§15). Group membership is N-D link
//! entities over the groups (`specs/membership_roles_2026-12-20.md`),
//! which resolve by the element rule; only `requires` links propagate.
//!
//! No timing: `EXPLAIN ANALYZE` work counters (the rows every operator
//! produced, summed over the plan; an operator inside a recursive CTE
//! counts every iteration). Two contracts:
//!
//! 1. **A scoped read costs its own scenario** (§13, §15). Every read of
//!    one scenario (the by-name macros, the scoped internal macros, the
//!    views filtered by a constant `scenario_id`) does about the same work
//!    after 30 more scenarios are added. The bug this guards: edges taken
//!    from an unscoped view (`deact_edge`, then also the membership views)
//!    resolved every scenario, 4-7x the work here (12.4 s instead
//!    of 0.07 s for `entity_activation_in` of one scenario on a model of
//!    162 000 entities, 133 000 (group, member) pairs and 51 scenarios;
//!    interleaved medians, engine_rules §13).
//! 2. **Nesting depth does not multiply the edge set** (§14). Every
//!    recursive read, of one scenario or of all, does about the same work
//!    on a file whose requires chain (and group chain) is 120 deep as on
//!    one where it is 10 deep (the other 20 000 membership links equal).
//!    The bugs this guards: an edge
//!    CTE inlined into the recursive term is recomputed on every iteration,
//!    and a fixpoint over all edges re-reads (re-hashes) them all on every
//!    iteration; either makes the work grow with depth x edges: here
//!    several-fold (measured by reintroducing them: ~5x for a fixpoint over
//!    every edge, up to ~9x for inlined edge CTEs; 278 s instead of 0.2 s
//!    for the chain scenario of the model above with a 100-deep chain).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use duckdb::arrow::array::{ArrayRef, Float64Array, StringArray};
use duckdb::arrow::datatypes::{DataType, Field, Schema};
use duckdb::arrow::record_batch::RecordBatch;
use duckdb::{AccessMode, Connection};
use serde_json::Value as Json;

use nodal_db_core::api::write_parameter;
use nodal_db_core::conn::core_config;
use nodal_db_core::schema_init::init_schema_with_default;
use nodal_db_core::types::WriteOptions;

/// Leaf groups x nodes per group: the bulk of the membership.
const LEAF_GROUPS: i64 = 200;
const PER_GROUP: i64 = 100;
const N_NODE: i64 = LEAF_GROUPS * PER_GROUP;

fn open(db: &Path) -> Connection {
    Connection::open_with_flags(db, core_config(AccessMode::ReadWrite).unwrap()).unwrap()
}

/// Classes node (1), grp (2, role group), needs (3, role requires,
/// node x node), excl (4, role excludes, node x node), grp__node (5,
/// membership links), grp__grp (6, nested membership links). Entities:
/// N_NODE nodes (1..=N_NODE), LEAF_GROUPS leaf groups of PER_GROUP member
/// links each, a chain of `depth` groups (c0 contains c1 ... contains
/// c(depth-1), which contains node 1), a requires chain of `depth` + 1
/// nodes (r1 requires r0, r2 requires r1, ...), and 40 excludes links
/// between consecutive nodes 681..721. Alternatives Alt1..Alt3; scenarios
/// `base` [Alt1], `off` [Alt1, Alt2], `alt` [Alt1, Alt3]. Alt2 switches
/// off the chain head, r0 and leaf group 7, and gives leaf group 8 an own
/// active row; Alt3 switches off every 50th node's member link and every
/// other excludes link. Every node has one value in Alt1 (written through
/// the core; the structure is raw SQL).
fn fixture(dir: &Path, name: &str, depth: i64) -> PathBuf {
    let db = dir.join(format!("{name}.duckdb"));
    init_schema_with_default(&db, None).unwrap();
    let conn = open(&db);
    let g0 = N_NODE; // leaf group k has id g0 + 1 + k
    let c0 = g0 + LEAF_GROUPS + 1; // chain group i has id c0 + i
    let r0 = c0 + depth; // requires chain node j has id r0 + j
    let l0 = r0 + depth + 1; // requires link j (r(j+1) requires rj) has id l0 + j
    let x0 = l0 + depth; // excludes link k has id x0 + k
    let m0 = x0 + 40; // node i's member link has id m0 + i
    let h0 = m0 + N_NODE + 1; // chain link i (c(i) contains c(i+1)) has id h0 + i
    conn.execute_batch(&format!(
        "BEGIN;
         INSERT INTO commit (user, message) VALUES ('t', 'data');
         INSERT INTO entity_class (id, name, role, valid_from_commit) VALUES
           (1, 'node', 'plain', 2), (2, 'grp', 'group', 2), (3, 'needs', 'requires', 2),
           (4, 'excl', 'excludes', 2), (5, 'grp__node', 'membership', 2),
           (6, 'grp__grp', 'membership', 2);
         INSERT INTO entity_class_dimension (entity_class_id, position, dimension_class_id, valid_from_commit)
           VALUES (3, 1, 1, 2), (3, 2, 1, 2), (4, 1, 1, 2), (4, 2, 1, 2), (5, 1, 2, 2), (5, 2, 1, 2),
                  (6, 1, 2, 2), (6, 2, 2, 2);
         INSERT INTO entity (id, entity_class_id, name, valid_from_commit)
           SELECT i, 1, 'n' || i, 2 FROM range(1, {N_NODE} + 1) t(i);
         INSERT INTO entity (id, entity_class_id, name, valid_from_commit)
           SELECT {g0} + 1 + k, 2, 'g' || k, 2 FROM range({LEAF_GROUPS}) t(k);
         INSERT INTO entity (id, entity_class_id, name, valid_from_commit)
           SELECT {c0} + i, 2, 'c' || i, 2 FROM range({depth}) t(i);
         INSERT INTO entity (id, entity_class_id, name, valid_from_commit)
           SELECT {r0} + j, 1, 'r' || j, 2 FROM range({depth} + 1) t(j);
         INSERT INTO entity (id, entity_class_id, name, valid_from_commit)
           SELECT {l0} + j, 3, 'r' || (j + 1) || '__r' || j, 2 FROM range({depth}) t(j);
         INSERT INTO entity_element (entity_id, position, element_entity_id, valid_from_commit)
           SELECT {l0} + j, p, {r0} + j + 2 - p, 2 FROM range({depth}) t(j), range(1, 3) q(p);
         INSERT INTO entity (id, entity_class_id, name, valid_from_commit)
           SELECT {x0} + k, 4, 'x' || k, 2 FROM range(40) t(k);
         INSERT INTO entity_element (entity_id, position, element_entity_id, valid_from_commit)
           SELECT {x0} + k, p, 681 + k + p - 1, 2 FROM range(40) t(k), range(1, 3) q(p);
         INSERT INTO alternative (id, name, valid_from_commit) VALUES
           (1, 'Alt1', 2), (2, 'Alt2', 2), (3, 'Alt3', 2);
         INSERT INTO scenario (id, name, valid_from_commit) VALUES
           (1, 'base', 2), (2, 'off', 2), (3, 'alt', 2);
         INSERT INTO scenario_alternative (scenario_id, alternative_id, rank, valid_from_commit) VALUES
           (1, 1, 1, 2), (2, 1, 1, 2), (2, 2, 2, 2), (3, 1, 1, 2), (3, 3, 2, 2);
         INSERT INTO entity (id, entity_class_id, name, valid_from_commit)
           SELECT {m0} + i, 5, 'g' || ((i - 1) // {PER_GROUP}) || '__n' || i, 2
           FROM range(1, {N_NODE} + 1) t(i);
         INSERT INTO entity_element (entity_id, position, element_entity_id, valid_from_commit)
           SELECT {m0} + i, p, CASE p WHEN 1 THEN {g0} + 1 + (i - 1) // {PER_GROUP} ELSE i END, 2
           FROM range(1, {N_NODE} + 1) t(i), range(1, 3) q(p);
         INSERT INTO entity_alternative (entity_id, alternative_id, active, valid_from_commit)
           SELECT {m0} + i, 3, FALSE, 2 FROM range(1, {N_NODE} + 1) t(i) WHERE i % 50 = 0;
         INSERT INTO entity (id, entity_class_id, name, valid_from_commit)
           SELECT {h0} + i, 6, 'c' || i || '__c' || (i + 1), 2 FROM range({depth} - 1) t(i);
         INSERT INTO entity_element (entity_id, position, element_entity_id, valid_from_commit)
           SELECT {h0} + i, p, {c0} + i + p - 1, 2 FROM range({depth} - 1) t(i), range(1, 3) q(p);
         INSERT INTO entity (id, entity_class_id, name, valid_from_commit)
           VALUES ({h0} + {depth}, 5, 'c_last__n1', 2);
         INSERT INTO entity_element (entity_id, position, element_entity_id, valid_from_commit)
           VALUES ({h0} + {depth}, 1, {c0} + {depth} - 1, 2), ({h0} + {depth}, 2, 1, 2);
         INSERT INTO entity_alternative (entity_id, alternative_id, active, valid_from_commit) VALUES
           ({c0}, 2, FALSE, 2), ({r0}, 2, FALSE, 2), ({g0} + 8, 2, FALSE, 2), ({g0} + 9, 2, TRUE, 2);
         INSERT INTO entity_alternative (entity_id, alternative_id, active, valid_from_commit)
           SELECT {x0} + k, 3, FALSE, 2 FROM range(0, 40, 2) t(k);
         INSERT INTO parameter_definition (id, entity_class_id, name, valid_from_commit)
           VALUES (1, 1, 'p', 2);
         COMMIT;"
    ))
    .unwrap();
    let head: i64 = conn
        .query_row("SELECT max(id) FROM commit", [], |r| r.get(0))
        .unwrap();
    assert_eq!(head, 2, "the fixture's structure commit");
    drop(conn);
    // the values through the core (CONTRIBUTING testing rule 4)
    let names: Vec<String> = (1..=N_NODE).map(|i| format!("n{i}")).collect();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("entity", DataType::Utf8, false),
            Field::new("value", DataType::Float64, false),
        ])),
        vec![
            Arc::new(StringArray::from(names)) as ArrayRef,
            Arc::new(Float64Array::from_iter_values(
                (1..=N_NODE).map(|i| i as f64),
            )) as ArrayRef,
        ],
    )
    .unwrap();
    write_parameter(
        &db,
        "node",
        "p",
        "Alt1",
        batch,
        &[],
        "t",
        "values",
        WriteOptions::default(),
    )
    .unwrap();
    db
}

/// 30 more scenarios, each [Alt1, Alt2] or [Alt1, Alt3].
fn add_scenarios(db: &Path) {
    open(db)
        .execute_batch(
            "BEGIN;
             INSERT INTO commit (user, message) VALUES ('t', 'more scenarios');
             INSERT INTO scenario (id, name, valid_from_commit)
               SELECT 10 + k, 'more' || k, currval('seq_commit') FROM range(30) t(k);
             INSERT INTO scenario_alternative (scenario_id, alternative_id, rank, valid_from_commit)
               SELECT 10 + k, 1, 1, currval('seq_commit') FROM range(30) t(k)
               UNION ALL SELECT 10 + k, 2 + k % 2, 2, currval('seq_commit') FROM range(30) t(k);
             COMMIT;",
        )
        .unwrap();
}

// --- plan counters -------------------------------------------------------------

fn walk(node: &Json, f: &mut impl FnMut(&Json)) {
    f(node);
    if let Some(cs) = node.get("children").and_then(Json::as_array) {
        for c in cs {
            walk(c, f);
        }
    }
}

/// The rows every operator of the executed plan produced, summed (inside a
/// recursive CTE, over every iteration).
fn work(conn: &Connection, sql: &str) -> u64 {
    let raw: String = conn
        .query_row(&format!("EXPLAIN (ANALYZE, FORMAT json) {sql}"), [], |r| {
            r.get(1)
        })
        .unwrap_or_else(|e| panic!("EXPLAIN failed for {sql}: {e}"));
    let plan: Json = serde_json::from_str(&raw).expect("plan JSON");
    let mut total = 0;
    for root in plan["operator"].as_array().expect("operator list") {
        walk(root, &mut |n| {
            total += n
                .get("operator_cardinality")
                .or_else(|| n.get("intermediate_rows"))
                .and_then(Json::as_u64)
                .unwrap_or(0);
        });
    }
    total
}

fn count(conn: &Connection, sql: &str) -> i64 {
    conn.query_row(&format!("SELECT count(*) FROM ({sql})"), [], |r| r.get(0))
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// Reads of scenario `off` (id 2) alone.
const SCOPED: &[&str] = &[
    "SELECT * FROM entity_activation_in('off')",
    "SELECT * FROM entity_activation_resolved WHERE scenario_id = 2",
    "SELECT * FROM scenario_contents('off')",
    "SELECT * FROM scenario_contents('off', include_inactive := TRUE)",
    "SELECT * FROM scenario_diff('off', 'alt')",
    "SELECT * FROM resolved_value_rows('off')",
    "SELECT * FROM entity_inactive_in(2)",
    "SELECT * FROM deact_edge_in(2)",
    "SELECT * FROM requires_edge_in(2)",
    "SELECT * FROM audit_excludes_violation WHERE scenario_id = 2",
    "SELECT * FROM excludes_violation_in(2)",
    "SELECT * FROM audit_requires_violation WHERE scenario_id = 2",
];

/// Every recursive read: one scenario and all of them.
const RECURSIVE: &[&str] = &[
    "SELECT * FROM entity_activation_in('off')",
    "SELECT * FROM entity_activation_resolved",
    "SELECT * FROM scenario_contents('off')",
    "SELECT * FROM scenario_contents('base', include_inactive := TRUE)",
    "SELECT * FROM scenario_diff('off', 'base')",
    "SELECT * FROM resolved_value_rows('off')",
    "SELECT * FROM entity_element_closure",
    "SELECT * FROM audit_requires_cycle",
    "SELECT * FROM audit_group_cycle",
    "SELECT * FROM audit_excludes_violation",
    "SELECT * FROM audit_requires_violation",
    "SELECT * FROM audit_missing_required_value",
    "SELECT * FROM audit_required_class_empty",
];

#[test]
fn a_scoped_read_does_not_grow_with_other_scenarios() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(dir.path(), "scen", 10);
    let before: Vec<(u64, i64)> = {
        let conn = open(&db);
        SCOPED
            .iter()
            .map(|q| (work(&conn, q), count(&conn, q)))
            .collect()
    };
    add_scenarios(&db);
    let conn = open(&db);
    let mut bad = Vec::new();
    for (q, (w0, n0)) in SCOPED.iter().zip(before) {
        let (w1, n1) = (work(&conn, q), count(&conn, q));
        eprintln!("{w0:>9} -> {w1:>9} ({:.2}x)  {q}", w1 as f64 / w0 as f64);
        assert_eq!(n0, n1, "the added scenarios changed the result of {q}");
        assert!(n0 > 0 || q.contains("audit"), "vacuous read: {q}");
        // the scenario, scenario_alternative and alternative scans grow by a
        // few dozen rows per added scenario; 1.25x leaves room for plan noise
        if w1 as f64 > 1.25 * w0 as f64 + 2_000.0 {
            bad.push(format!("{q}: {w0} -> {w1}"));
        }
    }
    assert!(
        bad.is_empty(),
        "a single-scenario read grew with the number of scenarios (engine_rules §13, §15):\n{}",
        bad.join("\n")
    );
}

/// The pairs of one 120-deep chain's closure.
const CHAIN_PAIRS: u64 = 120 * 121 / 2;

#[test]
fn recursive_reads_do_not_grow_with_nesting_depth() {
    let dir = tempfile::tempdir().unwrap();
    let shallow = fixture(dir.path(), "shallow", 10);
    let deep = fixture(dir.path(), "deep", 120);
    let (cs, cd) = (open(&shallow), open(&deep));
    // non-vacuity: the deep requires chain is resolved in full
    assert_eq!(
        count(&cd, "SELECT * FROM entity_inactive_in(2)")
            - count(&cs, "SELECT * FROM entity_inactive_in(2)"),
        120 - 10,
        "r0 switches off every deeper requiring node (the requires links stay \
         active: links are exempt from the element rule); the chain head \
         switches off only its own member link, at any depth (no propagation)"
    );
    let mut bad = Vec::new();
    for q in RECURSIVE {
        let (w0, w1) = (work(&cs, q), work(&cd, q));
        eprintln!("{w0:>9} -> {w1:>9} ({:.2}x)  {q}", w1 as f64 / w0 as f64);
        // The deep chains add their own rows (the requires chain's closure
        // in the cycle audit, 7 260 pairs), which a read may touch a few
        // times; 10 rows of work per pair. Depth x edges was 5x (a
        // fixpoint over every edge) to 9x (inlined edge CTEs) the shallow
        // work, measured by reintroducing each.
        if w1 > 2 * w0 + 10 * CHAIN_PAIRS {
            bad.push(format!("{q}: {w0} -> {w1}"));
        }
    }
    assert!(
        bad.is_empty(),
        "a recursive read's work grew with the nesting depth (engine_rules §14):\n{}",
        bad.join("\n")
    );
}
