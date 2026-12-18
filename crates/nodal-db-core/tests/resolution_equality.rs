//! The drift guard of membership_resolution_perf (invariant 2: one
//! resolution, identical results).
//!
//! The value, membership, activation and contents resolution was
//! rewritten for cost (engine_rules §13-§15): scenario-scoped macros
//! (`scenario_value_candidate_in`, `scenario_value_resolved_in`,
//! `membership_resolved_in`, `membership_flat_in`, `deact_edge_in`) that
//! filter before the window, MATERIALIZED edge sets, and fixpoints that run
//! over the group-to-group edges only, with one last step to the leaves.
//! This test compares every rewritten object, row for row, against the
//! pre-change text frozen in `tests/fixtures/resolution_oracle.sql`
//! (installed as `*_old` temp objects), on randomized files:
//!
//! - nested groups of two group classes, membership whose group is of a
//!   plain class (ignored by resolution), closed-out group entities;
//! - cycles (self-membership, two-cycles, a cycle closed in one
//!   alternative only), deep chains;
//! - base rows included and excluded, alternative excludes and
//!   re-includes, alternative-only memberships, closed-out rows and a
//!   closed-out alternative and scenario;
//! - own activation rows active and inactive (seeds and barriers), classes
//!   inactive by default, refinement chains and cycles (unit and node
//!   refinements, so propagation mixes membership and refinement edges),
//!   2-D and nested 3-D entities (the element rule);
//! - values (scalar, some cleared; written through the core), required
//!   parameters and classes (the completeness audits).
//!
//! The structure is written with raw SQL (the core refuses some of these
//! shapes, such as membership cycles, on purpose; resolution must still
//! read them); values go through the core (CONTRIBUTING testing rule 4).
//!
//! Every view whole and filtered by each scenario id, every scoped macro
//! by each id (plus NULL and an unknown id), every by-name macro by each
//! name (another case, plus an unknown name) and both `include_inactive`
//! modes, `scenario_diff` of each name against
//! itself and the next one, and the four audits
//! that read the activation and membership views. Rows are compared as
//! multisets (`EXCEPT ALL` both ways, plus the counts; no floats are
//! compared other than the values `resolved_value_rows` passes through,
//! which are written once and never computed); column names and types too.

use std::collections::{BTreeMap, HashSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use duckdb::arrow::array::{ArrayRef, Float64Array, StringArray};
use duckdb::arrow::datatypes::{DataType, Field, Schema};
use duckdb::arrow::record_batch::RecordBatch;
use duckdb::{AccessMode, Connection};

use nodal_db_core::api::{commit, ChangeSet, ClearKey, Segment};
use nodal_db_core::conn::core_config;
use nodal_db_core::schema_init::init_schema_with_default;
use nodal_db_core::types::WriteOptions;

const ORACLE: &str = include_str!("fixtures/resolution_oracle.sql");

/// xorshift64*: a deterministic generator, so a failing seed reproduces.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn chance(&mut self, pct: u64) -> bool {
        self.next() % 100 < pct
    }
    fn pick<T: Copy>(&mut self, v: &[T]) -> T {
        v[self.below(v.len())]
    }
}

// Class ids.
const NODE: i64 = 1;
const UNIT: i64 = 2;
const GRP: i64 = 3;
const GRP2: i64 = 4;
const TAG: i64 = 5;
const UNIT_NODE: i64 = 6;
const REF_NODE: i64 = 7;
const REF_UNIT: i64 = 8;
const TRIP: i64 = 9;

#[derive(Clone, Copy)]
struct Ent {
    id: i64,
    class: i64,
    closed: bool,
}

/// Commit 2 creates every row; commit 3 closes the closed-out ones.
fn closed(c: bool) -> &'static str {
    if c {
        "3"
    } else {
        "NULL"
    }
}

/// One value to write through the core: (class, parameter, alternative,
/// entity, value; `None` = a cleared value).
type Val = (&'static str, &'static str, String, String, Option<f64>);

/// The raw SQL of one randomized file's structure (after the bootstrap
/// commit 1), and the values to write through the core afterwards.
fn gen(seed: u64) -> (String, Vec<Val>) {
    let mut r = Rng::new(seed);
    let mut sql =
        String::from("INSERT INTO commit (user, message) VALUES ('t', 'data'), ('t', 'close');\n");
    // classes: (id, name, active_by_default, role, required)
    let unit_abd = r.chance(50);
    let classes = [
        (NODE, "node", true, "plain", false),
        (UNIT, "unit", unit_abd, "plain", r.chance(20)),
        (GRP, "grp", true, "group", false),
        (GRP2, "grp2", r.chance(70), "group", false),
        (TAG, "tag", true, "plain", r.chance(30)),
        (UNIT_NODE, "unit__node", r.chance(80), "plain", false),
        (REF_NODE, "refines", true, "refinement", false),
        (REF_UNIT, "refines_unit", true, "refinement", false),
        (TRIP, "trip", r.chance(80), "plain", false),
    ];
    for (id, name, abd, role, req) in classes {
        writeln!(
            sql,
            "INSERT INTO entity_class (id, name, active_by_default, role, required, valid_from_commit) \
             VALUES ({id}, '{name}', {abd}, '{role}', {req}, 2);"
        )
        .unwrap();
    }
    sql.push_str(
        "INSERT INTO entity_class_dimension (entity_class_id, position, dimension_class_id, valid_from_commit) VALUES \
         (6, 1, 2, 2), (6, 2, 1, 2), (7, 1, 1, 2), (7, 2, 1, 2), (8, 1, 2, 2), (8, 2, 2, 2), \
         (9, 1, 6, 2), (9, 2, 1, 2), (9, 3, 3, 2);\n",
    );

    // 0-D entities
    let big = seed.is_multiple_of(4);
    let scale = if big { 3 } else { 1 };
    let mut ents: Vec<Ent> = Vec::new();
    let mut next_id = 1i64;
    let mut add = |ents: &mut Vec<Ent>, class: i64, closed: bool| -> i64 {
        let id = next_id;
        next_id += 1;
        ents.push(Ent { id, class, closed });
        id
    };
    for (class, n) in [
        (NODE, (6 + r.below(10)) * scale),
        (UNIT, (4 + r.below(8)) * scale),
        (GRP, (4 + r.below(8)) * scale),
        (GRP2, 2 + r.below(4)),
        (TAG, 1 + r.below(3)),
    ] {
        for _ in 0..n {
            let c = r.chance(6);
            add(&mut ents, class, c);
        }
    }
    // a deep chain of groups (grp), every few seeds
    let mut chain: Vec<i64> = Vec::new();
    if seed.is_multiple_of(3) {
        for _ in 0..(12 + r.below(20)) {
            let id = add(&mut ents, GRP, false);
            chain.push(id);
        }
    }
    let of = |ents: &[Ent], class: i64| -> Vec<i64> {
        ents.iter()
            .filter(|e| e.class == class)
            .map(|e| e.id)
            .collect()
    };
    let nodes = of(&ents, NODE);
    let units = of(&ents, UNIT);
    // N-D entities: (class, elements)
    let mut nd: Vec<(i64, Vec<i64>)> = Vec::new();
    let mut seen: HashSet<(i64, Vec<i64>)> = HashSet::new();
    for _ in 0..(units.len() * 2) {
        let e = vec![r.pick(&units), r.pick(&nodes)];
        if seen.insert((UNIT_NODE, e.clone())) {
            nd.push((UNIT_NODE, e));
        }
    }
    // refinement chains and the odd cycle
    for _ in 0..(nodes.len() / 2 + 1) {
        let e = vec![r.pick(&nodes), r.pick(&nodes)];
        if seen.insert((REF_NODE, e.clone())) {
            nd.push((REF_NODE, e));
        }
    }
    for _ in 0..(units.len() / 2 + 1) {
        let e = vec![r.pick(&units), r.pick(&units)];
        if seen.insert((REF_UNIT, e.clone())) {
            nd.push((REF_UNIT, e));
        }
    }
    let mut un_ids = Vec::new();
    for (class, elems) in &nd {
        let id = add(&mut ents, *class, r.chance(5));
        if *class == UNIT_NODE {
            un_ids.push(id);
        }
        for (p, el) in elems.iter().enumerate() {
            writeln!(
                sql,
                "INSERT INTO entity_element (entity_id, position, element_entity_id, valid_from_commit) \
                 VALUES ({id}, {}, {el}, 2);",
                p + 1
            )
            .unwrap();
        }
    }
    // nested 3-D: (unit__node, node, grp)
    let grps = of(&ents, GRP);
    if !un_ids.is_empty() {
        for _ in 0..(1 + r.below(6)) {
            let id = add(&mut ents, TRIP, false);
            for (p, el) in [r.pick(&un_ids), r.pick(&nodes), r.pick(&grps)]
                .into_iter()
                .enumerate()
            {
                writeln!(
                    sql,
                    "INSERT INTO entity_element (entity_id, position, element_entity_id, valid_from_commit) \
                     VALUES ({id}, {}, {el}, 2);",
                    p + 1
                )
                .unwrap();
            }
        }
    }
    for e in &ents {
        writeln!(
            sql,
            "INSERT INTO entity (id, entity_class_id, name, valid_from_commit, valid_to_commit) \
             VALUES ({}, {}, 'E{}', 2, {});",
            e.id,
            e.class,
            e.id,
            closed(e.closed)
        )
        .unwrap();
    }

    // alternatives 1..=n_alt current, n_alt + 1 closed out
    let n_alt = 3 + r.below(4) as i64;
    for a in 1..=n_alt + 1 {
        writeln!(
            sql,
            "INSERT INTO alternative (id, name, valid_from_commit, valid_to_commit) \
             VALUES ({a}, 'Alt{a}', 2, {});",
            closed(a == n_alt + 1)
        )
        .unwrap();
    }
    let alts: Vec<i64> = (1..=n_alt + 1).collect();
    // scenarios: n_scen current, one closed out, sometimes one empty
    let n_scen = 2 + r.below(4) as i64;
    let empty = r.chance(40);
    let total = n_scen + 1 + i64::from(empty);
    for s in 1..=total {
        writeln!(
            sql,
            "INSERT INTO scenario (id, name, valid_from_commit, valid_to_commit) \
             VALUES ({s}, 'Scen{s}', 2, {});",
            closed(s == n_scen + 1)
        )
        .unwrap();
        if empty && s == total {
            continue;
        }
        // a random subset of the alternatives in a random rank order;
        // alternative 1 (the "Base") is usually in, at the lowest rank
        let mut chosen: Vec<i64> = alts.iter().copied().filter(|_| r.chance(55)).collect();
        if chosen.is_empty() || (r.chance(80) && !chosen.contains(&1)) {
            chosen.retain(|a| *a != 1);
            chosen.insert(0, 1);
        }
        for i in (2..chosen.len()).rev() {
            let j = 1 + r.below(i);
            chosen.swap(i, j);
        }
        for (rank, a) in chosen.iter().enumerate() {
            writeln!(
                sql,
                "INSERT INTO scenario_alternative (scenario_id, alternative_id, rank, valid_from_commit) \
                 VALUES ({s}, {a}, {}, 2);",
                rank + 1
            )
            .unwrap();
        }
        if r.chance(30) {
            // a closed-out row at an unused rank
            writeln!(
                sql,
                "INSERT INTO scenario_alternative (scenario_id, alternative_id, rank, valid_from_commit, valid_to_commit) \
                 VALUES ({s}, {}, {}, 2, 3);",
                r.pick(&alts),
                chosen.len() + 5
            )
            .unwrap();
        }
    }

    // membership: (group, member, alternative) current-unique
    let groups: Vec<i64> = ents
        .iter()
        .filter(|e| matches!(e.class, GRP | GRP2 | TAG))
        .map(|e| e.id)
        .collect();
    let all: Vec<i64> = ents.iter().map(|e| e.id).collect();
    let mut keys: HashSet<(i64, i64, i64)> = HashSet::new();
    let mut member_row = |sql: &mut String,
                          g: i64,
                          m: i64,
                          alt: Option<i64>,
                          inc: bool,
                          cl: bool| {
        if !cl && !keys.insert((g, m, alt.unwrap_or(0))) {
            return;
        }
        writeln!(
            sql,
            "INSERT INTO membership (group_entity_id, member_entity_id, alternative_id, included, valid_from_commit, valid_to_commit) \
             VALUES ({g}, {m}, {}, {inc}, 2, {});",
            alt.map_or("NULL".to_string(), |a| a.to_string()),
            closed(cl)
        )
        .unwrap();
    };
    let n_mem = groups.len() * (3 + r.below(4));
    for _ in 0..n_mem {
        let g = r.pick(&groups);
        let m = if r.chance(45) {
            r.pick(&groups)
        } else {
            r.pick(&all)
        };
        let base = r.chance(60);
        let alt = if base { None } else { Some(r.pick(&alts)) };
        let inc = if base { r.chance(88) } else { r.chance(50) };
        member_row(&mut sql, g, m, alt, inc, r.chance(7));
        if base && r.chance(25) {
            // an alternative override of the same pair (exclude or re-include)
            member_row(&mut sql, g, m, Some(r.pick(&alts)), r.chance(40), false);
        }
    }
    for w in chain.windows(2) {
        member_row(&mut sql, w[0], w[1], None, true, false);
    }
    for c in &chain {
        for _ in 0..(1 + r.below(2)) {
            member_row(&mut sql, *c, r.pick(&nodes), None, true, false);
        }
    }
    if chain.len() > 4 {
        // a cycle closed in one alternative only, and an excluded link
        let k = r.below(chain.len() - 1);
        member_row(
            &mut sql,
            chain[chain.len() - 1],
            chain[k],
            Some(r.pick(&alts)),
            true,
            false,
        );
        let j = r.below(chain.len() - 1);
        member_row(
            &mut sql,
            chain[j],
            chain[j + 1],
            Some(r.pick(&alts)),
            false,
            false,
        );
    }
    // a self-membership now and then
    if r.chance(30) {
        let g = r.pick(&groups);
        member_row(&mut sql, g, g, None, true, false);
    }

    // own activation rows
    let mut ea: HashSet<(i64, i64)> = HashSet::new();
    for e in &ents {
        let pct = if matches!(e.class, GRP | GRP2) {
            30
        } else {
            15
        };
        if !r.chance(pct) {
            continue;
        }
        for _ in 0..(1 + r.below(2)) {
            let a = r.pick(&alts);
            let cl = r.chance(8);
            if !cl && !ea.insert((e.id, a)) {
                continue;
            }
            writeln!(
                sql,
                "INSERT INTO entity_alternative (entity_id, alternative_id, active, valid_from_commit, valid_to_commit) \
                 VALUES ({}, {a}, {}, 2, {});",
                e.id,
                r.chance(45),
                closed(cl)
            )
            .unwrap();
        }
    }
    if let Some(head) = chain.first() {
        // the chain head off in one alternative: a deep propagation
        if ea.insert((*head, 2)) {
            writeln!(
                sql,
                "INSERT INTO entity_alternative (entity_id, alternative_id, active, valid_from_commit) \
                 VALUES ({head}, 2, FALSE, 2);"
            )
            .unwrap();
        }
    }

    // parameters and values
    let req_q = r.chance(40);
    writeln!(
        sql,
        "INSERT INTO parameter_definition (id, entity_class_id, name, required, valid_from_commit) VALUES \
         (1, {NODE}, 'p', FALSE, 2), (2, {UNIT}, 'q', {req_q}, 2), (3, {GRP}, 'r', FALSE, 2), \
         (4, {UNIT_NODE}, 's', FALSE, 2);"
    )
    .unwrap();
    // values of current 0-D entities in current alternatives (by name)
    let mut vals: Vec<Val> = Vec::new();
    let mut vk: HashSet<(i64, i64)> = HashSet::new();
    for e in ents.iter().filter(|e| !e.closed) {
        let (class, param) = match e.class {
            NODE => ("node", "p"),
            UNIT => ("unit", "q"),
            GRP => ("grp", "r"),
            _ => continue,
        };
        for _ in 0..r.below(3) {
            let a = 1 + r.below(n_alt as usize) as i64;
            if !vk.insert((e.id, a)) {
                continue;
            }
            let v = if r.chance(10) {
                None
            } else {
                Some(r.below(1000) as f64 + 0.5)
            };
            vals.push((class, param, format!("Alt{a}"), format!("E{}", e.id), v));
        }
    }
    (sql, vals)
}

/// Write `vals` through the core: one commit, one segment per (class,
/// parameter, alternative), the cleared ones as clears.
fn write_values(db: &Path, vals: &[Val]) {
    // (class, parameter, alternative) -> (entities, values)
    type Segs<'a> = BTreeMap<(&'a str, &'a str, &'a str), (Vec<String>, Vec<f64>)>;
    let mut groups: Segs = BTreeMap::new();
    let mut clears = Vec::new();
    for (class, param, alt, ent, v) in vals {
        match v {
            Some(x) => {
                let g = groups.entry((class, param, alt.as_str())).or_default();
                g.0.push(ent.clone());
                g.1.push(*x);
            }
            None => clears.push(ClearKey {
                class: (*class).into(),
                parameter: (*param).into(),
                alternative: alt.clone(),
                entity: ent.clone(),
            }),
        }
    }
    let schema = Arc::new(Schema::new(vec![
        Field::new("entity", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
    ]));
    let segments = groups
        .into_iter()
        .map(|((class, param, alt), (ents, xs))| Segment {
            class: class.into(),
            parameter: param.into(),
            alternative: alt.into(),
            batches: vec![RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(ents)) as ArrayRef,
                    Arc::new(Float64Array::from(xs)) as ArrayRef,
                ],
            )
            .unwrap()],
            domains: vec![],
        })
        .collect();
    commit(
        db,
        ChangeSet {
            segments,
            clears,
            ..Default::default()
        },
        "t",
        "values",
        WriteOptions::default(),
    )
    .unwrap();
}

fn open(db: &Path) -> Connection {
    Connection::open_with_flags(db, core_config(AccessMode::ReadWrite).unwrap()).unwrap()
}

fn fixture(dir: &Path, seed: u64) -> (PathBuf, Connection) {
    let db = dir.join(format!("res_{seed}.duckdb"));
    init_schema_with_default(&db, None).unwrap();
    let (sql, vals) = gen(seed);
    {
        let conn = open(&db);
        conn.execute_batch(&format!("BEGIN; {sql} COMMIT;"))
            .unwrap_or_else(|e| panic!("seed {seed}: fixture SQL failed: {e}"));
        let ids: Vec<i64> = conn
            .prepare("SELECT id FROM commit ORDER BY id")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(ids, [1, 2, 3], "the fixture's commit ids");
    }
    if !vals.is_empty() {
        write_values(&db, &vals);
    }
    let conn = open(&db);
    let n: i64 = conn
        .query_row("SELECT count(*) FROM value_scalar", [], |r| r.get(0))
        .unwrap();
    assert_eq!(n as usize, vals.len(), "seed {seed}: the values written");
    conn.execute_batch(ORACLE).unwrap();
    (db, conn)
}

fn columns(conn: &Connection, q: &str) -> Vec<(String, String)> {
    let mut st = conn.prepare(&format!("DESCRIBE {q}")).unwrap();
    st.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// `new` and `old` return the same multiset of rows with the same columns.
fn same(conn: &Connection, seed: u64, new: &str, old: &str) -> i64 {
    let (cn, co) = (columns(conn, new), columns(conn, old));
    assert_eq!(
        cn, co,
        "seed {seed}: columns differ\n new: {new}\n old: {old}"
    );
    let (n, o, d): (i64, i64, i64) = conn
        .query_row(
            &format!(
                "WITH n AS ({new}), o AS ({old}) SELECT \
                 (SELECT count(*) FROM n), (SELECT count(*) FROM o), \
                 (SELECT count(*) FROM ((SELECT * FROM n EXCEPT ALL SELECT * FROM o) \
                  UNION ALL (SELECT * FROM o EXCEPT ALL SELECT * FROM n)))"
            ),
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap_or_else(|e| panic!("seed {seed}: {new}: {e}"));
    assert!(
        n == o && d == 0,
        "seed {seed}: rows differ ({n} new, {o} old, {d} in the symmetric difference)\n new: {new}\n old: {old}"
    );
    n
}

/// Each new scoped macro and the old view it scopes.
const SCOPED_VIEWS: [(&str, &str); 5] = [
    (
        "scenario_value_candidate_in",
        "scenario_value_candidate_old",
    ),
    ("scenario_value_resolved_in", "scenario_value_resolved_old"),
    ("membership_resolved_in", "membership_resolved_old"),
    ("membership_flat_in", "membership_flat_old"),
    ("deact_edge_in", "deact_edge_old"),
];

fn check_seed(dir: &Path, seed: u64) -> i64 {
    let (_db, conn) = fixture(dir, seed);
    let mut rows = 0;
    let mut eq = |new: String, old: String| rows += same(&conn, seed, &new, &old);
    let q = |s: &str| format!("SELECT * FROM {s}");

    for v in [
        "scenario_value_candidate",
        "scenario_value_resolved",
        "scenario_value_conflict",
        "membership_resolved",
        "membership_flat",
        "membership_base_flat",
        "deact_edge",
        "entity_element_closure",
        "entity_activation_resolved",
        "audit_membership_cycle",
        "audit_realizes_cycle",
        "audit_missing_required_value",
        "audit_required_class_empty",
    ] {
        eq(q(v), q(&format!("{v}_old")));
    }
    let ids: Vec<i64> = {
        let mut st = conn.prepare("SELECT id FROM scenario ORDER BY id").unwrap();
        st.query_map([], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    };
    let mut sids: Vec<String> = ids.iter().map(i64::to_string).collect();
    sids.push("-1".into());
    for k in &sids {
        for v in [
            "scenario_value_candidate",
            "scenario_value_resolved",
            "membership_resolved",
            "membership_flat",
            "deact_edge",
            "entity_activation_resolved",
        ] {
            eq(
                format!("SELECT * FROM {v} WHERE scenario_id = {k}"),
                format!("SELECT * FROM {v}_old WHERE scenario_id = {k}"),
            );
        }
        // the scoped macros against the old views filtered by the id
        for (m, v) in SCOPED_VIEWS {
            eq(
                format!("SELECT * FROM {m}({k})"),
                format!("SELECT * FROM {v} WHERE scenario_id = {k}"),
            );
        }
        for m in ["entity_inactive_in", "entity_activation_resolved_in"] {
            eq(
                format!("SELECT * FROM {m}({k})"),
                format!("SELECT * FROM {m}_old({k})"),
            );
        }
    }
    for (m, v) in SCOPED_VIEWS {
        eq(format!("SELECT * FROM {m}(NULL)"), q(v));
    }
    for m in ["entity_inactive_in", "entity_activation_resolved_in"] {
        eq(
            format!("SELECT * FROM {m}(NULL)"),
            format!("SELECT * FROM {m}_old(NULL)"),
        );
    }
    let mut names: Vec<String> = ids.iter().map(|i| format!("scen{i}")).collect();
    names.push("nope".into());
    for (i, n) in names.iter().enumerate() {
        eq(
            format!("SELECT * FROM entity_activation_in('{n}')"),
            format!("SELECT * FROM entity_activation_in_old('{n}')"),
        );
        for inc in ["FALSE", "TRUE"] {
            for m in ["resolved_value_rows", "scenario_contents"] {
                eq(
                    format!("SELECT * FROM {m}('{n}', include_inactive := {inc})"),
                    format!("SELECT * FROM {m}_old('{n}', include_inactive := {inc})"),
                );
            }
        }
        // against itself (no rows) and the next scenario (the last name is
        // unknown, so its pairs are empty: the F8 rule)
        for b in [n, &names[(i + 1) % names.len()]] {
            eq(
                format!("SELECT * FROM scenario_diff('{n}', '{b}')"),
                format!("SELECT * FROM scenario_diff_old('{n}', '{b}')"),
            );
        }
    }
    // correlated arguments (the macro hygiene: a caller's own alias)
    eq(
        "SELECT s.id AS sid, a.* FROM scenario s, LATERAL entity_activation_in(s.name) a".into(),
        "SELECT s.id AS sid, a.* FROM scenario s, LATERAL entity_activation_in_old(s.name) a"
            .into(),
    );
    eq(
        "SELECT s.id AS sid, f.* FROM scenario s, LATERAL membership_flat_in(s.id) f".into(),
        "SELECT s.id AS sid, f.* FROM scenario s JOIN membership_flat_old f ON f.scenario_id = s.id".into(),
    );
    rows
}

fn run_seeds(seeds: std::ops::Range<u64>) {
    let dir = tempfile::tempdir().unwrap();
    let mut rows = 0;
    for seed in seeds.clone() {
        rows += check_seed(dir.path(), seed);
    }
    // non-vacuity: the fixtures resolve to something
    assert!(rows > 1000, "seeds {seeds:?}: only {rows} rows compared");
}

// Quick tier: 12 seeds (both sizes, with and without a deep chain: a chain
// every third seed, a 3x larger file every fourth).
#[test]
fn resolution_matches_the_frozen_text_seeds_0_to_6() {
    run_seeds(0..6);
}

#[test]
fn resolution_matches_the_frozen_text_seeds_6_to_12() {
    run_seeds(6..12);
}

// Pre-release tier: 36 more seeds.
#[test]
#[ignore = "slow: pre-release tier"]
fn resolution_matches_the_frozen_text_seeds_12_to_24() {
    run_seeds(12..24);
}

#[test]
#[ignore = "slow: pre-release tier"]
fn resolution_matches_the_frozen_text_seeds_24_to_36() {
    run_seeds(24..36);
}

#[test]
#[ignore = "slow: pre-release tier"]
fn resolution_matches_the_frozen_text_seeds_36_to_48() {
    run_seeds(36..48);
}
