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
//! - nested groups of three group classes (one of them 2-D), membership
//!   whose group is of a plain class (ignored by resolution), closed-out
//!   group entities;
//! - cycles (self-membership, two-cycles, a cycle closed in one
//!   alternative only), deep chains;
//! - base rows included and excluded, alternative excludes and
//!   re-includes, alternative-only memberships, closed-out rows and a
//!   closed-out alternative and scenario;
//! - own activation rows active and inactive (seeds and barriers), classes
//!   inactive by default, requires chains and cycles (unit, node,
//!   group -> group and node -> group requires links, so propagation mixes
//!   membership and requires edges, also between two membership steps),
//!   requires links switched off and on by their own rows, a
//!   default-inactive requires class, links as group members, a requires
//!   link whose `a` is a link, a plain class over a link class, and
//!   excludes links (the audit),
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
//! itself and the next one, the four audits that read the activation and
//! membership views, and correlated (LATERAL) calls of the scoped and
//! by-name macros. Five hand-written adversarial fixtures (below) run in
//! the quick tier too, on the core's connection and on a plain DuckDB
//! connection with caching operators on. Rows are compared as
//! multisets (`EXCEPT ALL` both ways, plus the counts; no floats are
//! compared other than the values `resolved_value_rows` passes through,
//! which are written once and never computed); column names and types too.

use std::collections::{BTreeMap, HashMap, HashSet};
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
const REF_GG: i64 = 10;
const REF_NG: i64 = 11;
const NGRP: i64 = 12;
const EXCL: i64 = 13;
const LTAG: i64 = 14;
const LREQ: i64 = 15;
const RNU: i64 = 16;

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
        (REF_NODE, "refines", true, "requires", false),
        (REF_UNIT, "refines_unit", r.chance(60), "requires", false),
        (TRIP, "trip", r.chance(80), "plain", false),
        (REF_GG, "refines_grp", true, "requires", false),
        (REF_NG, "refines_node_grp", true, "requires", false),
        (NGRP, "ngrp", r.chance(80), "group", false),
        (EXCL, "excl", r.chance(80), "excludes", false),
        (LTAG, "ltag", true, "plain", false),
        (LREQ, "lreq", true, "requires", false),
        (RNU, "node_needs_un", true, "requires", false),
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
         (9, 1, 6, 2), (9, 2, 1, 2), (9, 3, 3, 2), (10, 1, 3, 2), (10, 2, 3, 2), \
         (11, 1, 1, 2), (11, 2, 3, 2), (12, 1, 2, 2), (12, 2, 1, 2), \
         (13, 1, 1, 2), (13, 2, 2, 2), (14, 1, 7, 2), (14, 2, 1, 2), (15, 1, 7, 2), (15, 2, 1, 2), \
         (16, 1, 1, 2), (16, 2, 6, 2);\n",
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
    // requires chains and the odd cycle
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
    // requires between groups (group -> requires -> group: a step of the
    // propagation between two membership steps) and node -> group; and
    // groups of an N-D group class
    let grps0 = of(&ents, GRP);
    for _ in 0..(grps0.len() / 3 + 1) {
        let e = vec![r.pick(&grps0), r.pick(&grps0)];
        if seen.insert((REF_GG, e.clone())) {
            nd.push((REF_GG, e));
        }
        let e = vec![r.pick(&nodes), r.pick(&grps0)];
        if seen.insert((REF_NG, e.clone())) {
            nd.push((REF_NG, e));
        }
    }
    for _ in 0..(1 + r.below(3)) {
        let e = vec![r.pick(&units), r.pick(&nodes)];
        if seen.insert((NGRP, e.clone())) {
            nd.push((NGRP, e));
        }
    }
    // excludes links (node, unit): the audit only
    for _ in 0..(nodes.len() / 2 + 1) {
        let e = vec![r.pick(&nodes), r.pick(&units)];
        if seen.insert((EXCL, e.clone())) {
            nd.push((EXCL, e));
        }
    }
    let mut un_ids = Vec::new();
    let mut rn_ids = Vec::new();
    for (class, elems) in &nd {
        let id = add(&mut ents, *class, r.chance(5));
        if *class == UNIT_NODE {
            un_ids.push(id);
        }
        if *class == REF_NODE {
            rn_ids.push(id);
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
    // node requires unit__node (an N-D `b`: off by the element rule, which
    // does not propagate; the requires-violation audit reports it)
    if !un_ids.is_empty() {
        let mut done = HashSet::new();
        for _ in 0..(un_ids.len() / 2 + 1) {
            let (n, u) = (r.pick(&nodes), r.pick(&un_ids));
            if !done.insert((n, u)) {
                continue;
            }
            let id = add(&mut ents, RNU, false);
            for (p, el) in [n, u].into_iter().enumerate() {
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
    // over a requires link: a plain class (the element rule stops at the
    // link) and a requires class whose `a` is the link (never propagated to)
    for class in [LTAG, LREQ] {
        let mut done = HashSet::new();
        for _ in 0..(rn_ids.len() / 2) {
            let (l, n) = (r.pick(&rn_ids), r.pick(&nodes));
            if !done.insert((l, n)) {
                continue;
            }
            let id = add(&mut ents, class, false);
            for (p, el) in [l, n].into_iter().enumerate() {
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
        .filter(|e| matches!(e.class, GRP | GRP2 | TAG | NGRP))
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
        let pct = match e.class {
            GRP | GRP2 => 30,
            REF_NODE | REF_UNIT | REF_GG | REF_NG | EXCL | LREQ | RNU => 35,
            _ => 15,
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
fn same(conn: &Connection, label: &str, new: &str, old: &str) -> i64 {
    let (cn, co) = (columns(conn, new), columns(conn, old));
    assert_eq!(cn, co, "{label}: columns differ\n new: {new}\n old: {old}");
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
        .unwrap_or_else(|e| panic!("{label}: {new}: {e}"));
    assert!(
        n == o && d == 0,
        "{label}: rows differ ({n} new, {o} old, {d} in the symmetric difference)\n new: {new}\n old: {old}"
    );
    n
}

/// Each new scoped macro and the old view it scopes.
const SCOPED_VIEWS: [(&str, &str); 8] = [
    (
        "scenario_value_candidate_in",
        "scenario_value_candidate_old",
    ),
    ("scenario_value_resolved_in", "scenario_value_resolved_old"),
    ("membership_resolved_in", "membership_resolved_old"),
    ("membership_flat_in", "membership_flat_old"),
    ("deact_edge_in", "deact_edge_old"),
    ("requires_edge_in", "requires_edge_applies_old"),
    ("excludes_violation_in", "audit_excludes_violation_old"),
    ("requires_violation_in", "audit_requires_violation_old"),
];

/// The rows compared, and the link-audit rows of the seed (non-vacuity).
fn check_seed(dir: &Path, seed: u64) -> (i64, i64) {
    let (_db, conn) = fixture(dir, seed);
    let audits: i64 = conn
        .query_row(
            "SELECT (SELECT count(*) FROM audit_requires_violation) \
             + (SELECT count(*) FROM audit_excludes_violation)",
            [],
            |r| r.get(0),
        )
        .unwrap();
    (check_conn(&conn, &format!("seed {seed}")), audits)
}

/// Every comparison of the new objects with their frozen `*_old` twins on
/// one connection (the oracle installed); returns the rows compared.
fn check_conn(conn: &Connection, label: &str) -> i64 {
    let mut rows = 0;
    let mut eq = |new: String, old: String| rows += same(conn, label, &new, &old);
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
        "audit_requires_cycle",
        "audit_excludes_violation",
        "audit_requires_violation",
        "link_entity",
        "requires_edge",
        "excludes_edge",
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
            "audit_excludes_violation",
            "audit_requires_violation",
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
    // by name, in another case than stored, plus an unknown name
    let mut names: Vec<String> = {
        let mut st = conn
            .prepare("SELECT upper(name) FROM scenario ORDER BY id")
            .unwrap();
        st.query_map([], |r| r.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect()
    };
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
    for m in ["scenario_contents", "resolved_value_rows"] {
        for inc in ["FALSE", "TRUE"] {
            eq(
                format!(
                    "SELECT s.id AS sid, a.* FROM scenario s, \
                     LATERAL {m}(s.name, include_inactive := {inc}) a"
                ),
                format!(
                    "SELECT s.id AS sid, a.* FROM scenario s, \
                     LATERAL {m}_old(s.name, include_inactive := {inc}) a"
                ),
            );
        }
    }
    eq(
        format!(
            "SELECT s.id AS sid, a.* FROM scenario s, LATERAL scenario_diff(s.name, '{}') a",
            names[0]
        ),
        format!(
            "SELECT s.id AS sid, a.* FROM scenario s, LATERAL scenario_diff_old(s.name, '{}') a",
            names[0]
        ),
    );
    eq(
        "SELECT s.id AS sid, a.* FROM scenario s, LATERAL entity_inactive_in(s.id) a".into(),
        "SELECT s.id AS sid, a.* FROM scenario s, LATERAL entity_inactive_in_old(s.id) a".into(),
    );
    rows
}

fn run_seeds(seeds: std::ops::Range<u64>) {
    let dir = tempfile::tempdir().unwrap();
    let (mut rows, mut audits) = (0, 0);
    for seed in seeds.clone() {
        let (r, a) = check_seed(dir.path(), seed);
        rows += r;
        audits += a;
    }
    // non-vacuity: the fixtures resolve to something
    assert!(rows > 1000, "seeds {seeds:?}: only {rows} rows compared");
    assert!(audits > 0, "seeds {seeds:?}: no link-audit rows");
}

// --- hand-written adversarial fixtures -----------------------------------------
//
// The shapes of the review of this change (specs/membership_resolution_perf_
// REVIEW.md, "Verified OK (a)"), fixed rather than random: own-row barriers
// on intermediate groups with a bypass path, group -> requires -> group and
// group -> requires -> node steps, group cycles, default-inactive
// intermediate groups, an own row in a closed alternative, alternative-only
// memberships excluded and re-included by rank, a cycle closed in one
// alternative only, zero-alternative and dead-alternative scenarios, 2-D
// group classes whose groups are members too, 3-D entities with a group
// element, a 40-deep chain with barriers, closed group entities, classes and
// members, role-mismatch groups, and the link roles (`links`, from
// specs/link_roles_PLAN.md). Each is compared on the core's connection
// (caching operators off) and on a plain DuckDB connection (caching
// operators on, as a user's own reader runs).

/// A fixture built by name: classes, entities, alternatives, scenarios,
/// membership and own activation rows as raw SQL (commit 2 creates, commit
/// 3 closes), plus node values written through the core.
struct Adv {
    name: &'static str,
    sql: String,
    cls: HashMap<&'static str, i64>,
    ent: HashMap<&'static str, i64>,
    alts: HashMap<&'static str, i64>,
    n_scen: i64,
    values: Vec<Val>,
}

impl Adv {
    fn new(name: &'static str) -> Self {
        Adv {
            name,
            sql: "INSERT INTO commit (user, message) VALUES ('t', 'data'), ('t', 'close');\n"
                .into(),
            cls: HashMap::new(),
            ent: HashMap::new(),
            alts: HashMap::new(),
            n_scen: 0,
            values: vec![],
        }
    }
    fn class(&mut self, name: &'static str, role: &str, abd: bool, dims: &[&str], cl: bool) {
        let id = self.cls.len() as i64 + 1;
        self.cls.insert(name, id);
        writeln!(
            self.sql,
            "INSERT INTO entity_class (id, name, active_by_default, role, valid_from_commit, valid_to_commit) \
             VALUES ({id}, '{name}', {abd}, '{role}', 2, {});",
            closed(cl)
        )
        .unwrap();
        for (p, d) in dims.iter().enumerate() {
            writeln!(
                self.sql,
                "INSERT INTO entity_class_dimension (entity_class_id, position, dimension_class_id, valid_from_commit) \
                 VALUES ({id}, {}, {}, 2);",
                p + 1,
                self.cls[d]
            )
            .unwrap();
        }
    }
    fn plain(&mut self, name: &'static str) {
        self.class(name, "plain", true, &[], false);
    }
    fn entity(&mut self, name: &'static str, class: &str, elems: &[&str], cl: bool) {
        let id = self.ent.len() as i64 + 1;
        self.ent.insert(name, id);
        writeln!(
            self.sql,
            "INSERT INTO entity (id, entity_class_id, name, valid_from_commit, valid_to_commit) \
             VALUES ({id}, {}, '{name}', 2, {});",
            self.cls[class],
            closed(cl)
        )
        .unwrap();
        for (p, el) in elems.iter().enumerate() {
            writeln!(
                self.sql,
                "INSERT INTO entity_element (entity_id, position, element_entity_id, valid_from_commit) \
                 VALUES ({id}, {}, {}, 2);",
                p + 1,
                self.ent[el]
            )
            .unwrap();
        }
    }
    fn e(&mut self, name: &'static str, class: &str) {
        self.entity(name, class, &[], false);
    }
    fn alt(&mut self, name: &'static str, cl: bool) {
        let id = self.alts.len() as i64 + 1;
        self.alts.insert(name, id);
        writeln!(
            self.sql,
            "INSERT INTO alternative (id, name, valid_from_commit, valid_to_commit) \
             VALUES ({id}, '{name}', 2, {});",
            closed(cl)
        )
        .unwrap();
    }
    fn scen(&mut self, name: &str, alts: &[&str], cl: bool) {
        self.n_scen += 1;
        let id = self.n_scen;
        writeln!(
            self.sql,
            "INSERT INTO scenario (id, name, valid_from_commit, valid_to_commit) \
             VALUES ({id}, '{name}', 2, {});",
            closed(cl)
        )
        .unwrap();
        for (r, a) in alts.iter().enumerate() {
            writeln!(
                self.sql,
                "INSERT INTO scenario_alternative (scenario_id, alternative_id, rank, valid_from_commit) \
                 VALUES ({id}, {}, {}, 2);",
                self.alts[a],
                r + 1
            )
            .unwrap();
        }
    }
    /// A membership row: `alt` None = base; `cl` = closed out.
    fn mem(&mut self, g: &str, m: &str, alt: Option<&str>, inc: bool, cl: bool) {
        writeln!(
            self.sql,
            "INSERT INTO membership (group_entity_id, member_entity_id, alternative_id, included, \
             valid_from_commit, valid_to_commit) VALUES ({}, {}, {}, {inc}, 2, {});",
            self.ent[g],
            self.ent[m],
            alt.map_or("NULL".to_string(), |a| self.alts[a].to_string()),
            closed(cl)
        )
        .unwrap();
    }
    fn m(&mut self, g: &str, m: &str) {
        self.mem(g, m, None, true, false);
    }
    fn act(&mut self, e: &str, alt: &str, active: bool) {
        writeln!(
            self.sql,
            "INSERT INTO entity_alternative (entity_id, alternative_id, active, valid_from_commit) \
             VALUES ({}, {}, {active}, 2);",
            self.ent[e],
            self.alts[alt]
        )
        .unwrap();
    }
    /// A value of parameter `p` of class `node` (declared by `node_param`).
    fn val(&mut self, e: &str, alt: &str, v: f64) {
        self.values
            .push(("node", "p", alt.to_string(), e.to_string(), Some(v)));
    }
    fn node_param(&mut self) {
        writeln!(
            self.sql,
            "INSERT INTO parameter_definition (entity_class_id, name, valid_from_commit) \
             VALUES ({}, 'p', 2);",
            self.cls["node"]
        )
        .unwrap();
    }
}

fn adversarial() -> Vec<Adv> {
    let mut out = Vec::new();

    // barriers, requires between groups, cycles, default-inactive
    // intermediates, rank overrides, zero-alternative and dead scenarios
    let mut f = Adv::new("barriers");
    f.plain("node");
    f.class("grp", "group", true, &[], false);
    f.class("grp2", "group", false, &[], false);
    f.class("ref_gg", "requires", true, &["grp", "grp"], false);
    f.class("ref_ng", "requires", true, &["grp", "node"], false);
    f.class("ref_nn", "requires", true, &["node", "node"], false);
    f.node_param();
    for a in ["Base", "A", "B", "C", "Z"] {
        f.alt(a, false);
    }
    f.alt("Dead", true);
    for g in ["G0", "G1", "G2", "G3", "G4", "G5", "G6", "G7", "GE", "GX"] {
        f.e(g, "grp");
    }
    f.e("H1", "grp2");
    f.e("H2", "grp2");
    for n in ["n1", "n2", "n3", "n4", "n5", "n6", "lonely"] {
        f.e(n, "node");
    }
    f.m("G0", "G1");
    f.m("G1", "G2");
    f.m("G2", "n1");
    f.m("G2", "G3");
    f.m("G3", "n2");
    f.m("G0", "n1"); // a bypass around the barrier G2
    f.m("G1", "G4");
    f.m("G4", "n3");
    f.entity("r1", "ref_gg", &["G5", "G4"], false); // group G5 requires group G4
    f.m("G5", "n4");
    f.entity("r2", "ref_ng", &["G6", "n3"], false); // group G6 requires member node n3
    f.m("G6", "n5");
    f.entity("r3", "ref_nn", &["n6", "n5"], false);
    f.m("G6", "G7");
    f.m("G7", "G6"); // a group cycle
    f.m("G7", "n6");
    f.m("H1", "H2");
    f.m("H2", "n2");
    f.m("G0", "H1"); // default-inactive intermediates
    f.act("G0", "A", false);
    f.act("G2", "A", true); // own active inside a deactivated parent
    f.act("G4", "B", true);
    f.act("G4", "C", false);
    f.act("G5", "B", true);
    f.act("n5", "A", true);
    f.act("G2", "Dead", false); // an own row in a closed alternative
    f.act("H2", "A", true);
    f.mem("GX", "n1", Some("A"), true, false); // alternative-only, ranked
    f.mem("GX", "n1", Some("B"), false, false);
    f.mem("GX", "n1", Some("C"), true, false);
    f.mem("G1", "G2", Some("B"), false, false);
    f.mem("G3", "G0", Some("C"), true, false); // a cycle closed in C only
    f.mem("GE", "GE", Some("Z"), false, false);
    for (n, a, v) in [
        ("n1", "Base", 1.5),
        ("n2", "A", 2.5),
        ("n4", "B", 3.5),
        ("n6", "Base", 4.5),
    ] {
        f.val(n, a, v);
    }
    f.scen("S1", &["Base", "A"], false);
    f.scen("S2", &["Base", "A", "B"], false);
    f.scen("S3", &["Base", "B", "A", "C"], false);
    f.scen("S4", &[], false); // zero alternatives
    f.scen("S5", &["Base", "C", "B", "A"], false);
    f.scen("S6", &["Base", "A"], true);
    f.scen("S7", &["Z", "Dead"], false);
    out.push(f);

    // the element rule, 2-D group classes whose groups are members, 3-D
    // entities with a group element
    let mut f = Adv::new("elements");
    f.plain("node");
    f.plain("unit");
    f.class("grp", "group", true, &[], false);
    f.class("un", "plain", true, &["unit", "node"], false);
    f.class("ngrp", "group", true, &["unit", "node"], false);
    f.class("trip", "plain", true, &["un", "node", "grp"], false);
    f.class("ref_uu", "requires", true, &["unit", "unit"], false);
    f.node_param();
    for a in ["Base", "A", "B"] {
        f.alt(a, false);
    }
    for (n, c) in [
        ("u1", "unit"),
        ("u2", "unit"),
        ("u3", "unit"),
        ("n1", "node"),
        ("n2", "node"),
        ("G", "grp"),
        ("K", "grp"),
    ] {
        f.e(n, c);
    }
    f.entity("un1", "un", &["u1", "n1"], false);
    f.entity("un2", "un", &["u2", "n2"], false);
    f.entity("ng1", "ngrp", &["u1", "n2"], false);
    f.entity("ng2", "ngrp", &["u3", "n1"], false);
    f.entity("t1", "trip", &["un1", "n2", "G"], false);
    f.entity("t2", "trip", &["un2", "n1", "K"], false);
    f.entity("rr", "ref_uu", &["u3", "u2"], false);
    f.m("G", "u1");
    f.m("ng1", "un2");
    f.m("ng1", "ng2");
    f.m("ng2", "u2");
    f.m("K", "ng1");
    f.m("ng2", "K"); // a cycle through a 2-D group
    f.act("G", "A", false);
    f.act("un1", "A", true);
    f.act("ng1", "B", true);
    f.act("K", "B", false);
    f.act("t1", "A", true);
    f.act("u2", "B", true);
    f.val("n1", "Base", 1.0);
    f.val("n2", "A", 2.0);
    f.scen("S1", &["Base", "A"], false);
    f.scen("S2", &["Base", "B"], false);
    f.scen("S3", &["A", "B"], false);
    f.scen("S4", &["B", "A"], false);
    out.push(f);

    // no edges at all; a zero-alternative scenario
    let mut f = Adv::new("empty");
    f.plain("node");
    f.class("grp", "group", false, &[], false);
    f.alt("Base", false);
    f.e("a", "node");
    f.e("g", "grp");
    f.act("a", "Base", false);
    f.scen("S1", &[], false);
    f.scen("S2", &["Base"], false);
    out.push(f);

    // a 40-deep chain with barriers, an alternative-only cycle, an excluded
    // link, a leaf that is a group in one scenario only
    let mut f = Adv::new("chain");
    f.plain("node");
    f.class("grp", "group", true, &[], false);
    for a in ["Base", "A", "B"] {
        f.alt(a, false);
    }
    const C: [&str; 40] = [
        "C0", "C1", "C2", "C3", "C4", "C5", "C6", "C7", "C8", "C9", "C10", "C11", "C12", "C13",
        "C14", "C15", "C16", "C17", "C18", "C19", "C20", "C21", "C22", "C23", "C24", "C25", "C26",
        "C27", "C28", "C29", "C30", "C31", "C32", "C33", "C34", "C35", "C36", "C37", "C38", "C39",
    ];
    const N: [&str; 40] = [
        "n0", "n1", "n2", "n3", "n4", "n5", "n6", "n7", "n8", "n9", "n10", "n11", "n12", "n13",
        "n14", "n15", "n16", "n17", "n18", "n19", "n20", "n21", "n22", "n23", "n24", "n25", "n26",
        "n27", "n28", "n29", "n30", "n31", "n32", "n33", "n34", "n35", "n36", "n37", "n38", "n39",
    ];
    for c in C {
        f.e(c, "grp");
    }
    for n in N {
        f.e(n, "node");
    }
    for i in 0..39 {
        f.m(C[i], C[i + 1]);
    }
    for i in 0..40 {
        f.m(C[i], N[i]);
    }
    f.mem("C39", "C0", Some("A"), true, false);
    f.mem("C20", "C21", Some("B"), false, false);
    f.e("L", "grp");
    f.m("C39", "L");
    f.mem("L", "n0", Some("B"), true, false);
    f.act("C0", "A", false);
    f.act("C10", "B", true);
    f.act("C30", "A", true);
    f.act("C30", "B", false);
    f.scen("S1", &["Base", "A"], false);
    f.scen("S2", &["Base", "A", "B"], false);
    f.scen("S3", &["Base", "B"], false);
    out.push(f);

    // closed group entity mid-chain, closed group class, role mismatch,
    // closed member, a closed edge re-added in an alternative
    let mut f = Adv::new("closed");
    f.plain("node");
    f.class("grp", "group", true, &[], false);
    f.plain("tag");
    f.class("oldg", "group", true, &[], true);
    f.alt("Base", false);
    f.alt("A", false);
    f.e("G1", "grp");
    f.entity("G2", "grp", &[], true);
    f.e("G3", "grp");
    f.e("T", "tag");
    f.e("O", "oldg");
    f.e("n1", "node");
    f.e("n2", "node");
    f.entity("n3", "node", &[], true);
    f.m("G1", "G2");
    f.m("G2", "G3");
    f.m("G3", "n1");
    f.m("T", "n2");
    f.m("G1", "T");
    f.m("O", "n1");
    f.m("G1", "O");
    f.m("G3", "n3");
    f.mem("G1", "G3", None, true, true);
    f.mem("G1", "G3", Some("A"), true, false);
    f.act("G1", "A", false);
    f.act("G2", "Base", false);
    f.act("T", "Base", false);
    f.scen("S1", &["Base"], false);
    f.scen("S2", &["Base", "A"], false);
    out.push(f);

    // link roles: a requires chain through groups, switched off and back on
    // by the links' own rows (rank order, a closed alternative), a
    // default-inactive requires class, links as members of a deactivated
    // group, a requires link whose `a` is a link, a plain class over a link
    // (the element rule stops at the link), a closed link, a closed link
    // class, excludes links (applying, switched off, default-inactive, one
    // endpoint off by propagation), a requires cycle
    let mut f = Adv::new("links");
    f.plain("node");
    f.class("grp", "group", true, &[], false);
    f.class("req", "requires", true, &["node", "node"], false);
    f.class("req_off", "requires", false, &["node", "node"], false);
    f.class("req_gn", "requires", true, &["grp", "node"], false);
    f.class("req_l", "requires", true, &["req", "node"], false);
    f.class("over", "plain", true, &["req", "node"], false);
    f.class("excl", "excludes", true, &["node", "node"], false);
    f.class("excl_off", "excludes", false, &["node", "node"], false);
    f.class("req_old", "requires", true, &["node", "node"], true);
    f.node_param();
    for a in ["Base", "A", "B", "C"] {
        f.alt(a, false);
    }
    f.alt("Dead", true);
    for n in ["a", "b", "c", "d", "e", "x", "y", "z", "w"] {
        f.e(n, "node");
    }
    f.e("G", "grp");
    f.e("L", "grp");
    f.entity("b_a", "req", &["b", "a"], false); // b requires a
    f.entity("c_b", "req", &["c", "b"], false);
    f.entity("G_c", "req_gn", &["G", "c"], false); // group G requires c
    f.m("G", "d");
    f.entity("e_d", "req_off", &["e", "d"], false); // applies where switched on
    f.entity("x_a", "req", &["x", "a"], true); // closed link
    f.entity("y_a", "req_old", &["y", "a"], false); // link of a closed class
    f.entity("bal", "req_l", &["b_a", "a"], false); // `a` is a link
    f.entity("ov", "over", &["b_a", "z"], false);
    f.entity("z_w", "req", &["z", "w"], false);
    f.entity("w_z", "req", &["w", "z"], false); // a requires cycle
    f.entity("x_y", "excl", &["x", "y"], false);
    f.entity("b_z", "excl", &["b", "z"], false);
    f.entity("d_e", "excl_off", &["d", "e"], false);
    f.m("L", "b_a"); // a link in a group
    f.m("L", "c_b");
    f.act("a", "A", false);
    f.act("L", "A", false);
    f.act("c_b", "B", false); // switched off in B
    f.act("c_b", "C", true); // and back on in C
    f.act("c_b", "Dead", false);
    f.act("e_d", "B", true);
    f.act("d_e", "B", true);
    f.act("b_z", "C", false);
    f.act("w", "C", false);
    f.act("ov", "A", true);
    for (n, a, v) in [("b", "Base", 1.5), ("c", "A", 2.5), ("e", "B", 3.5)] {
        f.val(n, a, v);
    }
    f.scen("S1", &["Base", "A"], false);
    f.scen("S2", &["Base", "A", "B"], false);
    f.scen("S3", &["Base", "A", "B", "C"], false);
    f.scen("S4", &["Base", "C", "B", "A"], false);
    f.scen("S5", &["Base", "Dead", "A"], false);
    f.scen("S6", &[], false);
    out.push(f);
    out
}

#[test]
fn resolution_matches_the_frozen_text_on_adversarial_fixtures() {
    let dir = tempfile::tempdir().unwrap();
    let mut rows = 0;
    for f in adversarial() {
        let db = dir.path().join(format!("adv_{}.duckdb", f.name));
        init_schema_with_default(&db, None).unwrap();
        open(&db)
            .execute_batch(&format!("BEGIN; {} COMMIT;", f.sql))
            .unwrap_or_else(|e| panic!("{}: fixture SQL failed: {e}", f.name));
        if !f.values.is_empty() {
            write_values(&db, &f.values);
        }
        // the core's connection: caching operators off (engine_rules §5)
        let conn = open(&db);
        conn.execute_batch(ORACLE).unwrap();
        rows += check_conn(&conn, &format!("{} (core connection)", f.name));
        drop(conn);
        // a user's own DuckDB connection: caching operators on
        let plain = Connection::open(&db).unwrap();
        let caching: String = plain
            .query_row(
                "SELECT current_setting('debug_enable_caching_operators')::VARCHAR",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(caching, "true", "the plain connection's caching operators");
        plain.execute_batch(ORACLE).unwrap();
        rows += check_conn(&plain, &format!("{} (plain connection)", f.name));
    }
    assert!(rows > 5000, "only {rows} rows compared");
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
