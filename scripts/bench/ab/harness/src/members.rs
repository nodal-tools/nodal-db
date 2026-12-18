//! The `members` fixture and its membership-resolution read metrics
//! (membership_resolution_perf_PLAN; docs/dev/engine_rules.md §13-§15):
//! scenario resolution over nested groups at model scale, where a read of
//! one scenario that resolves every scenario, an edge set recomputed on
//! every recursion step, or a fixpoint that re-reads every edge per nesting
//! level shows as a large ratio.
//!
//! `build_members <path>` (one size; the same at --quick and --full): the
//! data set of the link-unification study at a tenth of its size
//! (`specs/bench_link_unification/build_variants.py`, variant A):
//! 4 000 nodes, 5 000 units, 200 plants, 1 010 groups (10 top, 100 mid,
//! 890 leaf, and a 100-deep chain), 3 000 `unit__node` and ~2 000 `line`
//! entities (2-D, the element rule), 1 000 `plant__unit` (2-D);
//! ~13 300 (group, member) pairs: top > mid > leaf > nodes, units, plants,
//! each chain group with 10 node members; ~2 500 alternative-scoped rows
//! (excludes, re-includes in another alternative, alternative-only
//! memberships); 50 alternatives (`Base`, `alt_1`..`alt_49`) and
//! `chain_off`; 10 scenarios `s_1`..`s_10` of Base plus 3 alternatives,
//! and `chain` (Base + `chain_off`, which switches the chain head off);
//! ~700 own activation rows (groups off, groups back on inside them,
//! units with an own active row, nodes off). One scalar value per node in
//! Base (through the core). The structure is raw SQL in the arm's own
//! schema (the group class gets `role = 'group'` where the schema has the
//! column), so both arms read the same rows; there is no link class
//! (`refinement` before the link roles, `requires` / `excludes` after: its
//! declaration and meaning differ across schema versions).
//!
//! Metrics (1 warm-up, then the median of 3 executions on one warm RO
//! connection, Arrow end to end; the digest is of the same read joined to
//! names, untimed, since ids are not compared across arms):
//! `rd_mb_act_one` (`entity_activation_in('s_7')`), `rd_mb_act_chain`
//! (`entity_activation_in('chain')`: a 100-deep propagation),
//! `rd_mb_act_all` (`entity_activation_resolved`: every scenario),
//! `rd_mb_contents` (`scenario_contents('s_7')`), `rd_mb_flat_one`
//! (`membership_flat WHERE scenario_id = 7`), `rd_mb_values`
//! (`resolved_value_rows('s_7')`).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use duckdb::arrow::array::{ArrayRef, Float64Array, StringArray};
use duckdb::arrow::datatypes::{DataType, Field, Schema};
use duckdb::arrow::record_batch::RecordBatch;
use nodal_db_core::conn::with_read;
use nodal_db_core::duckdb;
use nodal_db_core::duckdb::Connection;
use nodal_db_core::schema_init::init_schema;
use nodal_db_core::types::WriteOptions;

use crate::check::{check, check_rows, elapsed_ms, median, rows, RowHash, Sample};
use crate::compat::write_parameter;
use crate::synth;

const N_NODE: i64 = 4_000;
const N_UNIT: i64 = 5_000;
const N_PLANT: i64 = 200;
const N_TOP: i64 = 10;
const N_MID: i64 = 100;
const N_LEAF: i64 = 890;
const N_CHAIN: i64 = 100;
const N_UNIT_NODE: i64 = 3_000;
const N_LINE: i64 = 2_000;
const N_MEM: i64 = 12_000;
const N_ONLY: i64 = 200;
const N_SCEN: i64 = 10;
const N_ALT: i64 = 49;

fn path() -> PathBuf {
    PathBuf::from(
        std::env::var("NODAL_AB_MEMBERS").expect("set NODAL_AB_MEMBERS to a build_members file"),
    )
}

/// The structure (study's GEN_SQL and variant-A load, inlined, at a tenth).
fn structure_sql(role: bool) -> String {
    let (nn, nu, np) = (N_NODE, N_UNIT, N_PLANT);
    let (nt, nm, nl, nc) = (N_TOP, N_MID, N_LEAF, N_CHAIN);
    let g0 = nn + nu + np + 1; // first group id
    let lf = g0 + nt + nm; // first leaf group id
    let ch = lf + nl; // first chain group id
    let nalt = N_ALT;
    let nscen = N_SCEN;
    let role_col = if role { ", role" } else { "" };
    let role_val = |r: &str| {
        if role {
            format!(", '{r}'")
        } else {
            String::new()
        }
    };
    format!(
        "INSERT INTO commit (user, message) VALUES ('bench', 'members');
         INSERT INTO entity_class (id, name, active_by_default{role_col}, valid_from_commit) VALUES
           (1, 'node', TRUE{p}, currval('seq_commit')), (2, 'unit', TRUE{p}, currval('seq_commit')),
           (3, 'plant', TRUE{p}, currval('seq_commit')), (4, 'group', TRUE{g}, currval('seq_commit')),
           (5, 'unit__node', TRUE{p}, currval('seq_commit')), (6, 'line', TRUE{p}, currval('seq_commit')),
           (7, 'plant__unit', TRUE{p}, currval('seq_commit'));
         INSERT INTO entity_class_dimension (entity_class_id, position, dimension_class_id, valid_from_commit)
           VALUES (5, 1, 2, currval('seq_commit')), (5, 2, 1, currval('seq_commit')),
                  (6, 1, 1, currval('seq_commit')), (6, 2, 1, currval('seq_commit')),
                  (7, 1, 3, currval('seq_commit')), (7, 2, 2, currval('seq_commit'));
         CREATE TEMP TABLE l_entity AS
           SELECT i + 1 AS id, 1 AS cid, 'node_' || i AS name, NULL::BIGINT AS el1, NULL::BIGINT AS el2
           FROM range({nn}) r(i)
           UNION ALL SELECT {nn} + i + 1, 2, 'unit_' || i, NULL, NULL FROM range({nu}) r(i)
           UNION ALL SELECT {nn} + {nu} + i + 1, 3, 'plant_' || i, NULL, NULL FROM range({np}) r(i)
           UNION ALL SELECT {g0} + i, 4,
             CASE WHEN i >= {nt} + {nm} + {nl} THEN 'chain_' || (i - {nt} - {nm} - {nl}) ELSE 'g_' || i END,
             NULL, NULL
           FROM range({nt} + {nm} + {nl} + {nc}) r(i);
         CREATE TEMP TABLE l_nd AS SELECT DISTINCT * FROM (
           SELECT 5 AS cid, {nn} + i + 1 AS el1, ((i * 13) % {nn}) + 1 AS el2 FROM range({nun}) r(i)
           UNION ALL SELECT 6, (i % {nn}) + 1, ((i * 17 + 1) % {nn}) + 1 FROM range({nline}) r(i)
             WHERE (i % {nn}) <> ((i * 17 + 1) % {nn})
           UNION ALL SELECT 7, {nn} + {nu} + p + 1, {nn} + ((p * 5 + k) % {nu}) + 1
             FROM range({np}) a(p), range(5) b(k));
         INSERT INTO l_entity
           SELECT (SELECT max(id) FROM l_entity) + row_number() OVER (ORDER BY nd.cid, nd.el1, nd.el2),
                  nd.cid, e1.name || '__' || e2.name, nd.el1, nd.el2
           FROM l_nd nd JOIN l_entity e1 ON e1.id = nd.el1 JOIN l_entity e2 ON e2.id = nd.el2;
         INSERT INTO entity (id, entity_class_id, name, valid_from_commit)
           SELECT id, cid, name, currval('seq_commit') FROM l_entity ORDER BY id;
         INSERT INTO entity_element (entity_id, position, element_entity_id, valid_from_commit)
           SELECT id, p, CASE p WHEN 1 THEN el1 ELSE el2 END, currval('seq_commit')
           FROM l_entity, range(1, 3) r(p) WHERE el1 IS NOT NULL ORDER BY id, p;
         CREATE TEMP TABLE l_base AS SELECT DISTINCT g, m FROM (
           SELECT {g0} + (j % {nt}) AS g, {g0} + {nt} + j AS m FROM range({nm}) r(j)
           UNION ALL SELECT {g0} + {nt} + (k % {nm}), {lf} + k FROM range({nl}) r(k)
           UNION ALL SELECT {lf} + (i % {nl}),
             CASE WHEN i < {nn} + {nu} + {np} THEN i + 1 ELSE {nn} + ((i * 7919) % {nu}) + 1 END
           FROM range({nmem}) r(i)
           UNION ALL SELECT {ch} + c, {ch} + c + 1 FROM range({nc} - 1) r(c)
           UNION ALL SELECT {ch} + c, (((c * 10 + q) * 101) % {nn}) + 1 FROM range({nc}) a(c), range(10) b(q));
         INSERT INTO alternative (id, name, valid_from_commit)
           SELECT 1, 'Base', currval('seq_commit')
           UNION ALL SELECT 2 + i, 'alt_' || (i + 1), currval('seq_commit') FROM range({nalt}) r(i)
           UNION ALL SELECT 2 + {nalt}, 'chain_off', currval('seq_commit');
         INSERT INTO scenario (id, name, valid_from_commit)
           SELECT k + 1, 's_' || (k + 1), currval('seq_commit') FROM range({nscen}) r(k)
           UNION ALL SELECT {nscen} + 1, 'chain', currval('seq_commit');
         INSERT INTO scenario_alternative (scenario_id, alternative_id, rank, valid_from_commit)
           SELECT sid, alt, row_number() OVER (PARTITION BY sid ORDER BY r0), currval('seq_commit') FROM (
             SELECT sid, alt, min(r0) AS r0 FROM (
               SELECT k + 1 AS sid, 1 AS alt, 1 AS r0 FROM range({nscen}) r(k)
               UNION ALL SELECT k + 1, 2 + ((k + 1) % {nalt}), 2 FROM range({nscen}) r(k)
               UNION ALL SELECT k + 1, 2 + (((k + 1) * 7) % {nalt}), 3 FROM range({nscen}) r(k)
               UNION ALL SELECT k + 1, 2 + (((k + 1) * 13) % {nalt}), 4 FROM range({nscen}) r(k)
               UNION ALL SELECT {nscen} + 1, 1, 1 UNION ALL SELECT {nscen} + 1, 2 + {nalt}, 2
             ) GROUP BY sid, alt);
         CREATE TEMP TABLE l_member AS SELECT g, m, NULL::BIGINT AS alt, TRUE AS included FROM l_base;
         INSERT INTO l_member SELECT g, m, 2 + ((m * 7 + g) % {nalt}), FALSE FROM l_base
           WHERE (m * 7 + g) % 24 = 0;
         INSERT INTO l_member SELECT g, m, 2 + ((m * 7 + g + 3) % {nalt}), TRUE FROM l_base
           WHERE (m * 7 + g) % 240 = 0 AND (m * 7 + g + 3) % {nalt} <> (m * 7 + g) % {nalt};
         INSERT INTO l_member SELECT DISTINCT ON (g, m) g, m, alt, TRUE FROM (
           SELECT {lf} + ((j * 53 + 7) % {nl}) AS g, {nn} + ((j * 37) % {nu}) + 1 AS m, 2 + (j % {nalt}) AS alt
           FROM range({nonly}) r(j)) x
           WHERE NOT EXISTS (SELECT 1 FROM l_base b WHERE b.g = x.g AND b.m = x.m);
         INSERT INTO membership (group_entity_id, member_entity_id, alternative_id, included, valid_from_commit)
           SELECT g, m, alt, included, currval('seq_commit') FROM l_member ORDER BY g, m, alt NULLS FIRST;
         INSERT INTO entity_alternative (entity_id, alternative_id, active, valid_from_commit)
           SELECT e, alt, active, currval('seq_commit') FROM (
             SELECT DISTINCT ON (e, alt) * FROM (
               SELECT {g0} + i AS e, 2 + (i % {nalt}) AS alt, FALSE AS active
               FROM range({nt} + {nm} + {nl}) r(i) WHERE i % 33 = 0
               UNION ALL SELECT {g0} + i, 2 + ((i + 5) % {nalt}), TRUE
               FROM range({nt} + {nm} + {nl}) r(i) WHERE i % 77 = 1
               UNION ALL SELECT {nn} + u + 1, 2 + (u % {nalt}), TRUE FROM range({nu}) r(u) WHERE u % 25 = 0
               UNION ALL SELECT n + 1, 2 + ((n * 3) % {nalt}), FALSE FROM range({nn}) r(n) WHERE n % 40 = 0
               UNION ALL SELECT {nn} + {nu} + p + 1, 2 + (p % {nalt}), FALSE FROM range({np}) r(p) WHERE p % 10 = 0
               UNION ALL SELECT {ch}, 2 + {nalt}, FALSE)
           ) ORDER BY e, alt;
         SELECT max(nextval('seq_entity')) FROM range((SELECT max(id) FROM entity));
         SELECT max(nextval('seq_alternative')) FROM range((SELECT max(id) FROM alternative));
         SELECT max(nextval('seq_scenario')) FROM range((SELECT max(id) FROM scenario));
         SELECT max(nextval('seq_entity_class')) FROM range((SELECT max(id) FROM entity_class));",
        p = role_val("plain"),
        g = role_val("group"),
        nun = N_UNIT_NODE,
        nline = N_LINE,
        nmem = N_MEM,
        nonly = N_ONLY,
    )
}

/// `build_members <path>` (module docs).
pub fn build(db: &Path) {
    let t = Instant::now();
    init_schema(db).expect("schema init");
    {
        let conn = Connection::open(db).expect("RW open");
        let role: i64 = conn
            .query_row(
                "SELECT count(*) FROM information_schema.columns \
                 WHERE table_name = 'entity_class' AND column_name = 'role'",
                [],
                |r| r.get(0),
            )
            .expect("schema probe");
        conn.execute_batch(&format!("BEGIN; {} COMMIT;", structure_sql(role > 0)))
            .expect("members structure");
        conn.close().map_err(|(_, e)| e).expect("close");
    }
    // one scalar value per node in Base, through the core
    let names: Vec<String> = (0..N_NODE).map(|i| format!("node_{i}")).collect();
    let vals: Vec<f64> = (0..N_NODE).map(|i| i as f64 * 0.5).collect();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("entity", DataType::Utf8, false),
            Field::new("value", DataType::Float64, false),
        ])),
        vec![
            Arc::new(StringArray::from(names)) as ArrayRef,
            Arc::new(Float64Array::from(vals)) as ArrayRef,
        ],
    )
    .unwrap();
    write_parameter(
        db,
        "node",
        "p",
        "Base",
        batch,
        &[],
        WriteOptions::default(),
        "bench",
        "node values",
    )
    .expect("members values");
    synth::checkpoint(db);
    let (ents, mems): (i64, i64) = with_read(db, |c| {
        Ok(c.query_row(
            "SELECT (SELECT count(*) FROM entity), (SELECT count(*) FROM membership)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?)
    })
    .expect("counts");
    eprintln!(
        "built {} (members: {ents} entities, {mems} membership rows) in {:.1} s",
        db.display(),
        t.elapsed().as_secs_f64()
    );
}

/// 1 warm-up, then the median of 3 timed executions of `sql`; every one
/// returns `want` rows (when given) or at least one row. The digest is of
/// `named` (the same rows with names), read once, untimed.
fn timed(
    conn: &Connection,
    what: &str,
    sql: &str,
    want: Option<usize>,
    named: &str,
) -> Result<Sample, duckdb::Error> {
    let check_n = |n: usize| match want {
        Some(w) => check_rows(what, n, w),
        None => check(n > 0, &format!("{what}: no rows")),
    };
    check_n(rows(&synth::query(conn, sql, &[])?));
    let mut ms = Vec::with_capacity(3);
    for _ in 0..3 {
        let t = Instant::now();
        let b = synth::query(conn, sql, &[])?;
        ms.push(elapsed_ms(t));
        check_n(rows(&b));
    }
    let h = RowHash::of(&synth::query(conn, named, &[])?);
    if let Some(w) = want {
        check_rows(&format!("{what} (named)"), h.rows as usize, w);
    }
    Ok(Sample::new(median(ms)).hash("read", &h))
}

/// Dispatch a members metric; `None` if `mode` is not one.
pub fn run(mode: &str) -> Option<Sample> {
    let (sql, named): (&str, String) = match mode {
        "rd_mb_act_one" | "rd_mb_act_chain" | "rd_mb_act_all" => {
            let src = match mode {
                "rd_mb_act_one" => "entity_activation_in('s_7')",
                "rd_mb_act_chain" => "entity_activation_in('chain')",
                _ => "entity_activation_resolved",
            };
            let sql = match mode {
                "rd_mb_act_one" => "SELECT * FROM entity_activation_in('s_7')",
                "rd_mb_act_chain" => "SELECT * FROM entity_activation_in('chain')",
                _ => "SELECT * FROM entity_activation_resolved",
            };
            (
                sql,
                format!(
                    "SELECT s.name AS scenario, e.name AS entity, a.active, a.active_source \
                     FROM {src} a JOIN scenario s ON s.id = a.scenario_id \
                     JOIN entity e ON e.id = a.entity_id"
                ),
            )
        }
        "rd_mb_contents" => (
            "SELECT * FROM scenario_contents('s_7')",
            "SELECT * FROM scenario_contents('s_7')".into(),
        ),
        "rd_mb_flat_one" => (
            "SELECT * FROM membership_flat WHERE scenario_id = 7",
            "SELECT g.name AS grp, m.name AS member FROM membership_flat f \
             JOIN entity g ON g.id = f.group_entity_id JOIN entity m ON m.id = f.member_entity_id \
             WHERE f.scenario_id = 7"
                .into(),
        ),
        "rd_mb_values" => (
            "SELECT * FROM resolved_value_rows('s_7')",
            "SELECT entity, parameter, alternative, v_float FROM resolved_value_rows('s_7')".into(),
        ),
        _ => return None,
    };
    Some(
        with_read(&path(), |conn| {
            // the expected row counts of the activation reads (untimed)
            let ents: i64 = conn.query_row(
                "SELECT count(*) FROM entity WHERE valid_to_commit IS NULL",
                [],
                |r| r.get(0),
            )?;
            let want = match mode {
                "rd_mb_act_one" | "rd_mb_act_chain" => Some(ents as usize),
                "rd_mb_act_all" => Some(ents as usize * (N_SCEN as usize + 1)),
                _ => None,
            };
            Ok(timed(conn, mode, sql, want, &named)?)
        })
        .unwrap_or_else(|e| crate::check::query_failed(&format!("{mode}: {e}"))),
    )
}
