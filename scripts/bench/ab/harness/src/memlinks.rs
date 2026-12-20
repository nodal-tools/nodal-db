//! The `memlinks` fixture and its metric: one scenario's resolution on a
//! model whose group members are N-D link entities, about a tenth of all
//! entities (`specs/membership_roles_2026-12-20.md` §6 cost, §16.5; the
//! replacement of the retired `members` fixture of nested membership rows).
//! Guards docs/dev/engine_rules.md §13 at model scale: a read of one
//! scenario must cost one scenario, also when every member is an entity in
//! `entity_element_closure` and has its own activation rows.
//!
//! `build_memlinks <path>` (one size; the same at --quick and --full),
//! raw SQL in one commit (schema 10: the `membership` role; the metric needs
//! capability `membership_roles`, so both arms have it):
//! 4 000 nodes, 5 000 units, 100 regions (role `group`), 3 000
//! `unit__node` and ~2 000 `line` entities (plain 2-D, the element rule),
//! 500 `node_req_region` requires links (node n requires region g),
//! membership links `region__node` (1 000) and `region__unit` (600), role
//! `membership`: 1 600 of ~16 200 entities (~10 %). 50 alternatives
//! (`Base`, `alt_1`..`alt_49`), 10 scenarios `s_1`..`s_10` of Base plus 3
//! alternatives. ~600 own activation rows: regions off (their member links
//! go by the element rule, their requiring nodes by propagation), regions
//! back on, units on, nodes off, member links off and back on by their own
//! rows.
//!
//! Metric `rd_ml_scenario`: one warm-up, then the median of 3 executions on
//! one warm RO connection of `entity_activation_in('s_7')` followed by
//! `scenario_contents('s_7')` (Arrow end to end; the sample is the sum of
//! the two reads). The digests are of the activation joined to names and
//! of the contents, read once, untimed (ids are not compared across arms).

use std::path::{Path, PathBuf};
use std::time::Instant;

use nodal_db_core::conn::with_read;
use nodal_db_core::duckdb;
use nodal_db_core::duckdb::Connection;
use nodal_db_core::schema_init::init_schema;

use crate::check::{check, check_rows, elapsed_ms, median, rows, RowHash, Sample};
use crate::synth;

const N_NODE: i64 = 4_000;
const N_UNIT: i64 = 5_000;
const N_REGION: i64 = 100;
const N_UNIT_NODE: i64 = 3_000;
const N_LINE: i64 = 2_000;
const N_REQ: i64 = 500;
const N_REGION_NODE: i64 = 1_000;
const N_REGION_UNIT: i64 = 600;
const N_SCEN: i64 = 10;
const N_ALT: i64 = 49;

fn path() -> PathBuf {
    PathBuf::from(
        std::env::var("NODAL_AB_MEMLINKS").expect("set NODAL_AB_MEMLINKS to a build_memlinks file"),
    )
}

/// The structure, raw SQL in one transaction.
fn structure_sql() -> String {
    let (nn, nu, nr) = (N_NODE, N_UNIT, N_REGION);
    let g0 = nn + nu + 1; // first region id
    let nalt = N_ALT;
    let nscen = N_SCEN;
    format!(
        "INSERT INTO commit (user, message) VALUES ('bench', 'memlinks');
         INSERT INTO entity_class (id, name, role, valid_from_commit) VALUES
           (1, 'node', 'plain', currval('seq_commit')), (2, 'unit', 'plain', currval('seq_commit')),
           (3, 'region', 'group', currval('seq_commit')),
           (4, 'unit__node', 'plain', currval('seq_commit')), (5, 'line', 'plain', currval('seq_commit')),
           (6, 'node_req_region', 'requires', currval('seq_commit')),
           (7, 'region__node', 'membership', currval('seq_commit')),
           (8, 'region__unit', 'membership', currval('seq_commit'));
         INSERT INTO entity_class_dimension (entity_class_id, position, dimension_class_id, valid_from_commit)
           VALUES (4, 1, 2, currval('seq_commit')), (4, 2, 1, currval('seq_commit')),
                  (5, 1, 1, currval('seq_commit')), (5, 2, 1, currval('seq_commit')),
                  (6, 1, 1, currval('seq_commit')), (6, 2, 3, currval('seq_commit')),
                  (7, 1, 3, currval('seq_commit')), (7, 2, 1, currval('seq_commit')),
                  (8, 1, 3, currval('seq_commit')), (8, 2, 2, currval('seq_commit'));
         CREATE TEMP TABLE l_entity AS
           SELECT i + 1 AS id, 1 AS cid, 'node_' || i AS name, NULL::BIGINT AS el1, NULL::BIGINT AS el2
           FROM range({nn}) r(i)
           UNION ALL SELECT {nn} + i + 1, 2, 'unit_' || i, NULL, NULL FROM range({nu}) r(i)
           UNION ALL SELECT {g0} + i, 3, 'region_' || i, NULL, NULL FROM range({nr}) r(i);
         CREATE TEMP TABLE l_nd AS SELECT DISTINCT * FROM (
           SELECT 4 AS cid, {nn} + i + 1 AS el1, ((i * 13) % {nn}) + 1 AS el2 FROM range({nun}) r(i)
           UNION ALL SELECT 5, (i % {nn}) + 1, ((i * 17 + 1) % {nn}) + 1 FROM range({nline}) r(i)
             WHERE (i % {nn}) <> ((i * 17 + 1) % {nn})
           UNION ALL SELECT 6, ((i * 3) % {nn}) + 1, {g0} + ((i * 11) % {nr}) FROM range({nreq}) r(i)
           UNION ALL SELECT 7, {g0} + (i % {nr}), ((i * 7) % {nn}) + 1 FROM range({nrn}) r(i)
           UNION ALL SELECT 8, {g0} + ((i * 3) % {nr}), {nn} + ((i * 11) % {nu}) + 1 FROM range({nru}) r(i));
         INSERT INTO l_entity
           SELECT (SELECT max(id) FROM l_entity) + row_number() OVER (ORDER BY nd.cid, nd.el1, nd.el2),
                  nd.cid, e1.name || '__' || e2.name, nd.el1, nd.el2
           FROM l_nd nd JOIN l_entity e1 ON e1.id = nd.el1 JOIN l_entity e2 ON e2.id = nd.el2;
         INSERT INTO entity (id, entity_class_id, name, valid_from_commit)
           SELECT id, cid, name, currval('seq_commit') FROM l_entity ORDER BY id;
         INSERT INTO entity_element (entity_id, position, element_entity_id, valid_from_commit)
           SELECT id, p, CASE p WHEN 1 THEN el1 ELSE el2 END, currval('seq_commit')
           FROM l_entity, range(1, 3) r(p) WHERE el1 IS NOT NULL ORDER BY id, p;
         INSERT INTO alternative (id, name, valid_from_commit)
           SELECT 1, 'Base', currval('seq_commit')
           UNION ALL SELECT 2 + i, 'alt_' || (i + 1), currval('seq_commit') FROM range({nalt}) r(i);
         INSERT INTO scenario (id, name, valid_from_commit)
           SELECT k + 1, 's_' || (k + 1), currval('seq_commit') FROM range({nscen}) r(k);
         INSERT INTO scenario_alternative (scenario_id, alternative_id, rank, valid_from_commit)
           SELECT sid, alt, row_number() OVER (PARTITION BY sid ORDER BY r0), currval('seq_commit') FROM (
             SELECT sid, alt, min(r0) AS r0 FROM (
               SELECT k + 1 AS sid, 1 AS alt, 1 AS r0 FROM range({nscen}) r(k)
               UNION ALL SELECT k + 1, 2 + ((k + 1) % {nalt}), 2 FROM range({nscen}) r(k)
               UNION ALL SELECT k + 1, 2 + (((k + 1) * 7) % {nalt}), 3 FROM range({nscen}) r(k)
               UNION ALL SELECT k + 1, 2 + (((k + 1) * 13) % {nalt}), 4 FROM range({nscen}) r(k)
             ) GROUP BY sid, alt);
         INSERT INTO entity_alternative (entity_id, alternative_id, active, valid_from_commit)
           SELECT e, alt, active, currval('seq_commit') FROM (
             SELECT DISTINCT ON (e, alt) * FROM (
               SELECT {g0} + i AS e, 2 + (i % {nalt}) AS alt, FALSE AS active
               FROM range({nr}) r(i) WHERE i % 3 = 0
               UNION ALL SELECT {g0} + i, 2 + ((i + 5) % {nalt}), TRUE FROM range({nr}) r(i) WHERE i % 7 = 1
               UNION ALL SELECT {nn} + u + 1, 2 + (u % {nalt}), TRUE FROM range({nu}) r(u) WHERE u % 25 = 0
               UNION ALL SELECT n + 1, 2 + ((n * 3) % {nalt}), FALSE FROM range({nn}) r(n) WHERE n % 40 = 0
               UNION ALL SELECT id, 2 + (id % {nalt}), FALSE FROM l_entity WHERE cid IN (7, 8) AND id % 8 = 0
               UNION ALL SELECT id, 2 + ((id + 3) % {nalt}), TRUE FROM l_entity WHERE cid IN (7, 8) AND id % 24 = 1)
           ) ORDER BY e, alt;
         SELECT max(nextval('seq_entity')) FROM range((SELECT max(id) FROM entity));
         SELECT max(nextval('seq_alternative')) FROM range((SELECT max(id) FROM alternative));
         SELECT max(nextval('seq_scenario')) FROM range((SELECT max(id) FROM scenario));
         SELECT max(nextval('seq_entity_class')) FROM range((SELECT max(id) FROM entity_class));",
        nun = N_UNIT_NODE,
        nline = N_LINE,
        nreq = N_REQ,
        nrn = N_REGION_NODE,
        nru = N_REGION_UNIT,
    )
}

/// `build_memlinks <path>` (module docs).
pub fn build(db: &Path) {
    let t = Instant::now();
    init_schema(db).expect("schema init");
    {
        let conn = Connection::open(db).expect("RW open");
        conn.execute_batch(&format!("BEGIN; {} COMMIT;", structure_sql()))
            .expect("memlinks structure");
        conn.close().map_err(|(_, e)| e).expect("close");
    }
    synth::checkpoint(db);
    let (ents, links): (i64, i64) = with_read(db, |c| {
        Ok(c.query_row(
            "SELECT count(*), count(*) FILTER (WHERE entity_class_id IN (7, 8)) FROM entity",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?)
    })
    .expect("counts");
    eprintln!(
        "built {} (memlinks: {ents} entities, {links} membership links) in {:.1} s",
        db.display(),
        t.elapsed().as_secs_f64()
    );
}

const ACT: &str = "SELECT * FROM entity_activation_in('s_7')";
const CONTENTS: &str = "SELECT * FROM scenario_contents('s_7')";
const ACT_NAMED: &str = "SELECT s.name AS scenario, e.name AS entity, a.active, a.active_source \
     FROM entity_activation_in('s_7') a JOIN scenario s ON s.id = a.scenario_id \
     JOIN entity e ON e.id = a.entity_id";

/// One execution of both reads, checked: the activation lists every
/// current entity, the contents some but not all of them (the active ones).
fn both(conn: &Connection, ents: usize) -> Result<f64, duckdb::Error> {
    let t = Instant::now();
    let a = synth::query(conn, ACT, &[])?;
    let c = synth::query(conn, CONTENTS, &[])?;
    let ms = elapsed_ms(t);
    check_rows("entity_activation_in('s_7')", rows(&a), ents);
    let n = rows(&c);
    check(
        n > 0 && n < ents,
        &format!("scenario_contents('s_7'): {n} rows of {ents} entities"),
    );
    Ok(ms)
}

/// Dispatch the memlinks metric; `None` if `mode` is not it.
pub fn run(mode: &str) -> Option<Sample> {
    if mode != "rd_ml_scenario" {
        return None;
    }
    Some(
        with_read(&path(), |conn| {
            let ents: i64 = conn.query_row(
                "SELECT count(*) FROM entity WHERE valid_to_commit IS NULL",
                [],
                |r| r.get(0),
            )?;
            let ents = ents as usize;
            both(conn, ents)?;
            let mut ms = Vec::with_capacity(3);
            for _ in 0..3 {
                ms.push(both(conn, ents)?);
            }
            let act = RowHash::of(&synth::query(conn, ACT_NAMED, &[])?);
            check_rows(
                "entity_activation_in('s_7') (named)",
                act.rows as usize,
                ents,
            );
            let contents = RowHash::of(&synth::query(conn, CONTENTS, &[])?);
            Ok(Sample::new(median(ms))
                .hash("act", &act)
                .hash("contents", &contents))
        })
        .unwrap_or_else(|e| crate::check::query_failed(&format!("{mode}: {e}"))),
    )
}
