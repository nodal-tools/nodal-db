//! Structural tests of the columnar-bind write path
//! (appender_write_path_PLAN §7.1 large cases, §7.3 rollback and
//! read-after-write). The physical-write golden (`write_path_golden.rs`)
//! pins small values byte for byte; these cover the shapes too large for a
//! golden: values crossing the 16 384-cell insert chunk several times and a
//! 525 600-element array, each read back and compared with the input, with
//! the physical row order (`rowid`) checked against canonical cell order
//! (critique C6: the long tier's series-ordered zone maps rely on it).

// Tests may use raw case mappings (as data or to build fixtures); the
// workspace clippy.toml ban on them is for name compares in the crates.
#![allow(clippy::disallowed_methods)]

mod common;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use duckdb::arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
use duckdb::arrow::datatypes::{DataType, Field, Schema};
use duckdb::arrow::record_batch::RecordBatch;
use duckdb::types::Value;
use duckdb::Connection;

use nodal_db_core::api::{commit, head_commit, ChangeSet, Segment};
use nodal_db_core::axis::AxisCache;
use nodal_db_core::canon::CanonicalValue;
use nodal_db_core::conn::with_write_txn;
use nodal_db_core::encoding::{AxisBody, AxisProperties, CanonicalAxis, CANONICAL_NAN_BITS};
use nodal_db_core::error::DbError;
use nodal_db_core::history::write_value;
use nodal_db_core::schema_init::{init_schema, init_schema_with_default};
use nodal_db_core::types::{
    LongRow, ObjectDeleteKey, ObjectDeleteOpts, ObjectKind, ObjectRef, ScalarValue, ShapedData,
    Tier, ValueKey, ValueKind, WarningKind, WriteOptions,
};

fn fresh_db() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.duckdb");
    init_schema(&path).unwrap();
    (dir, path)
}

fn key(e: i64) -> ValueKey {
    ValueKey {
        entity_id: e,
        parameter_definition_id: 1,
        alternative_id: 1,
    }
}

fn int_axis(len: i32) -> CanonicalAxis {
    CanonicalAxis {
        length: len,
        properties: AxisProperties::default(),
        body: AxisBody::IntegerParametric { start: 0, step: 1 },
    }
}

/// Deterministic, canonical cell values with a sprinkling of NaN.
fn cell(i: usize) -> f64 {
    if i % 4099 == 7 {
        f64::from_bits(CANONICAL_NAN_BITS)
    } else {
        (i as f64) * 0.25 - 1000.0
    }
}

/// A rank-1 long value over every `stride`-th position of an `n`-long axis.
fn long_value(n: i32, stride: i32) -> CanonicalValue {
    CanonicalValue {
        tier: Tier::Long,
        value_kind: ValueKind::Float,
        axes: vec![int_axis(n)],
        shape: ShapedData::Long(
            (0..n)
                .step_by(stride as usize)
                .map(|p| LongRow {
                    positions: vec![p],
                    value: ScalarValue::Float(cell(p as usize)),
                })
                .collect(),
        ),
    }
}

fn write(db: &Path, k: ValueKey, v: &CanonicalValue) {
    with_write_txn(db, "t", "w", |conn, c| {
        write_value(
            conn,
            c,
            k,
            v,
            &mut AxisCache::new(),
            &WriteOptions::default(),
            None,
        )
    })
    .expect("write");
}

/// The live long rows of `k` in PHYSICAL order: (pos, i1_num, v_float bits).
fn live_long_by_rowid(db: &Path, k: ValueKey) -> Vec<(i32, i64, u64)> {
    let conn = Connection::open(db).unwrap();
    let rows = conn
        .prepare(
            "SELECT i1_pos, i1_num, v_float FROM value_long \
             WHERE entity_id = ? AND valid_to_commit IS NULL ORDER BY rowid",
        )
        .unwrap()
        .query_map([k.entity_id], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get::<_, f64>(2)?.to_bits()))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    conn.close().unwrap();
    rows
}

fn expected_long(v: &CanonicalValue) -> Vec<(i32, i64, u64)> {
    match &v.shape {
        ShapedData::Long(rows) => rows
            .iter()
            .map(|r| match r.value {
                ScalarValue::Float(x) => (r.positions[0], r.positions[0] as i64, x.to_bits()),
                _ => unreachable!(),
            })
            .collect(),
        _ => unreachable!(),
    }
}

fn assert_audits_clean(db: &Path) {
    let conn = Connection::open(db).unwrap();
    for a in [
        "audit_history_tiling",
        "audit_cross_tier_duplicate",
        "audit_array_integrity",
        "audit_index_accelerator",
        "audit_array_id_coherence",
        "audit_long_value_coherence",
    ] {
        let n: i64 = conn
            .query_row(&format!("SELECT count(*) FROM {a}"), [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 0, "{a} must be empty");
    }
    conn.close().unwrap();
}

/// The `version` of every live long row of `k`, in physical order.
fn live_long_versions(db: &Path, k: ValueKey) -> Vec<i16> {
    let conn = Connection::open(db).unwrap();
    let v = conn
        .prepare(
            "SELECT version FROM value_long \
             WHERE entity_id = ? AND valid_to_commit IS NULL ORDER BY rowid",
        )
        .unwrap()
        .query_map([k.entity_id], |r| r.get(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    conn.close().unwrap();
    v
}

/// The live long rows of `k` in POSITION order: (pos, i1_num, v_float
/// bits, version).
fn live_long_by_pos(db: &Path, k: ValueKey) -> Vec<(i32, i64, u64, i16)> {
    let conn = Connection::open(db).unwrap();
    let rows = conn
        .prepare(
            "SELECT i1_pos, i1_num, v_float, version FROM value_long \
             WHERE entity_id = ? AND valid_to_commit IS NULL ORDER BY i1_pos",
        )
        .unwrap()
        .query_map([k.entity_id], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get::<_, f64>(2)?.to_bits(),
                r.get(3)?,
            ))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    conn.close().unwrap();
    rows
}

/// `expected_long(v)` with the version `ver(pos)` per cell.
fn expected_with(v: &CanonicalValue, ver: impl Fn(i32) -> i16) -> Vec<(i32, i64, u64, i16)> {
    expected_long(v)
        .into_iter()
        .map(|(p, n, b)| (p, n, b, ver(p)))
        .collect()
}

/// `long_value(n, stride)` with every value moved by `delta`.
fn shifted(v: &CanonicalValue, delta: f64) -> CanonicalValue {
    let mut v = v.clone();
    if let ShapedData::Long(rows) = &mut v.shape {
        for r in rows {
            if let ScalarValue::Float(x) = &mut r.value {
                if !x.is_nan() {
                    *x += delta;
                }
            }
        }
    }
    v
}

/// Write an `n`-cell long value, then replace it: by a sparser one with
/// the same values (a cell diff that only removes cells), by the dense one
/// again (only adds), and by one whose every third cell changed (closes and
/// re-inserts those). Each generation is read back against the input in
/// position order, with the per-cell versions on both sides of every chunk
/// boundary (the removed and added cells cross the 16 384-cell close-out
/// and insert chunks). The physical order of the current rows is canonical
/// cell order only for the fresh write (critique C7: a cell diff appends
/// the cells it inserts; compaction restores the order).
fn long_round_trip(n: i32) {
    let (_d, db) = fresh_db();
    let k = key(1);
    let v = long_value(n, 1);
    write(&db, k, &v);
    assert_eq!(live_long_by_rowid(&db, k), expected_long(&v), "n={n}");
    let vers = live_long_versions(&db, k);
    assert_eq!(vers.len(), n as usize, "n={n}");
    assert!(
        vers.iter().all(|&x| x == 1),
        "n={n}: fresh cells are version 1"
    );
    // Sparser, same values: the kept cells stay version 1, the others close.
    let v2 = long_value(n, 3);
    write(&db, k, &v2);
    assert_eq!(
        live_long_by_pos(&db, k),
        expected_with(&v2, |_| 1),
        "n={n} replaced"
    );
    // Back to dense: the re-added cells are version 2 (their closed version
    // 1 + 1), the kept ones still 1, so a chunk-misaligned version column
    // would show.
    write(&db, k, &v);
    assert_eq!(
        live_long_by_pos(&db, k),
        expected_with(&v, |p| if p % 3 == 0 { 1 } else { 2 }),
        "n={n} dense again"
    );
    // Every third cell changed: those close and re-insert at version 2.
    let v3 = {
        let mut v3 = v.clone();
        let moved = shifted(&v, 0.125);
        if let (ShapedData::Long(rows), ShapedData::Long(m)) = (&mut v3.shape, &moved.shape) {
            for (r, mv) in rows.iter_mut().zip(m) {
                if r.positions[0] % 3 == 1 {
                    r.value = mv.value.clone();
                }
            }
        }
        v3
    };
    write(&db, k, &v3);
    assert_eq!(
        live_long_by_pos(&db, k),
        expected_with(&v3, |p| match p % 3 {
            0 => 1,
            1 if cell(p as usize).is_nan() => 2,
            1 => 3,
            _ => 2,
        }),
        "n={n} every third changed"
    );
    assert_audits_clean(&db);
}

/// 16 384 cells = exactly one full insert chunk, no tail.
#[test]
fn long_value_of_exactly_one_insert_chunk_round_trips_in_cell_order() {
    long_round_trip(16_384);
}

/// 16 385 cells = one full insert chunk + 1.
#[test]
fn long_value_one_cell_past_the_insert_chunk_round_trips_in_cell_order() {
    long_round_trip(16_385);
}

/// 70 000 cells = four full chunks + a tail.
#[test]
fn long_value_across_several_insert_chunks_round_trips_in_cell_order() {
    long_round_trip(70_000);
}

#[test]
fn array_of_525600_elements_round_trips_bit_exactly() {
    // One row, one bound DOUBLE[] parameter (arrays cannot be chunked).
    let (_d, db) = fresh_db();
    let vals: Vec<f64> = (0..525_600).map(cell).collect();
    let v = CanonicalValue {
        tier: Tier::Array,
        value_kind: ValueKind::Float,
        axes: vec![int_axis(vals.len() as i32)],
        shape: ShapedData::Array(vals.clone()),
    };
    write(&db, key(1), &v);
    // Replace it in place (the bound-list UPDATE), then check the live row.
    let vals2: Vec<f64> = vals.iter().map(|x| x * 2.0).collect();
    let v2 = CanonicalValue {
        shape: ShapedData::Array(vals2.clone()),
        ..v
    };
    write(&db, key(1), &v2);
    let conn = Connection::open(&db).unwrap();
    for (sql, want) in [
        ("SELECT values FROM value_array", &vals2),
        ("SELECT values FROM value_array_hist", &vals),
    ] {
        let got: Value = conn.query_row(sql, [], |r| r.get(0)).unwrap();
        let Value::List(items) = got else {
            panic!("not a list: {sql}")
        };
        assert_eq!(items.len(), want.len(), "{sql}");
        for (i, (g, w)) in items.iter().zip(want.iter()).enumerate() {
            match g {
                Value::Double(x) => assert_eq!(x.to_bits(), w.to_bits(), "{sql} elem {i}"),
                other => panic!("{sql} elem {i}: {other:?}"),
            }
        }
    }
    conn.close().unwrap();
    assert_audits_clean(&db);
    assert_eq!(common::assert_array_hashes(&db), 2);
}

// --- §7.3 rollback and read-after-write ------------------------------------

fn table_counts(db: &Path) -> Vec<(String, i64)> {
    let conn = Connection::open(db).unwrap();
    let v = [
        "commit",
        "axis",
        "axis_integer",
        "value_scalar",
        "value_long",
        "value_array",
        "value_array_hist",
    ]
    .iter()
    .map(|t| {
        let n: i64 = conn
            .query_row(&format!("SELECT count(*) FROM {t}"), [], |r| r.get(0))
            .unwrap();
        (t.to_string(), n)
    })
    .collect();
    conn.close().unwrap();
    v
}

#[test]
fn a_failing_last_key_rolls_back_the_whole_commit() {
    let (_d, db) = fresh_db();
    write(&db, key(1), &long_value(10, 1));
    let before = table_counts(&db);

    // Several good keys of every tier (one on a new materialized axis), then
    // a long value whose two cells share a position: the columnar insert
    // itself raises the unique violation (an intra-statement duplicate).
    let dup = CanonicalValue {
        tier: Tier::Long,
        value_kind: ValueKind::Float,
        axes: vec![int_axis(4)],
        shape: ShapedData::Long(vec![
            LongRow {
                positions: vec![2],
                value: ScalarValue::Float(1.0),
            },
            LongRow {
                positions: vec![2],
                value: ScalarValue::Float(2.0),
            },
        ]),
    };
    let err = with_write_txn(&db, "t", "doomed", |conn, c| {
        let mut cache = AxisCache::new();
        let o = WriteOptions::default();
        let mat = CanonicalValue {
            tier: Tier::Long,
            value_kind: ValueKind::Float,
            axes: vec![CanonicalAxis {
                length: 3,
                properties: AxisProperties::default(),
                body: AxisBody::IntegerMaterialized {
                    coords: vec![1, 5, 6],
                },
            }],
            shape: ShapedData::Long(vec![LongRow {
                positions: vec![1],
                value: ScalarValue::Float(3.0),
            }]),
        };
        write_value(conn, c, key(1), &long_value(10, 2), &mut cache, &o, None)?;
        write_value(conn, c, key(2), &mat, &mut cache, &o, None)?;
        let arr = CanonicalValue {
            tier: Tier::Array,
            value_kind: ValueKind::Float,
            axes: vec![int_axis(2)],
            shape: ShapedData::Array(vec![1.0, 2.0]),
        };
        write_value(conn, c, key(3), &arr, &mut cache, &o, None)?;
        let sc = CanonicalValue {
            tier: Tier::Scalar,
            value_kind: ValueKind::Float,
            axes: vec![],
            shape: ShapedData::Scalar(ScalarValue::Float(4.0)),
        };
        write_value(conn, c, key(4), &sc, &mut cache, &o, None)?;
        write_value(conn, c, key(5), &dup, &mut cache, &o, None)
    })
    .expect_err("the duplicate cell must fail the commit");
    assert!(matches!(err, DbError::Duckdb(_)), "got {err:?}");
    assert!(
        err.to_string().contains("UNIQUE constraint violation"),
        "got {err}"
    );
    assert_eq!(table_counts(&db), before, "nothing of the failed commit");

    // The array insert consumed a sequence value; the stride-2 parity holds.
    let conn = Connection::open(&db).unwrap();
    let last: Option<i64> = conn
        .query_row(
            "SELECT last_value FROM duckdb_sequences() WHERE sequence_name = 'seq_value_array'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    if let Some(v) = last {
        assert_eq!(v % 2, 1, "seq_value_array parity");
    }
    conn.close().unwrap();
    // And the database still takes the same writes afterwards.
    write(&db, key(5), &long_value(4, 1));
    assert_audits_clean(&db);
}

fn long_batch(entity: &str, coords: &[i64], vals: &[i64]) -> RecordBatch {
    let n = coords.len();
    let schema = Arc::new(Schema::new(vec![
        Field::new("entity", DataType::Utf8, false),
        Field::new("t", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![entity; n])) as ArrayRef,
            Arc::new(Int64Array::from(coords.to_vec())) as ArrayRef,
            Arc::new(Int64Array::from(vals.to_vec())) as ArrayRef,
        ],
    )
    .unwrap()
}

fn scalar_batch(entity: &str, v: f64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("entity", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![entity])) as ArrayRef,
            Arc::new(Float64Array::from(vec![v])) as ArrayRef,
        ],
    )
    .unwrap()
}

fn seg(parameter: &str, alternative: &str, b: RecordBatch) -> Segment {
    Segment {
        class: "node".into(),
        parameter: parameter.into(),
        alternative: alternative.into(),
        batches: vec![b],
        domains: vec![],
    }
}

/// The columnar insert is one ordinary SQL statement: its rows are visible
/// at once to every later statement of the same transaction. (The object
/// delete that used to observe this through the API — a RESTRICT delete of
/// an alternative the same call writes into — is now refused up front,
/// skip_unchanged_writes_PLAN D10, so the visibility is checked directly
/// and the refusal separately.)
#[test]
fn rows_written_earlier_in_a_commit_are_visible_to_its_later_statements() {
    let (_d, db) = fresh_db();
    let seen = with_write_txn(&db, "t", "write then count", |conn, c| {
        write_value(
            conn,
            c,
            key(1),
            &long_value(10, 3),
            &mut AxisCache::new(),
            &WriteOptions::default(),
            None,
        )?;
        let n: i64 = conn.query_row(
            "SELECT count(*) FROM value_long WHERE valid_from_commit = ? AND valid_to_commit IS NULL",
            [c],
            |r| r.get(0),
        )?;
        Ok(n)
    })
    .expect("write");
    assert_eq!(
        seen, 4,
        "the 4 long cells written earlier in this txn are visible"
    );

    // The API path: a RESTRICT object delete over a value the call writes is
    // refused, whatever the cascade option.
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("api.duckdb");
    init_schema_with_default(&db, Some("Base")).unwrap();
    commit(
        &db,
        ChangeSet {
            segments: vec![seg("demand", "altV", scalar_batch("n1", 1.0))],
            ..ChangeSet::default()
        },
        "t",
        "seed",
        WriteOptions::default(),
    )
    .unwrap();
    let err = commit(
        &db,
        ChangeSet {
            segments: vec![seg(
                "flow",
                "altV",
                long_batch("n1", &[0, 3, 7], &[1, 2, 3]),
            )],
            object_deletes: vec![(
                ObjectDeleteKey {
                    kind: ObjectKind::Alternative,
                    class: None,
                    target: ObjectRef::Name("altV".into()),
                },
                ObjectDeleteOpts {
                    cascade: false,
                    ..Default::default()
                },
            )],
            ..ChangeSet::default()
        },
        "t",
        "write then restrict",
        WriteOptions::default(),
    )
    .expect_err("a write under an alternative the call deletes is refused");
    assert!(
        matches!(&err, DbError::CoveredWrite(_))
            && err.to_string().contains("its object deleted in one call"),
        "{err:?}"
    );
}

// --- axis child rows (plan D8) -----------------------------------------------

/// Materialized axes larger than one columnar chunk: their child rows must
/// round-trip (a fresh dedup reconstructs each from the DB and byte-compares
/// it, so it returns the same id), and the label ids minted by the column
/// DEFAULT must follow position order.
#[test]
fn materialized_axes_across_a_chunk_round_trip() {
    use nodal_db_core::axis::dedup_or_insert;
    use nodal_db_core::encoding::{LabelPos, TimePatternPos, TimePatternTerm};

    let (_d, db) = fresh_db();
    let n = 16_390usize;
    let axes = [
        CanonicalAxis {
            length: n as i32,
            properties: AxisProperties::default(),
            body: AxisBody::DatetimeMaterialized {
                coords: (0..n as i64).map(|i| i * 3_600_000_000 + i % 5).collect(),
            },
        },
        CanonicalAxis {
            length: n as i32,
            properties: AxisProperties::default(),
            body: AxisBody::Label {
                positions: (0..n)
                    .map(|i| LabelPos {
                        ordinal: i as i32,
                        label: format!("l{i:05}"),
                    })
                    .collect(),
            },
        },
        CanonicalAxis {
            length: 3,
            properties: AxisProperties::default(),
            body: AxisBody::TimePattern {
                positions: (0..3)
                    .map(|i| {
                        TimePatternPos::union_of(
                            i,
                            (1..=(i + 1) as i16)
                                .map(|m| TimePatternTerm {
                                    unit: "M".into(),
                                    range_start: m,
                                    range_end: m,
                                })
                                .collect(),
                        )
                    })
                    .collect(),
            },
        },
    ];
    let dedup_all = |msg: &str| -> Vec<i64> {
        with_write_txn(&db, "t", msg, |conn, _c| {
            let mut cache = AxisCache::new();
            axes.iter()
                .map(|a| dedup_or_insert(conn, &mut cache, a))
                .collect()
        })
        .unwrap()
    };
    let ids = dedup_all("axes");
    assert_eq!(
        dedup_all("axes again"),
        ids,
        "every axis reconstructs byte-identically"
    );

    let conn = Connection::open(&db).unwrap();
    let out_of_order: i64 = conn
        .query_row(
            "SELECT count(*) FROM (SELECT id, lag(id) OVER (ORDER BY pos) AS prev \
             FROM axis_label WHERE axis_id = ?) WHERE id <= prev",
            [ids[1]],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(out_of_order, 0, "label ids follow position order");
    let terms: i64 = conn
        .query_row("SELECT count(*) FROM axis_time_pattern", [], |r| r.get(0))
        .unwrap();
    assert_eq!(terms, 6);
    conn.close().unwrap();
}

// ---------------------------------------------------------------------------
// Set-based scalar write (set_based_scalar_write_PLAN §5.2, §5.3)
// ---------------------------------------------------------------------------

fn scalar_names_batch(names: &[String], vals: &[f64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("entity", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(names.to_vec())) as ArrayRef,
            Arc::new(Float64Array::from(vals.to_vec())) as ArrayRef,
        ],
    )
    .unwrap()
}

fn q_i64(db: &Path, sql: &str) -> i64 {
    let conn = Connection::open(db).unwrap();
    let n: i64 = conn.query_row(sql, [], |r| r.get(0)).unwrap();
    conn.close().unwrap();
    n
}

/// One commit of 16 385 new scalar entities crosses the 16 384-key round
/// (and the entity insert chunk) by one: ids are contiguous in batch order,
/// every value is version 1, and a replace of all of them closes 16 385
/// rows at version 2.
#[test]
fn scalar_batch_one_key_past_the_round_writes_and_replaces() {
    const N: usize = 16_385;
    let (_d, db) = fresh_db();
    let names: Vec<String> = (0..N).map(|i| format!("e{i:05}")).collect();
    let vals: Vec<f64> = (0..N).map(|i| i as f64 * 0.5).collect();
    let r = commit(
        &db,
        ChangeSet {
            segments: vec![seg("p", "Base", scalar_names_batch(&names, &vals))],
            ..ChangeSet::default()
        },
        "t",
        "fresh",
        WriteOptions::default(),
    )
    .expect("fresh");
    assert_eq!((r.values_written, r.rows_written, r.rows_closed), (N, N, 0));
    let ids: Vec<i64> = r
        .warnings
        .iter()
        .filter(|w| w.object_type == "entity")
        .map(|w| w.id)
        .collect();
    assert_eq!(ids.len(), N);
    assert!(ids.windows(2).all(|w| w[1] == w[0] + 1), "contiguous ids");
    // The id order is the batch order, and each value sits on its entity.
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM entity e JOIN value_scalar v ON v.entity_id = e.id \
             WHERE v.version = 1 AND v.v_float = (e.id - (SELECT min(id) FROM entity)) * 0.5 \
               AND e.name = printf('e%05d', e.id - (SELECT min(id) FROM entity))"
        ),
        N as i64
    );

    let vals2: Vec<f64> = (0..N).map(|i| i as f64 + 0.25).collect();
    let r = commit(
        &db,
        ChangeSet {
            segments: vec![seg("p", "Base", scalar_names_batch(&names, &vals2))],
            ..ChangeSet::default()
        },
        "t",
        "replace",
        WriteOptions::default(),
    )
    .expect("replace");
    assert_eq!((r.values_written, r.rows_written, r.rows_closed), (N, N, N));
    assert!(r.warnings.is_empty());
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM value_scalar WHERE valid_to_commit IS NULL AND version = 2"
        ),
        N as i64
    );
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM value_scalar WHERE valid_to_commit IS NOT NULL \
               AND version = 1 AND content_retained"
        ),
        N as i64
    );
    assert_audits_clean(&db);
}

/// 30 segments × 1 entity in one commit: one set-based scalar write across
/// segments; the report counts every value once and the audits stay empty.
#[test]
fn scalar_batch_across_thirty_segments() {
    let (_d, db) = fresh_db();
    let segs = |v: f64| -> Vec<Segment> {
        (0..30)
            .map(|i| {
                seg(
                    &format!("p{i:02}"),
                    "Base",
                    scalar_batch("n1", v + i as f64),
                )
            })
            .collect()
    };
    let r = commit(
        &db,
        ChangeSet {
            segments: segs(0.0),
            ..ChangeSet::default()
        },
        "t",
        "a",
        WriteOptions::default(),
    )
    .expect("first");
    assert_eq!(
        (r.values_written, r.rows_written, r.rows_closed),
        (30, 30, 0)
    );
    assert_eq!(r.tiers, vec![Tier::Scalar]);
    let r = commit(
        &db,
        ChangeSet {
            segments: segs(100.0),
            ..ChangeSet::default()
        },
        "t",
        "b",
        WriteOptions::default(),
    )
    .expect("second");
    assert_eq!(
        (r.values_written, r.rows_written, r.rows_closed),
        (30, 30, 30)
    );
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM value_scalar WHERE valid_to_commit IS NULL \
               AND version = 2 AND v_float >= 100"
        ),
        30
    );
    assert_audits_clean(&db);
}

/// A damaged key live in BOTH scalar and long (planted by direct SQL): a
/// scalar write follows the per-key precedence (scalar first), so it closes
/// the scalar row and leaves the long row alone, as `live_tier` did.
#[test]
fn scalar_write_on_a_doubly_live_key_closes_the_scalar_row() {
    let (_d, db) = fresh_db();
    let k = key(1);
    write(&db, k, &long_value(3, 1));
    {
        let conn = Connection::open(&db).unwrap();
        conn.execute(
            "INSERT INTO value_scalar (entity_id, parameter_definition_id, alternative_id, \
               valid_from_commit, version, value_kind, v_float) \
             VALUES (1, 1, 1, (SELECT max(id) FROM \"commit\"), 1, 'float', 7.0)",
            [],
        )
        .unwrap();
        conn.close().unwrap();
    }
    let s = CanonicalValue {
        tier: Tier::Scalar,
        value_kind: ValueKind::Float,
        axes: vec![],
        shape: ShapedData::Scalar(ScalarValue::Float(8.0)),
    };
    let o = with_write_txn(&db, "t", "w", |conn, c| {
        write_value(
            conn,
            c,
            k,
            &s,
            &mut AxisCache::new(),
            &WriteOptions::default(),
            None,
        )
    })
    .expect("write");
    assert_eq!((o.version, o.rows_closed), (2, 1));
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM value_long WHERE valid_to_commit IS NULL"
        ),
        3,
        "the long row stays live"
    );
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM value_scalar WHERE valid_to_commit IS NULL AND v_float = 8.0"
        ),
        1
    );
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM value_scalar WHERE valid_to_commit IS NOT NULL AND v_float = 7.0"
        ),
        1
    );
}

/// Erasure removes rows with no close-out edge; a rewrite of the erased
/// alternative's scalars starts from what remains (nothing): version 1,
/// audits empty.
#[test]
fn scalars_rewritten_after_erasure_restart_at_version_one() {
    use nodal_db_core::erasure::{erase_alternative, EraseOpts};
    let (_d, db) = fresh_db();
    let names: Vec<String> = (0..5).map(|i| format!("r{i}")).collect();
    for (msg, v) in [("v1", 1.0), ("v2", 2.0)] {
        commit(
            &db,
            ChangeSet {
                segments: vec![seg("p", "run1", scalar_names_batch(&names, &[v; 5]))],
                ..ChangeSet::default()
            },
            "t",
            msg,
            WriteOptions::default(),
        )
        .expect("write");
    }
    let rep = erase_alternative(
        &db,
        &ObjectDeleteKey {
            kind: ObjectKind::Alternative,
            class: None,
            target: ObjectRef::Name("run1".into()),
        },
        &EraseOpts::default(),
        "t",
    )
    .expect("erase");
    assert!(rep.erased);
    assert_eq!(q_i64(&db, "SELECT count(*) FROM value_scalar"), 0);
    commit(
        &db,
        ChangeSet {
            segments: vec![seg("p", "run1", scalar_names_batch(&names, &[3.0; 5]))],
            ..ChangeSet::default()
        },
        "t",
        "rewrite",
        WriteOptions::default(),
    )
    .expect("rewrite");
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM value_scalar WHERE version = 1 AND valid_to_commit IS NULL"
        ),
        5
    );
    assert_audits_clean(&db);
}

/// Entities resolved by an earlier segment of the same commit (the
/// per-commit entity cache): a name auto-created by segment 1 is reused by
/// later segments, under any spelling DuckDB folds to it, and two such
/// spellings inside one later segment are still rejected as the Api error.
#[test]
fn entities_resolved_by_earlier_segments_of_a_commit_are_reused() {
    let (_d, db) = fresh_db();
    let r = commit(
        &db,
        ChangeSet {
            segments: vec![
                seg("p1", "Base", scalar_batch("Äx", 1.0)),
                seg("p2", "Base", scalar_batch("Äx", 2.0)),
                seg("p3", "Base", scalar_batch("äx", 3.0)),
            ],
            ..ChangeSet::default()
        },
        "t",
        "m",
        WriteOptions::default(),
    )
    .expect("write");
    let minted = r
        .warnings
        .iter()
        .filter(|w| w.object_type == "entity" && w.kind == WarningKind::AutoCreated)
        .count();
    assert_eq!(minted, 1, "one entity, reused by segments 2 and 3");
    // Segment 3 spells it differently: reported as a folded reference.
    assert!(r.warnings.iter().any(|w| w.object_type == "entity"
        && matches!(&w.kind, WarningKind::NameFolded { written, stored, .. }
            if written == "äx" && stored == "Äx")));
    assert_eq!(
        q_i64(&db, "SELECT count(DISTINCT entity_id) FROM value_scalar"),
        1
    );
    assert_eq!(
        q_i64(&db, "SELECT count(*) FROM value_scalar WHERE version = 1"),
        3
    );
    let err = commit(
        &db,
        ChangeSet {
            segments: vec![
                seg("p1", "Base", scalar_batch("Äx", 4.0)),
                seg(
                    "p2",
                    "Base",
                    scalar_names_batch(&["Äx".to_string(), "äx".to_string()], &[5.0, 6.0]),
                ),
            ],
            ..ChangeSet::default()
        },
        "t",
        "m",
        WriteOptions::default(),
    )
    .expect_err("an alias pair in one segment is ambiguous");
    assert_eq!(
        err.to_string(),
        "segment 2 (node:p2): entity names \"Äx\" and \"äx\" resolve to the same entity \
         (name resolution is case-insensitive); use one spelling per batch"
    );
    assert_audits_clean(&db);
}

/// Two alternative spellings that DuckDB's `lower()` folds together (final
/// sigma is an ordinary letter: `"ΑΣ"` and `"ασ"` are one name). Rust's
/// `to_lowercase` once kept them apart, so only the resolved-id target
/// check caught them; the up-front duplicate-target check now uses the same
/// fold as the database (engine rule 8) and refuses them before any DB
/// work. Segment 1 writes a scalar for a NEW entity (minted, so the
/// deferred write skips its probes), segment 2 an array to the same key:
/// landing both would leave the key live in two tiers. Rejected as an Api
/// error, with nothing written; the id check stays as the second line.
#[test]
fn segments_resolving_to_one_target_are_rejected() {
    use nodal_db_core::template::ir::{DimSpec, TypeDecl};
    use nodal_db_core::types::StructuralChange;
    let (_d, db) = fresh_db();
    commit(
        &db,
        ChangeSet {
            segments: vec![seg("seed", "Base", scalar_batch("s", 1.0))],
            ..ChangeSet::default()
        },
        "t",
        "seed",
        WriteOptions::default(),
    )
    .expect("seed");
    let mixed = StructuralChange::CreateParameter {
        class: "node".into(),
        name: "mixed".into(),
        types: vec![
            TypeDecl {
                kind: "float".into(),
                dims: None,
            },
            TypeDecl {
                kind: "indexed".into(),
                dims: Some(vec![DimSpec {
                    name: "t".into(),
                    kind: "integer".into(),
                }]),
            },
        ],
        value_list: None,
        description: None,
    };
    let indexed = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("entity", DataType::Utf8, false),
            Field::new("t", DataType::Int64, false),
            Field::new("value", DataType::Float64, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["z", "z"])) as ArrayRef,
            Arc::new(Int64Array::from(vec![0, 1])) as ArrayRef,
            Arc::new(Float64Array::from(vec![1.0, 2.0])) as ArrayRef,
        ],
    )
    .unwrap();
    let before = (
        q_i64(&db, "SELECT count(*) FROM \"commit\""),
        q_i64(&db, "SELECT count(*) FROM value_scalar"),
    );
    let err = commit(
        &db,
        ChangeSet {
            segments: vec![
                seg("mixed", "ΑΣ", scalar_batch("z", 1.0)),
                seg("mixed", "ασ", indexed),
            ],
            structural: vec![mixed],
            ..ChangeSet::default()
        },
        "t",
        "m",
        WriteOptions::default(),
    )
    .expect_err("one target written twice in a commit");
    assert!(matches!(err, DbError::Api(_)), "{err:?}");
    assert!(
        err.to_string()
            .starts_with("duplicate target node:mixed (alternative \"ασ\") across segments"),
        "{err}"
    );
    assert_eq!(
        (
            q_i64(&db, "SELECT count(*) FROM \"commit\""),
            q_i64(&db, "SELECT count(*) FROM value_scalar"),
        ),
        before
    );
    assert_eq!(q_i64(&db, "SELECT count(*) FROM value_array"), 0);
    assert_audits_clean(&db);
}

// ---------------------------------------------------------------------------
// Set-based long, array and delete writes (set_based_long_and_delete_PLAN
// §5.2)
// ---------------------------------------------------------------------------

fn float_series_batch(entity: &str, coords: &[i64], vals: &[f64]) -> RecordBatch {
    let n = coords.len();
    let schema = Arc::new(Schema::new(vec![
        Field::new("entity", DataType::Utf8, false),
        Field::new("t", DataType::Int64, false),
        Field::new("value", DataType::Float64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![entity; n])) as ArrayRef,
            Arc::new(Int64Array::from(coords.to_vec())) as ArrayRef,
            Arc::new(Float64Array::from(vals.to_vec())) as ArrayRef,
        ],
    )
    .unwrap()
}

fn delete_key(parameter: &str, entity: &str) -> nodal_db_core::api::DeleteKey {
    nodal_db_core::api::DeleteKey {
        class: "node".into(),
        parameter: parameter.into(),
        alternative: "Base".into(),
        entity: entity.into(),
    }
}

/// One delete commit of 16 385 keys crosses the 16 384-key delete round by
/// one (one set lookup of all the names, two close-out rounds); an unknown
/// entity among them is reported at its index.
#[test]
fn delete_batch_one_key_past_the_round() {
    const N: usize = 16_385;
    let (_d, db) = fresh_db();
    let names: Vec<String> = (0..N).map(|i| format!("e{i:05}")).collect();
    let vals: Vec<f64> = (0..N).map(|i| i as f64).collect();
    commit(
        &db,
        ChangeSet {
            segments: vec![seg("p", "Base", scalar_names_batch(&names, &vals))],
            ..ChangeSet::default()
        },
        "t",
        "fresh",
        WriteOptions::default(),
    )
    .expect("write");
    let mut keys: Vec<_> = names.iter().map(|n| delete_key("p", n)).collect();
    keys.insert(7, delete_key("p", "nobody"));
    let r = commit(
        &db,
        ChangeSet {
            deletes: keys,
            ..ChangeSet::default()
        },
        "t",
        "delete",
        WriteOptions::default(),
    )
    .expect("delete");
    assert_eq!((r.values_written, r.rows_closed), (N, N));
    assert_eq!(r.warnings.len(), 1);
    assert_eq!(
        format!("{:?}", r.warnings[0].kind),
        "UnknownReferent { key_index: 7, level: \"entity\" }"
    );
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM value_scalar WHERE valid_to_commit IS NULL"
        ),
        0
    );
    assert_audits_clean(&db);
}

/// An int long batch of `cells` cells (t = 0..cells) per entity.
fn long_names_batch(names: &[String], cells: i64, seed: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("entity", DataType::Utf8, false),
        Field::new("t", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let ent: Vec<&str> = names
        .iter()
        .flat_map(|n| std::iter::repeat_n(n.as_str(), cells as usize))
        .collect();
    let t: Vec<i64> = names.iter().flat_map(|_| 0..cells).collect();
    let v: Vec<i64> = (0..ent.len() as i64).map(|i| seed + i).collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(ent)) as ArrayRef,
            Arc::new(Int64Array::from(t)) as ArrayRef,
            Arc::new(Int64Array::from(v)) as ArrayRef,
        ],
    )
    .unwrap()
}

/// Current `value_long` rows whose physical order is not (entity,
/// position) order, as text (at most 5): empty when every key's cells
/// landed in canonical order and the keys in batch order (entity ids are
/// minted in batch order).
fn long_order_violations(db: &Path) -> Vec<String> {
    let conn = Connection::open(db).unwrap();
    let v = conn
        .prepare(
            "SELECT CAST((rowid, entity_id, i1_pos, pe, pp) AS VARCHAR) FROM (                SELECT rowid, entity_id, i1_pos, lag(entity_id) OVER w AS pe,                       lag(i1_pos) OVER w AS pp                FROM value_long WHERE valid_to_commit IS NULL WINDOW w AS (ORDER BY rowid))              WHERE pe IS NOT NULL AND (entity_id, i1_pos) <= (pe, pp) LIMIT 5",
        )
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    conn.close().unwrap();
    v
}

/// One commit of 683 keys x 24 cells (16 392 cells, one past a long round:
/// two rounds of the set-based long write), then a replace of all of them,
/// and a commit mixing small keys with one 20 000-cell value (a round of
/// its own, inserted in two chunks): every cell lands once, at the right
/// version, in canonical physical order, and the replace closes every cell.
#[test]
fn long_batch_across_rounds_writes_and_replaces() {
    let (_d, db) = fresh_db();
    let names: Vec<String> = (0..683).map(|i| format!("e{i:03}")).collect();
    let commit = |segs: Vec<Segment>| {
        commit(
            &db,
            ChangeSet {
                segments: segs,
                ..ChangeSet::default()
            },
            "t",
            "w",
            WriteOptions::default(),
        )
        .expect("write")
    };
    let r = commit(vec![seg("p", "Base", long_names_batch(&names, 24, 0))]);
    assert_eq!((r.values_written, r.rows_written), (683, 16_392));
    assert_eq!((r.axes_created, r.axes_reused), (1, 682));
    let r = commit(vec![seg("p", "Base", long_names_batch(&names, 24, 7))]);
    assert_eq!((r.rows_written, r.rows_closed), (16_392, 16_392));
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM value_long WHERE valid_to_commit IS NULL AND version = 2"
        ),
        16_392
    );
    assert_eq!(long_order_violations(&db), Vec::<String>::new());

    let small: Vec<String> = (0..3).map(|i| format!("s{i}")).collect();
    let r = commit(vec![
        seg("q", "Base", long_names_batch(&small[..2], 5, 0)),
        seg(
            "big",
            "Base",
            long_names_batch(&["big".to_string()], 20_000, 0),
        ),
        seg("q2", "Base", long_names_batch(&small[2..], 5, 0)),
    ]);
    assert_eq!((r.values_written, r.rows_written), (4, 20_015));
    assert_eq!(long_order_violations(&db), Vec::<String>::new());
    assert_audits_clean(&db);
}

/// Erasure removes rows with no close-out edge; a rewrite of the erased
/// alternative's long and array keys starts from what remains (nothing):
/// every cell and array at version 1, audits empty.
#[test]
fn long_and_array_rewritten_after_erasure_restart_at_version_one() {
    use nodal_db_core::erasure::{erase_alternative, EraseOpts};
    let (_d, db) = fresh_db();
    let names: Vec<String> = (0..4).map(|i| format!("r{i}")).collect();
    let write = |msg: &str, seed: i64| {
        let floats: Vec<f64> = (0..8).map(|i| (seed + i) as f64).collect();
        let arr = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("entity", DataType::Utf8, false),
                Field::new("t", DataType::Int64, false),
                Field::new("value", DataType::Float64, false),
            ])),
            vec![
                Arc::new(StringArray::from(
                    names
                        .iter()
                        .flat_map(|n| [n.as_str(); 2])
                        .collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(Int64Array::from(vec![0, 1, 0, 1, 0, 1, 0, 1])) as ArrayRef,
                Arc::new(Float64Array::from(floats)) as ArrayRef,
            ],
        )
        .unwrap();
        commit(
            &db,
            ChangeSet {
                segments: vec![
                    seg("l", "run1", long_names_batch(&names, 3, seed)),
                    seg("a", "run1", arr),
                ],
                ..ChangeSet::default()
            },
            "t",
            msg,
            WriteOptions::default(),
        )
        .expect("write");
    };
    write("v1", 0);
    write("v2", 10);
    let rep = erase_alternative(
        &db,
        &ObjectDeleteKey {
            kind: ObjectKind::Alternative,
            class: None,
            target: ObjectRef::Name("run1".into()),
        },
        &EraseOpts::default(),
        "t",
    )
    .expect("erase");
    assert!(rep.erased);
    assert_eq!(q_i64(&db, "SELECT count(*) FROM value_long"), 0);
    write("rewrite", 20);
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM value_long WHERE version = 1 AND valid_to_commit IS NULL"
        ),
        12
    );
    assert_eq!(
        q_i64(&db, "SELECT count(*) FROM value_array WHERE version = 1"),
        4
    );
    assert_audits_clean(&db);
}

/// One commit of 31 dense 8 760-element float arrays (271 560 payload
/// elements, past the 262 144-element array round: a mid-segment flush and
/// a round split), then a replace of all of them: one row per key at the
/// right version, every pre-image in `_hist`, `array_id`s minted in batch
/// order, audits empty.
#[test]
fn array_batch_across_the_element_threshold_writes_and_replaces() {
    const N: usize = 31;
    const LEN: i64 = 8760;
    let (_d, db) = fresh_db();
    let names: Vec<String> = (0..N).map(|i| format!("a{i:02}")).collect();
    let batch = |seed: f64| {
        let ent: Vec<&str> = names
            .iter()
            .flat_map(|n| std::iter::repeat_n(n.as_str(), LEN as usize))
            .collect();
        let t: Vec<i64> = names.iter().flat_map(|_| 0..LEN).collect();
        let v: Vec<f64> = (0..ent.len()).map(|i| seed + i as f64 * 0.5).collect();
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("entity", DataType::Utf8, false),
                Field::new("t", DataType::Int64, false),
                Field::new("value", DataType::Float64, false),
            ])),
            vec![
                Arc::new(StringArray::from(ent)) as ArrayRef,
                Arc::new(Int64Array::from(t)) as ArrayRef,
                Arc::new(Float64Array::from(v)) as ArrayRef,
            ],
        )
        .unwrap()
    };
    for (msg, seed) in [("write", 0.0), ("replace", 1.0)] {
        let r = commit(
            &db,
            ChangeSet {
                segments: vec![seg("p", "Base", batch(seed))],
                ..ChangeSet::default()
            },
            "t",
            msg,
            WriteOptions::default(),
        )
        .expect(msg);
        assert_eq!(r.values_written, N, "{msg}");
    }
    assert_eq!(
        q_i64(&db, "SELECT count(*) FROM value_array WHERE version = 2"),
        N as i64
    );
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM value_array_hist WHERE version = 1"
        ),
        N as i64
    );
    // array_id order follows entity (batch) order.
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM (SELECT entity_id, lag(entity_id) OVER (ORDER BY array_id) \
             AS pe FROM value_array) WHERE entity_id <= pe"
        ),
        0
    );
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM value_array WHERE values[1] <> (entity_id - 1) * 4380 + 1.0"
        ),
        0
    );
    assert_audits_clean(&db);
    // Both rounds' rows (the set form across the element threshold) carry
    // their payload's hash.
    assert_eq!(common::assert_array_hashes(&db), 2 * N);
}

/// A call that writes a key and deletes the same key is rejected up front
/// in every tier, as `DbError::Api`, with nothing written — whatever the
/// content (skip_unchanged_writes_PLAN D9, critique C1). Before D9 a
/// changed write died on the span CHECK (the delete closed the new row at
/// its own valid_from), while an unchanged write, which writes nothing,
/// would have let the delete succeed: the outcome must not depend on the
/// content, so the identical write is refused the same way.
#[test]
fn a_same_commit_write_and_delete_of_one_key_fails_in_every_tier() {
    let (_d, db) = fresh_db();
    let seed = vec![
        seg("s", "Base", scalar_batch("e", 1.0)),
        seg("l", "Base", long_batch("e", &[0, 1], &[1, 2])),
        seg("a", "Base", float_series_batch("e", &[0, 1], &[1.0, 2.0])),
    ];
    commit(
        &db,
        ChangeSet {
            segments: seed,
            ..ChangeSet::default()
        },
        "t",
        "seed",
        WriteOptions::default(),
    )
    .expect("seed");
    let cases: Vec<(&str, Segment)> = vec![
        // Changed values.
        ("s", seg("s", "Base", scalar_batch("e", 2.0))),
        ("l", seg("l", "Base", long_batch("e", &[0, 2], &[3, 4]))),
        (
            "a",
            seg("a", "Base", float_series_batch("e", &[0, 1], &[3.0, 4.0])),
        ),
        // Identical (unchanged) values: refused the same way.
        ("s", seg("s", "Base", scalar_batch("e", 1.0))),
        ("l", seg("l", "Base", long_batch("e", &[0, 1], &[1, 2]))),
        (
            "a",
            seg("a", "Base", float_series_batch("e", &[0, 1], &[1.0, 2.0])),
        ),
    ];
    for (parameter, s) in cases {
        let before = table_counts(&db);
        let head = head_commit(&db).unwrap();
        let err = commit(
            &db,
            ChangeSet {
                segments: vec![s],
                deletes: vec![delete_key(parameter, "e")],
                ..ChangeSet::default()
            },
            "t",
            "write+delete",
            WriteOptions::default(),
        )
        .expect_err("a write and a delete of one key in one commit");
        let DbError::WriteAndDeleteSameKey(details) = &err else {
            panic!("{parameter}: expected DbError::WriteAndDeleteSameKey, got {err:?}")
        };
        assert!(
            err.to_string().contains("written and deleted in one call"),
            "{parameter}: {err}"
        );
        assert!(
            details.resolved.is_none(),
            "{parameter}: the up-front name check carries no resolved ids: {err}"
        );
        assert_eq!(table_counts(&db), before, "{parameter}");
        assert_eq!(head_commit(&db).unwrap(), head, "{parameter}: no commit");
    }
    assert_audits_clean(&db);
}

/// D9 on a final-sigma spelling pair: `"ΑΣ"` and `"ασ"` are one entity
/// (the name fold is DuckDB's `lower()`). Rust's `to_lowercase` once kept
/// them apart, so only the in-transaction check on the resolved ids
/// (`apply_deletes`) refused the pair; the pure check now uses the same
/// fold and refuses it first, for a changed and for an identical write
/// alike, with nothing written. The id check stays as the second line.
#[test]
fn a_write_and_delete_resolving_to_one_key_are_refused() {
    let (_d, db) = fresh_db();
    commit(
        &db,
        ChangeSet {
            segments: vec![seg("s", "Base", scalar_batch("ΑΣ", 1.0))],
            ..ChangeSet::default()
        },
        "t",
        "seed",
        WriteOptions::default(),
    )
    .expect("seed");
    for v in [2.0, 1.0] {
        let before = table_counts(&db);
        let head = head_commit(&db).unwrap();
        let err = commit(
            &db,
            ChangeSet {
                segments: vec![seg("s", "Base", scalar_batch("ΑΣ", v))],
                deletes: vec![delete_key("s", "ασ")],
                ..ChangeSet::default()
            },
            "t",
            "write+delete",
            WriteOptions::default(),
        )
        .expect_err("a write and a delete resolving to one key");
        let DbError::WriteAndDeleteSameKey(details) = &err else {
            panic!("{v}: expected DbError::WriteAndDeleteSameKey, got {err:?}")
        };
        assert!(
            err.to_string().contains("written and deleted in one call"),
            "{v}: {err}"
        );
        assert!(
            details.resolved.is_none(),
            "{v}: the up-front name check (the same fold as the database) finds it: {err}"
        );
        assert_eq!(table_counts(&db), before, "{v}");
        assert_eq!(head_commit(&db).unwrap(), head, "{v}: no commit");
    }
    assert_audits_clean(&db);
}
