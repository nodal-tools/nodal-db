//! Cleared values (`ChangeSet::clears`, `api::clear_values`;
//! `specs/cleared_value_kind_PLAN.md`): a scalar-tier row with
//! `value_kind = 'cleared'` and no payload that states "this alternative has
//! no value". These tests drive the public write path and read the result
//! through the read surface: the stored row, scenario resolution (a cleared
//! winner masks the lower ranks; `resolved_value_rows` leaves it out), the
//! per-alternative reads and their `drop_cleared` option, history (tier
//! transitions both ways, versions, retention, skip-unchanged), the strict
//! referent rule, the same-call guards, purge, object delete, metadata, the
//! audits and the value encoding.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use duckdb::arrow::array::{Array, ArrayRef, Float64Array, Int64Array, StringArray};
use duckdb::arrow::datatypes::{DataType, Field, Schema};
use duckdb::arrow::record_batch::RecordBatch;
use duckdb::Connection;

use nodal_db_core::api::{
    clear_values, commit, delete_values, read_parameter, read_parameter_with, read_values,
    read_values_with, ChangeSet, ClearKey, DeleteKey, ReadOptions, Segment,
};
use nodal_db_core::encoding::{encode_value, ValueContent};
use nodal_db_core::error::DbError;
use nodal_db_core::schema_init::init_schema_with_default;
use nodal_db_core::types::{
    CoveredWrites, ObjectDeleteKey, ObjectDeleteOpts, ObjectKind, ObjectRef, PurgeRequest,
    PurgeScope, StructuralChange, ValueKey, WriteOptions, CLEARED_KIND,
};

// --- fixtures ----------------------------------------------------------------

fn fresh() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("cleared.duckdb");
    init_schema_with_default(&db, Some("base")).unwrap();
    (dir, db)
}

fn scalar_batch(entities: &[&str], vals: &[f64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("entity", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(entities.to_vec())) as ArrayRef,
            Arc::new(Float64Array::from(vals.to_vec())) as ArrayRef,
        ],
    )
    .unwrap()
}

/// Rank 1, integer index: float -> array tier, `as_int` -> long tier.
fn indexed_batch(entity: &str, coords: &[i64], vals: &[f64], as_int: bool) -> RecordBatch {
    let n = coords.len();
    let value: ArrayRef = if as_int {
        Arc::new(Int64Array::from(
            vals.iter().map(|v| *v as i64).collect::<Vec<_>>(),
        ))
    } else {
        Arc::new(Float64Array::from(vals.to_vec()))
    };
    let schema = Arc::new(Schema::new(vec![
        Field::new("entity", DataType::Utf8, false),
        Field::new("t", DataType::Int64, false),
        Field::new("value", value.data_type().clone(), false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![entity; n])) as ArrayRef,
            Arc::new(Int64Array::from(coords.to_vec())) as ArrayRef,
            value,
        ],
    )
    .unwrap()
}

fn seg(parameter: &str, alternative: &str, batch: RecordBatch) -> Segment {
    Segment {
        class: "unit".into(),
        parameter: parameter.into(),
        alternative: alternative.into(),
        batches: vec![batch],
        domains: vec![],
    }
}

fn key(parameter: &str, alternative: &str, entity: &str) -> ClearKey {
    ClearKey {
        class: "unit".into(),
        parameter: parameter.into(),
        alternative: alternative.into(),
        entity: entity.into(),
    }
}

fn o() -> WriteOptions {
    WriteOptions::default()
}

fn write(db: &Path, parameter: &str, alternative: &str, batch: RecordBatch) {
    commit(
        db,
        ChangeSet {
            segments: vec![seg(parameter, alternative, batch)],
            ..Default::default()
        },
        "t",
        "w",
        o(),
    )
    .unwrap();
}

fn clear(db: &Path, keys: Vec<ClearKey>) -> nodal_db_core::types::WriteReport {
    clear_values(db, keys, "t", "clear", o()).unwrap()
}

/// `base` (rank 1) < `alt2` (rank 2) < `alt3` (rank 3) in scenario `s`,
/// plus `s12` = [base, alt2].
fn scenarios(db: &Path) {
    let mut st = vec![];
    for a in ["alt2", "alt3"] {
        st.push(StructuralChange::CreateAlternative {
            name: a.into(),
            description: None,
        });
    }
    for (s, alts) in [
        ("s", vec!["base", "alt2", "alt3"]),
        ("s12", vec!["base", "alt2"]),
    ] {
        st.push(StructuralChange::CreateScenario {
            name: s.into(),
            description: None,
        });
        st.push(StructuralChange::SetScenarioAlternatives {
            scenario: s.into(),
            alternatives: alts.into_iter().map(String::from).collect(),
        });
    }
    commit(
        db,
        ChangeSet {
            structural: st,
            ..Default::default()
        },
        "t",
        "scenarios",
        o(),
    )
    .unwrap();
}

fn q_i64(db: &Path, sql: &str) -> i64 {
    let c = Connection::open(db).unwrap();
    let n = c.query_row(sql, [], |r| r.get(0)).unwrap();
    c.close().unwrap();
    n
}

fn q_strings(db: &Path, sql: &str) -> Vec<String> {
    let c = Connection::open(db).unwrap();
    let v = c
        .prepare(sql)
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    c.close().unwrap();
    v
}

fn audits_clean(db: &Path) {
    for a in [
        "audit_history_tiling",
        "audit_cross_tier_duplicate",
        "audit_type_conformance",
        "audit_value_list_membership",
        "audit_dangling_ref",
    ] {
        assert_eq!(q_i64(db, &format!("SELECT count(*) FROM {a}")), 0, "{a}");
    }
}

/// `(alternative, value_kind)` of the current rows of one parameter, sorted.
fn kinds(batch: &RecordBatch) -> Vec<(String, String)> {
    let col = |name: &str| {
        batch
            .column(batch.schema().index_of(name).unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .clone()
    };
    let (a, k) = (col("alternative"), col("value_kind"));
    let mut v: Vec<(String, String)> = (0..batch.num_rows())
        .map(|i| (a.value(i).to_string(), k.value(i).to_string()))
        .collect();
    v.sort();
    v.dedup();
    v
}

// --- the stored row and the reads ---------------------------------------------

#[test]
fn a_clear_stores_one_payload_free_scalar_row() {
    let (_d, db) = fresh();
    write(&db, "cap", "base", scalar_batch(&["u1"], &[5.0]));
    let r = clear(&db, vec![key("cap", "base", "u1")]);
    assert!(r.commit_id > 0);
    assert_eq!((r.values_written, r.values_cleared), (1, 1));
    assert_eq!(r.values_unchanged, 0);
    let row = q_strings(
        &db,
        "SELECT value_kind || '|' || coalesce(v_float::VARCHAR, 'null') || '|' || \
                coalesce(parameter_type_id::VARCHAR, 'null') || '|' || version \
         FROM value_scalar WHERE valid_to_commit IS NULL",
    );
    assert_eq!(row, vec![format!("{CLEARED_KIND}|null|null|2")]);
    // the superseded 5.0 is closed and kept (retention default)
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM value_scalar WHERE valid_to_commit IS NOT NULL \
             AND v_float = 5.0 AND content_retained"
        ),
        1
    );
    audits_clean(&db);
}

#[test]
fn reads_show_cleared_rows_and_drop_them_on_request() {
    let (_d, db) = fresh();
    scenarios(&db);
    write(&db, "cap", "base", scalar_batch(&["u1"], &[5.0]));
    write(&db, "cap", "alt2", scalar_batch(&["u2"], &[6.0]));
    clear(&db, vec![key("cap", "alt2", "u1")]);
    // read_parameter: one alternative; shown by default, dropped on request
    let b = read_parameter(&db, "unit", "cap", "alt2").unwrap();
    assert_eq!(
        kinds(&b),
        vec![
            ("alt2".into(), "cleared".into()),
            ("alt2".into(), "float".into())
        ]
    );
    let drop = ReadOptions { drop_cleared: true };
    let b = read_parameter_with(&db, "unit", "cap", "alt2", drop).unwrap();
    assert_eq!(kinds(&b), vec![("alt2".into(), "float".into())]);
    // read_values: every alternative of u1
    let b = read_values(&db, "unit", "cap", &["u1"], None).unwrap();
    assert_eq!(
        kinds(&b),
        vec![
            ("alt2".into(), "cleared".into()),
            ("base".into(), "float".into())
        ]
    );
    let b = read_values_with(&db, "unit", "cap", &["u1"], None, drop).unwrap();
    assert_eq!(kinds(&b), vec![("base".into(), "float".into())]);
    // the cleared row has every value and index column NULL
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM value_rows WHERE value_kind = 'cleared' \
             AND v_float IS NULL AND v_str IS NULL AND idx1_text IS NULL \
             AND idx1_ordinal IS NULL"
        ),
        1
    );
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM read_parameter_scalar('unit', 'cap', drop_cleared := TRUE)"
        ),
        2
    );
}

// --- resolution ----------------------------------------------------------------

#[test]
fn a_cleared_winner_masks_lower_ranks_and_leaves_resolved_rows_empty() {
    let (_d, db) = fresh();
    scenarios(&db);
    write(&db, "cap", "base", scalar_batch(&["u1", "u2"], &[5.0, 7.0]));
    clear(&db, vec![key("cap", "alt2", "u1")]);
    // s and s12: alt2 wins for u1 with a clear; u2 keeps base
    for s in ["s", "s12"] {
        let rows = q_strings(
            &db,
            &format!(
                "SELECT entity || ':' || coalesce(v_float::VARCHAR, '-') \
                 FROM resolved_value_rows('{s}') ORDER BY entity"
            ),
        );
        assert_eq!(rows, vec!["u2:7.0".to_string()], "{s}");
        assert_eq!(
            q_i64(
                &db,
                &format!(
                    "SELECT count(*) FROM scenario_value_resolved r \
                     JOIN scenario sc ON sc.id = r.scenario_id AND sc.name = '{s}' \
                     WHERE r.cleared"
                )
            ),
            1,
            "{s}"
        );
    }
    // a value in a higher alternative wins over the clear again
    write(&db, "cap", "alt3", scalar_batch(&["u1"], &[9.0]));
    let rows = q_strings(
        &db,
        "SELECT entity || ':' || v_float FROM resolved_value_rows('s') ORDER BY entity",
    );
    assert_eq!(rows, vec!["u1:9.0".to_string(), "u2:7.0".to_string()]);
    // the conflict view keeps n_candidates in place and appends `cleared`
    let cols = q_strings(
        &db,
        "SELECT column_name FROM (DESCRIBE SELECT * FROM scenario_value_conflict)",
    );
    assert_eq!(&cols[cols.len() - 2..], ["n_candidates", "cleared"]);
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM scenario_value_conflict WHERE cleared AND n_candidates = 3"
        ),
        1
    );
}

#[test]
fn a_required_parameter_with_a_cleared_winner_is_missing_unless_defaulted() {
    let (_d, db) = fresh();
    scenarios(&db);
    write(&db, "cap", "base", scalar_batch(&["u1"], &[5.0]));
    clear(&db, vec![key("cap", "alt2", "u1")]);
    let c = Connection::open(&db).unwrap();
    c.execute_batch("UPDATE parameter_definition SET required = TRUE WHERE name = 'cap'")
        .unwrap();
    c.close().unwrap();
    // s and s12 resolve to the clear: missing in both
    assert_eq!(
        q_i64(&db, "SELECT count(*) FROM audit_missing_required_value"),
        2
    );
    // a declared default satisfies `required` (for a consumer applying it)
    let c = Connection::open(&db).unwrap();
    c.execute_batch(
        "INSERT INTO definition_value_scalar (parameter_definition_id, slot, \
           valid_from_commit, version, value_kind, v_float) \
         SELECT id, 'default_value', (SELECT max(id) FROM commit), 1, 'float', 1.5 \
         FROM parameter_definition WHERE name = 'cap'",
    )
    .unwrap();
    c.close().unwrap();
    assert_eq!(
        q_i64(&db, "SELECT count(*) FROM audit_missing_required_value"),
        0
    );
    // the default is listed by name, and never substituted by resolution
    assert_eq!(
        q_strings(
            &db,
            "SELECT entity_class || '.' || parameter || '=' || v_float FROM parameter_default_rows"
        ),
        vec!["unit.cap=1.5".to_string()]
    );
    let b = nodal_db_core::api::parameter_defaults(&db, Some("UNIT")).unwrap();
    assert_eq!(b.num_rows(), 1);
    let b = nodal_db_core::api::parameter_defaults(&db, Some("other")).unwrap();
    assert_eq!(b.num_rows(), 0);
    assert_eq!(
        q_i64(&db, "SELECT count(*) FROM resolved_value_rows('s')"),
        0
    );
}

// --- history ----------------------------------------------------------------------

#[test]
fn clears_transition_from_and_to_every_tier() {
    for (label, as_int) in [("array", false), ("long", true)] {
        let (_d, db) = fresh();
        write(
            &db,
            "profile",
            "base",
            indexed_batch("u1", &[1, 2, 3], &[1.0, 2.0, 3.0], as_int),
        );
        let r = clear(&db, vec![key("profile", "base", "u1")]);
        assert_eq!(r.values_cleared, 1, "{label}");
        assert_eq!(
            q_i64(&db, "SELECT count(*) FROM value_keys"),
            1,
            "{label}: one current key"
        );
        assert_eq!(
            q_strings(&db, "SELECT tier FROM value_keys WHERE cleared"),
            vec!["scalar".to_string()],
            "{label}"
        );
        audits_clean(&db);
        // the indexed value comes back over the clear
        write(
            &db,
            "profile",
            "base",
            indexed_batch("u1", &[1, 2], &[4.0, 5.0], as_int),
        );
        assert_eq!(
            q_strings(&db, "SELECT tier FROM value_keys"),
            vec![label.to_string()]
        );
        assert_eq!(
            q_i64(
                &db,
                "SELECT count(*) FROM value_scalar WHERE value_kind = 'cleared' \
                 AND valid_to_commit IS NOT NULL"
            ),
            1,
            "{label}: the clear is history"
        );
        // the timeline shows the cleared version
        assert_eq!(
            q_i64(&db, "SELECT count(*) FROM value_timeline WHERE cleared"),
            1,
            "{label}"
        );
        audits_clean(&db);
    }
}

#[test]
fn a_repeated_clear_is_unchanged_and_makes_no_commit() {
    let (_d, db) = fresh();
    write(&db, "cap", "base", scalar_batch(&["u1"], &[5.0]));
    let first = clear(&db, vec![key("cap", "base", "u1")]);
    let r = clear(&db, vec![key("cap", "base", "u1")]);
    assert_eq!(r.commit_id, 0, "nothing changed: no commit");
    assert_eq!(
        (r.values_written, r.values_unchanged, r.values_cleared),
        (0, 1, 0)
    );
    assert_eq!(
        nodal_db_core::api::head_commit(&db).unwrap(),
        first.commit_id
    );
}

#[test]
fn a_clear_with_nothing_below_is_a_real_write() {
    // S3: the alternative has no value of its own; the clear is kept (what
    // it masks depends on the scenarios, which may change).
    let (_d, db) = fresh();
    scenarios(&db);
    write(&db, "cap", "base", scalar_batch(&["u1"], &[5.0]));
    let r = clear(&db, vec![key("cap", "alt2", "u1")]);
    assert!(r.commit_id > 0);
    assert_eq!(r.values_cleared, 1);
    assert_eq!(
        q_i64(
            &db,
            "SELECT version FROM value_scalar WHERE value_kind = 'cleared'"
        ),
        1
    );
}

#[test]
fn retention_off_stubs_the_superseded_value() {
    let (_d, db) = fresh();
    write(&db, "cap", "base", scalar_batch(&["u1"], &[5.0]));
    let opts = WriteOptions {
        retain_content: Some(false),
        ..Default::default()
    };
    clear_values(&db, vec![key("cap", "base", "u1")], "t", "c", opts).unwrap();
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM value_scalar WHERE valid_to_commit IS NOT NULL \
             AND NOT content_retained AND v_float IS NULL"
        ),
        1
    );
    // a value over the clear, retention off: the closed clear stub keeps its kind
    commit(
        &db,
        ChangeSet {
            segments: vec![seg("cap", "base", scalar_batch(&["u1"], &[6.0]))],
            ..Default::default()
        },
        "t",
        "w",
        opts,
    )
    .unwrap();
    assert_eq!(
        q_i64(&db, "SELECT count(*) FROM value_timeline WHERE cleared"),
        1
    );
    audits_clean(&db);
}

#[test]
fn deleting_a_clear_lets_lower_ranks_through_again() {
    let (_d, db) = fresh();
    scenarios(&db);
    write(&db, "cap", "base", scalar_batch(&["u1"], &[5.0]));
    clear(&db, vec![key("cap", "alt2", "u1")]);
    assert_eq!(
        q_i64(&db, "SELECT count(*) FROM resolved_value_rows('s')"),
        0
    );
    let r = delete_values(
        &db,
        vec![DeleteKey {
            class: "unit".into(),
            parameter: "cap".into(),
            alternative: "alt2".into(),
            entity: "u1".into(),
        }],
        "t",
        "d",
        o(),
    )
    .unwrap();
    assert_eq!(r.values_written, 1);
    assert_eq!(
        q_i64(&db, "SELECT count(*) FROM resolved_value_rows('s')"),
        1
    );
    audits_clean(&db);
}

// --- referents and guards ------------------------------------------------------------

#[test]
fn every_referent_of_a_clear_must_exist() {
    let (_d, db) = fresh();
    write(&db, "cap", "base", scalar_batch(&["u1"], &[5.0]));
    let head = nodal_db_core::api::head_commit(&db).unwrap();
    for (k, level) in [
        (
            ClearKey {
                class: "nope".into(),
                ..key("cap", "base", "u1")
            },
            "class",
        ),
        (key("nope", "base", "u1"), "parameter"),
        (key("cap", "nope", "u1"), "alternative"),
        (key("cap", "base", "nope"), "entity"),
    ] {
        let e = clear_values(&db, vec![key("cap", "base", "u1"), k], "t", "c", o()).unwrap_err();
        match e {
            DbError::ClearUnknownReferent(d) => {
                assert_eq!((d.key_index, d.level.as_str()), (1, level));
                assert_eq!(d.name, "nope");
            }
            other => panic!("{level}: {other:?}"),
        }
    }
    assert_eq!(nodal_db_core::api::head_commit(&db).unwrap(), head);
    // an alternative the same call creates counts (and the names fold)
    let r = commit(
        &db,
        ChangeSet {
            structural: vec![StructuralChange::CreateAlternative {
                name: "fresh".into(),
                description: None,
            }],
            clears: vec![ClearKey {
                class: "UNIT".into(),
                ..key("CAP", "Fresh", "U1")
            }],
            ..Default::default()
        },
        "t",
        "c",
        o(),
    )
    .unwrap();
    assert_eq!(r.values_cleared, 1);
}

#[test]
fn a_clear_conflicting_with_a_write_or_delete_of_the_call_is_refused() {
    let (_d, db) = fresh();
    write(&db, "cap", "base", scalar_batch(&["u1", "u2"], &[5.0, 6.0]));
    let head = nodal_db_core::api::head_commit(&db).unwrap();
    for policy in [CoveredWrites::Refuse, CoveredWrites::DeleteWins] {
        let opts = WriteOptions {
            covered_writes: policy,
            ..Default::default()
        };
        // write + clear of one key
        let e = commit(
            &db,
            ChangeSet {
                segments: vec![seg("cap", "base", scalar_batch(&["u1"], &[1.0]))],
                clears: vec![key("cap", "base", "U1")],
                ..Default::default()
            },
            "t",
            "c",
            opts,
        )
        .unwrap_err();
        assert!(e.to_string().contains("written and cleared"), "{e}");
        match &e {
            DbError::ClearConflict(d) => {
                assert_eq!(
                    (d.key_index, d.with.as_str(), d.other_index),
                    (0, "segments", Some(0))
                );
                assert_eq!(d.entity, "U1");
            }
            other => panic!("{other:?}"),
        }
        // delete + clear of one key
        let e = commit(
            &db,
            ChangeSet {
                deletes: vec![DeleteKey {
                    class: "unit".into(),
                    parameter: "cap".into(),
                    alternative: "base".into(),
                    entity: "u2".into(),
                }],
                clears: vec![key("cap", "base", "u2")],
                ..Default::default()
            },
            "t",
            "c",
            opts,
        )
        .unwrap_err();
        assert!(e.to_string().contains("cleared and deleted"), "{e}");
        match &e {
            DbError::ClearConflict(d) => {
                assert_eq!(
                    (d.key_index, d.with.as_str(), d.other_index),
                    (0, "deletes", Some(0))
                );
            }
            other => panic!("{other:?}"),
        }
        // an object delete covering a clear
        let e = commit(
            &db,
            ChangeSet {
                object_deletes: vec![(
                    ObjectDeleteKey {
                        kind: ObjectKind::Entity,
                        class: Some("unit".into()),
                        target: ObjectRef::Name("u2".into()),
                    },
                    ObjectDeleteOpts::default(),
                )],
                clears: vec![key("cap", "base", "u2")],
                ..Default::default()
            },
            "t",
            "c",
            opts,
        )
        .unwrap_err();
        match policy {
            // Refuse: the covered clear refuses the call
            CoveredWrites::Refuse => assert!(
                matches!(&e, DbError::CoveredWrite(d)
                    if d.message.contains("covers clear key 0")
                        && d.message.contains("also clears")),
                "{e:?}"
            ),
            // DeleteWins: the clear would be dropped, but the RESTRICT
            // delete (u2 has values) does not take effect: refused
            CoveredWrites::DeleteWins => assert!(
                matches!(&e, DbError::Api(m) if m.contains("did not take effect")
                    && m.contains("clear key 0")),
                "{e:?}"
            ),
        }
    }
    // the same key twice
    let e = clear_values(
        &db,
        vec![key("cap", "base", "u1"), key("CAP", "base", "u1")],
        "t",
        "c",
        o(),
    )
    .unwrap_err();
    assert!(e.to_string().contains("clear keys 0 and 1"), "{e}");
    assert_eq!(nodal_db_core::api::head_commit(&db).unwrap(), head);
}

#[test]
fn a_purge_spares_the_clears_of_its_call() {
    let (_d, db) = fresh();
    write(&db, "cap", "base", scalar_batch(&["u1", "u2"], &[5.0, 6.0]));
    commit(
        &db,
        ChangeSet {
            clears: vec![key("cap", "base", "u1")],
            purges: vec![PurgeRequest::new(PurgeScope::Values {
                class: Some("unit".into()),
                parameter: Some("cap".into()),
                alternative: Some("base".into()),
            })],
            ..Default::default()
        },
        "t",
        "replace",
        o(),
    )
    .unwrap();
    // u2's value is purged, u1's clear stays
    assert_eq!(
        q_strings(
            &db,
            "SELECT value_kind FROM value_scalar WHERE valid_to_commit IS NULL"
        ),
        vec!["cleared".to_string()]
    );
    // a later purge closes a clear like any value
    commit(
        &db,
        ChangeSet {
            purges: vec![PurgeRequest::new(PurgeScope::Values {
                class: Some("unit".into()),
                parameter: None,
                alternative: None,
            })],
            ..Default::default()
        },
        "t",
        "purge",
        o(),
    )
    .unwrap();
    assert_eq!(q_i64(&db, "SELECT count(*) FROM value_keys"), 0);
    audits_clean(&db);
}

#[test]
fn an_object_delete_closes_cleared_values() {
    let (_d, db) = fresh();
    write(&db, "cap", "base", scalar_batch(&["u1"], &[5.0]));
    clear(&db, vec![key("cap", "base", "u1")]);
    commit(
        &db,
        ChangeSet {
            object_deletes: vec![(
                ObjectDeleteKey {
                    kind: ObjectKind::Entity,
                    class: Some("unit".into()),
                    target: ObjectRef::Name("u1".into()),
                },
                ObjectDeleteOpts {
                    cascade: true,
                    ..Default::default()
                },
            )],
            ..Default::default()
        },
        "t",
        "od",
        o(),
    )
    .unwrap();
    assert_eq!(q_i64(&db, "SELECT count(*) FROM value_keys"), 0);
    audits_clean(&db);
}

// --- audits and encoding -------------------------------------------------------------

#[test]
fn the_type_audit_flags_out_of_contract_cleared_rows() {
    let (_d, db) = fresh();
    write(&db, "cap", "base", scalar_batch(&["u1"], &[5.0]));
    clear(&db, vec![key("cap", "base", "u1")]);
    assert_eq!(q_i64(&db, "SELECT count(*) FROM audit_type_conformance"), 0);
    let c = Connection::open(&db).unwrap();
    c.execute_batch(
        "UPDATE value_scalar SET v_float = 1.0 \
         WHERE value_kind = 'cleared' AND valid_to_commit IS NULL",
    )
    .unwrap();
    c.close().unwrap();
    assert_eq!(
        q_strings(&db, "SELECT src_table FROM audit_type_conformance"),
        vec!["value_scalar".to_string()]
    );
}

#[test]
fn a_cleared_value_encodes_as_its_kind_with_an_empty_measure() {
    let k = ValueKey {
        entity_id: 1,
        parameter_definition_id: 2,
        alternative_id: 3,
    };
    let b = encode_value(&k, &ValueContent::Cleared).unwrap();
    let mut want = Vec::new();
    for x in [1i64, 2, 3] {
        want.extend_from_slice(&x.to_le_bytes());
    }
    want.extend_from_slice(&7u32.to_le_bytes());
    want.extend_from_slice(b"cleared");
    want.extend_from_slice(&[0x00, 0x00, 0x00]); // tier scalar, rank 0, k = 0
    assert_eq!(b, want);
}

#[test]
fn a_clear_of_an_annotated_value_needs_a_metadata_statement() {
    use nodal_db_core::types::{
        Action, LinkSpec, MetadataChange, PairRef, RoleSel, Scope, Target, ValueAddr,
    };
    let (_d, db) = fresh();
    write(&db, "cap", "base", scalar_batch(&["u1"], &[5.0]));
    commit(
        &db,
        ChangeSet {
            metadata: vec![
                MetadataChange::CreatePair {
                    name: "src".into(),
                    value: "x".into(),
                },
                MetadataChange::LinkValue {
                    value: ValueAddr {
                        class: "unit".into(),
                        parameter: "cap".into(),
                        alternative: "base".into(),
                        entity: "u1".into(),
                    },
                    link: LinkSpec {
                        target: Target::Pair(PairRef::Pair {
                            name: "src".into(),
                            value: "x".into(),
                        }),
                        role: RoleSel::NoRole,
                    },
                },
            ],
            ..Default::default()
        },
        "t",
        "md",
        o(),
    )
    .unwrap();
    let e = clear_values(&db, vec![key("cap", "base", "u1")], "t", "c", o()).unwrap_err();
    assert!(matches!(e, DbError::ValueMetadataUnstated { .. }), "{e:?}");
    // with a statement it goes through
    commit(
        &db,
        ChangeSet {
            clears: vec![key("cap", "base", "u1")],
            metadata: vec![MetadataChange::ValueMetadata {
                scope: Scope::Save,
                action: Action::Keep,
            }],
            ..Default::default()
        },
        "t",
        "c",
        o(),
    )
    .unwrap();
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM value_scalar WHERE value_kind = 'cleared' \
             AND valid_to_commit IS NULL"
        ),
        1
    );
}

#[test]
fn many_clears_take_the_set_path() {
    // more than one scalar round (LONG_INSERT_CHUNK keys) of clears and
    // values in one call
    let (_d, db) = fresh();
    let n = 12_000usize;
    let names: Vec<String> = (0..n).map(|i| format!("e{i}")).collect();
    let refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let vals: Vec<f64> = (0..n).map(|i| i as f64).collect();
    write(&db, "cap", "base", scalar_batch(&refs, &vals));
    let keys: Vec<ClearKey> = names
        .iter()
        .step_by(2)
        .map(|e| key("cap", "base", e))
        .collect();
    let r = clear(&db, keys);
    assert_eq!(r.values_cleared, n / 2);
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM value_scalar WHERE value_kind = 'cleared' \
             AND valid_to_commit IS NULL"
        ),
        (n / 2) as i64
    );
    audits_clean(&db);
}

// --- review regressions (cleared_value_kind_REVIEW.md) ------------------------

/// Review finding 2: a closed clear is never a "content not retained" stub,
/// whatever the retention, on every close path; an as-of extract at the
/// clear's commit works and no untrusted span is listed for it.
#[test]
fn a_closed_clear_is_never_a_retention_stub() {
    use nodal_db_core::extract::{extract, ExtractOpts};
    let (dir, db) = fresh();
    let ro = WriteOptions {
        retain_content: Some(false),
        ..Default::default()
    };
    // superseded by a value write
    write(
        &db,
        "cap",
        "base",
        scalar_batch(&["u1", "u2", "u3"], &[5.0, 6.0, 7.0]),
    );
    clear_values(
        &db,
        vec![
            key("cap", "base", "u1"),
            key("cap", "base", "u2"),
            key("cap", "base", "u3"),
        ],
        "t",
        "c",
        ro,
    )
    .unwrap();
    let c_clear = nodal_db_core::api::head_commit(&db).unwrap();
    commit(
        &db,
        ChangeSet {
            segments: vec![seg("cap", "base", scalar_batch(&["u1"], &[6.0]))],
            ..Default::default()
        },
        "t",
        "w",
        ro,
    )
    .unwrap();
    // closed by a value delete
    delete_values(
        &db,
        vec![DeleteKey {
            class: "unit".into(),
            parameter: "cap".into(),
            alternative: "base".into(),
            entity: "u2".into(),
        }],
        "t",
        "d",
        ro,
    )
    .unwrap();
    // closed by a purge
    commit(
        &db,
        ChangeSet {
            segments: vec![seg("cap", "base", scalar_batch(&["u1"], &[8.0]))],
            purges: vec![PurgeRequest::new(PurgeScope::Values {
                class: Some("unit".into()),
                parameter: Some("cap".into()),
                alternative: Some("base".into()),
            })],
            ..Default::default()
        },
        "t",
        "p",
        ro,
    )
    .unwrap();
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM value_scalar WHERE value_kind = 'cleared' \
             AND valid_to_commit IS NOT NULL AND content_retained"
        ),
        3,
        "every closed clear keeps content_retained"
    );
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM value_scalar WHERE value_kind <> 'cleared' \
             AND NOT content_retained"
        ),
        4,
        "the values are still stubbed (retention off): 5.0, 6.0, 7.0 and u1's 6.0"
    );
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM history_untrusted_span h \
             JOIN value_timeline t USING (entity_id, parameter_definition_id, alternative_id, version) \
             WHERE t.cleared"
        ),
        0
    );
    let x = dir.path().join("x.duckdb");
    extract(
        &db,
        &x,
        &ExtractOpts {
            as_of: Some(c_clear),
            user: "t",
            note: None,
        },
    )
    .unwrap();
    assert_eq!(
        q_i64(
            &x,
            "SELECT count(*) FROM value_scalar WHERE value_kind = 'cleared' \
             AND valid_to_commit IS NULL"
        ),
        3
    );
    audits_clean(&db);
}

/// Review finding 3: a clear naming a name a rename of the same call freed
/// gets the renamed-away refusal, as writes and deletes do.
#[test]
fn a_clear_of_a_renamed_away_name_is_refused_as_such() {
    let (_d, db) = fresh();
    write(&db, "cap", "base", scalar_batch(&["u1"], &[5.0]));
    let e = commit(
        &db,
        ChangeSet {
            structural: vec![StructuralChange::RenameEntity {
                class: "unit".into(),
                current: "u1".into(),
                new_name: "u9".into(),
                description: None,
            }],
            clears: vec![key("cap", "base", "u1")],
            ..Default::default()
        },
        "t",
        "c",
        o(),
    )
    .unwrap_err();
    let m = e.to_string();
    assert!(
        matches!(e, DbError::Api(_)) && m.contains("clear key 0") && m.contains("renamed to"),
        "{m}"
    );
    // by its new name it goes through
    let r = commit(
        &db,
        ChangeSet {
            structural: vec![StructuralChange::RenameEntity {
                class: "unit".into(),
                current: "u1".into(),
                new_name: "u9".into(),
                description: None,
            }],
            clears: vec![key("cap", "base", "u9")],
            ..Default::default()
        },
        "t",
        "c",
        o(),
    )
    .unwrap();
    assert_eq!(r.values_cleared, 1);
}

/// Review probes kept as regressions: referents a segment of the same call
/// creates count; erasure, compaction and extract carry clears.
#[test]
fn clears_of_segment_created_referents_and_maintenance_paths() {
    use nodal_db_core::erasure::{erase_alternative, EraseOpts};
    use nodal_db_core::extract::{extract, ExtractOpts};
    let (dir, db) = fresh();
    scenarios(&db);
    write(&db, "cap", "base", scalar_batch(&["u1"], &[5.0]));
    let r = commit(
        &db,
        ChangeSet {
            segments: vec![seg("other", "newalt", scalar_batch(&["u2"], &[1.0]))],
            clears: vec![key("cap", "newalt", "u2"), key("cap", "NEWALT", "u1")],
            ..Default::default()
        },
        "t",
        "c",
        o(),
    )
    .unwrap();
    assert_eq!(r.values_cleared, 2);
    clear(&db, vec![key("cap", "alt3", "u1")]);
    let x = dir.path().join("x.duckdb");
    extract(
        &db,
        &x,
        &ExtractOpts {
            as_of: None,
            user: "t",
            note: None,
        },
    )
    .unwrap();
    assert_eq!(
        q_i64(
            &x,
            "SELECT count(*) FROM scenario_value_resolved WHERE cleared"
        ),
        q_i64(
            &db,
            "SELECT count(*) FROM scenario_value_resolved WHERE cleared"
        )
    );
    audits_clean(&x);
    let before = q_strings(
        &db,
        "SELECT value_kind || version FROM value_scalar ORDER BY ALL",
    );
    nodal_db_core::compaction::compact(&db).unwrap();
    assert_eq!(
        before,
        q_strings(
            &db,
            "SELECT value_kind || version FROM value_scalar ORDER BY ALL"
        )
    );
    let alt3 = ObjectDeleteKey {
        kind: ObjectKind::Alternative,
        class: None,
        target: ObjectRef::Name("alt3".into()),
    };
    assert!(
        erase_alternative(&db, &alt3, &EraseOpts::default(), "t")
            .unwrap()
            .erased
    );
    assert_eq!(
        q_i64(
            &db,
            "SELECT count(*) FROM value_scalar WHERE value_kind = 'cleared'"
        ),
        2
    );
    audits_clean(&db);
}

/// Owner decision (2026-12-01): under `CoveredWrites::DeleteWins` an object
/// delete covering a clear drops the clear (a `ClearDroppedByDelete`
/// warning naming the clear and a covering delete that took effect), as for
/// a segment write; other clears of the call proceed.
#[test]
fn delete_wins_drops_a_clear_an_object_delete_covers() {
    use nodal_db_core::types::{CoveringDelete, WarningKind};
    let (_d, db) = fresh();
    scenarios(&db);
    write(&db, "cap", "base", scalar_batch(&["u1", "u2"], &[5.0, 6.0]));
    write(&db, "cap", "alt2", scalar_batch(&["u1"], &[7.0]));
    let dw = WriteOptions {
        covered_writes: CoveredWrites::DeleteWins,
        ..Default::default()
    };
    let r = commit(
        &db,
        ChangeSet {
            clears: vec![key("cap", "base", "u1"), key("cap", "alt2", "u1")],
            object_deletes: vec![
                (
                    ObjectDeleteKey {
                        kind: ObjectKind::Entity,
                        class: Some("unit".into()),
                        target: ObjectRef::Name("u9".into()),
                    },
                    ObjectDeleteOpts {
                        cascade: true,
                        ..Default::default()
                    },
                ),
                (
                    ObjectDeleteKey {
                        kind: ObjectKind::Alternative,
                        class: None,
                        target: ObjectRef::Name("alt2".into()),
                    },
                    ObjectDeleteOpts {
                        cascade: true,
                        ..Default::default()
                    },
                ),
            ],
            ..Default::default()
        },
        "t",
        "dw",
        dw,
    )
    .unwrap();
    // the clear in alt2 is dropped (alt2 is deleted), the one in base lands
    assert_eq!(r.values_cleared, 1);
    let dropped: Vec<_> = r
        .warnings
        .iter()
        .filter_map(|w| match w.kind {
            WarningKind::ClearDroppedByDelete { clear_index, by } => {
                Some((clear_index, by, w.name.clone()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        dropped,
        vec![(
            1,
            CoveringDelete::Object { key_index: 1 },
            "unit:cap/alt2/u1".to_string()
        )]
    );
    assert_eq!(
        q_strings(
            &db,
            "SELECT a.name FROM value_scalar v JOIN alternative a ON a.id = v.alternative_id \
             WHERE v.value_kind = 'cleared' AND v.valid_to_commit IS NULL"
        ),
        vec!["base".to_string()]
    );
    audits_clean(&db);
    // a delete of something that does not exist covers nothing: the clear
    // lands
    let r = commit(
        &db,
        ChangeSet {
            clears: vec![key("cap", "base", "u2")],
            object_deletes: vec![(
                ObjectDeleteKey {
                    kind: ObjectKind::Class,
                    class: None,
                    target: ObjectRef::Name("nope".into()),
                },
                ObjectDeleteOpts {
                    cascade: true,
                    ..Default::default()
                },
            )],
            ..Default::default()
        },
        "t",
        "dw2",
        dw,
    )
    .unwrap();
    assert_eq!(r.values_cleared, 1, "an unrelated delete covers nothing");
    // a value delete of the very same key stays refused under DeleteWins
    let e = commit(
        &db,
        ChangeSet {
            clears: vec![key("cap", "base", "u2")],
            deletes: vec![DeleteKey {
                class: "unit".into(),
                parameter: "cap".into(),
                alternative: "base".into(),
                entity: "u2".into(),
            }],
            ..Default::default()
        },
        "t",
        "dw3",
        dw,
    )
    .unwrap_err();
    assert!(matches!(e, DbError::ClearConflict(_)), "{e:?}");
    // a class delete covers the clears of its parameters and entities
    let r = commit(
        &db,
        ChangeSet {
            clears: vec![key("cap", "base", "u1")],
            object_deletes: vec![(
                ObjectDeleteKey {
                    kind: ObjectKind::Class,
                    class: None,
                    target: ObjectRef::Name("unit".into()),
                },
                ObjectDeleteOpts {
                    cascade: true,
                    ..Default::default()
                },
            )],
            ..Default::default()
        },
        "t",
        "dw4",
        dw,
    )
    .unwrap();
    assert!(r.warnings.iter().any(|w| matches!(
        w.kind,
        WarningKind::ClearDroppedByDelete { clear_index: 0, .. }
    )));
    assert_eq!(q_i64(&db, "SELECT count(*) FROM value_keys"), 0);
    audits_clean(&db);
}
