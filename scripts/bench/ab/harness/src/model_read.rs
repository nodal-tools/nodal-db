//! The `model` and `parts` fixtures and the metrics of the reading functions
//! (`model_read::Reader`): a whole model read on one connection.
//!
//! `build_model <path>` (one size): 300 `unit` entities with a series of
//! 8 760 numbers and 100 000 `node` entities with a scalar, each in two
//! alternatives (5.3 M numbers, 200 000 scalars), scenario `s` of both.
//!
//! `build_parts <path>` (one size): what makes `values` give many parts, in
//! two alternatives written one after the other, so that the rows of a part lie
//! apart: 500 000 `node` entities with a scalar, 5 000 `store` entities
//! with 100 texts (entries) and 20 000 `line` entities with a series of 168
//! numbers.
//!
//! - `rd_model_keys`: `structure`, `entities("s")` and `value_keys("s")`, one
//!   warm-up, the median of 3.
//! - `rd_model_values`: `values` of every key, in parts of the usual size, each
//!   dropped before the next, as a caller reads a large model. One warm-up,
//!   the median of them. Its check also holds the bounds that the function has
//!   been given, against the same content read by `Reader::query` from the
//!   narrow views (`value_scalar_current`, `value_array_current`) on the same
//!   connection, in turn with it: at most 1.1 times the time (the best of
//!   five each, in one of three rounds), at most 1.1
//!   times the peak memory, and at most 150 MiB above the start. Peak memory
//!   is the first reading's `VmHWM` above the `VmRSS` before it (Linux; not
//!   checked elsewhere).
//! - `rd_parts_scalars`, `rd_parts_entries`, `rd_parts_series`: the same, with
//!   the same bounds, for one class of the `parts` fixture each.

use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use nodal_db_core::duckdb::arrow::array::{ArrayRef, AsArray, Int64Array, StringArray};
use nodal_db_core::duckdb::arrow::datatypes::{DataType, Field, Float64Type, Schema};
use nodal_db_core::duckdb::arrow::record_batch::RecordBatch;
use nodal_db_core::error::DbError;
use nodal_db_core::model_read::{Reader, ReaderOptions, Table, PART_SIZE};
use nodal_db_core::schema_init::init_schema_with_default;
use nodal_db_core::types::{StructuralChange, WriteOptions};

use crate::check::{check, check_rows, elapsed_ms, fail_as, median, query_failed, Sample};
use crate::longbig::status_kib;

const UNITS: usize = 300;
const HOURS: usize = 8760;
const NODES: usize = 100_000;
const ALTERNATIVES: [&str; 2] = ["Base", "high"];

const PART_NODES: usize = 500_000;
const STORES: usize = 5_000;
const TEXTS: usize = 100;
const LINES: usize = 20_000;
const WEEK: usize = 168;
/// So many entities in one commit of the fixture `parts`.
const AT_ONCE: usize = 10_000;

fn write(db: &Path, class: &str, parameter: &str, alternative: &str, batch: RecordBatch) {
    let opts = WriteOptions::default();
    crate::write_parameter(
        db,
        class,
        parameter,
        alternative,
        batch,
        &[],
        opts,
        "ab",
        "",
    )
    .expect("model values");
}

/// `TEXTS` texts for each entity.
fn text_batch(names: &[String], seed: usize) -> RecordBatch {
    let cells = || (0..names.len()).flat_map(|n| (0..TEXTS).map(move |t| (n, t)));
    let entity: StringArray = cells().map(|(n, _)| Some(&names[n])).collect();
    let t = Int64Array::from_iter_values(cells().map(|(_, t)| t as i64));
    let value: StringArray = cells()
        .map(|(n, t)| Some(format!("text {}", (seed + n + t) % 1000)))
        .collect();
    let field = |name, t| Field::new(name, t, false);
    let schema = Schema::new(vec![
        field("entity", DataType::Utf8),
        field("t", DataType::Int64),
        field("value", DataType::Utf8),
    ]);
    let columns: Vec<ArrayRef> = vec![Arc::new(entity), Arc::new(t), Arc::new(value)];
    RecordBatch::try_new(Arc::new(schema), columns).expect("a batch of texts")
}

/// `build_parts <path>` (module docs).
pub fn build_parts(db: &Path) {
    let t = Instant::now();
    init_schema_with_default(db, Some("Base")).expect("schema init");
    let named = |c: &str, n: usize| (0..n).map(|i| format!("{c}{i:07}")).collect::<Vec<_>>();
    let (nodes, stores, lines) = (
        named("n", PART_NODES),
        named("s", STORES),
        named("l", LINES),
    );
    for (a, alternative) in ALTERNATIVES.into_iter().enumerate() {
        let scalars: Vec<f64> = (0..PART_NODES).map(|i| (i + a) as f64 * 0.5).collect();
        let scalars = crate::scalar_batch(&nodes, &scalars);
        write(db, "node", "capacity", alternative, scalars);
        write(db, "store", "note", alternative, text_batch(&stores, a));
        for (i, some) in lines.chunks(AT_ONCE).enumerate() {
            let series = crate::series_batch(some, WEEK, false, (a + i) as i64);
            write(db, "line", "profile", alternative, series);
        }
    }
    eprintln!(
        "built {} (parts) in {:.1} s",
        db.display(),
        t.elapsed().as_secs_f64()
    );
}

/// `build_model <path>` (module docs).
pub fn build(db: &Path) {
    let t = Instant::now();
    init_schema_with_default(db, Some("Base")).expect("schema init");
    let units: Vec<String> = (0..UNITS).map(|i| format!("u{i:03}")).collect();
    let nodes: Vec<String> = (0..NODES).map(|i| format!("n{i:06}")).collect();
    for (a, alternative) in ALTERNATIVES.into_iter().enumerate() {
        let scalars: Vec<f64> = (0..NODES).map(|i| (i + a) as f64 * 0.5).collect();
        let series = crate::series_batch(&units, HOURS, false, a as i64);
        for (class, parameter, batch) in [
            ("unit", "profile", series),
            ("node", "capacity", crate::scalar_batch(&nodes, &scalars)),
        ] {
            write(db, class, parameter, alternative, batch);
        }
    }
    let scenario = vec![
        StructuralChange::CreateScenario {
            name: "s".into(),
            description: None,
        },
        StructuralChange::SetScenarioAlternatives {
            scenario: "s".into(),
            alternatives: ALTERNATIVES.map(String::from).into(),
        },
    ];
    crate::commit_changes(
        db,
        vec![],
        scenario,
        vec![],
        vec![],
        "ab",
        "",
        WriteOptions::default(),
    )
    .expect("model scenario");
    eprintln!(
        "built {} (model) in {:.1} s",
        db.display(),
        t.elapsed().as_secs_f64()
    );
}

/// The sum of the numbers in a column of lists or of numbers, or of the
/// lengths of its texts.
fn sum(table: &Table, column: &str) -> f64 {
    let at = table.schema.index_of(column).expect("a column");
    let sums = table.batches.iter().map(|batch| {
        let column = batch.column(at);
        let numbers = match column.as_list_opt::<i32>() {
            Some(lists) => lists.values().clone(),
            None => column.clone(),
        };
        match numbers.as_string_opt::<i32>() {
            Some(texts) => texts.iter().flatten().map(|t| t.len() as f64).sum(),
            None => {
                let numbers = numbers.as_primitive::<Float64Type>();
                numbers.iter().flatten().sum::<f64>()
            }
        }
    });
    sums.sum()
}

/// Rows and sum of the scalars, of the entries and of the series.
type Content = [(usize, f64); 3];

/// The form of the values of a class: its place in [`Content`], the column
/// with the content, and the query that reads the same.
struct Form {
    at: usize,
    column: &'static str,
    stored: &'static str,
    sql: &'static str,
}

const SCALARS: Form = Form {
    at: 0,
    column: "v_float",
    stored: "v_float",
    sql: "SELECT parameter_definition_id, entity_id, alternative_id, value_kind, v_float, v_int,
                v_bool, v_str, v_datetime, v_dur_months, v_dur_micros
         FROM value_scalar_current",
};
const ENTRIES: Form = Form {
    at: 1,
    column: "v_str",
    stored: "v_str",
    sql: "SELECT parameter_definition_id, entity_id, alternative_id, i1_pos, i2_pos, i3_pos, i4_pos,
                axis1_id, axis2_id, axis3_id, axis4_id, value_kind, v_float, v_int, v_bool,
                v_str, v_datetime, v_dur_months, v_dur_micros
         FROM value_long_current",
};
const SERIES: Form = Form {
    at: 2,
    column: "numbers",
    stored: "values",
    sql: "SELECT parameter_definition_id, entity_id, alternative_id, axis1_id, axis2_id, axis3_id,
                axis4_id, \"values\", values_int
         FROM value_array_current",
};

/// The values of `keys` through `values`, part after part.
fn by_values(r: &Reader, keys: &Table) -> Result<Content, DbError> {
    let mut out = Content::default();
    for part in r.values(keys, PART_SIZE)? {
        let part = part?;
        let tables = [&part.scalars, &part.entries, &part.series];
        for (form, table) in [SCALARS, ENTRIES, SERIES].iter().zip(tables) {
            out[form.at].0 += table.num_rows();
            out[form.at].1 += sum(table, form.column);
        }
    }
    Ok(out)
}

/// The same content by SQL from the narrow views, in the same order.
fn by_query(r: &Reader, forms: &[Form]) -> Result<Content, DbError> {
    let mut out = Content::default();
    for form in forms {
        let order = if form.at == 1 { "1, 2, 3, 4, 5, 6, 7" } else { "1, 2, 3" };
        let table = r.query(&format!("{} ORDER BY {order}", form.sql), &[])?;
        out[form.at] = (table.num_rows(), sum(&table, form.stored));
    }
    Ok(out)
}

/// Run `f`; its result, its time in ms, and the peak of its memory in MiB
/// above what the process had.
fn measured(f: impl FnOnce() -> Result<Content, DbError>) -> Result<(Content, f64, f64), DbError> {
    let _ = std::fs::write("/proc/self/clear_refs", "5");
    let before = status_kib("VmRSS");
    let t = Instant::now();
    let content = f()?;
    let ms = elapsed_ms(t);
    let peak = status_kib("VmHWM").saturating_sub(before);
    Ok((content, ms, peak as f64 / 1024.0))
}

/// `values` of the class (`None`: all) against `forms` by SQL, with the
/// bounds of the module docs; `passes` readings of each in a round.
fn against_query(
    r: &Reader,
    class: Option<&str>,
    forms: &[Form],
    rows: [usize; 3],
    passes: usize,
) -> Result<Sample, DbError> {
    let classes = class.map(|c| [c]);
    let keys = r.value_keys(None, classes.as_ref().map(|c| &c[..]))?;
    let (content, _, mib) = measured(|| by_values(r, &keys))?;
    let (same, _, query_mib) = measured(|| by_query(r, forms))?;
    check(content == same, "values and query read the same content");
    for ((found, _), expected) in content.iter().zip(rows) {
        check_rows("values", *found, expected);
    }
    // The best of each: what else the host does makes a run slower, never
    // faster. Like a FAIL of the gate, a breach counts only when it repeats.
    let mut ms = vec![];
    let mut slow = vec![];
    for _ in 0..3 {
        let (mut own, mut query) = (f64::INFINITY, f64::INFINITY);
        for _ in 0..passes {
            ms.push(measured(|| by_values(r, &keys))?.1);
            own = own.min(ms[ms.len() - 1]);
            query = query.min(measured(|| by_query(r, forms))?.1);
        }
        eprintln!("values: {own:.0} ms, {mib:.0} MiB; query: {query:.0} ms, {query_mib:.0} MiB");
        if own <= 1.1 * query {
            slow.clear();
            break;
        }
        slow.push(format!("{own:.0} ms against {query:.0} ms"));
    }
    if !slow.is_empty() {
        let slow = slow.join(", ");
        fail_as("time", &format!("over 1.1 x query three times: {slow}"));
    }
    let found = format!("{mib:.0} MiB; query: {query_mib:.0} MiB");
    if mib > 150.0 || (query_mib > 0.0 && mib > 1.1 * query_mib) {
        fail_as("memory", &format!("over 150 MiB or 1.1 x query: {found}"));
    }
    let mut sample = Sample::new(median(ms));
    for (name, (rows, sum)) in ["scalars", "entries", "series"].into_iter().zip(content) {
        if rows > 0 {
            sample = sample.with(name, rows).with(&format!("{name}_sum"), sum);
        }
    }
    Ok(sample)
}

fn values(r: &Reader) -> Result<Sample, DbError> {
    let rows = [2 * NODES, 0, 2 * UNITS];
    against_query(r, None, &[SCALARS, SERIES], rows, 5)
}

fn parts_scalars(r: &Reader) -> Result<Sample, DbError> {
    against_query(r, Some("node"), &[SCALARS], [2 * PART_NODES, 0, 0], 3)
}

fn parts_entries(r: &Reader) -> Result<Sample, DbError> {
    let rows = [0, 2 * STORES * TEXTS, 0];
    against_query(r, Some("store"), &[ENTRIES], rows, 3)
}

fn parts_series(r: &Reader) -> Result<Sample, DbError> {
    against_query(r, Some("line"), &[SERIES], [0, 0, 2 * LINES], 3)
}

fn keys(r: &Reader) -> Result<Sample, DbError> {
    let once = || -> Result<(f64, [usize; 3]), DbError> {
        let t = Instant::now();
        let structure = r.structure()?;
        let entities = r.entities(Some("s"), None)?;
        let keys = r.value_keys(Some("s"), None)?;
        let rows = [
            structure.parameters.num_rows(),
            entities.num_rows(),
            keys.num_rows(),
        ];
        Ok((elapsed_ms(t), rows))
    };
    let (_, rows) = once()?;
    check_rows("parameters", rows[0], 2);
    check_rows("entities", rows[1], UNITS + NODES);
    check_rows("value_keys", rows[2], 2 * (UNITS + NODES));
    let ms = (0..3)
        .map(|_| Ok(once()?.0))
        .collect::<Result<_, DbError>>()?;
    Ok(Sample::new(median(ms))
        .with("parameters", rows[0])
        .with("entities", rows[1])
        .with("keys", rows[2]))
}

/// Dispatch the metrics of this file; `None` if `mode` is not one.
pub fn run(mode: &str) -> Option<Sample> {
    type Metric = fn(&Reader) -> Result<Sample, DbError>;
    let (metric, file): (Metric, _) = match mode {
        "rd_model_values" => (values, "NODAL_AB_MODEL"),
        "rd_model_keys" => (keys, "NODAL_AB_MODEL"),
        "rd_parts_scalars" => (parts_scalars, "NODAL_AB_PARTS"),
        "rd_parts_entries" => (parts_entries, "NODAL_AB_PARTS"),
        "rd_parts_series" => (parts_series, "NODAL_AB_PARTS"),
        _ => return None,
    };
    let path = std::env::var(file).unwrap_or_else(|_| panic!("set {file} to its fixture"));
    let reader = Reader::open(Path::new(&path), ReaderOptions::default());
    let sample = reader.and_then(|r| metric(&r));
    Some(sample.unwrap_or_else(|e| query_failed(&format!("{mode}: {e}"))))
}
