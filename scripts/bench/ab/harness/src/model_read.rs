//! The `model` fixture and the metrics of the reading functions
//! (`model_read::Reader`): a whole model read on one connection.
//!
//! `build_model <path>` (one size): 300 `unit` entities with a series of
//! 8 760 numbers and 100 000 `node` entities with a scalar, each in two
//! alternatives (5.3 M numbers, 200 000 scalars), scenario `s` of both.
//!
//! - `rd_model_keys`: `structure`, `entities("s")` and `value_keys("s")`, one
//!   warm-up, the median of 3.
//! - `rd_model_values`: `values` of every key, in parts of the usual size, each
//!   dropped before the next, as a caller reads a large model. One warm-up,
//!   the median of 5. Its check also holds the bounds that the function has
//!   been given, against the same content read by `Reader::query` from the
//!   narrow views (`value_scalar_current`, `value_array_current`) on the same
//!   connection, in turn with it: at most 1.1 times the time (the best of
//!   five each, in one of three rounds), at most 1.1
//!   times the peak memory, and at most 150 MiB above the start. Peak memory
//!   is the first reading's `VmHWM` above the `VmRSS` before it (Linux; not
//!   checked elsewhere).

use std::path::{Path, PathBuf};
use std::time::Instant;

use nodal_db_core::duckdb::arrow::array::AsArray;
use nodal_db_core::duckdb::arrow::datatypes::Float64Type;
use nodal_db_core::error::DbError;
use nodal_db_core::model_read::{Reader, ReaderOptions, Table, PART_SIZE};
use nodal_db_core::schema_init::init_schema_with_default;
use nodal_db_core::types::{StructuralChange, WriteOptions};

use crate::check::{check, check_rows, elapsed_ms, median, query_failed, Sample};
use crate::longbig::status_kib;

const UNITS: usize = 300;
const HOURS: usize = 8760;
const NODES: usize = 100_000;
const ALTERNATIVES: [&str; 2] = ["Base", "high"];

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

/// The sum of the numbers in a column of lists or of numbers.
fn sum(table: &Table, column: &str) -> f64 {
    let at = table.schema.index_of(column).expect("a column");
    let sums = table.batches.iter().map(|batch| {
        let column = batch.column(at);
        let numbers = match column.as_list_opt::<i32>() {
            Some(lists) => lists.values().clone(),
            None => column.clone(),
        };
        let numbers = numbers.as_primitive::<Float64Type>();
        numbers.iter().flatten().sum::<f64>()
    });
    sums.sum()
}

/// Rows and sum of the scalars, rows and sum of the series.
type Content = (usize, f64, usize, f64);

/// Every value through `values`, part after part.
fn by_values(r: &Reader, keys: &Table) -> Result<Content, DbError> {
    let mut out = (0, 0.0, 0, 0.0);
    for part in r.values(keys, PART_SIZE)? {
        let part = part?;
        out.0 += part.scalars.num_rows();
        out.1 += sum(&part.scalars, "v_float");
        out.2 += part.series.num_rows();
        out.3 += sum(&part.series, "numbers");
    }
    Ok(out)
}

/// The same content by SQL from the narrow views, in the same order.
fn by_query(r: &Reader) -> Result<Content, DbError> {
    let scalars = r.query(
        "SELECT parameter_definition_id, entity_id, alternative_id, value_kind, v_float, v_int,
                v_bool, v_str, v_datetime, v_dur_months, v_dur_micros
         FROM value_scalar_current ORDER BY 1, 2, 3",
        &[],
    )?;
    let series = r.query(
        "SELECT parameter_definition_id, entity_id, alternative_id, axis1_id, axis2_id, axis3_id,
                axis4_id, \"values\", values_int
         FROM value_array_current ORDER BY 1, 2, 3",
        &[],
    )?;
    Ok((
        scalars.num_rows(),
        sum(&scalars, "v_float"),
        series.num_rows(),
        sum(&series, "values"),
    ))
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

fn values(r: &Reader) -> Result<Sample, DbError> {
    let keys = r.value_keys(None, None)?;
    check_rows("value_keys", keys.num_rows(), 2 * (UNITS + NODES));
    let (content, _, mib) = measured(|| by_values(r, &keys))?;
    let (same, _, query_mib) = measured(|| by_query(r))?;
    check(content == same, "values and query read the same numbers");
    check_rows("scalars", content.0, 2 * NODES);
    check_rows("series", content.2, 2 * UNITS);
    // The best of each: what else the host does makes a run slower, never
    // faster. Like a FAIL of the gate, a breach counts only when it repeats.
    let mut ms = vec![];
    let mut slow = vec![];
    for _ in 0..3 {
        let (mut own, mut query) = (f64::INFINITY, f64::INFINITY);
        for _ in 0..5 {
            ms.push(measured(|| by_values(r, &keys))?.1);
            own = own.min(ms[ms.len() - 1]);
            query = query.min(measured(|| by_query(r))?.1);
        }
        eprintln!("values: {own:.0} ms, {mib:.0} MiB; query: {query:.0} ms, {query_mib:.0} MiB");
        if own <= 1.1 * query {
            slow.clear();
            break;
        }
        slow.push(format!("{own:.0} ms against {query:.0} ms"));
    }
    check(
        slow.is_empty(),
        &format!("time over 1.1 x query three times: {}", slow.join(", ")),
    );
    let found = format!("{mib:.0} MiB; query: {query_mib:.0} MiB");
    check(
        mib <= 150.0 && (query_mib == 0.0 || mib <= 1.1 * query_mib),
        &format!("memory over 150 MiB or 1.1 x query: {found}"),
    );
    Ok(Sample::new(median(ms))
        .with("scalars", content.0)
        .with("scalars_sum", content.1)
        .with("series", content.2)
        .with("series_sum", content.3))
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
    let metric = match mode {
        "rd_model_values" => values,
        "rd_model_keys" => keys,
        _ => return None,
    };
    let path: PathBuf = std::env::var("NODAL_AB_MODEL")
        .expect("set NODAL_AB_MODEL to a build_model file")
        .into();
    let sample = Reader::open(&path, ReaderOptions::default()).and_then(|r| metric(&r));
    Some(sample.unwrap_or_else(|e| query_failed(&format!("{mode}: {e}"))))
}
