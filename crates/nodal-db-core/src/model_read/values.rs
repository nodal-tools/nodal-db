//! [`Reader::values`]: the values of chosen keys, in parts.
//!
//! **Plan, then parts.** [`Values::new`] finds every key in its table (one
//! scan of the narrow columns, no payload) and keeps where it is, in the
//! order of the parts. Each part is then one call of the session, which
//! fetches its values by row id, `array_id` or key. Nothing stays open
//! between two parts, so other calls may run there, and what the iterator
//! holds does not grow with the parts it has given.
//!
//! **Place and order.** A number is stored at the position (`pos`) of each of
//! its keys; an axis may present its keys in another order (`ordinal`).
//! [`load_axes`] gives the keys in their order and, where the two differ, the
//! place of each position in it ([`Axis::place`]). The numbers of a series
//! and the `at` of an entry are turned with it, so no caller sees `pos`.
//!
//! **Broken values.** What does not fit together is
//! [`InconsistentWhat::BrokenValue`] with every bad key of the part. A part
//! that failed is not passed over: the next call tries it again, so that
//! nobody takes the end of the iteration for the end of the values.

use std::collections::{BTreeSet, HashMap};
use std::ops::{Deref, Range};
use std::sync::Arc;

use duckdb::arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Float64Array, Float64Builder, Int32Builder, Int64Array,
    Int64Builder, ListBuilder, RecordBatch, StringArray, StringBuilder,
    TimestampMicrosecondBuilder, UInt32Array,
};
use duckdb::arrow::compute::{
    cast_with_options, concat_batches, filter_record_batch, take, CastOptions,
};
use duckdb::arrow::datatypes::{
    DataType, Field, Float64Type, Int32Type, Int64Type, Schema, SchemaRef, TimeUnit,
    TimestampMicrosecondType,
};
use duckdb::types::Value;

use super::functions::{all_true, bad_keys_sql, inconsistent, split_last};
use super::{run_with, Reader, Table};
use crate::encoding::{datetime_coord, Duration};
use crate::error::{DbError, InconsistentWhat, UnknownKind};
use crate::reader::Call;

/// A value's `(parameter_id, entity_id, alternative_id)`.
type Key = (i64, i64, i64);

/// The axes of a value, level by level.
type Levels = [Option<i64>; 4];

/// One part of [`Reader::values`]. The values are all of one form, so two of
/// the first three tables are empty.
#[derive(Clone, Debug)]
pub struct ValuePart {
    /// Single values, cleared ones too.
    pub scalars: Table,
    /// Values with a number for each combination of their keys, one row each.
    pub series: Table,
    /// The single values of values with gaps, texts or mixed kinds, one row
    /// each.
    pub entries: Table,
    /// The axes that no part before this one has used.
    pub axes: Table,
}

impl ValuePart {
    /// The tables with their names, in the order of the contract file.
    pub fn tables(&self) -> [(&'static str, &Table); 4] {
        [
            ("scalars", &self.scalars),
            ("series", &self.series),
            ("entries", &self.entries),
            ("axes", &self.axes),
        ]
    }
}

/// The parts of [`Reader::values`]. `R` is how it has the reader: `&Reader`,
/// or an `Arc<Reader>` where it must own it.
///
/// A part that fails is tried again by the next call, which fails again if
/// the reason is still there: the iteration ends (`None`) only when every
/// value was given. So stop at the first error, as `part?` does.
pub struct Values<R> {
    reader: R,
    part_size: u64,
    plan: Plan,
    /// How many scalars, entries and series were given.
    done: [usize; 3],
    /// The axes that were given and are still needed.
    axes: HashMap<i64, Axis>,
}

/// Where the values are, each list by key.
#[derive(Default)]
struct Plan {
    scalars: Vec<ScalarAt>,
    entries: Vec<EntriesAt>,
    series: Vec<SeriesAt>,
    /// How many values still to come use an axis.
    uses: HashMap<i64, usize>,
    /// The level names of each declared type.
    level_names: HashMap<i64, Vec<String>>,
}

struct ScalarAt {
    key: Key,
    row: i64,
}

struct EntriesAt {
    key: Key,
    /// The first and the last row.
    rows: (i64, i64),
    size: u64,
    axes: Vec<i64>,
}

struct SeriesAt {
    key: Key,
    array_id: i64,
    size: u64,
    type_id: Option<i64>,
    axes: Levels,
}

/// What the numbers need of an axis: its keys went out in `ValuePart::axes`.
struct Axis {
    length: usize,
    /// The place in the order of the keys of each position; `None`: the same.
    place: Option<Vec<i32>>,
}

impl Axis {
    fn place(&self, pos: i32) -> Option<i32> {
        let at = usize::try_from(pos).ok().filter(|&p| p < self.length)?;
        Some(self.place.as_ref().map_or(pos, |place| place[at]))
    }
}

// --- the tables ----------------------------------------------------------------

const KEY: [&str; 3] = ["parameter_id", "entity_id", "alternative_id"];

const VALUE: &str =
    "value_kind, v_float, v_int, v_bool, v_str, v_datetime, v_dur_months, v_dur_micros";

/// Is the payload of `value_kind` there? (Not for an unknown kind.)
const SOUND: &str = "CASE value_kind WHEN 'float' THEN v_float IS NOT NULL
  WHEN 'int' THEN v_int IS NOT NULL WHEN 'bool' THEN v_bool IS NOT NULL
  WHEN 'string' THEN v_str IS NOT NULL WHEN 'date_time' THEN v_datetime IS NOT NULL
  WHEN 'duration' THEN v_dur_months IS NOT NULL AND v_dur_micros IS NOT NULL
  ELSE FALSE END";

fn list_of(t: DataType) -> DataType {
    DataType::List(Arc::new(Field::new_list_field(t, true)))
}

fn time() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, None)
}

/// The three ids, `middle`, and the value columns if `value`.
fn schema_of(middle: &[(&str, DataType)], value: bool) -> SchemaRef {
    let mut fields: Vec<(&str, DataType)> = KEY.map(|k| (k, DataType::Int64)).into();
    fields.extend_from_slice(middle);
    if value {
        fields.extend([
            ("value_kind", DataType::Utf8),
            ("v_float", DataType::Float64),
            ("v_int", DataType::Int64),
            ("v_bool", DataType::Boolean),
            ("v_str", DataType::Utf8),
            ("v_datetime", time()),
            ("v_dur_months", DataType::Int32),
            ("v_dur_micros", DataType::Int64),
        ]);
    }
    schema(fields)
}

fn schema(fields: Vec<(&str, DataType)>) -> SchemaRef {
    Arc::new(Schema::new(
        fields
            .into_iter()
            .map(|(name, t)| Field::new(name, t, true))
            .collect::<Vec<_>>(),
    ))
}

fn scalars_schema() -> SchemaRef {
    schema_of(&[], true)
}

fn entries_schema() -> SchemaRef {
    let levels = [
        ("axis_ids", list_of(DataType::Int64)),
        ("level_names", list_of(DataType::Utf8)),
        ("at", list_of(DataType::Int32)),
    ];
    schema_of(&levels, true)
}

fn series_schema() -> SchemaRef {
    let columns = [
        ("value_kind", DataType::Utf8),
        ("axis_ids", list_of(DataType::Int64)),
        ("level_names", list_of(DataType::Utf8)),
        ("numbers", list_of(DataType::Float64)),
        ("whole_numbers", list_of(DataType::Int64)),
    ];
    schema_of(&columns, false)
}

fn axes_schema() -> SchemaRef {
    schema(vec![
        ("id", DataType::Int64),
        ("kind", DataType::Utf8),
        ("texts", list_of(DataType::Utf8)),
        ("times", list_of(time())),
        ("end_times", list_of(time())),
        ("whole_numbers", list_of(DataType::Int64)),
        ("numbers", list_of(DataType::Float64)),
    ])
}

/// The columns as a table; `None` is one without rows.
fn table(schema: SchemaRef, columns: Option<Vec<ArrayRef>>) -> Result<Table, DbError> {
    let batches = columns
        .map(|c| RecordBatch::try_new(schema.clone(), c))
        .transpose()?
        .into_iter()
        .collect();
    Ok(Table { schema, batches })
}

// --- small helpers ---------------------------------------------------------------

/// The parameter for a `?::BIGINT[]`.
fn id_list(ids: impl IntoIterator<Item = i64>) -> Value {
    Value::List(ids.into_iter().map(Value::BigInt).collect())
}

fn longs(batch: &RecordBatch, column: usize) -> &Int64Array {
    batch.column(column).as_primitive::<Int64Type>()
}

fn long(array: &Int64Array, row: usize) -> Option<i64> {
    array.is_valid(row).then(|| array.value(row))
}

fn key_at(batch: &RecordBatch, row: usize) -> Key {
    let id = |column| longs(batch, column).value(row);
    (id(0), id(1), id(2))
}

/// Three ids columns of these keys.
fn key_columns(keys: impl Iterator<Item = Key> + Clone) -> Vec<ArrayRef> {
    let ids = |part: fn(Key) -> i64| -> ArrayRef {
        Arc::new(Int64Array::from_iter_values(keys.clone().map(part)))
    };
    vec![ids(|k| k.0), ids(|k| k.1), ids(|k| k.2)]
}

/// The levels of a value: its axes, which come without a hole from the first.
fn levels(axes: &Levels) -> Option<Vec<i64>> {
    let used: Vec<i64> = axes.iter().map_while(|a| *a).collect();
    (!used.is_empty() && axes[used.len()..].iter().all(Option::is_none)).then_some(used)
}

/// How many of the values with these sizes make one part: as many as fit,
/// and at least one.
fn fitting(sizes: impl Iterator<Item = u64>, part_size: u64) -> usize {
    let mut sum = 0u64;
    sizes
        .enumerate()
        .take_while(|(i, size)| {
            sum = sum.saturating_add((*size).max(1));
            *i == 0 || sum <= part_size
        })
        .count()
}

/// The keys as messages name them.
fn names_of(call: &Call<'_>, keys: &[Key]) -> Result<Vec<String>, DbError> {
    let sql = bad_keys_sql(
        "SELECT unnest(?::BIGINT[]) AS parameter_id, unnest(?::BIGINT[]) AS entity_id,
                unnest(?::BIGINT[]) AS alternative_id, FALSE AS sound",
        false,
    );
    let mut stmt = call.conn.prepare(&sql)?;
    let names = stmt.query_map(key_lists(keys.iter().copied()), |r| r.get(3))?;
    Ok(names.collect::<Result<_, _>>()?)
}

fn key_lists(keys: impl Iterator<Item = Key> + Clone) -> [Value; 3] {
    [
        id_list(keys.clone().map(|k| k.0)),
        id_list(keys.clone().map(|k| k.1)),
        id_list(keys.map(|k| k.2)),
    ]
}

fn bad_values(call: &Call<'_>, what: InconsistentWhat, keys: BTreeSet<Key>) -> DbError {
    let keys: Vec<Key> = keys.into_iter().collect();
    match names_of(call, &keys) {
        Ok(names) => inconsistent(what, names, keys),
        Err(e) => e,
    }
}

// --- the plan --------------------------------------------------------------------

/// The keys of a table, each once, in order.
fn keys_of(table: &Table) -> Result<Vec<Key>, DbError> {
    let mut columns = Vec::with_capacity(3);
    for name in KEY {
        let at = table.schema.index_of(name).map_err(|_| {
            DbError::Api(format!(
                "the keys have no column {name:?}; give rows of value_keys()"
            ))
        })?;
        let kind = table.schema.field(at).data_type();
        // An empty list of another library may have no type at all.
        if !kind.is_integer() && *kind != DataType::Null {
            return Err(DbError::Api(format!(
                "the column {name:?} of the keys holds {kind}, not whole numbers"
            )));
        }
        columns.push(at);
    }
    let mut keys = Vec::with_capacity(table.num_rows());
    for batch in &table.batches {
        let strict = CastOptions {
            safe: false,
            ..Default::default()
        };
        let ids = columns
            .iter()
            .map(|&at| cast_with_options(batch.column(at), &DataType::Int64, &strict))
            .collect::<Result<Vec<_>, _>>()?;
        if ids.iter().any(|c| c.null_count() > 0) {
            return Err(DbError::Api("an id in the keys is null".into()));
        }
        let ids: Vec<&Int64Array> = ids.iter().map(|c| c.as_primitive()).collect();
        keys.extend(
            (0..batch.num_rows()).map(|i| (ids[0].value(i), ids[1].value(i), ids[2].value(i))),
        );
    }
    keys.sort_unstable();
    keys.dedup();
    Ok(keys)
}

impl Plan {
    /// Find each of the `keys` (sorted). One that is nowhere is unknown; one
    /// that is there twice has two values.
    fn make(call: &Call<'_>, keys: &[Key]) -> Result<Self, DbError> {
        if keys.is_empty() {
            return Ok(Self::default());
        }
        let mut parameters: Vec<i64> = keys.iter().map(|k| k.0).collect();
        parameters.dedup();
        let parameters = id_list(parameters);
        let mut found = vec![false; keys.len()];
        // Each row of a query whose key was asked for.
        let mut each =
            |sql: &str, take: &mut dyn FnMut(Key, &RecordBatch, usize)| -> Result<(), DbError> {
                for batch in &run_with(call, sql, [&parameters])?.batches {
                    for row in 0..batch.num_rows() {
                        let key = key_at(batch, row);
                        if let Ok(i) = keys.binary_search(&key) {
                            found[i] = true;
                            take(key, batch, row);
                        }
                    }
                }
                Ok(())
            };

        let mut scalars = vec![];
        each(
            "SELECT parameter_definition_id, entity_id, alternative_id, rowid
             FROM value_scalar
             WHERE valid_to_commit IS NULL AND parameter_definition_id = ANY(?::BIGINT[])",
            &mut |key, batch, row| {
                let row = longs(batch, 3).value(row);
                scalars.push(ScalarAt { key, row });
            },
        )?;
        let mut series = vec![];
        each(
            "SELECT parameter_definition_id, entity_id, alternative_id, array_id,
                    parameter_type_id, axis1_id, axis2_id, axis3_id, axis4_id,
                    coalesce(x1.length, 1)::BIGINT * coalesce(x2.length, 1)
                      * coalesce(x3.length, 1) * coalesce(x4.length, 1)
             FROM value_array
             LEFT JOIN axis x1 ON x1.id = axis1_id
             LEFT JOIN axis x2 ON x2.id = axis2_id
             LEFT JOIN axis x3 ON x3.id = axis3_id
             LEFT JOIN axis x4 ON x4.id = axis4_id
             WHERE parameter_definition_id = ANY(?::BIGINT[])",
            &mut |key, batch, row| {
                series.push(SeriesAt {
                    key,
                    array_id: longs(batch, 3).value(row),
                    type_id: long(longs(batch, 4), row),
                    axes: [5, 6, 7, 8].map(|c| long(longs(batch, c), row)),
                    size: longs(batch, 9).value(row).unsigned_abs(),
                });
            },
        )?;
        // The cells of one value may have been bound to different axes.
        let mut groups: Vec<EntriesAt> = vec![];
        each(
            "SELECT parameter_definition_id, entity_id, alternative_id, min(rowid), max(rowid),
                    count(*), axis1_id, axis2_id, axis3_id, axis4_id
             FROM value_long
             WHERE valid_to_commit IS NULL AND parameter_definition_id = ANY(?::BIGINT[])
             GROUP BY ALL",
            &mut |key, batch, row| {
                groups.push(EntriesAt {
                    key,
                    rows: (longs(batch, 3).value(row), longs(batch, 4).value(row)),
                    size: longs(batch, 5).value(row).unsigned_abs(),
                    axes: (6..10).filter_map(|c| long(longs(batch, c), row)).collect(),
                });
            },
        )?;
        groups.sort_unstable_by_key(|g| g.key);
        let mut entries: Vec<EntriesAt> = vec![];
        for group in groups {
            match entries.last_mut().filter(|e| e.key == group.key) {
                None => entries.push(group),
                Some(e) => {
                    e.rows = (e.rows.0.min(group.rows.0), e.rows.1.max(group.rows.1));
                    e.size += group.size;
                    e.axes.extend(group.axes);
                }
            }
        }
        scalars.sort_unstable_by_key(|s| s.key);
        series.sort_unstable_by_key(|s| s.key);

        let total = scalars.len() + series.len() + entries.len();
        if total != keys.len() || found.contains(&false) {
            if let Some(i) = found.iter().position(|&f| !f) {
                let name = names_of(call, &keys[i..=i])?.pop().unwrap_or_default();
                let kind = UnknownKind::Key;
                return Err(DbError::UnknownName { kind, name });
            }
            let mut seen = BTreeSet::new();
            let all = scalars.iter().map(|s| s.key);
            let all = all.chain(series.iter().map(|s| s.key));
            let twice = all
                .chain(entries.iter().map(|e| e.key))
                .filter(|&key| !seen.insert(key))
                .collect();
            return Err(bad_values(call, InconsistentWhat::TwoValues, twice));
        }

        let mut uses = HashMap::new();
        let used = series.iter().flat_map(|s| s.axes.iter().flatten());
        for axis in used.chain(entries.iter().flat_map(|e| &e.axes)) {
            *uses.entry(*axis).or_default() += 1;
        }
        let mut stmt = call.conn.prepare(
            "SELECT parameter_type_id, dimension_name FROM parameter_type_dimension
             WHERE valid_to_commit IS NULL ORDER BY parameter_type_id, position",
        )?;
        let mut level_names: HashMap<i64, Vec<String>> = HashMap::new();
        for row in stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))? {
            let (id, name) = row?;
            level_names.entry(id).or_default().push(name);
        }
        Ok(Self {
            scalars,
            entries,
            series,
            uses,
            level_names,
        })
    }

    /// The names of the levels of a value; null without a declared type of as
    /// many levels.
    fn add_level_names(
        &self,
        to: &mut ListBuilder<StringBuilder>,
        type_id: Option<i64>,
        levels: usize,
    ) {
        let names = type_id
            .and_then(|id| self.level_names.get(&id))
            .filter(|names| names.len() == levels);
        for level in 0..levels {
            to.values().append_option(names.map(|n| &n[level]));
        }
        to.append(true);
    }
}

// --- axes ------------------------------------------------------------------------

/// The keys of an axis in their order.
enum Keys {
    Texts(Vec<String>),
    Times(Vec<i64>),
    Periods(Vec<i64>, Vec<i64>),
    Whole(Vec<i64>),
    Numbers(Vec<f64>),
}

impl Keys {
    /// No keys yet of an axis of this kind; `None` for an unknown one.
    fn of(kind: &str) -> Option<Self> {
        Some(match kind {
            "label" | "time_pattern" => Self::Texts(vec![]),
            "datetime" => Self::Times(vec![]),
            "period" => Self::Periods(vec![], vec![]),
            "integer" => Self::Whole(vec![]),
            "float" => Self::Numbers(vec![]),
            _ => return None,
        })
    }

    /// Add these rows of a query of [`stored_sql`].
    fn add(&mut self, batch: &RecordBatch, rows: Range<usize>) {
        let times = |column: usize| {
            let times = batch.column(column);
            &times.as_primitive::<TimestampMicrosecondType>().values()[rows.clone()]
        };
        match self {
            Self::Texts(to) => {
                let texts: &StringArray = batch.column(2).as_string();
                to.extend(rows.map(|row| texts.value(row).to_string()));
            }
            Self::Times(to) => to.extend(times(2)),
            Self::Periods(start, end) => {
                start.extend(times(2));
                end.extend(times(3));
            }
            Self::Whole(to) => to.extend(&longs(batch, 2).values()[rows]),
            Self::Numbers(to) => {
                let numbers: &Float64Array = batch.column(2).as_primitive();
                to.extend(&numbers.values()[rows]);
            }
        }
    }
}

/// The stored keys of axes of one kind: axis, position, key, in the order of
/// the keys.
fn stored_sql(kind: &str) -> &'static str {
    match kind {
        "label" => {
            "SELECT axis_id, pos, label FROM axis_label
             WHERE axis_id = ANY(?::BIGINT[]) ORDER BY axis_id, ordinal, pos"
        }
        // The text of `axis_position_stored`: clauses joined by `,`, the terms
        // of one by `;`.
        "time_pattern" => {
            "SELECT axis_id, pos, string_agg(clause, ',' ORDER BY clause_no)
             FROM (SELECT axis_id, pos, clause_no, any_value(ordinal) AS ordinal,
                     string_agg(unit || range_start || '-' || range_end, ';' ORDER BY term_no)
                       AS clause
                   FROM axis_time_pattern WHERE axis_id = ANY(?::BIGINT[])
                   GROUP BY axis_id, pos, clause_no)
             GROUP BY axis_id, pos ORDER BY axis_id, any_value(ordinal), pos"
        }
        "datetime" => {
            "SELECT axis_id, pos, ts FROM axis_datetime
             WHERE axis_id = ANY(?::BIGINT[]) ORDER BY axis_id, pos"
        }
        "period" => {
            "SELECT axis_id, pos, start_ts, end_ts FROM axis_period
             WHERE axis_id = ANY(?::BIGINT[]) ORDER BY axis_id, pos"
        }
        "integer" => {
            "SELECT axis_id, pos, num FROM axis_integer
             WHERE axis_id = ANY(?::BIGINT[]) ORDER BY axis_id, pos"
        }
        _ => {
            "SELECT axis_id, pos, coord FROM axis_float
             WHERE axis_id = ANY(?::BIGINT[]) ORDER BY axis_id, pos"
        }
    }
}

/// An `axis` row.
struct AxisRow {
    id: i64,
    kind: String,
    length: i32,
    start_ts: Option<i64>,
    step_months: Option<i32>,
    step_micros: Option<i64>,
    start_int: Option<i64>,
    step_int: Option<i64>,
    start_float: Option<f64>,
    step_float: Option<f64>,
}

impl AxisRow {
    /// The keys of an axis stored as start and step, by the one arithmetic of
    /// the writer (`encoding`) and the views (`axis_param_*`); `None` for one
    /// whose keys are stored. An axis without a step or beyond the range of
    /// its type gives too few keys.
    fn regular(&self) -> Option<Keys> {
        let places = 0..i64::from(self.length);
        match (&*self.kind, self.start_ts, self.start_int, self.start_float) {
            ("datetime", Some(start), ..) => {
                let step = self.step_months.zip(self.step_micros);
                let keys = step.map(|(months, micros)| {
                    let step = Duration { months, micros };
                    places.map_while(move |i| datetime_coord(start, &step, i))
                });
                Some(Keys::Times(keys.into_iter().flatten().collect()))
            }
            ("integer", _, Some(start), _) => {
                let key = |i: i64| start.checked_add(self.step_int?.checked_mul(i)?);
                Some(Keys::Whole(places.map_while(key).collect()))
            }
            ("float", _, _, Some(start)) => {
                let key = |i: i64| Some(start + self.step_float? * i as f64);
                Some(Keys::Numbers(places.map_while(key).collect()))
            }
            _ => None,
        }
    }
}

/// The table of these axes, and what the values need of them. An axis that is
/// missing, of an unknown kind, without all its keys or longer than `longest`
/// is in neither: every value that uses it is broken.
fn load_axes(
    call: &Call<'_>,
    ids: BTreeSet<i64>,
    longest: usize,
) -> Result<(Table, HashMap<i64, Axis>), DbError> {
    if ids.is_empty() {
        return Ok((table(axes_schema(), None)?, HashMap::new()));
    }
    let mut stmt = call.conn.prepare(
        "SELECT id, kind, length, epoch_us(p_start_ts), p_step_months, p_step_micros,
                p_start_int, p_step_int, p_start_dbl, p_step_dbl
         FROM axis WHERE id = ANY(?::BIGINT[]) ORDER BY id",
    )?;
    let rows = stmt
        .query_map([id_list(ids)], |r| {
            Ok(AxisRow {
                id: r.get(0)?,
                kind: r.get(1)?,
                length: r.get(2)?,
                start_ts: r.get(3)?,
                step_months: r.get(4)?,
                step_micros: r.get(5)?,
                start_int: r.get(6)?,
                step_int: r.get(7)?,
                start_float: r.get(8)?,
                step_float: r.get(9)?,
            })
        })?
        .filter(|row| !row.as_ref().is_ok_and(|a| a.length as usize > longest))
        .collect::<Result<Vec<AxisRow>, _>>()?;

    let mut regular: HashMap<i64, Keys> = HashMap::new();
    let mut stored_ids: HashMap<&str, Vec<i64>> = HashMap::new();
    for row in &rows {
        call.check()?;
        match row.regular() {
            Some(keys) => drop(regular.insert(row.id, keys)),
            None => stored_ids.entry(&row.kind).or_default().push(row.id),
        }
    }
    let mut stored: HashMap<i64, (Vec<i32>, Keys)> = HashMap::new();
    for (kind, ids) in stored_ids {
        if Keys::of(kind).is_none() {
            continue;
        }
        for batch in &run_with(call, stored_sql(kind), [id_list(ids)])?.batches {
            let axis = longs(batch, 0).values();
            let positions = batch.column(1).as_primitive::<Int32Type>().values();
            let mut from = 0;
            for run in axis.chunk_by(|a, b| a == b) {
                let to = from + run.len();
                let (pos, keys) = stored
                    .entry(run[0])
                    .or_insert_with(|| (vec![], Keys::of(kind).expect("a known kind")));
                pos.extend(&positions[from..to]);
                keys.add(batch, from..to);
                from = to;
            }
        }
    }

    let mut out = AxesBuilder::default();
    let mut axes = HashMap::new();
    for row in rows {
        call.check()?;
        let length = row.length as usize;
        let (place, keys) = match (regular.remove(&row.id), stored.remove(&row.id)) {
            (Some(keys), _) => (None, keys),
            (None, Some((positions, keys))) => match places(&positions, length) {
                Some(place) => (place, keys),
                None => continue,
            },
            (None, None) => continue,
        };
        if out.add(row.id, &row.kind, length, keys) {
            axes.insert(row.id, Axis { length, place });
        }
    }
    Ok((out.finish()?, axes))
}

/// The place of each position in the order of the keys, from the positions in
/// that order; the inner `None` where they are the same. `None` if they are
/// not every position once.
#[allow(clippy::option_option)]
fn places(positions: &[i32], length: usize) -> Option<Option<Vec<i32>>> {
    if positions.len() != length {
        return None;
    }
    if positions.iter().zip(0..).all(|(&pos, place)| pos == place) {
        return Some(None);
    }
    let mut out = vec![-1; length];
    for (&pos, place) in positions.iter().zip(0..) {
        let to = out.get_mut(usize::try_from(pos).ok()?)?;
        if *to != -1 {
            return None;
        }
        *to = place;
    }
    Some(Some(out))
}

#[derive(Default)]
struct AxesBuilder {
    id: Int64Builder,
    kind: StringBuilder,
    texts: ListBuilder<StringBuilder>,
    times: ListBuilder<TimestampMicrosecondBuilder>,
    end_times: ListBuilder<TimestampMicrosecondBuilder>,
    whole: ListBuilder<Int64Builder>,
    numbers: ListBuilder<Float64Builder>,
}

impl AxesBuilder {
    /// Add an axis, unless it has not as many keys as it says.
    fn add(&mut self, id: i64, kind: &str, length: usize, keys: Keys) -> bool {
        let found = match &keys {
            Keys::Texts(k) => k.len(),
            Keys::Times(k) | Keys::Periods(k, _) | Keys::Whole(k) => k.len(),
            Keys::Numbers(k) => k.len(),
        };
        if found != length {
            return false;
        }
        self.id.append_value(id);
        self.kind.append_value(kind);
        let (mut texts, mut times, mut ends, mut whole, mut numbers) =
            (false, false, false, false, false);
        match keys {
            Keys::Texts(k) => {
                k.iter().for_each(|k| self.texts.values().append_value(k));
                texts = true;
            }
            Keys::Times(k) => {
                self.times.values().append_slice(&k);
                times = true;
            }
            Keys::Periods(start, end) => {
                self.times.values().append_slice(&start);
                self.end_times.values().append_slice(&end);
                (times, ends) = (true, true);
            }
            Keys::Whole(k) => {
                self.whole.values().append_slice(&k);
                whole = true;
            }
            Keys::Numbers(k) => {
                self.numbers.values().append_slice(&k);
                numbers = true;
            }
        }
        self.texts.append(texts);
        self.times.append(times);
        self.end_times.append(ends);
        self.whole.append(whole);
        self.numbers.append(numbers);
        true
    }

    fn finish(mut self) -> Result<Table, DbError> {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(self.id.finish()),
            Arc::new(self.kind.finish()),
            Arc::new(self.texts.finish()),
            Arc::new(self.times.finish()),
            Arc::new(self.end_times.finish()),
            Arc::new(self.whole.finish()),
            Arc::new(self.numbers.finish()),
        ];
        table(axes_schema(), Some(columns))
    }
}

// --- the parts ---------------------------------------------------------------------

/// A part as it is read: the tables, and the axes it brings.
struct Read {
    part: ValuePart,
    axes: HashMap<i64, Axis>,
}

impl Read {
    fn new(axes: (Table, HashMap<i64, Axis>)) -> Result<Self, DbError> {
        Ok(Self {
            part: ValuePart {
                scalars: table(scalars_schema(), None)?,
                series: table(series_schema(), None)?,
                entries: table(entries_schema(), None)?,
                axes: axes.0,
            },
            axes: axes.1,
        })
    }
}

fn read_scalars(call: &Call<'_>, values: &[ScalarAt]) -> Result<Read, DbError> {
    // By the row, which stays the same while nobody writes. Where the rows lie
    // close together, as after a write of them all, a range is quicker than a
    // long list; what else it holds is taken out below.
    let first = values.iter().map(|v| v.row).min().unwrap_or_default();
    let last = values.iter().map(|v| v.row).max().unwrap_or_default();
    let close = (last - first) as usize / 2 < values.len();
    let (rows, which) = if close {
        let range = format!("valid_to_commit IS NULL AND rowid BETWEEN {first} AND {last}");
        (vec![], range)
    } else {
        let rows = id_list(values.iter().map(|v| v.row));
        (vec![rows], "rowid = ANY(?::BIGINT[])".into())
    };
    let sql = format!(
        "SELECT parameter_definition_id AS parameter_id, entity_id, alternative_id, {VALUE},
                value_kind = 'cleared' OR {SOUND} AS sound
         FROM value_scalar WHERE {which} ORDER BY 1, 2, 3"
    );
    let mut found = run_with(call, &sql, duckdb::params_from_iter(rows))?;
    if close && found.num_rows() > values.len() {
        let mut wanted = values.iter().map(|v| v.key).peekable();
        for batch in &mut found.batches {
            // Both are in the order of the keys.
            let mask: BooleanArray = (0..batch.num_rows())
                .map(|row| Some(wanted.next_if_eq(&key_at(batch, row)).is_some()))
                .collect();
            *batch = filter_record_batch(batch, &mask)?;
        }
    }
    let (found, sound) = split_last(found)?;
    if !all_true(&sound) {
        let mut bad = BTreeSet::new();
        for (batch, sound) in found.batches.iter().zip(&sound) {
            let sound = sound.as_boolean();
            let rows = (0..batch.num_rows()).filter(|&i| sound.is_null(i) || !sound.value(i));
            bad.extend(rows.map(|i| key_at(batch, i)));
        }
        return Err(bad_values(call, InconsistentWhat::BrokenValue, bad));
    }
    let mut read = Read::new(load_axes(call, BTreeSet::new(), 0)?)?;
    let schema = read.part.scalars.schema.clone();
    for batch in found.batches {
        let batch = RecordBatch::try_new(schema.clone(), batch.columns().to_vec())?;
        read.part.scalars.batches.push(batch);
    }
    Ok(read)
}

/// The columns of the query of [`read_entries`] before the value columns.
const ENTRY_COLUMNS: &str = "v.parameter_definition_id, v.entity_id, v.alternative_id,
    parameter_type_id, axis1_id, axis2_id, axis3_id, axis4_id, i1_pos, i2_pos, i3_pos, i4_pos";

fn read_entries(
    call: &Call<'_>,
    values: &[EntriesAt],
    plan: &Plan,
    known: &HashMap<i64, Axis>,
) -> Result<Read, DbError> {
    let sql = format!(
        "SELECT {ENTRY_COLUMNS}, {VALUE}, {SOUND} AS sound
         FROM value_long v
         WHERE valid_to_commit IS NULL AND rowid BETWEEN ? AND ?
           AND (v.parameter_definition_id, v.entity_id, v.alternative_id) IN
               (SELECT (unnest(?::BIGINT[]), unnest(?::BIGINT[]), unnest(?::BIGINT[])))"
    );
    let first = values.iter().map(|v| v.rows.0).min().unwrap_or_default();
    let last = values.iter().map(|v| v.rows.1).max().unwrap_or_default();
    let mut bound = vec![Value::BigInt(first), Value::BigInt(last)];
    bound.extend(key_lists(values.iter().map(|v| v.key)));
    let found = run_with(call, &sql, duckdb::params_from_iter(bound))?;
    let rows = concat_batches(&found.schema, &found.batches)?;
    drop(found);

    let mut bad = BTreeSet::new();
    let ids = values.iter().flat_map(|v| &v.axes).copied();
    let new = ids.filter(|id| !known.contains_key(id)).collect();
    let (axes_table, axes) = load_axes(call, new, usize::MAX)?;
    let axis = |id: &i64| known.get(id).or_else(|| axes.get(id));

    struct Cell {
        key: Key,
        at: [i32; 4],
        axes: [i64; 4],
        levels: usize,
    }
    let axis_ids: [&Int64Array; 4] = [4, 5, 6, 7].map(|c| longs(&rows, c));
    let positions: [&[i32]; 4] =
        [8, 9, 10, 11].map(|c| &**rows.column(c).as_primitive::<Int32Type>().values());
    let sound = rows.column(rows.num_columns() - 1).as_boolean();
    let mut cells = Vec::with_capacity(rows.num_rows());
    for row in 0..rows.num_rows() {
        let key = key_at(&rows, row);
        let used = levels(&axis_ids.map(|a| long(a, row)));
        let mut cell = Cell {
            key,
            at: [0; 4],
            axes: [0; 4],
            levels: 0,
        };
        let mut good = sound.is_valid(row) && sound.value(row) && used.is_some();
        for (level, positions) in positions.iter().enumerate() {
            let pos = positions[row];
            match used.as_ref().and_then(|u| u.get(level)) {
                None => good &= pos == 0,
                Some(id) => match axis(id).and_then(|a| a.place(pos)) {
                    None => good = false,
                    Some(at) => {
                        cell.at[level] = at;
                        cell.axes[level] = *id;
                        cell.levels = level + 1;
                    }
                },
            }
        }
        if good {
            cells.push(cell);
        } else {
            bad.insert(key);
        }
    }
    if !bad.is_empty() {
        return Err(bad_values(call, InconsistentWhat::BrokenValue, bad));
    }
    let mut order: Vec<u32> = (0..cells.len() as u32).collect();
    order.sort_unstable_by_key(|&i| {
        let c = &cells[i as usize];
        (c.key, &c.at[..c.levels], &c.axes[..c.levels])
    });

    let mut ids = ListBuilder::new(Int64Builder::new());
    let mut names = ListBuilder::new(StringBuilder::new());
    let mut at = ListBuilder::new(Int32Builder::new());
    let types = longs(&rows, 3);
    for &i in &order {
        let cell = &cells[i as usize];
        ids.values().append_slice(&cell.axes[..cell.levels]);
        ids.append(true);
        at.values().append_slice(&cell.at[..cell.levels]);
        at.append(true);
        plan.add_level_names(&mut names, long(types, i as usize), cell.levels);
    }
    let mut columns = key_columns(order.iter().map(|&i| cells[i as usize].key));
    columns.extend([
        Arc::new(ids.finish()) as ArrayRef,
        Arc::new(names.finish()),
        Arc::new(at.finish()),
    ]);
    let order = UInt32Array::from(order);
    for column in &rows.columns()[12..rows.num_columns() - 1] {
        columns.push(take(column, &order, None)?);
    }
    let mut read = Read::new((axes_table, axes))?;
    read.part.entries = table(entries_schema(), Some(columns))?;
    Ok(read)
}

fn read_series(
    call: &Call<'_>,
    values: &[SeriesAt],
    plan: &Plan,
    known: &HashMap<i64, Axis>,
) -> Result<Read, DbError> {
    let place: HashMap<i64, usize> = values.iter().map(|v| v.array_id).zip(0..).collect();
    // The numbers of each value, as they are stored.
    let mut stored: Vec<Option<ArrayRef>> = vec![None; values.len()];
    // Up to some keys DuckDB goes through the index; a longer list is a scan
    // within the range of the ids. A few lookups are quicker than one scan.
    let at_once = if values.len() <= 4 * INDEX_KEYS {
        INDEX_KEYS
    } else {
        values.len()
    };
    for some in values.chunks(at_once) {
        let found = run_with(
            call,
            "SELECT array_id, \"values\", values_int FROM value_array
             WHERE array_id = ANY(?::BIGINT[])",
            [id_list(some.iter().map(|v| v.array_id))],
        )?;
        for batch in &found.batches {
            for (row, id) in longs(batch, 0).values().iter().enumerate() {
                let (numbers, whole) = (batch.column(1), batch.column(2));
                let payload = if numbers.is_valid(row) {
                    Some(numbers.as_list::<i32>().value(row))
                } else if whole.is_valid(row) {
                    Some(whole.as_list::<i32>().value(row))
                } else {
                    None
                };
                stored[place[id]] = payload.filter(|p| p.null_count() == 0);
            }
        }
    }

    let ids = values.iter().flat_map(|v| v.axes.iter().flatten()).copied();
    let new = ids.filter(|id| !known.contains_key(id)).collect();
    // An axis is no longer than the numbers of a value that it belongs to.
    let longest = stored.iter().flatten().map(|p| p.len()).max();
    let (axes_table, axes) = load_axes(call, new, longest.unwrap_or_default())?;
    let axis = |id: &i64| known.get(id).or_else(|| axes.get(id));

    let mut bad = BTreeSet::new();
    let mut kinds = StringBuilder::new();
    let mut axis_ids = ListBuilder::new(Int64Builder::new());
    let mut names = ListBuilder::new(StringBuilder::new());
    let size = |t: &DataType| {
        let of_type = stored.iter().flatten().filter(|p| p.data_type() == t);
        of_type.map(|p| p.len()).sum()
    };
    let mut numbers = ListBuilder::new(Float64Builder::with_capacity(size(&DataType::Float64)));
    let mut whole = ListBuilder::new(Int64Builder::with_capacity(size(&DataType::Int64)));
    for (value, payload) in values.iter().zip(&mut stored) {
        call.check()?;
        let ids = levels(&value.axes);
        let axes: Option<Vec<&Axis>> = ids.as_ref().and_then(|ids| ids.iter().map(axis).collect());
        let (Some(ids), Some(axes), Some(payload)) = (ids, axes, payload.take()) else {
            bad.insert(value.key);
            continue;
        };
        let length = axes
            .iter()
            .try_fold(1, |n: usize, a| n.checked_mul(a.length));
        if length != Some(payload.len()) {
            bad.insert(value.key);
            continue;
        }
        if let Some(stored) = payload.as_primitive_opt::<Float64Type>() {
            kinds.append_value("float");
            match in_order(stored.values(), &axes) {
                None => numbers.values().append_slice(stored.values()),
                Some(turned) => numbers.values().append_slice(&turned),
            }
            numbers.append(true);
            whole.append(false);
        } else {
            let stored = payload.as_primitive::<Int64Type>();
            kinds.append_value("int");
            match in_order(stored.values(), &axes) {
                None => whole.values().append_slice(stored.values()),
                Some(turned) => whole.values().append_slice(&turned),
            }
            whole.append(true);
            numbers.append(false);
        }
        axis_ids.values().append_slice(&ids);
        axis_ids.append(true);
        plan.add_level_names(&mut names, value.type_id, ids.len());
    }
    if !bad.is_empty() {
        return Err(bad_values(call, InconsistentWhat::BrokenValue, bad));
    }
    let mut columns = key_columns(values.iter().map(|v| v.key));
    columns.extend([
        Arc::new(kinds.finish()) as ArrayRef,
        Arc::new(axis_ids.finish()),
        Arc::new(names.finish()),
        Arc::new(numbers.finish()),
        Arc::new(whole.finish()),
    ]);
    let mut read = Read::new((axes_table, axes))?;
    read.part.series = table(series_schema(), Some(columns))?;
    Ok(read)
}

/// The stored numbers in the order of the keys, the last level fastest;
/// `None` where that is how they are stored.
fn in_order<T: Copy + Default>(stored: &[T], axes: &[&Axis]) -> Option<Vec<T>> {
    if axes.iter().all(|a| a.place.is_none()) {
        return None;
    }
    let (last, outer) = axes.split_last()?;
    // Where each run of the last level starts, in the order it is stored.
    let mut starts = vec![0usize];
    for axis in outer {
        let mut next = Vec::with_capacity(starts.len() * axis.length);
        for start in starts {
            next.extend((0..axis.length).map(|pos| {
                let place = axis.place.as_ref().map_or(pos, |p| p[pos] as usize);
                start * axis.length + place
            }));
        }
        starts = next;
    }
    let mut out = vec![T::default(); stored.len()];
    for (run, start) in stored.chunks(last.length).zip(starts) {
        let to = &mut out[start * last.length..][..last.length];
        match &last.place {
            None => to.copy_from_slice(run),
            Some(place) => run
                .iter()
                .zip(place)
                .for_each(|(&v, &p)| to[p as usize] = v),
        }
    }
    Some(out)
}

/// Up to this many keys in one statement DuckDB goes through the index of
/// `value_array` (`docs/dev/engine_rules.md`, §2).
const INDEX_KEYS: usize = 50;

impl<R: Deref<Target = Reader>> Values<R> {
    /// [`Reader::values`], with the reader in the form the iterator keeps.
    pub fn new(reader: R, keys: &Table, part_size: u64) -> Result<Self, DbError> {
        if part_size == 0 {
            return Err(DbError::Api("part_size must be at least 1".into()));
        }
        let keys = keys_of(keys)?;
        let plan = reader.session.call(|call| Plan::make(call, &keys))?;
        Ok(Self {
            reader,
            // The offsets of an Arrow list are 32 bits wide.
            part_size: part_size.min(i32::MAX as u64),
            plan,
            done: [0; 3],
            axes: HashMap::new(),
        })
    }

    fn next_part(&mut self) -> Result<Option<ValuePart>, DbError> {
        let (plan, known) = (&self.plan, &self.axes);
        let scalars = &plan.scalars[self.done[0]..];
        let entries = &plan.entries[self.done[1]..];
        let series = &plan.series[self.done[2]..];
        let session = &self.reader.session;
        let mut used: Vec<i64> = vec![];
        let (form, n, read) = if !scalars.is_empty() {
            let n = fitting(scalars.iter().map(|_| 1), self.part_size);
            (0, n, session.call(|c| read_scalars(c, &scalars[..n]))?)
        } else if !entries.is_empty() {
            let n = fitting(entries.iter().map(|e| e.size), self.part_size);
            used.extend(entries[..n].iter().flat_map(|e| &e.axes));
            let read = session.call(|c| read_entries(c, &entries[..n], plan, known))?;
            (1, n, read)
        } else if !series.is_empty() {
            let n = fitting(series.iter().map(|s| s.size), self.part_size);
            used.extend(series[..n].iter().flat_map(|s| s.axes.iter().flatten()));
            let read = session.call(|c| read_series(c, &series[..n], plan, known))?;
            (2, n, read)
        } else {
            return Ok(None);
        };
        // The part is whole: only now does the iteration go on.
        self.done[form] += n;
        self.axes.extend(read.axes);
        for axis in used {
            let left = self.plan.uses.get_mut(&axis).expect("a planned axis");
            *left -= 1;
            if *left == 0 {
                self.axes.remove(&axis);
            }
        }
        Ok(Some(read.part))
    }
}

impl<R: Deref<Target = Reader>> Iterator for Values<R> {
    type Item = Result<ValuePart, DbError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_part().transpose()
    }
}

impl Reader {
    /// The values of `keys`, in parts. `keys` is any table with the columns
    /// `parameter_id`, `entity_id` and `alternative_id`, such as the rows of
    /// [`Reader::value_keys`] that the caller wants; other columns are
    /// ignored.
    ///
    /// Each key comes back exactly once, whole and as it is stored (a default
    /// is not applied, a cleared value is a row). Scalars come first, then
    /// entries, then series, each by ids; a part holds values of one form
    /// with about `part_size` single values ([`PART_SIZE`] is a good one), and
    /// a larger value is a part alone. An axis comes once, in the first part
    /// that uses it.
    ///
    /// Each part is a call of its own: others may run between two parts. A
    /// key that the file does not have is [`DbError::UnknownName`] here, one
    /// that has two values [`InconsistentWhat::TwoValues`]. A part with values
    /// that cannot be read is [`InconsistentWhat::BrokenValue`] with the keys
    /// of all of them; without these, the rest can be read.
    pub fn values(&self, keys: &Table, part_size: u64) -> Result<Values<&Self>, DbError> {
        Values::new(self, keys, part_size)
    }
}

/// The usual `part_size` of [`Reader::values`]: some MiB a part.
pub const PART_SIZE: u64 = 150_000;
