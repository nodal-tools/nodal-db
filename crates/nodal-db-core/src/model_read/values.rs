//! [`Reader::values`]: the values of chosen keys, in parts.
//!
//! **Plan, then parts.** [`Values::new`] finds every key in its table and
//! keeps its form, in the order of the parts. Each part is then one call of the
//! session. Nothing stays open between two parts, so other calls may run there,
//! and what the iterator holds does not grow with the parts it has given.
//!
//! **Scalars come with the plan** ([`Scalars`]): one is no larger than what
//! the plan needs to find it, and the scan that finds it has it at hand. So
//! their parts read nothing. Only texts, which may be long, are read later, as
//! many at a time as fit in [`TEXTS`].
//!
//! **A part of entries or series is a range of keys** ([`range_of`]), and its
//! rows are chosen by it: DuckDB passes over the row groups outside of the
//! range by their minima and maxima. The rows of a part lie together for each
//! alternative, but not over all of them, as alternatives are usually written
//! one after the other; so a range of row ids would be most of the table in
//! every part, and a list of them a scan of it. What else the range holds is
//! taken out here, or by DuckDB where it is much ([`Plan::sparse`]).
//!
//! **Many short series** come from the file some parts at a time
//! ([`Ahead`]): DuckDB decodes the numbers of 2048 rows at once, so a part of
//! some hundred rows out of each alternative would decode most of them in
//! vain. For the same reason such a read is not small ([`AHEAD`]) and ends
//! where a part ends ([`whole_parts`]).
//!
//! **Place and order.** A number is stored at the position (`pos`) of each of
//! its keys; an axis may present its keys in another order (`ordinal`).
//! [`load_axes`] gives the keys in their order and, where the two differ, the
//! place of each position in it ([`Axis::place`]). The numbers of a series
//! and the `at` of an entry are turned with it, so no caller sees `pos`.
//!
//! **Broken values.** What does not fit together is
//! [`InconsistentWhat::BrokenValue`] with every bad key of the part and the
//! first reason ([`BrokenReason`]) of each. A part
//! that failed is not passed over: the next call tries it again, so that
//! nobody takes the end of the iteration for the end of the values.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::{Deref, Range};
use std::sync::Arc;

use duckdb::arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, BooleanArray, Float64Array, Float64Builder,
    Int32Builder, Int64Array, Int64Builder, ListBuilder, PrimitiveArray, RecordBatch, StringArray,
    StringBuilder, TimestampMicrosecondBuilder,
};
use duckdb::arrow::buffer::NullBuffer;
use duckdb::arrow::compute::{cast_with_options, interleave, CastOptions};
use duckdb::arrow::datatypes::{
    ArrowPrimitiveType, DataType, Field, Float64Type, Int32Type, Int64Type, Schema, SchemaRef,
    TimeUnit, TimestampMicrosecondType,
};
use duckdb::types::Value;

use super::functions::{bad_keys_sql, problems};
use super::{prepare, run, Reader, Table};
use crate::encoding::{datetime_coord, Duration};
use crate::error::{
    Broken, BrokenReason, DbError, InconsistentWhat, Problem, UnknownKind, ValueForm,
};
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
    texts: Texts,
    ahead: Ahead,
    /// The axes that were given and are still needed.
    axes: HashMap<i64, Axis>,
}

/// The values by form, each list by key.
#[derive(Default)]
struct Plan {
    scalars: Scalars,
    entries: Vec<EntriesAt>,
    series: Vec<SeriesAt>,
    /// The alternatives of all keys, for the `IN` of a query.
    alternatives: String,
    /// Are the texts among the scalars, the entries so few among the others of
    /// their parameters and alternatives that DuckDB is to choose them by key?
    sparse: [bool; 2],
    /// The kinds of value among the entries of the parameters. The columns of
    /// the others are empty, and a part does not read them.
    kinds: BTreeSet<String>,
    /// Do the parameters have series in these alternatives that are not among
    /// the keys?
    more_series: bool,
    /// How many values still to come use an axis.
    uses: HashMap<i64, usize>,
    /// The level names of each declared type.
    level_names: HashMap<i64, Vec<String>>,
}

/// A kind of single value.
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Float,
    Int,
    Bool,
    Text,
    Time,
    Duration,
    Cleared,
}

impl Kind {
    const ALL: [Self; 7] = [
        Self::Float,
        Self::Int,
        Self::Bool,
        Self::Text,
        Self::Time,
        Self::Duration,
        Self::Cleared,
    ];

    /// Its `value_kind`.
    fn name(self) -> &'static str {
        match self {
            Self::Float => "float",
            Self::Int => "int",
            Self::Bool => "bool",
            Self::Text => "string",
            Self::Time => "date_time",
            Self::Duration => "duration",
            Self::Cleared => "cleared",
        }
    }

    /// What the plan reads of it, null where the value is not there: of a text
    /// the number of its bytes.
    fn content(self) -> &'static str {
        match self {
            Self::Float => "v_float",
            Self::Int => "v_int",
            Self::Bool => "v_bool",
            Self::Text => "strlen(v_str)",
            Self::Time => "v_datetime",
            Self::Duration => {
                "CASE WHEN v_dur_micros IS NOT NULL THEN v_dur_months END, v_dur_micros"
            }
            Self::Cleared => "TRUE",
        }
    }
}

/// The scalars, by key.
#[derive(Default)]
struct Scalars {
    keys: Vec<Key>,
    /// `None`: an unknown kind, or its value is not there.
    kinds: Vec<Option<Kind>>,
    /// The bits of a number, a truth value or a time; the number of bytes of a
    /// text; the place of a duration in `durations`.
    words: Vec<u64>,
    /// Months and microseconds.
    durations: Vec<(i32, i64)>,
}

impl Scalars {
    /// Take the values of these rows, each with its place, from a batch that has
    /// [`Kind::content`] from the column 3 on.
    fn take(&mut self, kind: Kind, batch: &RecordBatch, rows: &[(usize, usize)]) {
        let content = batch.column(3);
        let Self {
            kinds,
            words,
            durations,
            ..
        } = self;
        let mut fill = |word: &mut dyn FnMut(usize) -> u64| {
            for &(row, place) in rows.iter().filter(|r| content.is_valid(r.0)) {
                words[place] = word(row);
                kinds[place] = Some(kind);
            }
        };
        match kind {
            Kind::Float => {
                let values = content.as_primitive::<Float64Type>().values();
                fill(&mut |row| values[row].to_bits());
            }
            Kind::Int | Kind::Text => {
                let values = longs(batch, 3).values();
                fill(&mut |row| values[row] as u64);
            }
            Kind::Bool => {
                let values = content.as_boolean();
                fill(&mut |row| values.value(row).into());
            }
            Kind::Time => {
                let values = content.as_primitive::<TimestampMicrosecondType>().values();
                fill(&mut |row| values[row] as u64);
            }
            Kind::Duration => {
                let months = content.as_primitive::<Int32Type>().values();
                let micros = longs(batch, 4).values();
                fill(&mut |row| {
                    durations.push((months[row], micros[row]));
                    durations.len() as u64 - 1
                });
            }
            Kind::Cleared => fill(&mut |_| 0),
        }
    }

    /// Keep those for which `stays` is true, in their order.
    fn retain(&mut self, mut stays: impl FnMut(usize) -> bool) {
        let all = 0..self.keys.len();
        let Some(mut n) = all.clone().find(|&i| !stays(i)) else {
            return;
        };
        for i in n + 1..all.end {
            if stays(i) {
                self.keys[n] = self.keys[i];
                self.kinds[n] = self.kinds[i];
                self.words[n] = self.words[i];
                n += 1;
            }
        }
        self.keys.truncate(n);
        self.keys.shrink_to_fit();
        self.kinds.truncate(n);
        self.kinds.shrink_to_fit();
        self.words.truncate(n);
        self.words.shrink_to_fit();
    }

    /// The places of the texts in `range`.
    fn texts(&self, range: Range<usize>) -> impl Iterator<Item = usize> + '_ {
        range.filter(|&i| self.kinds[i] == Some(Kind::Text))
    }
}

/// Texts of scalars that were read before their part.
#[derive(Default)]
struct Texts {
    /// The scalars that they belong to, by their places in the plan.
    scalars: Range<usize>,
    /// Theirs, in their order.
    texts: Option<ArrayRef>,
}

struct EntriesAt {
    key: Key,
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

/// Numbers of series that were read before their part, as they are stored.
#[derive(Default)]
struct Ahead {
    /// Their places in the plan.
    series: Range<usize>,
    numbers: Vec<Option<ArrayRef>>,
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

/// How many numbers a row of `value_array` has by its axes, and where from;
/// null beyond 64 bits.
pub(super) const SIZE: &str = "TRY_CAST(coalesce(x1.length, 1)::HUGEINT * coalesce(x2.length, 1)
    * coalesce(x3.length, 1) * coalesce(x4.length, 1) AS BIGINT)
  FROM value_array
  LEFT JOIN axis x1 ON x1.id = axis1_id
  LEFT JOIN axis x2 ON x2.id = axis2_id
  LEFT JOIN axis x3 ON x3.id = axis3_id
  LEFT JOIN axis x4 ON x4.id = axis4_id";

const KEY: [&str; 3] = ["parameter_id", "entity_id", "alternative_id"];

/// The value columns with the kind that fills each; `value_kind` is always
/// filled.
const VALUE: [(&str, &str); 8] = [
    ("", "value_kind"),
    ("float", "v_float"),
    ("int", "v_int"),
    ("bool", "v_bool"),
    ("string", "v_str"),
    ("date_time", "v_datetime"),
    ("duration", "v_dur_months"),
    ("duration", "v_dur_micros"),
];

/// Is the payload of `value_kind` there? Null for an unknown kind.
const SOUND: &str = "CASE value_kind WHEN 'float' THEN v_float IS NOT NULL
  WHEN 'int' THEN v_int IS NOT NULL WHEN 'bool' THEN v_bool IS NOT NULL
  WHEN 'string' THEN v_str IS NOT NULL WHEN 'date_time' THEN v_datetime IS NOT NULL
  WHEN 'duration' THEN v_dur_months IS NOT NULL AND v_dur_micros IS NOT NULL END";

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
        ("time_zone", DataType::Utf8),
        ("calendar", DataType::Utf8),
        ("crs", DataType::Utf8),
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

/// The condition for the rows of `value_*` whose key lies between the first and
/// the last of `keys` (in order): the parameter and the entity each in their
/// range. It holds rows of other keys too. Conditions on plain columns, which
/// the scan itself can test.
fn range_of(keys: impl Iterator<Item = Key>, alternatives: &str) -> String {
    let mut parameters: Vec<i64> = vec![];
    let (mut first, mut last) = (i64::MAX, i64::MIN);
    for (parameter, entity, _) in keys {
        if parameters.last() != Some(&parameter) {
            parameters.push(parameter);
        }
        (first, last) = (first.min(entity), last.max(entity));
    }
    let (from, to) = (parameters.first(), parameters.last());
    let (from, to) = from.zip(to).map_or((0, 0), |(&a, &b)| (a, b));
    let some = match parameters.len() {
        0 | 1 => String::new(),
        _ => format!(" AND parameter_definition_id IN ({})", joined(&parameters)),
    };
    format!(
        "parameter_definition_id BETWEEN {from} AND {to}{some}
         AND entity_id BETWEEN {first} AND {last} AND alternative_id IN ({alternatives})"
    )
}

fn joined(ids: &[i64]) -> String {
    let ids: Vec<String> = ids.iter().map(i64::to_string).collect();
    ids.join(", ")
}

/// The condition for the rows of exactly the keys of three bound lists.
const BY_KEY: &str = "(parameter_definition_id, entity_id, alternative_id) IN
    (SELECT (unnest(?::BIGINT[]), unnest(?::BIGINT[]), unnest(?::BIGINT[])))";

/// Finds keys in an ordered list. Quick where they come in runs of the same
/// order, as the rows of a table usually do: it tries the place that is as far
/// from the last one as that was from the one before. For a key elsewhere it
/// starts where the entity would be if the ids were evenly spread, as the
/// halving of a long list waits for the memory at every step.
struct Finder<'a> {
    keys: &'a [Key],
    at: usize,
    step: usize,
    parameters: Vec<KeysOfParameter>,
    /// The one of the last key.
    parameter: usize,
    /// The rows of the last batch that have one of the keys, and its place.
    found: Vec<(usize, usize)>,
    /// Where to start for each row, and the keys there.
    guesses: Vec<usize>,
    there: Vec<Key>,
}

/// The keys of one parameter in an ordered list.
struct KeysOfParameter {
    id: i64,
    places: Range<usize>,
    /// The first and the last entity.
    entities: [i64; 2],
    /// How many keys there are to one step of the entity's id.
    dense: f64,
}

/// The place of a key that is not in the list.
const NOWHERE: usize = usize::MAX;

/// Up to this distance from key to key the rows are in a run.
const RUN: usize = 64;

impl<'a> Finder<'a> {
    fn new(keys: &'a [Key]) -> Self {
        let mut parameters = vec![];
        let mut start = 0;
        for some in keys.chunk_by(|a, b| a.0 == b.0) {
            let (first, last) = (some[0], some[some.len() - 1]);
            parameters.push(KeysOfParameter {
                id: first.0,
                places: start..start + some.len(),
                entities: [first.1, last.1],
                dense: some.len() as f64 / (last.1 as f64 - first.1 as f64).max(1.0),
            });
            start += some.len();
        }
        Self {
            keys,
            at: 0,
            step: 0,
            parameters,
            parameter: 0,
            found: vec![],
            guesses: vec![],
            there: vec![],
        }
    }

    /// The rows of a batch that have one of the keys, and its place.
    fn find_all(&mut self, ids: &KeysOf<'_>) -> &[(usize, usize)] {
        self.found.clear();
        let mut row = 0;
        while row < ids.len() {
            let near = self.at + self.step;
            if self.step <= RUN && self.keys.get(near) == Some(&ids.at(row)) {
                self.at = near;
                self.found.push((row, near));
                row += 1;
            } else {
                row = self.find_some(ids, row);
            }
        }
        &self.found
    }

    /// Find some rows from this one on that are in no run; gives the next one.
    ///
    /// The keys at the guessed places are all fetched before one is looked at:
    /// so the processor waits for the memory once for many of them.
    fn find_some(&mut self, ids: &KeysOf<'_>, from: usize) -> usize {
        // Few where a run may begin, all where the last ones were in none.
        let n = if self.step <= RUN { 2 } else { ids.len() };
        let rows = from..ids.len().min(from + n);
        let mut guesses = std::mem::take(&mut self.guesses);
        guesses.clear();
        guesses.extend(rows.clone().map(|row| self.guess(&ids.at(row))));
        // Nothing else in this loop: the fewer steps, the more of them wait
        // together.
        let keys = self.keys;
        self.there.clear();
        let there = guesses.iter().map(|&g| keys.get(g).copied());
        self.there.extend(there.map(Option::unwrap_or_default));
        for ((row, &guess), i) in rows.clone().zip(&guesses).zip(0..) {
            let key = ids.at(row);
            let place = match guess {
                NOWHERE => None,
                _ if self.there[i] == key => Some(guess),
                _ => self.search(&key, guess),
            };
            if let Some(place) = place {
                // Backwards is no run.
                self.step = place.checked_sub(self.at).unwrap_or(RUN + 1);
                self.at = place;
                self.found.push((row, place));
            }
        }
        self.guesses = guesses;
        rows.end
    }

    /// Where a key would be if the entities were evenly spread; [`NOWHERE`] if
    /// it is none of the keys.
    fn guess(&mut self, key: &Key) -> usize {
        if (self.parameters.get(self.parameter)).is_none_or(|p| p.id != key.0) {
            match self.parameters.binary_search_by_key(&key.0, |p| p.id) {
                Ok(at) => self.parameter = at,
                Err(_) => return NOWHERE,
            }
        }
        let of_parameter = &self.parameters[self.parameter];
        let [first, last] = of_parameter.entities;
        if !(first..=last).contains(&key.1) {
            return NOWHERE;
        }
        // Only a place to start from, so the rounding does no harm.
        let steps = key.1 as f64 - first as f64;
        let guess = of_parameter.places.start + (steps * of_parameter.dense) as usize;
        guess.min(of_parameter.places.end - 1)
    }

    /// The place of a key, from a guess on.
    fn search(&self, key: &Key, guess: usize) -> Option<usize> {
        let (mut from, mut to) = (0, self.keys.len());
        let mut step = 1;
        if self.keys[guess] <= *key {
            from = guess;
            while from + step < to && self.keys[from + step] <= *key {
                from += step;
                step *= 2;
            }
            to = to.min(from + step);
        } else {
            to = guess;
            while from + step < to && self.keys[to - step] > *key {
                to -= step;
                step *= 2;
            }
            from = from.max(to.saturating_sub(step));
        }
        let found = self.keys[from..to].binary_search(key).ok()?;
        Some(from + found)
    }
}

/// The three ids columns at the front of a batch.
pub(super) struct KeysOf<'a>([&'a [i64]; 3]);

impl<'a> KeysOf<'a> {
    pub(super) fn new(batch: &'a RecordBatch) -> Self {
        Self([0, 1, 2].map(|c| &**longs(batch, c).values()))
    }

    fn len(&self) -> usize {
        self.0[0].len()
    }

    pub(super) fn at(&self, row: usize) -> Key {
        (self.0[0][row], self.0[1][row], self.0[2][row])
    }
}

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

/// Three ids columns of these keys, each so many times.
fn key_columns(keys: impl Iterator<Item = (Key, usize)>, rows: usize) -> Vec<ArrayRef> {
    let mut ids = [0; 3].map(|_| Vec::with_capacity(rows));
    for (key, times) in keys {
        for (to, id) in ids.iter_mut().zip([key.0, key.1, key.2]) {
            to.extend(std::iter::repeat_n(id, times));
        }
    }
    ids.map(|ids| Arc::new(Int64Array::from(ids)) as ArrayRef)
        .into()
}

/// The levels of a value: its axes, which come without a hole from the first.
fn levels(axes: &Levels) -> Result<Vec<i64>, BrokenReason> {
    let used: Vec<i64> = axes.iter().map_while(|a| *a).collect();
    let whole = !used.is_empty() && axes[used.len()..].iter().all(Option::is_none);
    whole.then_some(used).ok_or(BrokenReason::Levels)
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

/// How many of the values with these sizes make whole parts of at most `most`
/// together; the first part in any case.
fn whole_parts(mut sizes: impl Iterator<Item = u64> + Clone, part_size: u64, most: u64) -> usize {
    let (mut values, mut sum) = (0, 0u64);
    loop {
        let n = fitting(sizes.clone(), part_size);
        sum = sizes.by_ref().take(n).fold(sum, u64::saturating_add);
        if n == 0 || values > 0 && sum > most {
            return values;
        }
        values += n;
    }
}

/// A problem for each of the keys (in order), without what the problem is.
fn problems_of(call: &Call<'_>, keys: &[Key]) -> Result<Vec<Problem>, DbError> {
    let sql = bad_keys_sql(
        "SELECT unnest(?::BIGINT[]) AS parameter_id, unnest(?::BIGINT[]) AS entity_id,
                unnest(?::BIGINT[]) AS alternative_id, FALSE AS sound",
        false,
    );
    let mut problems = problems(call, &sql, key_lists(keys.iter().copied()))?;
    // An entity that is there twice doubles its values.
    problems.dedup_by_key(|p| p.key);
    Ok(problems)
}

fn key_lists(keys: impl Iterator<Item = Key> + Clone) -> [Value; 3] {
    [
        id_list(keys.clone().map(|k| k.0)),
        id_list(keys.clone().map(|k| k.1)),
        id_list(keys.map(|k| k.2)),
    ]
}

/// The error for values of one form that cannot be read.
pub(super) fn broken_values(
    call: &Call<'_>,
    form: ValueForm,
    bad: &BTreeMap<Key, BrokenReason>,
) -> DbError {
    let keys: Vec<Key> = bad.keys().copied().collect();
    let problems = || -> Result<Vec<Problem>, DbError> {
        let mut problems = problems_of(call, &keys)?;
        let mut kinds: HashMap<Key, Option<String>> = HashMap::new();
        if form == ValueForm::Scalar {
            let sql = format!(
                "SELECT parameter_definition_id, entity_id, alternative_id, value_kind
                 FROM value_scalar WHERE valid_to_commit IS NULL AND {BY_KEY}"
            );
            let mut stmt = prepare(call, &sql)?;
            let rows = stmt.query_map(key_lists(keys.iter().copied()), |r| {
                Ok(((r.get(0)?, r.get(1)?, r.get(2)?), r.get(3)?))
            })?;
            kinds = rows.collect::<Result<_, _>>()?;
        }
        for problem in &mut problems {
            let Some(key) = problem.key else { continue };
            let value_kind = kinds.remove(&key).flatten();
            let known = Kind::ALL
                .iter()
                .any(|k| value_kind.as_deref() == Some(k.name()));
            let reason = match form {
                ValueForm::Scalar if !known => BrokenReason::UnknownKind,
                _ => bad[&key],
            };
            problem.broken = Some(Broken {
                reason,
                form,
                value_kind,
            });
        }
        Ok(problems)
    };
    match problems() {
        Ok(problems) => DbError::Inconsistent {
            what: InconsistentWhat::BrokenValue,
            problems,
        },
        Err(e) => e,
    }
}

// --- the plan --------------------------------------------------------------------

/// A list of keys comes along with a query when fewer than one in so many of
/// the rows that the range finds are wanted.
const SPARSE: usize = 4;

/// The plan reads the scalars of so many rows of the table at once (four row
/// groups of DuckDB).
const ROWS_AT_ONCE: usize = 4 * 122_880;

/// About so many bytes of texts of scalars are read at once, for this part and
/// the next ones.
const TEXTS: u64 = 32 << 20;

/// What a text counts among [`TEXTS`] beside its own bytes, for its key.
const TEXT_ROW: u64 = 64;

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
        let ids: Vec<&[i64]> = ids
            .iter()
            .map(|c| &**c.as_primitive::<Int64Type>().values())
            .collect();
        let (parameters, entities, alternatives) = (ids[0], ids[1], ids[2]);
        let ids = parameters.iter().zip(entities).zip(alternatives);
        keys.extend(ids.map(|((p, e), a)| (*p, *e, *a)));
    }
    if !keys.is_sorted_by(|a, b| a < b) {
        keys.sort_unstable();
        keys.dedup();
    }
    Ok(keys)
}

impl Plan {
    /// Find each of the `keys` (sorted). One that is nowhere is unknown; one
    /// that is there twice has two values.
    fn make(call: &Call<'_>, keys: Vec<Key>) -> Result<Self, DbError> {
        #[derive(Clone, Copy, PartialEq)]
        enum Form {
            Nowhere,
            Scalar,
            Series,
            Entries,
        }
        /// What to do with a batch and those of its rows that are wanted.
        type Take<'a> = dyn FnMut(&RecordBatch, &[(usize, usize)]) + 'a;
        if keys.is_empty() {
            return Ok(Self::default());
        }
        let mut parameters: Vec<i64> = vec![];
        let mut alternatives = BTreeSet::new();
        // Of very many keys, most have the alternative of one of the last two.
        let mut recent = [None; 2];
        for &(parameter, _, alternative) in &keys {
            if parameters.last() != Some(&parameter) {
                parameters.push(parameter);
            }
            if !recent.contains(&Some(alternative)) {
                alternatives.insert(alternative);
                recent = [recent[1], Some(alternative)];
            }
        }
        let alternatives = joined(&Vec::from_iter(alternatives));
        let parameters = id_list(parameters);
        let entities = keys.iter().map(|k| k.1);
        let (first, last) = (entities.clone().min(), entities.max());
        let chosen = format!(
            "parameter_definition_id = ANY(?::BIGINT[]) AND alternative_id IN ({alternatives})
             AND entity_id BETWEEN {} AND {}",
            first.unwrap_or_default(),
            last.unwrap_or_default()
        );
        let mut forms = vec![Form::Nowhere; keys.len()];
        let mut twice = BTreeSet::new();
        let mut finder = Finder::new(&keys);
        // The rows of a query whose key was asked for, with its place, batch by
        // batch; gives the number of all.
        let mut each = |form: Form, sql: &str, take: &mut Take<'_>| -> Result<usize, DbError> {
            let found = run(call, sql, [&parameters])?;
            for batch in &found.batches {
                let rows = finder.find_all(&KeysOf::new(batch));
                for &(_, i) in rows {
                    // The cells of one value may be bound to several axes.
                    let again = form == Form::Entries && forms[i] == form;
                    if forms[i] != Form::Nowhere && !again {
                        twice.insert(keys[i]);
                    }
                    forms[i] = form;
                }
                take(batch, rows);
            }
            Ok(found.num_rows())
        };

        let kinds = |table: &str| -> Result<BTreeSet<Option<String>>, DbError> {
            let mut stmt = prepare(
                call,
                &format!(
                "SELECT DISTINCT value_kind FROM {table} WHERE valid_to_commit IS NULL AND {chosen}"
            ),
            )?;
            let kinds = stmt.query_map([&parameters], |r| r.get(0))?;
            Ok(kinds.collect::<Result<_, _>>()?)
        };

        let mut scalars = Scalars {
            kinds: vec![None; keys.len()],
            words: vec![0; keys.len()],
            ..Default::default()
        };
        let mut all_texts = 0;
        // Kind by kind, as that is quicker than telling them apart row by row,
        // and some rows at a time, as the result of a query is in memory twice.
        let mut kinds_there = kinds("value_scalar")?;
        let mut wanted: Vec<(Option<Kind>, String)> = vec![];
        for kind in Kind::ALL {
            if kinds_there.remove(&Some(kind.name().into())) {
                wanted.push((Some(kind), format!("value_kind = '{}'", kind.name())));
            }
        }
        if !kinds_there.is_empty() {
            let known = Kind::ALL.map(Kind::name).join("', '");
            let other = format!("(value_kind IS NULL OR value_kind NOT IN ('{known}'))");
            wanted.push((None, other));
        }
        let last_row: i64 = match wanted.is_empty() {
            true => -1,
            false => prepare(call, "SELECT max(rowid) FROM value_scalar")?
                .query_row([], |r| r.get::<_, Option<i64>>(0))?
                .unwrap_or(-1),
        };
        for (kind, of_kind) in wanted {
            let content = kind.map_or("NULL", Kind::content);
            for from in (0..=last_row).step_by(ROWS_AT_ONCE) {
                let to = from + ROWS_AT_ONCE as i64 - 1;
                let found = each(
                    Form::Scalar,
                    &format!(
                        "SELECT parameter_definition_id, entity_id, alternative_id, {content}
                         FROM value_scalar WHERE valid_to_commit IS NULL AND {chosen}
                         AND {of_kind} AND rowid BETWEEN {from} AND {to}"
                    ),
                    &mut |batch, rows| {
                        if let Some(kind) = kind {
                            scalars.take(kind, batch, rows);
                        }
                    },
                )?;
                if kind == Some(Kind::Text) {
                    all_texts += found;
                }
            }
        }
        let mut series = vec![];
        let all_series = each(
            Form::Series,
            &format!(
                "SELECT parameter_definition_id, entity_id, alternative_id, array_id,
                        parameter_type_id, axis1_id, axis2_id, axis3_id, axis4_id, {SIZE}
                 WHERE {chosen}"
            ),
            &mut |batch, rows| {
                series.extend(rows.iter().map(|&(row, place)| SeriesAt {
                    key: keys[place],
                    array_id: longs(batch, 3).value(row),
                    type_id: long(longs(batch, 4), row),
                    axes: [5, 6, 7, 8].map(|c| long(longs(batch, c), row)),
                    // A size beyond 64 bits is found broken in its part.
                    size: long(longs(batch, 9), row).map_or(u64::MAX, i64::unsigned_abs),
                }));
            },
        )?;
        let mut groups: Vec<EntriesAt> = vec![];
        let all_groups = each(
            Form::Entries,
            &format!(
                "SELECT parameter_definition_id, entity_id, alternative_id, count(*),
                        axis1_id, axis2_id, axis3_id, axis4_id
                 FROM value_long WHERE valid_to_commit IS NULL AND {chosen}
                 GROUP BY ALL"
            ),
            &mut |batch, rows| {
                groups.extend(rows.iter().map(|&(row, place)| EntriesAt {
                    key: keys[place],
                    size: longs(batch, 3).value(row).unsigned_abs(),
                    axes: (4..8).filter_map(|c| long(longs(batch, c), row)).collect(),
                }));
            },
        )?;
        let found_groups = groups.len();
        let kinds = match all_groups {
            0 => BTreeSet::new(),
            _ => kinds("value_long")?.into_iter().flatten().collect(),
        };
        groups.sort_unstable_by_key(|g| g.key);
        let mut entries: Vec<EntriesAt> = vec![];
        for group in groups {
            match entries.last_mut().filter(|e| e.key == group.key) {
                None => entries.push(group),
                Some(e) => {
                    e.size += group.size;
                    e.axes.extend(group.axes);
                }
            }
        }
        // They come in a run for each alternative, which this sort merges.
        series.sort_by_key(|s| s.key);

        if let Some(i) = forms.iter().position(|&f| f == Form::Nowhere) {
            let named = problems_of(call, &keys[i..=i])?.pop();
            let name = named.map(|p| p.name).unwrap_or_default();
            let kind = UnknownKind::Key;
            return Err(DbError::UnknownName { kind, name });
        }
        if !twice.is_empty() {
            return Err(DbError::Inconsistent {
                what: InconsistentWhat::TwoValues,
                problems: problems_of(call, &Vec::from_iter(twice))?,
            });
        }
        scalars.keys = keys;
        scalars.retain(|i| forms[i] == Form::Scalar);
        let texts = scalars.texts(0..scalars.keys.len()).count();

        let mut uses = HashMap::new();
        let used = series.iter().flat_map(|s| s.axes.iter().flatten());
        for axis in used.chain(entries.iter().flat_map(|e| &e.axes)) {
            *uses.entry(*axis).or_default() += 1;
        }
        let mut stmt = prepare(
            call,
            "SELECT parameter_type_id, dimension_name FROM parameter_type_dimension
             WHERE valid_to_commit IS NULL ORDER BY parameter_type_id, position",
        )?;
        let mut level_names: HashMap<i64, Vec<String>> = HashMap::new();
        for row in stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))? {
            let (id, name) = row?;
            level_names.entry(id).or_default().push(name);
        }
        Ok(Self {
            sparse: [
                all_texts / SPARSE > texts,
                all_groups / SPARSE > found_groups,
            ],
            kinds,
            more_series: all_series > series.len(),
            scalars,
            entries,
            series,
            alternatives,
            uses,
            level_names,
        })
    }

    /// The names of so many levels; `None` without a declared type of as many.
    fn names_of_levels(&self, type_id: Option<i64>, levels: usize) -> Option<&[String]> {
        let names = self.level_names.get(&type_id?)?;
        (names.len() == levels).then_some(names)
    }
}

/// The names of the levels of a value, null where it has none.
fn add_level_names(to: &mut ListBuilder<StringBuilder>, names: Option<&[String]>, levels: usize) {
    for level in 0..levels {
        to.values().append_option(names.map(|n| &n[level]));
    }
    to.append(true);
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
    /// The time zone, the calendar and the coordinate reference system.
    meaning: [Option<String>; 3],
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

/// Axes as [`load_axes`] reads them.
struct Axes {
    table: Table,
    /// What the values need of the axes in the table.
    found: HashMap<i64, Axis>,
    /// Those that are there and cannot be used: every value on one is broken.
    faults: HashMap<i64, BrokenReason>,
}

/// An axis among those of earlier parts or of this one, or why there is none.
fn axis_of<'a>(
    id: i64,
    known: &'a HashMap<i64, Axis>,
    found: &'a HashMap<i64, Axis>,
    faults: &HashMap<i64, BrokenReason>,
) -> Result<&'a Axis, BrokenReason> {
    let axis = known.get(&id).or_else(|| found.get(&id));
    axis.ok_or_else(|| {
        faults
            .get(&id)
            .copied()
            .unwrap_or(BrokenReason::MissingAxis)
    })
}

/// Read these axes. One of an unknown kind, without all its keys or longer
/// than its number in `longest` is among the faults.
///
/// The bound comes from what the file really holds for the values. The keys
/// of a regular axis are made here from its start and step, so the length
/// that it claims would otherwise decide how much memory that takes.
fn load_axes(call: &Call<'_>, longest: &HashMap<i64, u64>) -> Result<Axes, DbError> {
    if longest.is_empty() {
        return Ok(Axes {
            table: table(axes_schema(), None)?,
            found: HashMap::new(),
            faults: HashMap::new(),
        });
    }
    let mut faults = HashMap::new();
    let mut stmt = prepare(
        call,
        "SELECT id, kind, length, epoch_us(p_start_ts), p_step_months, p_step_micros,
                p_start_int, p_step_int, p_start_dbl, p_step_dbl, timezone, calendar, crs
         FROM axis WHERE id = ANY(?::BIGINT[]) ORDER BY id",
    )?;
    let rows = stmt
        .query_map([id_list(longest.keys().copied())], |r| {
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
                meaning: [r.get(10)?, r.get(11)?, r.get(12)?],
            })
        })?
        .filter(|row| {
            let Ok(a) = row else { return true };
            let fault = match u64::try_from(a.length) {
                Ok(n) if n <= longest[&a.id] => return true,
                Ok(_) => BrokenReason::Length,
                Err(_) => BrokenReason::AxisKeys,
            };
            faults.insert(a.id, fault);
            false
        })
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
        for batch in &run(call, stored_sql(kind), [id_list(ids)])?.batches {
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
                None => {
                    faults.insert(row.id, BrokenReason::AxisKeys);
                    continue;
                }
            },
            (None, None) => {
                let fault = match Keys::of(&row.kind) {
                    None => BrokenReason::UnknownAxisKind,
                    Some(_) => BrokenReason::AxisKeys,
                };
                faults.insert(row.id, fault);
                continue;
            }
        };
        if out.add(&row, length, keys) {
            axes.insert(row.id, Axis { length, place });
        } else {
            faults.insert(row.id, BrokenReason::AxisKeys);
        }
    }
    Ok(Axes {
        table: out.finish()?,
        found: axes,
        faults,
    })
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
    meaning: [StringBuilder; 3],
    texts: ListBuilder<StringBuilder>,
    times: ListBuilder<TimestampMicrosecondBuilder>,
    end_times: ListBuilder<TimestampMicrosecondBuilder>,
    whole: ListBuilder<Int64Builder>,
    numbers: ListBuilder<Float64Builder>,
}

impl AxesBuilder {
    /// Add an axis, unless it has not as many keys as it says.
    fn add(&mut self, row: &AxisRow, length: usize, keys: Keys) -> bool {
        let found = match &keys {
            Keys::Texts(k) => k.len(),
            Keys::Times(k) | Keys::Periods(k, _) | Keys::Whole(k) => k.len(),
            Keys::Numbers(k) => k.len(),
        };
        if found != length {
            return false;
        }
        self.id.append_value(row.id);
        self.kind.append_value(&row.kind);
        for (to, text) in self.meaning.iter_mut().zip(&row.meaning) {
            to.append_option(text.as_ref());
        }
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
        let [mut time_zone, mut calendar, mut crs] = self.meaning;
        let columns: Vec<ArrayRef> = vec![
            Arc::new(self.id.finish()),
            Arc::new(self.kind.finish()),
            Arc::new(time_zone.finish()),
            Arc::new(calendar.finish()),
            Arc::new(crs.finish()),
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
    fn new(axes_table: Table, axes: HashMap<i64, Axis>) -> Result<Self, DbError> {
        Ok(Self {
            part: ValuePart {
                scalars: table(scalars_schema(), None)?,
                series: table(series_schema(), None)?,
                entries: table(entries_schema(), None)?,
                axes: axes_table,
            },
            axes,
        })
    }
}

/// The condition by key and its lists, if `sparse`.
fn chosen(sparse: bool, keys: &[Key]) -> (&'static str, Vec<Value>) {
    match sparse {
        true => (BY_KEY, key_lists(keys.iter().copied()).into()),
        false => ("TRUE", vec![]),
    }
}

/// Make the scalars of `part` (places in the plan).
fn read_scalars(
    call: &Call<'_>,
    part: Range<usize>,
    plan: &Plan,
    ahead: &mut Texts,
) -> Result<Read, DbError> {
    let keys = &plan.scalars.keys[part.clone()];
    let kinds = &plan.scalars.kinds[part.clone()];
    let bad = keys.iter().zip(kinds).filter(|(_, kind)| kind.is_none());
    // (`broken_values` tells an unknown kind from these.)
    let bad: BTreeMap<Key, BrokenReason> = bad
        .map(|(key, _)| (*key, BrokenReason::NoContent))
        .collect();
    if !bad.is_empty() {
        return Err(broken_values(call, ValueForm::Scalar, &bad));
    }
    let values = || {
        let words = &plan.scalars.words[part.clone()];
        kinds.iter().flatten().copied().zip(words.iter().copied())
    };
    let months = |i: u64| plan.scalars.durations[i as usize].0;
    let micros = |i: u64| plan.scalars.durations[i as usize].1;
    let names = StringArray::from_iter_values(values().map(|(kind, _)| kind.name()));
    let truth = values().map(|(kind, word)| (kind == Kind::Bool).then_some(word != 0));
    let mut columns = key_columns(keys.iter().map(|k| (*k, 1)), keys.len());
    columns.extend([
        Arc::new(names) as ArrayRef,
        of_kind::<Float64Type>(values(), Kind::Float, f64::from_bits),
        of_kind::<Int64Type>(values(), Kind::Int, |word| word as i64),
        Arc::new(truth.collect::<BooleanArray>()),
        texts_of(call, part.clone(), plan, ahead)?,
        of_kind::<TimestampMicrosecondType>(values(), Kind::Time, |word| word as i64),
        of_kind::<Int32Type>(values(), Kind::Duration, months),
        of_kind::<Int64Type>(values(), Kind::Duration, micros),
    ]);
    let mut read = Read::new(table(axes_schema(), None)?, HashMap::new())?;
    read.part.scalars = table(scalars_schema(), Some(columns))?;
    Ok(read)
}

/// The column that the values of `kind` fill, from their words; null for the
/// others.
fn of_kind<T: ArrowPrimitiveType>(
    values: impl Iterator<Item = (Kind, u64)> + Clone,
    kind: Kind,
    value: impl Fn(u64) -> T::Native,
) -> ArrayRef {
    let filled: NullBuffer = values.clone().map(|(k, _)| k == kind).collect();
    if filled.null_count() == filled.len() {
        return new_null_array(&T::DATA_TYPE, filled.len());
    }
    let values: Vec<T::Native> = values
        .map(|(k, word)| {
            if k == kind {
                value(word)
            } else {
                T::Native::default()
            }
        })
        .collect();
    Arc::new(PrimitiveArray::<T>::new(values.into(), Some(filled)))
}

/// The column of texts of the scalars of `part`.
fn texts_of(
    call: &Call<'_>,
    part: Range<usize>,
    plan: &Plan,
    ahead: &mut Texts,
) -> Result<ArrayRef, DbError> {
    let scalars = &plan.scalars;
    if scalars.texts(part.clone()).next().is_none() {
        return Ok(new_null_array(&DataType::Utf8, part.len()));
    }
    if part.start < ahead.scalars.start || part.end > ahead.scalars.end {
        // Nothing stays of what is no longer needed while the next is read.
        *ahead = Texts::default();
        let places = part.start..scalars.keys.len();
        let sizes = places.map(|i| match scalars.kinds[i] {
            Some(Kind::Text) => scalars.words[i].saturating_add(TEXT_ROW),
            _ => 0,
        });
        let to = part.end.max(part.start + fitting(sizes, TEXTS));
        let some = part.start..to;
        let keys: Vec<Key> = scalars
            .texts(some.clone())
            .map(|i| scalars.keys[i])
            .collect();
        ahead.texts = Some(read_texts(call, &keys, plan)?);
        ahead.scalars = some;
    }
    let texts = ahead.texts.as_ref().map(|t| t.as_string::<i32>());
    let mut next = scalars.texts(ahead.scalars.start..part.start).count();
    let column = part.map(|i| {
        let text = texts.filter(|_| scalars.kinds[i] == Some(Kind::Text))?;
        next += 1;
        Some(text.value(next - 1))
    });
    Ok(Arc::new(column.collect::<StringArray>()))
}

/// The texts of these scalars, in their order.
fn read_texts(call: &Call<'_>, keys: &[Key], plan: &Plan) -> Result<ArrayRef, DbError> {
    let range = range_of(keys.iter().copied(), &plan.alternatives);
    let (by_key, bound) = chosen(plan.sparse[0], keys);
    let sql = format!(
        "SELECT parameter_definition_id, entity_id, alternative_id, v_str
         FROM value_scalar WHERE valid_to_commit IS NULL AND value_kind = 'string'
         AND {range} AND {by_key}"
    );
    let found = run(call, &sql, duckdb::params_from_iter(bound))?;
    let mut finder = Finder::new(keys);
    // The place of each key's row: the plan has found one of each.
    let mut rows = vec![(0, 0); keys.len()];
    for (b, batch) in found.batches.iter().enumerate() {
        for &(row, place) in finder.find_all(&KeysOf::new(batch)) {
            rows[place] = (b, row);
        }
    }
    let texts: Vec<&dyn Array> = found.batches.iter().map(|b| &**b.column(3)).collect();
    Ok(interleave(&texts, &rows)?)
}

/// The value columns that values of these `kinds` fill, each after a comma.
fn value_list(kinds: &BTreeSet<String>) -> String {
    let filled = VALUE
        .iter()
        .filter(|(kind, _)| kind.is_empty() || kinds.contains(*kind));
    filled.map(|(_, column)| format!(", {column}")).collect()
}

/// All value columns from a query that has those of [`value_list`] from the
/// column `first` on, with these rows (batch and row) in this order.
fn value_columns(
    found: &Table,
    first: usize,
    kinds: &BTreeSet<String>,
    rows: &[(usize, usize)],
) -> Result<Vec<ArrayRef>, DbError> {
    let mut next = first..;
    let schema = scalars_schema();
    (VALUE.iter().zip(&schema.fields()[KEY.len()..]))
        .map(|((kind, _), field)| {
            if found.batches.is_empty() || !kind.is_empty() && !kinds.contains(*kind) {
                return Ok(new_null_array(field.data_type(), rows.len()));
            }
            let at = next.next().unwrap_or_default();
            let parts: Vec<&dyn Array> = found.batches.iter().map(|b| &**b.column(at)).collect();
            Ok(interleave(&parts, rows)?)
        })
        .collect()
}

/// An axis of entries may have so many keys for each entry. nodal-db writes at
/// most one; the rest is room for a file of another writer.
const SPARE_KEYS: u64 = 16;

/// The columns of the query of [`read_entries`] before the value columns.
const ENTRY_COLUMNS: &str = "parameter_definition_id, entity_id, alternative_id,
    parameter_type_id, axis1_id, axis2_id, axis3_id, axis4_id, i1_pos, i2_pos, i3_pos, i4_pos";

fn read_entries(
    call: &Call<'_>,
    values: &[EntriesAt],
    plan: &Plan,
    known: &HashMap<i64, Axis>,
) -> Result<Read, DbError> {
    let keys: Vec<Key> = values.iter().map(|v| v.key).collect();
    let range = range_of(keys.iter().copied(), &plan.alternatives);
    let (by_key, bound) = chosen(plan.sparse[1], &keys);
    let sql = format!(
        "SELECT {ENTRY_COLUMNS}, {SOUND} AS sound{}
         FROM value_long WHERE valid_to_commit IS NULL AND {range} AND {by_key}",
        value_list(&plan.kinds)
    );
    let found = run(call, &sql, duckdb::params_from_iter(bound))?;

    let mut bad: BTreeMap<Key, BrokenReason> = BTreeMap::new();
    // An axis has the keys that its value uses, so no more than its entries.
    let mut longest: HashMap<i64, u64> = HashMap::new();
    for value in values {
        for id in value.axes.iter().filter(|id| !known.contains_key(id)) {
            let most = longest.entry(*id).or_default();
            *most = most.saturating_add(value.size.saturating_mul(SPARE_KEYS));
        }
    }
    let Axes {
        table: axes_table,
        found: axes,
        faults,
    } = load_axes(call, &longest)?;
    let axis = |id: &i64| axis_of(*id, known, &axes, &faults);

    /// What entries share: the axes, level by level, and the names of these.
    struct Shared<'a> {
        axes: Vec<(i64, &'a Axis)>,
        names: Option<&'a [String]>,
    }
    struct Cell {
        /// The place in `keys`.
        key: u32,
        /// 0 beyond the last level.
        at: [i32; 4],
        /// The place in `shared`.
        shared: u32,
        batch: u32,
        row: u32,
    }
    // By type and axes; those of one row are usually those of the next.
    let mut shared: Vec<Shared> = vec![];
    type Place = Result<u32, BrokenReason>;
    let mut shared_by: HashMap<(Option<i64>, Levels), Place> = HashMap::new();
    let mut last: ((Option<i64>, Levels), Place) = ((None, [None; 4]), Err(BrokenReason::Levels));
    let mut cells: Vec<Cell> = Vec::with_capacity(found.num_rows());
    let mut finder = Finder::new(&keys);
    for (batch, rows) in (0..).zip(&found.batches) {
        let types = longs(rows, 3);
        let axis_ids: [&Int64Array; 4] = [4, 5, 6, 7].map(|c| longs(rows, c));
        let positions: [&[i32]; 4] =
            [8, 9, 10, 11].map(|c| &**rows.column(c).as_primitive::<Int32Type>().values());
        let sound = rows.column(12).as_boolean();
        for &(row, key) in finder.find_all(&KeysOf::new(rows)) {
            let here = (long(types, row), axis_ids.map(|a| long(a, row)));
            if here != last.0 {
                let place = *shared_by.entry(here).or_insert_with(|| {
                    let ids = levels(&here.1)?;
                    let axes = ids.iter().map(|id| Ok((*id, axis(id)?)));
                    shared.push(Shared {
                        axes: axes.collect::<Result<_, BrokenReason>>()?,
                        names: plan.names_of_levels(here.0, ids.len()),
                    });
                    Ok(shared.len() as u32 - 1)
                });
                last = (here, place);
            }
            let mut at = [0; 4];
            let place = last.1.and_then(|place| {
                let axes = &shared[place as usize].axes;
                let on_axes = (0..4).all(|level| match axes.get(level) {
                    None => positions[level][row] == 0,
                    Some((_, axis)) => match axis.place(positions[level][row]) {
                        None => false,
                        Some(place) => {
                            at[level] = place;
                            true
                        }
                    },
                });
                if !on_axes {
                    Err(BrokenReason::Position)
                } else if sound.is_null(row) {
                    Err(BrokenReason::UnknownKind)
                } else if !sound.value(row) {
                    Err(BrokenReason::NoContent)
                } else {
                    Ok(place)
                }
            });
            let place = match place {
                Ok(place) => place,
                Err(reason) => {
                    let first = bad.entry(keys[key]).or_insert(reason);
                    *first = reason.min(*first);
                    continue;
                }
            };
            cells.push(Cell {
                key: key as u32,
                at,
                shared: place,
                batch,
                row: row as u32,
            });
        }
    }
    if !bad.is_empty() {
        return Err(broken_values(call, ValueForm::Entries, &bad));
    }
    // By key, then by place; the cells of a key usually have their order.
    let mut next = vec![0usize; keys.len() + 1];
    cells.iter().for_each(|c| next[c.key as usize + 1] += 1);
    for i in 1..next.len() {
        next[i] += next[i - 1];
    }
    let ends = next[1..].to_vec();
    let mut order = vec![0u32; cells.len()];
    for (i, cell) in (0..).zip(&cells) {
        let to = &mut next[cell.key as usize];
        order[*to] = i;
        *to += 1;
    }
    let place = |i: &u32| {
        let cell = &cells[*i as usize];
        let axes = &shared[cell.shared as usize].axes;
        (cell.at, axes.len(), axes.iter().map(|a| a.0))
    };
    let compare = |a: &u32, b: &u32| {
        let ((at, n, ids), (other_at, other_n, other_ids)) = (place(a), place(b));
        let by_place = at.cmp(&other_at).then(n.cmp(&other_n));
        by_place.then_with(|| ids.cmp(other_ids))
    };
    let mut from = 0;
    for &to in &ends {
        let of_key = &mut order[from..to];
        if !of_key.is_sorted_by(|a, b| compare(a, b).is_le()) {
            of_key.sort_unstable_by(compare);
        }
        from = to;
    }

    let mut ids = ListBuilder::new(Int64Builder::with_capacity(cells.len()));
    let mut at = ListBuilder::new(Int32Builder::with_capacity(cells.len()));
    let mut names = ListBuilder::new(StringBuilder::new());
    let mut rows = Vec::with_capacity(cells.len());
    for &i in &order {
        let cell = &cells[i as usize];
        let Shared {
            axes,
            names: of_type,
        } = &shared[cell.shared as usize];
        axes.iter().for_each(|a| ids.values().append_value(a.0));
        ids.append(true);
        at.values().append_slice(&cell.at[..axes.len()]);
        at.append(true);
        add_level_names(&mut names, *of_type, axes.len());
        rows.push((cell.batch as usize, cell.row as usize));
    }
    let times = (0..ends.len()).map(|i| ends[i] - i.checked_sub(1).map_or(0, |i| ends[i]));
    let mut columns = key_columns(keys.iter().copied().zip(times), rows.len());
    columns.extend([
        Arc::new(ids.finish()) as ArrayRef,
        Arc::new(names.finish()),
        Arc::new(at.finish()),
    ]);
    columns.extend(value_columns(&found, 13, &plan.kinds, &rows)?);
    let mut read = Read::new(axes_table, axes)?;
    read.part.entries = table(entries_schema(), Some(columns))?;
    Ok(read)
}

/// The numbers of each of these series, as they are stored.
fn numbers_of(
    call: &Call<'_>,
    values: &[SeriesAt],
    plan: &Plan,
) -> Result<Vec<Option<ArrayRef>>, DbError> {
    let place: HashMap<i64, usize> = values.iter().map(|v| v.array_id).zip(0..).collect();
    let mut stored: Vec<Option<ArrayRef>> = vec![None; values.len()];
    // Up to some keys DuckDB goes through the index; a longer list is a scan.
    // A few lookups are quicker than one scan.
    let by_id = "array_id = ANY(?::BIGINT[])";
    let (at_once, chosen) = if values.len() <= FEW_SERIES {
        (INDEX_KEYS, by_id.to_string())
    } else {
        let range = range_of(values.iter().map(|v| v.key), &plan.alternatives);
        let chosen = match plan.more_series {
            true => format!("{range} AND {by_id}"),
            false => range,
        };
        (values.len(), chosen)
    };
    let sql = format!("SELECT array_id, \"values\", values_int FROM value_array WHERE {chosen}");
    let listed = plan.more_series || values.len() <= FEW_SERIES;
    for some in values.chunks(at_once) {
        let ids = listed.then(|| id_list(some.iter().map(|v| v.array_id)));
        let found = run(call, &sql, duckdb::params_from_iter(ids))?;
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
                let Some(&to) = place.get(id) else { continue };
                stored[to] = payload.filter(|p| p.null_count() == 0);
            }
        }
    }
    Ok(stored)
}

/// Read the series of `part` (places in the plan).
fn read_series(
    call: &Call<'_>,
    part: Range<usize>,
    part_size: u64,
    plan: &Plan,
    known: &HashMap<i64, Axis>,
    ahead: &mut Ahead,
) -> Result<Read, DbError> {
    let values = &plan.series[part.clone()];
    if part.start < ahead.series.start || part.end > ahead.series.end {
        // Nothing stays of what is no longer needed while the next is read.
        *ahead = Ahead::default();
        let mut to = part.end;
        if values.len() > FEW_SERIES {
            let sizes = plan.series[part.start..].iter().map(|s| s.size);
            to = to.max(part.start + whole_parts(sizes, part_size, AHEAD));
        }
        let some = &plan.series[part.start..to];
        ahead.numbers = numbers_of(call, some, plan)?;
        ahead.series = part.start..to;
    }
    let at = |place: usize| place - ahead.series.start;
    let mut stored = ahead.numbers[at(part.start)..at(part.end)].to_vec();

    // An axis is no longer than the numbers of a value that it belongs to.
    let mut longest: HashMap<i64, u64> = HashMap::new();
    for (value, payload) in values.iter().zip(&stored) {
        let numbers = payload.as_ref().map_or(0, |p| p.len()) as u64;
        for id in value.axes.iter().flatten() {
            if !known.contains_key(id) {
                let most = longest.entry(*id).or_default();
                *most = numbers.max(*most);
            }
        }
    }
    let Axes {
        table: axes_table,
        found: axes,
        faults,
    } = load_axes(call, &longest)?;
    let axis = |id: &i64| axis_of(*id, known, &axes, &faults);

    let mut bad: BTreeMap<Key, BrokenReason> = BTreeMap::new();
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
        let mut checked = || {
            let ids = levels(&value.axes)?;
            // Without numbers no axis can have the right length.
            let payload = payload.take().ok_or(BrokenReason::NoContent)?;
            let axes: Vec<&Axis> = ids.iter().map(axis).collect::<Result<_, _>>()?;
            let length = axes
                .iter()
                .try_fold(1, |n: usize, a| n.checked_mul(a.length));
            match length == Some(payload.len()) {
                true => Ok((ids, axes, payload)),
                false => Err(BrokenReason::Length),
            }
        };
        let (ids, axes, payload) = match checked() {
            Ok(good) => good,
            Err(reason) => {
                bad.insert(value.key, reason);
                continue;
            }
        };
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
        let of_type = plan.names_of_levels(value.type_id, ids.len());
        add_level_names(&mut names, of_type, ids.len());
    }
    if !bad.is_empty() {
        return Err(broken_values(call, ValueForm::Series, &bad));
    }
    let mut columns = key_columns(values.iter().map(|v| (v.key, 1)), values.len());
    columns.extend([
        Arc::new(kinds.finish()) as ArrayRef,
        Arc::new(axis_ids.finish()),
        Arc::new(names.finish()),
        Arc::new(numbers.finish()),
        Arc::new(whole.finish()),
    ]);
    let mut read = Read::new(axes_table, axes)?;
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

/// A part of at most so many series is read through the index.
const FEW_SERIES: usize = 4 * INDEX_KEYS;

/// Of more and shorter series, up to so many numbers are read at once (32
/// MiB), for this part and the next ones. Every read decodes the 2048 rows
/// around each of its ends in full, in each alternative: with a quarter of
/// this, 40 000 series of 168 numbers were decoded twice.
const AHEAD: u64 = 4 << 20;

impl<R: Deref<Target = Reader>> Values<R> {
    /// [`Reader::values`], with the reader in the form the iterator keeps.
    pub fn new(reader: R, keys: &Table, part_size: u64) -> Result<Self, DbError> {
        if part_size == 0 {
            return Err(DbError::Api("part_size must be at least 1".into()));
        }
        let keys = keys_of(keys)?;
        let plan = reader.session.call(|call| Plan::make(call, keys))?;
        Ok(Self {
            reader,
            // The offsets of an Arrow list are 32 bits wide.
            part_size: part_size.min(i32::MAX as u64),
            plan,
            done: [0; 3],
            texts: Texts::default(),
            ahead: Ahead::default(),
            axes: HashMap::new(),
        })
    }

    fn next_part(&mut self) -> Result<Option<ValuePart>, DbError> {
        let (plan, known) = (&self.plan, &self.axes);
        let scalars = self.done[0]..plan.scalars.keys.len();
        let entries = &plan.entries[self.done[1]..];
        let given = self.done[2];
        let series = &plan.series[given..];
        let session = &self.reader.session;
        let mut used: Vec<i64> = vec![];
        let (form, n, read) = if !scalars.is_empty() {
            let n = fitting(scalars.clone().map(|_| 1), self.part_size);
            let part = scalars.start..scalars.start + n;
            let texts = &mut self.texts;
            let read = session.call(|c| read_scalars(c, part, plan, texts))?;
            (0, n, read)
        } else if !entries.is_empty() {
            let n = fitting(entries.iter().map(|e| e.size), self.part_size);
            used.extend(entries[..n].iter().flat_map(|e| &e.axes));
            let read = session.call(|c| read_entries(c, &entries[..n], plan, known))?;
            (1, n, read)
        } else if !series.is_empty() {
            let n = fitting(series.iter().map(|s| s.size), self.part_size);
            used.extend(series[..n].iter().flat_map(|s| s.axes.iter().flatten()));
            let (part, size, ahead) = (given..given + n, self.part_size, &mut self.ahead);
            let read = session.call(|c| read_series(c, part, size, plan, known, ahead))?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_ahead_ends_with_a_part() {
        let whole = |sizes: &[u64], most| whole_parts(sizes.iter().copied(), 10, most);
        // Parts of two: 8 numbers each, 24 in all.
        let even = [4; 6];
        assert_eq!(whole(&even, 15), 2);
        assert_eq!(whole(&even, 16), 4);
        // A fifth value would fit, but it is half a part.
        assert_eq!(whole(&even, 20), 4);
        assert_eq!(whole(&even, 24), 6);
        assert_eq!(whole(&even, u64::MAX), 6);
        // The first part is read however large it is, and no other with it.
        assert_eq!(whole(&[50, 4, 4], 20), 1);
        assert_eq!(whole(&[4, 4, 50, 4], 20), 2);
        assert_eq!(whole(&[u64::MAX, u64::MAX], 20), 1);
        assert_eq!(whole(&[], 20), 0);
    }

    #[test]
    fn a_finder_finds_every_key_and_no_other() {
        let mut keys: Vec<Key> = vec![(i64::MIN, i64::MIN, 1), (i64::MIN, i64::MAX, 1)];
        for parameter in [1, 3] {
            for entity in (0..40).map(|i| i * i * i) {
                keys.extend([1, 2, 5].map(|a| (parameter, entity, a)));
            }
        }
        keys.sort_unstable();
        let mut finder = Finder::new(&keys);
        let mut check = |rows: &[(Key, Option<usize>)]| {
            let ids = [|k: &Key| k.0, |k: &Key| k.1, |k: &Key| k.2];
            let ids = ids.map(|id| rows.iter().map(|(k, _)| id(k)).collect::<Vec<_>>());
            let expected = rows.iter().enumerate();
            let expected: Vec<_> = expected
                .filter_map(|(r, (_, i))| Some((r, (*i)?)))
                .collect();
            let ids = KeysOf([0, 1, 2].map(|c| &*ids[c]));
            assert_eq!(finder.find_all(&ids), expected);
        };
        let n = keys.len();
        // In order, backwards, to and fro, and every third one.
        let to_and_fro = (0..n).map(|i| i * 89 % n);
        let places = (0..n)
            .chain((0..n).rev())
            .chain(to_and_fro)
            .chain((0..n).step_by(3));
        let places: Vec<usize> = places.collect();
        let with = |others: bool| -> Vec<(Key, Option<usize>)> {
            let rows = places.iter().flat_map(|&i| {
                let (p, e, a) = keys[i];
                let others = others.then_some([(p, e, 3), (2, e, a), (3, 2, a), (4, e, a)]);
                let others = others.into_iter().flatten().map(|k| (k, None));
                std::iter::once((keys[i], Some(i))).chain(others)
            });
            rows.collect()
        };
        for rows in [with(false), with(true)] {
            // As batches of several lengths.
            for length in [1, 2, 7, rows.len()] {
                rows.chunks(length).for_each(&mut check);
            }
        }
        let none = KeysOf([&[1], &[1], &[1]]);
        assert_eq!(Finder::new(&[]).find_all(&none), []);
    }
}
