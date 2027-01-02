# Read a model

A program that reads a whole model needs five calls. They give tables, and
you need to know neither SQL nor how nodal-db stores the data. This page
uses Python and [polars](https://pola.rs); pandas and pyarrow work too, and
[Rust](#in-rust) has the same functions.

```bash
pip install nodal-db polars
```

## A model to read

This makes a small one: two plants and a site, a link between them, a time
series, and a second alternative in which one plant is larger and the other
is gone.

```python
import nodal_db
import polars as pl

db = nodal_db.init("model.duckdb", default_alternative="Base")
me = {"user": "me"}
db.ensure_class("plant", **me)
db.ensure_class("site", **me)
db.ensure_class("plant__site", ["plant", "site"], **me)
for plant in ["coal", "wind"]:
    db.ensure_entity("plant", plant, **me)
db.ensure_entity("site", "north", **me)
db.ensure_entity("plant__site", "wind__north", ["wind", "north"], **me)
db.ensure_parameter("plant", "capacity", **me)
db.ensure_parameter("plant", "profile", **me)
db.ensure_alternative("high wind", **me)
db.set_scenario_alternatives("today", ["Base"], **me)
db.set_scenario_alternatives("later", ["Base", "high wind"], **me)
db.set_entity_activation("plant", "coal", "high wind", False, **me)

base = pl.DataFrame({"entity": ["coal", "wind"], "value": [500.0, 100.0]})
high = pl.DataFrame({"entity": ["wind"], "value": [900.0]})
day = pl.DataFrame({"entity": ["wind"] * 3, "hour": [1, 2, 3], "value": [0.2, 0.7, 0.4]})
db.write_parameter("plant", "capacity", "Base", base, **me)
db.write_parameter("plant", "capacity", "high wind", high, **me)
db.write_parameter("plant", "profile", "Base", day, **me)
```

## Open a reader

```python
with db.reader(wait=20) as r:
    structure = r.structure()
    entities = pl.DataFrame(r.entities("later"))
    keys = pl.DataFrame(r.value_keys("later"))
```

All calls in the block see the same state of the file. Nobody can write the
file meanwhile, so read first, leave the block, and then compute. `wait` is
how many seconds to wait for a file that is in use. More about it:
[Several reads of one state](usage.md#several-reads-of-one-state-a-reader).

!!! warning "Do not open the file in any other way inside the block"
    No copy, no hash, no `open(path)`, no `duckdb` module on it in your
    program: do these before or after the block. On Linux, closing the file
    there ends the reader's lock without a word, and another program could then
    write. The reader notices a changed file and raises `FileChanged`. Other
    permissions or a new hard link are no change; a new time of modification
    (`touch`) is one, as a write looks the same.

Each table is an `ArrowTable`. `polars.DataFrame(t)` and `pyarrow.table(t)`
take it, and it stays valid after the block. For pandas, keep Arrow's types:

```py
frame = pyarrow.table(t).to_pandas(types_mapper=pandas.ArrowDtype)
```

Without `types_mapper`, and with `pandas.DataFrame.from_arrow(t)`, a column of
whole numbers with an empty place becomes floating point, which changes numbers
above 2^53 without a warning. `pandas.DataFrame(t)` does not know Arrow tables.

## What the model is made of

`structure()` gives the classes, parameters, alternatives, scenarios and
what belongs to them, each as a table of its own:

```python
classes = pl.DataFrame(structure.classes)
print(classes.select("id", "name", "dimensions"))

scenarios = pl.DataFrame(structure.scenarios)
print(scenarios.select("name", "alternative_ids"))
```

An `id` joins the tables of one file: `class_id` of a parameter is the `id`
of its class. It means nothing in another file, so keep names, not ids. In
`alternative_ids`, **the last one wins**.

A default value is shown in `parameters` and never applied: where a model
has no value, your program decides whether to use the default.

## Which entities take part

`entities(scenario)` gives every entity with its elements, and in `active`
whether it takes part in the scenario:

```python
active = entities.filter(pl.col("active"))
assert active["name"].to_list() == ["wind", "north", "wind__north"]
```

`active_source` says why: `own` (an alternative says so for this entity),
`propagated` (an entity that it requires is inactive), `default` (the default
of its class) or `element` (one of its elements is inactive). Without a
scenario, both columns are null. `activity()` gives what each alternative
says, as it is stored.

`element_ids`, `element_names` and `element_class_ids` are its elements, one for
each dimension of its class; the class of an element matters where a dimension
takes entities of several classes.

Groups and links are entities too, of classes with a `role`: of a class with
the role `membership`, the first element is the group and the second its
member.

## Which values there are

`value_keys(scenario)` has one row for each value of every alternative. It
does not read the values themselves, so it is quick also where they are long
time series. `wins` marks the values that the scenario has:

```python
parameters = pl.DataFrame(structure.parameters)
wins = (
    keys.filter(pl.col("wins"))
    .join(parameters.select(parameter_id="id", parameter="name"), on="parameter_id")
    .join(entities.select(entity_id="id", entity="name"), on="entity_id")
)
assert wins.select("parameter", "entity", "form", "size").rows() == [
    ("capacity", "wind", "scalar", 1),
    ("profile", "wind", "series", 3),
]
```

The capacity of `wind` in `high wind` wins over the one in `Base`, and `coal`
has none, as it is inactive.

- `form` is `scalar`, `series` (a number for each combination of keys),
  `entries` (texts, or keys without a value) or `cleared`. `size` is the
  number of single values.
- **A cleared value can win.** It says "no value here", so the scenario has
  none, whatever the alternatives before it say.
- `rank` is the place of the alternative in the scenario, from 1, and null
  for one that is not in it.

## The values

`values(keys)` gives the values of the keys that you choose, here those that
win. It gives them in parts of a few MiB, so a large model needs no more
memory than a small one if you work on one part at a time:

```python
scalars, series, axes = [], [], []
with db.reader() as r:
    keys = pl.DataFrame(r.value_keys("later"))
    for part in r.values(keys.filter(pl.col("wins"))):
        scalars.append(pl.DataFrame(part.scalars))
        series.append(pl.DataFrame(part.series))
        axes.append(pl.DataFrame(part.axes))
scalars, series, axes = (pl.concat(tables) for tables in (scalars, series, axes))
assert scalars["v_float"].to_list() == [900.0]
assert series["numbers"].to_list() == [[0.2, 0.7, 0.4]]
```

`keys` is any table with the columns `parameter_id`, `entity_id` and
`alternative_id`. Each key comes back once, whole and as it is stored, in the
table of its form: `scalars` (with the cleared ones), `series` or `entries`.
The scalars come first, then the entries, then the series.

**The keys of a series are in `axes`.** An axis is a list of keys, such as
hours or names, which many values can share. It comes once, in the first part
that uses it, so keep the axes of all parts. `axis_ids` of a value names its
axes, level by level, and `level_names` says what the levels are called. The
`kind` of an axis says which of its columns has the keys: `texts` (`label`
and `time_pattern`), `times` (`datetime`; for a `period` the starts, with the
ends in `end_times`), `whole_numbers` (`integer`) or `numbers` (`float`).

The numbers of a series are in the order of these keys, so for one level the
two lists go side by side:

```python
hours = axes.select(axis="id", hour="whole_numbers")
profile = (
    series.with_columns(axis=pl.col("axis_ids").list.first())
    .join(hours, on="axis")
    .select("entity_id", "hour", "numbers")
    .explode("hour", "numbers")
)
assert profile["hour"].to_list() == [1, 2, 3]
```

With several levels, **the last one runs fastest**: for the keys `[x, y]` and
`[1, 2, 3]`, the numbers are those of (x, 1), (x, 2), (x, 3), (y, 1), (y, 2),
(y, 3). Whole numbers come in `whole_numbers` instead of `numbers`.

`time_zone`, `calendar` and `crs` (the coordinate reference system) of an axis say
how its keys are meant, where the writer has said so; two axes may differ in
these alone. nodal-db converts nothing.

`entries` has a row for each single value of a value with gaps, texts or
mixed kinds. `at` is its place in each axis, from 0.

Between two parts you can use the reader for other calls. A part has about
150,000 single values (`part_size`); a larger value is a part alone.

## Less than everything

Both functions take a list of classes. Names match in any letter case, and
an unknown one is an error, not an empty table:

```python
with db.reader() as r:
    plants = pl.DataFrame(r.entities("LATER", classes=["plant"]))
    assert plants["name"].to_list() == ["coal", "wind"]
    try:
        r.entities("latter")
    except nodal_db.UnknownName as e:
        print(f"no {e.kind} {e.name}")
```

For what these functions leave out (positions on a map, history, units of
single entities), ask in SQL, in the same state of the file:

```python
with db.reader() as r:
    located = pl.DataFrame(
        r.query("SELECT entity, lat, lon FROM entity_details WHERE class = ?", ["site"])
    )
```

## When something is wrong

| Error | What to do |
|---|---|
| `Busy` | The file is in use. Raise `wait`, or close your own reader (`holder` is `"this_program"`). |
| `SchemaMismatch` | The file belongs to another version of nodal-db; `remedy` says what helps. |
| `NotNodalDb` | The file is something else. |
| `UnknownName` | The model has no such scenario, class or value key: `kind`, `name`. |
| `FileChanged` | The file was changed while the reader was open, usually because your program opened it in another way too. Read again with a new reader. |
| `TimeLimit` | The reader was open longer than `time_limit` (600 s). |
| `UnreplayableWal` | The `.wal` beside the file is of another file, or of another state of this one. Move it aside (`wal`) to read the file without it. |
| `Inconsistent` | Another program changed the file by SQL and left it broken: see below. |

All errors: [Exceptions](reference.md#exceptions).

### A file that another program left broken

`Inconsistent` has four attributes. `what` is the sort of fault; the error has
everything of this sort that the call found:

| `what` | What is wrong |
|---|---|
| `column_types` | A column is missing or has another type than nodal-db gives it. |
| `missing_class` | The class (or class set) of a parameter, a dimension, an entity or a class set is missing. |
| `missing_value_list` | The value list of a parameter, or of its members, is missing. |
| `missing_alternative` | An alternative of a scenario is missing. |
| `duplicate_entity` | Two entities of a class have the same name or elements. |
| `elements` | The elements of an entity are not those its class asks for. |
| `missing_owner` | The parameter, entity or alternative of a value, default, type or activity is missing. |
| `two_values` | A value or a default is there twice. |
| `broken_value` | The keys and the content of a value do not fit together. |

`problems` has one dict for each fault, always with these keys; what does not
apply, or is not in the file, is `None`:

| Key | Content |
|---|---|
| `kind` | What has the fault: `column`, `parameter`, `dimension`, `class_set`, `list_member`, `default`, `type`, `scenario`, `entity`, `activity` or `value`. |
| `name` | All of it in one text, to show. |
| `class_name`, `class_set`, `parameter`, `entity`, `alternative`, `scenario` | The names. `class_name` of a value is the class of its parameter. |
| `position` | The place of a dimension, from 1. |
| `missing` | What is missing and its id, such as `{"class": 4}`; empty if nothing is. The entity of a value is also missing if it is of another class than the parameter. |
| `key` | Of a value: `(parameter_id, entity_id, alternative_id)`. |
| `form`, `value_kind` | Of a broken value: `scalar`, `series` or `entries`; and the kind of a scalar. |
| `reason` | Why a value is broken, one of the words below. |

`names` and `keys` are the `name` and the `key` of each. For `broken_value`,
`keys` lists the values of this part that cannot be read: ask again without
them to read the rest.

| `reason` | Why |
|---|---|
| `levels` | The axes do not follow one another from the first level on. |
| `missing_axis` | An axis is not there. |
| `unknown_axis_kind` | An axis is of a kind that nodal-db does not have. |
| `axis_keys` | An axis does not have one key for each of its places. |
| `position` | An entry is at a place that its axes do not have. |
| `length` | The lengths of the axes do not go with the number of numbers or entries. |
| `unknown_kind` | The content is of a kind that nodal-db does not have. |
| `no_content` | The content, or a part of it, is missing. |

## In Rust

```rust
use nodal_db_core::model_read::{Reader, ReaderOptions, PART_SIZE};

let reader = Reader::open("model.duckdb".as_ref(), ReaderOptions::default())?;
let structure = reader.structure()?;
let plants = reader.entities(Some("later"), Some(&["plant"]))?;
let keys = reader.value_keys(Some("later"), None)?;
for part in reader.values(&keys, PART_SIZE)? {
    println!("{} time series", part?.series.num_rows());
}
```

A `Table` holds Arrow `RecordBatch`es.

## All columns

These columns are a promise: within a minor version (0.2.x) they keep their
names, types, order and meaning, and new ones are added only at the end. Ask
for `nodal-db>=0.2,<0.3`, and your program works with every file that this
version reads. Rows come in the order of their ids, and the rows of `entries`
in the order of their places (`at`) within a value. Names come in Unicode's
composed form (NFC); descriptions, texts and metadata values as they were
written.

The value columns say the kind in `value_kind` (`float`, `int`, `bool`,
`string`, `date_time`, `duration`, `cleared`); of the `v_…` columns, only
those of that kind are filled. A duration is months and microseconds. A level
without a name is null in `level_names`.

--8<-- "_generated/model_read.md"
