# Read a model

A program that reads a whole model needs four calls. They give tables, and
you need to know neither SQL nor how nodal-db stores the data. This page
uses Python and [polars](https://pola.rs); pandas and pyarrow work too, and
[Rust](#in-rust) has the same functions.

```bash
pip install nodal-db polars
```

## A model to read

This makes a small one: two plants and a site, a link between them, and a
second alternative in which one plant is larger and the other is gone.

```python
import nodal_db
import polars as pl
import pyarrow as pa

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
db.ensure_alternative("high wind", **me)
db.set_scenario_alternatives("today", ["Base"], **me)
db.set_scenario_alternatives("later", ["Base", "high wind"], **me)
db.set_entity_activation("plant", "coal", "high wind", False, **me)

base = pa.table({"entity": ["coal", "wind"], "value": [500.0, 100.0]})
high = pa.table({"entity": ["wind"], "value": [900.0]})
db.write_parameter("plant", "capacity", "Base", base, **me)
db.write_parameter("plant", "capacity", "high wind", high, **me)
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

Each table is an `ArrowTable`. `polars.DataFrame(t)` and `pyarrow.table(t)`
take it, `pyarrow.table(t).to_pandas()` gives a pandas table, and it stays
valid after the block.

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
    ("capacity", "wind", "scalar", 1)
]
```

The value of `wind` in `high wind` wins over the one in `Base`, and `coal`
has none, as it is inactive.

- `form` is `scalar`, `series` (a number for each combination of keys),
  `entries` (texts, or keys without a value) or `cleared`. `size` is the
  number of single values.
- **A cleared value can win.** It says "no value here", so the scenario has
  none, whatever the alternatives before it say.
- `rank` is the place of the alternative in the scenario, from 1, and null
  for one that is not in it.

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
| `UnknownName` | The model has no such scenario or class: `kind`, `name`. |
| `TimeLimit` | The reader was open longer than `time_limit` (600 s). |
| `Inconsistent` | Another program changed the file by SQL and left it broken. `what` says how and `names` where. |

All errors: [Exceptions](reference.md#exceptions).

## In Rust

```rust
use nodal_db_core::model_read::{Reader, ReaderOptions};

let reader = Reader::open("model.duckdb".as_ref(), ReaderOptions::default())?;
let structure = reader.structure()?;
let plants = reader.entities(Some("later"), Some(&["plant"]))?;
let keys = reader.value_keys(Some("later"), None)?;
```

A `Table` holds Arrow `RecordBatch`es.

## All columns

These columns are a promise: within a minor version (0.2.x) they keep their
names, types, order and meaning, and new ones are added only at the end. Ask
for `nodal-db>=0.2,<0.3`, and your program works with every file that this
version reads. Rows come in the order of their ids. Names come in Unicode's
composed form (NFC); descriptions, texts and metadata values as they were
written.

The value columns say the kind in `value_kind` (`float`, `int`, `bool`,
`string`, `date_time`, `duration`, `cleared`); of the `v_…` columns, only
those of that kind are filled. A duration is months and microseconds.

--8<-- "_generated/model_read.md"
