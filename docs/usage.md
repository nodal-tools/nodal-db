# Using nodal-db

The first part of this page walks through creating a database, writing
data and reading it back. The second part covers the rules that tools
integrating with nodal-db must follow. The [Reference](reference.md)
lists every Python method, exception, CLI command, change item and
report field in one place.

The examples share one small data set, taken from energy-system
modelling (nodal-db's first use case) but standing for any kind of
model: a `node` class with an hourly
`demand` series, a `unit` class with a scalar `capacity`, a `Base`
alternative and a `high_demand` alternative stacked on top of it in a
scenario called `stress`. The outputs shown were produced by running
these examples.

## Getting started

### Install

Release 0.1.0 ships the Python package on PyPI and the CLI on the
[Releases page](https://github.com/nodal-tools/nodal-db/releases), for
Linux x86_64 and macOS arm64:

```bash
pip install nodal-db     # the Python package (import nodal_db); Python 3.11+
```

For the CLI, download the archive for your platform from the release
page and put the `nodal-db` binary on your `PATH`.

### Build from source

To build from a checkout of the repository, you need a Rust toolchain
and, for the Python parts, Python 3.11 or later.

```bash
git clone https://github.com/nodal-tools/nodal-db.git
cd nodal-db
cargo build --release -p nodal-db-cli    # produces target/release/nodal-db
```

The first build compiles the bundled DuckDB engine: about 4 minutes on a
32-core machine, considerably longer on a laptop. Later builds are
incremental.

To build the Python package (`import nodal_db`) into a virtual
environment:

```bash
python3 -m venv .venv
.venv/bin/pip install maturin pyarrow duckdb
cd crates/nodal-db-py
VIRTUAL_ENV=../../.venv ../../.venv/bin/maturin develop
```

The examples below call the CLI as `nodal-db`; put
`target/release/nodal-db` on your `PATH`, or call it with its full path.

### Create a database

=== "CLI"

    ```bash
    nodal-db init demo.duckdb --default-alternative Base
    ```

    ```text
    initialized demo.duckdb
    ```

=== "Python"

    ```python
    import nodal_db

    db = nodal_db.init("demo.duckdb", default_alternative="Base")
    ```

=== "Rust"

    ```rust
    use nodal_db_core::schema_init;

    schema_init::init_schema_from_sources_with_default(
        db_path, schema_init::EMBEDDED_SCHEMA, Some("Base"),
    )?;
    ```

`init` creates a new file: in the CLI, Python and Rust alike it refuses
a path that already exists (any file, an empty one included) or that has
a `.wal` file next to it. The `--default-alternative` option creates an initial
alternative; without it, the database starts with no alternatives and one
is created on the first write that names it.

To start from a template that declares the model's classes and
parameters, pass it at creation time (the examples below start without
one, so the template load does not shift their commit numbers):

```bash
nodal-db init demo.duckdb --default-alternative Base --template model.yaml
```

A minimal template:

```yaml
template:
  name: mini
  version: "1"
  role: input

classes:
  - name: node
    parameters:
      - name: demand
        types:
          - {kind: float}
          - {kind: indexed, dims: [{name: time, kind: datetime}]}
  - name: unit
    parameters:
      - name: capacity
        types: [{kind: float}]
  - name: unit__node
    dimensions: [unit, node]
```

Without a template, classes, parameters and entities are created
automatically on first write and each creation is reported as a warning.

### Write data

Values are passed as Arrow data in **logical long** form. Column 0 holds
entity names, the following columns are the index dimensions in order,
and the last column holds the value. A two-column table
`(entity, value)` is a scalar. The Arrow type of each column sets its
kind: `timestamp[us]` for datetime indexes, `int64` for integer indexes,
`string` (utf8) for labels; `float64`, `int64`, `bool`, `string` or
`timestamp[us]` for values. Other types are rejected rather than converted:
cast nanosecond timestamps (the pandas and polars default) to microseconds,
and `large_string` or string-view columns to `string`. (The
`nodal-db import` file format also accepts `timestamp[s]` and
`timestamp[ms]` and converts them to microseconds exactly; see
[Arrow-IPC import format](dev/arrow_import_format.md#timestamps).) You never choose the storage tier;
the core does.

In the running example, the CLI tab loads the `Base` data and the Python
tab adds the `high_demand` variant; each tab shows an interface that can
do either.

=== "CLI"

    `nodal-db import` reads an Arrow-IPC bulk file. Any Arrow library can
    write one: one IPC stream per (class, parameter), concatenated in one
    file, with the target in the schema metadata. This Python script
    writes a two-segment file:

    ```python
    import pyarrow as pa
    from datetime import datetime, timedelta

    def segment(sink, cls, param, batch, n_segments):
        meta = {
            "nodal:format": "nodal-db-bulk",
            "nodal:format_version": "1.0",
            "nodal:segment_count": str(n_segments),
            "nodal:class": cls,
            "nodal:parameter": param,
            "nodal:form": "long",
        }
        schema = batch.schema.with_metadata(meta)
        with pa.ipc.new_stream(sink, schema) as w:   # one complete stream per segment
            w.write_batch(batch.cast(schema))

    t0 = datetime(2030, 1, 1)
    hours = [t0 + timedelta(hours=h) for h in range(4)]

    demand = pa.record_batch({
        "entity": ["north"] * 4 + ["south"] * 4,
        "time":   pa.array(hours * 2, pa.timestamp("us")),
        "value":  pa.array([10.0, 12.0, 11.5, 9.0, 5.0, 5.5, 6.0, 5.2]),
    })
    capacity = pa.record_batch({
        "entity": ["coal_plant", "gas_plant"],
        "value":  pa.array([400.0, 250.0]),
    })

    with open("base.arrows", "wb") as f:
        segment(f, "node", "demand", demand, 2)
        segment(f, "unit", "capacity", capacity, 2)
    ```

    Import it as one commit:

    ```bash
    nodal-db import base.arrows --db demo.duckdb --alternative Base \
        --user alice --message "initial data"
    ```

    ```text
    imported base.arrows: commit 2, 2 segment(s), 4 value(s) written, 0 unchanged, 4 row(s) written, axes 1 created / 1 reused, tiers [array, scalar]
    warning: auto-created class "node" (id 1)
    warning: auto-created parameter "demand" (id 1)
    warning: auto-created entity "north" (id 1)
    ...
    ```

    The full format, including the `dense` form for large series, is
    described in [Arrow-IPC import format](dev/arrow_import_format.md).

=== "Python"

    ```python
    import pyarrow as pa
    import nodal_db
    from datetime import datetime, timedelta

    db = nodal_db.open("demo.duckdb")

    t0 = datetime(2030, 1, 1)
    batch = pa.record_batch({
        "entity": ["north"] * 4,
        "time":   pa.array([t0 + timedelta(hours=h) for h in range(4)],
                           pa.timestamp("us")),
        "value":  pa.array([14.0, 16.0, 15.0, 12.0]),
    })
    report = db.write_parameter("node", "demand", "high_demand", batch,
                                user="alice", message="high-demand variant")
    ```

    The report is a plain dict:

    ```text
    {'commit_id': 3, 'tiers': ['array'], 'values_written': 1, ...,
     'warnings': [{'kind': 'auto_created', 'object_type': 'alternative',
                   'name': 'high_demand', 'id': 2}]}
    ```

    Several writes, deletions, structural changes and purges can go into
    one commit with `db.commit(segments=..., structural=...,
    deletes=..., object_deletes=..., purges=..., user=...)`.

=== "Rust"

    ```rust
    use std::sync::Arc;
    use nodal_db_core::api;
    use nodal_db_core::duckdb::arrow::array::{Float64Array, StringArray};
    use nodal_db_core::duckdb::arrow::datatypes::{DataType, Field, Schema};
    use nodal_db_core::duckdb::arrow::record_batch::RecordBatch;
    use nodal_db_core::types::WriteOptions;

    let schema = Arc::new(Schema::new(vec![
        Field::new("entity", DataType::Utf8, false),
        Field::new("value", DataType::Float64, true),
    ]));
    let batch = RecordBatch::try_new(schema, vec![
        Arc::new(StringArray::from(vec!["coal_plant", "gas_plant"])),
        Arc::new(Float64Array::from(vec![400.0, 250.0])),
    ])?;

    let report = api::write_parameter(
        db_path, "unit", "capacity", "Base", batch,
        &[],                      // label-dimension ordinal domains
        "alice", "initial capacities",
        WriteOptions::default(),
    )?;
    ```

    Use the Arrow types re-exported as `nodal_db_core::duckdb::arrow` so
    that your code links against the same Arrow version as the core.
    `api::commit(db_path, ChangeSet { .. }, user, message, opts)` combines
    writes, deletions, structural changes, purges and metadata in one
    commit; `write_parameter`, `write_segments` and `delete_values` are
    convenience wrappers over it.

#### Values of several types for one parameter

A parameter can declare several value types, for example a `float` and
a `string` constant, or a constant and an indexed series. Each value is
held to the declared types when it is written: a batch must match
exactly one of them (value kind, number of index dimensions, their kinds
and names), and a write never adds a type to the declaration. A batch
that matches none is refused with nothing written, as
`DbError::UndeclaredValueType` in Rust and `nodal_db.UndeclaredValueType`
in Python (an `ApiError` subclass). It names the target
(`segment_index`, `class`/`class_name`, `parameter`, `alternative`), the
first `entity` of the refused batch and its `entity_count`, the batch's
`value_kind` and `dimensions` (`(name, kind)` pairs, empty for a
constant) and the `declared` types.

Values of different types for one parameter and alternative can go in
one commit: give the segment one batch per type. The core groups a
segment's batches by their column types and dimension names; batches
with the same types and names are one table, as always, and each group
is checked against the declared types on its own. So a `t` batch and a
`time` batch are two groups, each matched by its own dimension name. An
entity can appear in one group only, since it has one value. If the
parameter has no declared type yet, the first group declares it, and a
group of another type is then refused like any undeclared type.

Label domains given by position (the `domains` argument) apply to the
dimension that the first group with a label dimension at that position
has. A group whose label dimension at that position has another name
does not get that domain; give it its own in the column's
`nodal:label_domain` field metadata. In a segment of one group nothing
changes: the `domains` argument wins over field metadata at the same
position.

```python
db.ensure_class("node", user="alice")
db.ensure_parameter(
    "node", "level", types=[{"kind": "float"}, {"kind": "string"}],
    user="alice")
north = pa.record_batch({"entity": ["north"], "value": [12.0]})
south = pa.record_batch({"entity": ["south"], "value": ["high"]})
db.commit(
    segments=[{"class": "node", "parameter": "level", "alternative": "Base",
               "batch": [north, south]}],          # a list: one batch per type
    user="alice")
```

In Rust, put both batches in `Segment::batches`. Writing a value of
another type for an entity that already has one (a string where a float
was) replaces it, as a write of the same type would.

### Writing a value that has not changed

A value equal to the one already stored is not written again: no new
version, no history row. The report counts it in `values_unchanged`
instead of `values_written`. Equal means the same tier, the same
parameter type, the same axes and the same stored bits in every cell,
so `-0.0` and `0.0` (which the core stores as one value) are equal,
while `1.0` and the next larger float are not.

When nothing in a call changes anything (every value unchanged, every
delete finds nothing, every structural change is already in place),
the call makes **no commit**. The report then has `commit_id` 0, the
head commit does not move, and the commit message is not recorded:

```text
imported base.arrows: no changes (nothing committed), 2 segment(s), 4 value(s) unchanged
```

```python
report = db.write_parameter("node", "demand", "high_demand", batch,
                            user="alice", message="same data again")
report["commit_id"], report["values_unchanged"]   # (0, 1)
```

Use `head_commit` when you need the commit the data is current at. A
call that changes at least one value commits as usual, and only the
changed values get the new commit. `--no-retain-content` (or
`retain_content=False`) only decides what the replaced versions keep; it
does not make the core rewrite unchanged values. A call may not write a
value and delete the same value; the core refuses it before writing
anything, as `DbError::WriteAndDeleteSameKey` in Rust /
`nodal_db.WriteAndDeleteSameKey` in Python (both subclasses of
`ApiError`), naming the colliding `(class, parameter, alternative,
entity)` key by its `key_index` in the call's delete list plus
`class`/`class_name`, `parameter`, `alternative` and `entity`.
Likewise a call may not write a value and delete an object
that the value belongs to: its entity (or an entity it is an element
of), its parameter, its alternative or its class. The core refuses
such a call whatever the values and whatever the `cascade` option, as
`DbError::CoveredWrite` / `nodal_db.CoveredWrite` (also `ApiError`
subclasses), naming the covering object delete by its `key_index`,
`kind`, `target` and `class`/`class_name`. Both exceptions carry a
`resolved` attribute: the covered write's resolved `(entity_id,
parameter_definition_id, alternative_id)` when the in-transaction,
resolved-id check is what caught it, `None` when the up-front
name check already did. Write the values and delete the objects in
separate calls.

```python
try:
    db.commit(
        segments=[{"class": "node", "parameter": "demand",
                   "alternative": "Base", "batch": batch}],
        deletes=[("node", "demand", "Base", "north")],
        user="alice")
except nodal_db.WriteAndDeleteSameKey as e:
    print(e.key_index, e.class_name, e.parameter, e.alternative, e.entity)
```

A script that has to send such a batch as one call can make the delete
win instead: pass `covered_writes="delete_wins"` to `commit` in
Python, or set `covered_writes: CoveredWrites::DeleteWins` in the
`WriteOptions` in Rust. The core then drops every write that a delete in
the call covers before anything is written (a dropped write creates no
entity, parameter or alternative either), runs the deletes as usual and
writes the rest. A covered write is dropped only when a delete that
covers it takes effect: a value delete, or an object delete that
actually deletes its object (or whose object does not exist). If none
does, for example a delete with `cascade` off that the object's other
dependents block, the core refuses the whole call and commits nothing,
because dropping the write would lose it while the object stays. Each
dropped write is listed in the report as a
`dropped_by_delete` warning, with the segment's index and the index of
one covering delete that took effect (`by` names the list, `deletes` or
`object_deletes`; a value delete is named first if there is one):

```python
report = db.commit(
    segments=[{"class": "node", "parameter": "demand",
               "alternative": "Base", "batch": batch}],
    object_deletes=[{"kind": "entity", "class": "node", "name": "north",
                     "cascade": True}],
    user="alice", covered_writes="delete_wins")
report["warnings"]
# [{'kind': 'dropped_by_delete', 'segment_index': 0, 'by': 'object_deletes',
#   'key_index': 0, 'object_type': 'value', 'name': 'node:demand/Base/north',
#   'id': 0}]
```

A [clear](#removing-a-value-in-a-scenario-clear-it) that an object delete
covers is dropped the same way under `delete_wins` (refused by default),
with the same check that the delete took effect. Its warning carries
`clear_index` (its position in `clears`) instead of `segment_index`. A
clear and a value delete of the very same value are always refused
(`ClearConflict`), under either setting.

Names are compared the way the database resolves them, and an object
delete covers everything its cascade would reach (an entity's
containers, a class's entities and parameters), whatever its `cascade`
option. A dropped write is not a change: if the deletes in the call find
nothing to delete either, the call makes no commit.

Under either setting, a call may not create an object with a structural
change and delete that object (or the class it belongs to, or an entity
it is built from) with an object delete; the core refuses it. Create and
delete in separate calls. The core checks this twice, and each check has
an edge worth knowing:

- Before anything runs, it compares names. A create and a delete of the
  same name are refused even when the object already exists and the
  create would change nothing.
- After the structural changes ran, it compares the objects the delete
  would reach with the objects this call actually created (an existing
  object that a create left as it was does not count). The delete
  reaches everything its cascade would, whatever its `cascade` option:
  creating an entity built from `north` and deleting `north` with
  `cascade` off is refused, although that delete alone would only be
  blocked.

### Names, labels and Unicode

Some characters can be written in more than one way in Unicode. `é`, for
example, is either the single character U+00E9 or `e` followed by the
combining accent U+0301. The two look the same and Unicode defines them
as the same text, but their bytes differ. macOS file names, some
editors and text copied from some PDFs use the decomposed form.

nodal-db treats the two kinds of text differently:

- **Names and index labels are stored in Unicode Normalization Form C
  (NFC).** This covers the names of classes, entities, parameters,
  alternatives, scenarios, value lists, units and class sets, the
  dimension names (a batch's dimension column names), and every index
  label (map keys and label domains). The core converts each one to
  NFC before it compares, looks up or stores it, so two spellings that
  differ only in this way are one name or one label. You read back the
  NFC form, which can differ in bytes from what you wrote, in the way
  `-0.0` is read back as `0.0`. Names are also compared without regard
  to case (see **Case** below).
- **String values are stored exactly as written.** This covers string
  values, value-list members, descriptions and commit messages. Two
  string values whose bytes differ are different values, even when they
  look the same.

The normalization uses the tables of Unicode 16.0.0, whatever Unicode
version your platform has. When a write changes any names or labels, the
report carries one `text_normalized` warning per segment and kind, with
the number of changed spellings and the first one, as written and as
stored:

```text
{'kind': 'text_normalized', 'what': 'label', 'count': 1,
 'written': 'é', 'stored': 'é', 'object_type': 'segment',
 'name': 'node:mode_cost/Base', 'id': 0}
```

Lookups (reads through the core, deletes, renames) convert their
arguments too, so either spelling finds the object. Some consequences:

- A label domain that lists both spellings of one label repeats it, and
  is refused; so is a value that has two rows whose index tuples differ
  only in this way (a duplicate index tuple). The error message shows
  both spellings with their code points, because they look identical.
- Two entity names in one batch that differ only in this way are one
  entity.
- **Direct SQL** sees the stored NFC text. A query whose literal is in
  another form misses it; normalize the literal with DuckDB's
  `nfc_normalize('...')`, or in Python with
  `nodal_db.normalize_identifier(s)`, which is the core's own function.
  Use the latter in code that compares names the way the database does
  (a search box, an importer's duplicate check): Python's `unicodedata`
  follows the interpreter's Unicode version (15.0 on Python 3.12), which
  disagrees with 16.0.0 on a few recently added characters.

**Case.** Two names are the same name when their NFC forms are equal
after DuckDB's `lower()`, the Unicode 15.1 simple lowercase mapping
applied letter by letter. The core's own checks use an exact copy of it,
so the core and the database never disagree about which names collide.
The mapping has no special rules, which gives a few results that differ
from everyday language rules:

- Greek final sigma is an ordinary letter: `ΟΔΟΣ` and `οδοσ` are one
  name, but `οδος` (with the final form `ς`) is another.
- `ß` is not `ss`: `Straße` and `STRASSE` are two names.
- Turkish dotted capital `İ` lowers to plain `i`: `İx`, `Ix` and `ix` are
  one name.
- The case pairs added in Unicode 16 are case-sensitive.

In Python, `nodal_db.fold_name(nodal_db.normalize_identifier(s))` is the
core's identity of name `s`; use it, not `str.lower` or `str.casefold`
(they follow the interpreter's Unicode version and apply the final-sigma
rule), when you must predict whether two names collide. In SQL,
`lower(name) = lower('...')` on NFC text is the same rule exactly.

When a write refers to an existing object by a spelling that differs from
the stored one only in case, the write goes to that object (names are
case-insensitive), and the report says so with one `name_folded` warning
per group of the call and kind of object. `spellings` lists each such
reference once: the spelling as written, as stored, and the id of the
object it resolved to (one spelling that resolved to two objects, such as
entities of two classes, is listed twice). `count` is the length of the
list, and `written`, `stored` and `id` repeat its first entry. `what` is
the group (`segment`, `delete`, `object_delete` or `structural`) and
`object_type` the kind of object:

```text
{'kind': 'name_folded', 'what': 'segment', 'count': 1,
 'written': 'north', 'stored': 'North', 'object_type': 'entity',
 'name': 'node:demand/Base', 'id': 7,
 'spellings': [{'written': 'north', 'stored': 'North', 'id': 7}]}
```

`nodal-db import` and the Spine importer summarize these warnings by kind
of object, counting each (object, written spelling) once, so a case
variant referenced from several segments counts once.

It is not an error and not a write by itself. A client that writes back
the spellings it read never sees one; if it does, it is about to change
an object it may not have meant (for example, a user typed `NORTH` for a
new entity while `North` exists). The reference that creates an object, a
rename's new name and the verbs (`ensure_*`, which return ids) are never
reported.

### Build a scenario

A scenario is an ordered list of alternatives; later entries take
precedence.

=== "Python"

    ```python
    db.commit_structural([
        {"op": "create_scenario", "name": "stress"},
        {"op": "set_scenario_alternatives", "scenario": "stress",
         "alternatives": ["Base", "high_demand"]},
    ], user="alice", message="stress scenario")
    ```

=== "Rust"

    `api::commit_structural` (or the `structural` channel of
    `api::commit`'s `ChangeSet`) takes a list of `types::StructuralChange`
    values, such as `CreateScenario` and `SetScenarioAlternatives`.

The CLI has no scenario commands; use Python or Rust, or a template.

#### Removing a value in a scenario: clear it

To make a scenario *remove* a value that a lower alternative sets, clear
the value in a higher-ranked alternative. A cleared value says "no value
here": when it wins, the scenario has no value for that entity and
parameter. Deleting the value instead would let the lower alternative's
value through.

=== "Python"

    ```python
    # in scenario "stress" (Base, high_demand), north has no demand at all
    db.clear_values([("node", "demand", "high_demand", "north")],
                    user="alice", message="no demand at north")
    # or, in one save with other changes
    db.commit(clears=[("node", "demand", "high_demand", "north")],
              segments=[...], user="alice")
    ```

=== "Rust"

    `api::clear_values(db, vec![ClearKey { class, parameter, alternative,
    entity }], user, message, opts)`, or the `clears` channel of
    `api::commit`'s `ChangeSet` (`ClearKey` is the same four names as a
    `DeleteKey`).

=== "CLI"

    A bulk file segment with `nodal:form = cleared` and one `entity`
    column (see [Arrow-IPC import format](dev/arrow_import_format.md#cleared-form)).

The class, parameter, entity and alternative must exist (the alternative
may be created by the same save); a clear never creates them
(`ClearUnknownReferent`). A clear and a write or delete of the same value
in one save are refused (`ClearConflict`). A clear that an object delete of
the save covers is refused (`CoveredWrite`), or dropped with a warning under
`covered_writes="delete_wins"` (see
[Writing a value that has not changed](#writing-a-value-that-has-not-changed)). The reads show a cleared value as
a row with `value_kind = 'cleared'` and no value; `resolved_value_rows`
leaves it out, and `scenario_value_resolved.cleared` marks it. Whether a
parameter's default applies then is your application's choice:
nodal-db never applies defaults (`db.parameter_defaults()` lists them).
See [Cleared values](features.md#cleared-values-no-value-here).

#### Class roles

Every class has a **role**, the `role` column of `entity_class_current`:

| Role | Shape | Meaning |
|---|---|---|
| `plain` (the default) | any | no special role |
| `group` | 0-D | its entities are groups: dimension 1 of the membership classes |
| `requires` | 2-D | its entities are [links](#links-requires-and-excludes): (a, b) reads "a requires b" |
| `excludes` | 2-D | its entities are [links](#links-requires-and-excludes): (a, b) reads "a excludes b" |
| `membership` | 2 or more dimensions, a `group` class at dimension 1 | its entities are [group members](#groups-and-membership-classes): (g, m2, …) says (m2, …) is a member of g; no parameter definitions |
| `membership_param` | as `membership` | group members that carry parameters |

Set the role when the class is created, or change it later:

=== "Python"

    ```python
    db.commit_structural([
        {"op": "create_class", "name": "region", "role": "group"},
        {"op": "create_class", "name": "region__node",
         "dims": ["region", "node"], "role": "membership"},
        {"op": "create_entity", "class": "region", "name": "north"},
    ], user="alice")
    db.set_class_role("unit_needs_node", "requires", user="alice")
    ```

=== "Rust"

    `StructuralChange::CreateClass { role: Some(ClassRole::Group), .. }`,
    `StructuralChange::SetClassRole { class, role, allow_role_mismatch }`,
    or the own-commit verb
    `verbs::set_class_role(db_path, "region", ClassRole::Group, false, "alice")`.

=== "CLI"

    `nodal-db class set-role model.duckdb region group`

The role is a versioned column of the class row: it follows renames and
goes with the class when it is deleted. The items of one save apply in
order, so a class created as a group (or given the role by an earlier
`set_class_role` item) can be dimension 1 of a membership class created
later in the same save.

**Shape.** A role is checked against the class's shape whenever it is
set (a create, `set_class_role`, a template apply):

- `group`: a 0-D class.
- `requires`, `excludes`: exactly 2 dimensions.
- `membership`, `membership_param`: 2 or more dimensions, and dimension 1
  a class (not a class set) whose current role is `group` (else:
  `class "region__node": dimension 1 (region) has role plain; role
  membership needs a group class at dimension 1 (set region's role to
  group first, earlier in the save)`). Dimensions 2 and up are free: classes or class
  sets, group classes included (nested groups).
- `membership`: no parameter definitions. Every path that would create
  one on such a class refuses it: `create_parameter`, `ensure_parameter`,
  a template's `parameters:` or `move_parameter` step, and a value write
  or `nodal-db import` segment that would auto-create the definition
  (`class "region__node" has role membership: it cannot have parameter
  definitions (set its role to membership_param first)`).

**Changing a role.**

| From → to | Rule |
|---|---|
| `membership` → `membership_param` | always |
| `membership_param` → `membership` | only with no parameter definitions |
| any → `membership` / `membership_param` | the shape rule above; the class may have entities (they are ordinary N-D entities) |
| `membership` / `membership_param` → `plain` | always: the entities stay as plain N-D entities |
| `group` → any other role | only while no current membership class has the class at dimension 1 (`class "region" is dimension 1 of membership class(es) "region__node"; set their role to plain first`). No override: change those classes' roles first, earlier in the same save |
| `requires` / `excludes` → any other role | only without entities, unless the call sets `allow_role_mismatch` (the links stay as entities of the new role) |

**`allow_role_mismatch`** is the one override for data that does not
match its class's role, and it covers that last case only: a link class
that leaves its role (`requires` or `excludes`, also for the other one)
while it has entities. It is a field of `SetClassRole` (Python dict key),
a keyword of `set_class_role`, and `--allow-role-mismatch` on
`nodal-db class set-role`. Templates have no override.

**Templates own the roles of the classes they declare**, as they own
`active_by_default`: a template declares `role: group` (or any other
role), and a class it declares without `role:` is `plain`. A changed
template's apply sets the role of every class it declares to the
declared one, so a role you set by hand on a template class is undone
unless the template declares it too. Classes the template does not
declare are never touched (colours, shape, size, badge and direction are
the exception: see
[Colours and direction in templates](#colours-and-direction-in-templates)).
In a template, a membership class's
dimension 1 must be a class the template declares `role: group`. The
apply orders its role changes (a class enters `group` before a class
over it enters a membership role, and leaves a membership role before
its group class leaves `group`), and the plan lists a role change the rules above refuse
as blocked: a class with entities leaving `requires` or `excludes`, a
class with parameter definitions entering `membership`, a class leaving
`group` under a membership class the template does not declare.

#### Groups and membership classes

A **group** is an entity of a **group class**, a 0-D class with role
`group` named for its purpose (`region`, `zone`, `portfolio`, or a
generic `group`). A group has its own parameters, like any entity, and a
client shows every entity of a group class as a group, also an empty
one.

Its **members** are the entities of a **membership class**: a class with
role `membership` or `membership_param`, 2 or more dimensions, and the
group class at dimension 1. An entity (g, m2, …, mn) of such a class (a
**member link**) says that the tuple (m2, …, mn) is a member of g:

- `region__node` over `[region, node]`: the link (north, n1) makes node
  n1 a member of region north;
- `flowGroup__unit__node` over `[flowGroup, unit, node]`: the link
  (fg, u1, n1) makes the flow (u1, n1) a member of flow group fg (a tuple
  member);
- `region__region` over `[region, region]`: a region that is a member of
  another (nested groups).

A group class can have several membership classes (`region__node`,
`region__unit`). Use `membership` when the members carry no data: such a
class has no parameter definitions, and an editor shows it only in the
group's member pane. Use `membership_param` when they do (a share, a
weight): its links have parameters like any N-D entity.

Members are ordinary N-D entities, so everything about N-D entities
applies (see [N-D entities](#n-d-entities-elements-names-and-duplicates)):

=== "Python"

    ```python
    db.commit_structural([
        # add a member: create the link (derived name "north__n1")
        {"op": "create_entity", "class": "region__node",
         "elements": ["north", "n1"]},
        # leave it out in one alternative
        {"op": "set_entity_activation", "class": "region__node",
         "entity": "north__n1", "alternative": "no_n1", "active": False},
    ], user="alice")
    # remove a member: delete the link
    db.commit(object_deletes=[{"kind": "entity", "class": "region__node",
                               "elements": ["north", "n1"], "cascade": True}],
              user="alice")
    ```

=== "Rust"

    `StructuralChange::CreateEntity { class: "region__node", name: None,
    elements: vec!["north", "n1"] }` (strings), `SetEntityActivation` on
    the link, and an object delete of the link entity.

A template seeds members as entities of the membership class
(`seed: entities: [{class: region__node, elements: [north, n1]}]`).

**Activation: the element rule, no propagation.** A member link is
active in a scenario by the ordinary rule for N-D entities: it is
inactive when its group or any member element is inactive (whatever its
own row says), and otherwise follows its own activation row, else its
class's `active_by_default`. Switching a group off switches its member
links off, **never the members themselves**: the nodes of a region that
is off stay as they are. This is spinedb_api's scenario filter, and what
a group means when it scopes a constraint (the group's constraint goes,
its members stay). Read a link's state from `entity_activation_resolved`
/ `entity_activation_in` (`active_source = 'element'` when its group or
a member is off); `scenario_contents` lists member links as entities of
their class.

**"Group off, members off", when wanted.** A tool that wants a group's
deactivation to switch its members off declares it with
[requires links](#links-requires-and-excludes): a `requires` class over
`[node, region]` with a link (n1, north) for each member that should
follow the group. Switching north off then switches n1 off (`'propagated'`),
unless n1 has its own row. Only those links propagate; membership links
never do.

**Nested groups and cycles.** A membership class whose member dimension
is a group class nests groups. Nothing flattens or propagates through
nesting: a member of a member is not a member, and an inactive outer
group switches off only its own member links. The advisory view
`audit_group_cycle (entity_id)` lists the groups that are, through
member links whose members are groups, members of themselves; nothing
loops on them.

**Reads.** `group_member (class_id, link_id, group_entity_id,
member_ids, member_names)` lists every current member link: its class,
the link entity, the group and the member tuple in position order. It
has no activation: join `link_id` to `entity_activation_resolved` (or
`entity_activation_in`) for whether the membership holds in a scenario.
`entity_class_current WHERE role = 'group'` lists the group classes,
`role IN ('membership', 'membership_param')` the membership classes.

**Deleting.** As for any N-D element: an object delete of a group, or
of a member element, with `cascade` closes the member links that use it
(without `cascade`, they block it), and a delete of a group class does
the same with the membership classes over it. A purge of `entities`
reaches the member links of a purged entity as N-D entities of another
class (see [Purge](#purge)).

#### Links: requires and excludes

A **link** is an entity of a 2-D class whose role is `requires` or
`excludes`. Element 1 is **a**, element 2 is **b**:

- **`requires`**: "a requires b". In a scenario where the link applies,
  an explicit deactivation of b (its own `entity_alternative` row, or a
  deactivation propagated to b) also switches a off, unless a has its own
  row (own row wins). `entity_activation_resolved` reports a as
  `active_source = 'propagated'`. The deactivation goes from b to a only,
  never the other way, and it continues along chains: an entity that
  requires a goes off with a. Only requires links propagate; group
  membership does not (see
  [Groups and membership classes](#groups-and-membership-classes)).

    !!! warning "Only an explicit switch-off propagates"
        `requires` carries a deactivation that someone made: b's own
        inactive row, or one propagated to b from such a row. It does
        **not** switch a off when b is inactive for another reason:
        b inactive by its class default (no row, class not active by
        default), or b an N-D entity that is off because one of its
        elements is off (the element rule). A connection between two
        nodes that goes off with a node does not switch off a line that
        requires the connection. Nor does it override a's own active row.
        The advisory view `audit_requires_violation (scenario_id,
        link_id, entity_id, required_id)` lists every scenario where a
        requires link applies, a is active and b is inactive for any
        reason, so a tool or an editor can flag those cases (or switch
        b's dependants off explicitly).
- **`excludes`**: "a excludes b": they should not both be active in a
  scenario where the link applies. Resolution ignores it; the advisory
  view `audit_excludes_violation` (`scenario_id, link_id, entity_id,
  excluded_id`) lists every scenario where the link applies and both
  entities are active. Nothing refuses such data.

**A link applies per its own rows.** A link entity is active ("the link
applies") by its own `entity_alternative` row in the scenario, or else by
its class's `active_by_default`, and by nothing else:

- An alternative can switch a link off (or on), so scenarios choose which
  links hold. A class that is not active by default holds links that apply
  only where an alternative switches them on.
- Links are exempt from the element rule: a link stays active while a or b
  is inactive, so its parameters stay in `resolved_value_rows` (they are
  left out only when the link itself is switched off). An entity that has
  a link as an element looks at the link's activation, not at a and b.
- Links are never switched off by propagation: a requires link whose a
  is a link does not switch that link off. To switch a set of links
  together, give them rows in one alternative.

Read the links with the views `requires_edge (link_id, entity_id,
required_id)` and `excludes_edge (link_id, entity_id, excluded_id)` (every
current link), and whether a link applies in a scenario from the link
entity's row in `entity_activation_resolved` / `entity_activation_in`.
`audit_requires_cycle` lists the entities that require themselves through
a cycle of requires links (resolution terminates on cycles; links whose a
is a link are left out, since they never propagate), and
`audit_requires_violation` the cases the explicit-only rule above does not
cover. Deleting an entity closes the links it is an element of, as for any
N-D entity.

A class is a link class only by its role; its name has no meaning. Set it
as any role ([Class roles](#class-roles)); a template declares `role:
requires` or `role: excludes`. Moving a class that has links away from its
role (to any other role, the other link role included) is refused unless
the call sets `allow_role_mismatch`; the links then stay as entities of the
new role.

##### Conventions: what links mean

nodal-db implements only the activation logic above. What a link class
stands for (a representation, finer detail, a mapping between tools, an
investment option) and what its parameters mean are conventions of the
tools that read the database. Typical uses:

**A link between two tools' entities.** A database holds both an
energy-system model's entities (FlexTool connections between nodes) and a
grid model's (pandapower lines and transformers). A requires class
`pp_line__connection` (dimensions `pp_line`, `connection`) links each
pandapower line to the FlexTool connection it belongs to: "pandapower line
requires FlexTool connection". Switching a connection off in a scenario
switches off its lines; each tool reads its own classes, and a tool that
needs the mapping reads `requires_edge` or the link class.

```python
db.commit_structural([
    {"op": "create_class", "name": "pp_line__connection",
     "dims": ["pp_line", "connection"], "role": "requires"},
    {"op": "create_entity", "class": "pp_line__connection",
     "elements": ["line_12", "north_south"]},
], user="alice")
```

**Either/or representations.** A power plant can be modelled as one unit
`plant` or as three units `u1`, `u2`, `u3`. An excludes class
`unit_excludes_plant` holds the links (`u1`, `plant`), (`u2`, `plant`),
(`u3`, `plant`). Scenarios choose the representation by activation: one
alternative switches `plant` off, another switches the three units off.
`audit_excludes_violation` reports a scenario where both representations
are left on.

**Network reduction.** An aggregate node `A` stands for nodes `N1` and
`N2`. The links (`A`, `N1`) and (`A`, `N2`) of an excludes class
`aggregate_excludes_node` record the correspondence and keep the two
levels apart in any scenario. Shares (how `N1`'s demand or lines map onto
`A`) are parameters of the link entities; the reducing tool interprets
them and writes the reduced entities (`A`, its lines and values) itself.
Because links are exempt from the element rule, the shares stay readable
while `N1` and `N2` are switched off.

**Generic uses.** A storage requires the node it is connected to
(`storage__node`, role `requires`): switching the node off switches the
storage off. Investment option `X` excludes option `Y` (`option__option`,
role `excludes`): the audit flags scenarios that keep both.

#### Relevance rules

A **relevance rule** says that an N-D entity makes sense only where some
other entity exists. A flow-group member `flowGroup__unit__node (fg, u,
n)` is meaningful only if the flow `(u, n)` exists: an input or output
arc, `unit__inputNode (u, n)` or `unit__outputNode (u, n)`. nodal-db
checks such rules on every save.

A rule on class K has:

- **`positions`** P: one or more distinct dimension positions of K
  (1-based), here `[2, 3]` (unit, node);
- **`within`**: one or more **sources**, each a class C (other than K)
  and as many distinct positions Q of C, here `unit__inputNode [1, 2]`
  and `unit__outputNode [1, 2]`.

An entity e of K **holds** the rule when, for some source, a current
entity f of C has the elements at Q equal to e's elements at P, position
by position. The sources of a rule are alternatives (OR); several rules
on one class must all hold (AND). A rule is identified by its class and
its positions (in ascending order: `[3, 2]` within `C [2, 1]` is the
rule `[2, 3]` within `C [1, 2]`), so setting a rule on the same
positions replaces it. Rules are structural: they look at the current
entities, not at scenarios or activation. K can be any class with
dimensions, of any role.

=== "Python"

    ```python
    db.set_relevance_rule(
        "flowGroup__unit__node", [2, 3],
        [{"class": "unit__inputNode", "positions": [1, 2]},
         {"class": "unit__outputNode", "positions": [1, 2]}],
        user="alice")
    # or as a structural item of a save:
    #   {"op": "set_relevance_rule", "class": ..., "positions": [2, 3],
    #    "within": [...]}
    # an empty `within` drops the rule
    ```

=== "Rust"

    `StructuralChange::SetRelevanceRule { class, positions, within:
    vec![RelevanceSource { class, positions }, …] }`, or the own-commit
    verb `verbs::set_relevance_rule(db_path, class, &positions, &within,
    user)`.

=== "CLI"

    ```bash
    nodal-db class set-relevance model.duckdb flowGroup__unit__node \
        --positions 2,3 \
        --within unit__inputNode:1,2 --within unit__outputNode:1,2
    ```

    Without `--within`, the rule on those positions is dropped.

=== "Template"

    ```yaml
      - name: flowGroup__unit__node
        dimensions: [flowGroup, unit, node]
        role: membership
        relevance:
          - positions: [2, 3]
            within:
              - {class: unit__inputNode,  positions: [1, 2]}
              - {class: unit__outputNode, positions: [1, 2]}
    ```

**Static checks.** Setting a rule is refused unless the classes exist;
the positions are in range and distinct, with as many on each source as
on K; no source is K itself or listed twice; and each position pair can
ever match: the two dimensions are the same class, a class and a class
set containing it, or two class sets with a common member (`relevance
rule on flowGroup__unit__node (2, 3): position 2 (unit) can never equal
connection__node__node position 1 (connection)`).

**Checked once, at the end of the save.** The data check runs after
every channel of the save (structural changes, writes, object deletes,
purges), as a deferred foreign key would, so the order of the items does
not matter. It runs on every save: `commit` and its wrappers, object
deletes, purges, `ensure_entity`, a template apply (with its migration
steps), and the Spine importer's save. It looks only at what the save
touched: the entities of K it created, the entities of K whose support
it closed, and every entity of K when it changed the rule. A file
without rules pays one statement per save.

- Creating an entity of K without support is refused. Its support may be
  created in the same save, before or after it.
- Deleting (or purging) a supporting entity is refused while an entity
  of K depends only on it (RESTRICT, the default). Delete the dependents
  in the same save; deleting an element of both (unit `u1`, which closes
  the arc `u1__n1` and the member `fg__u1__n1` by the N-D cascade) passes.
  The save-level option `delete_dependents` widens the save's deletes to
  the entities left without relevance support (it applies to the whole
  save); the report lists them in `deleted_dependents`.
- Setting a rule over entities that do not hold it is refused; there is
  no override. Delete or support them first, or in the same save
  (deletes run before the check).

A refused save writes nothing and raises `RelevanceViolation`
(`DbError::RelevanceViolation { violations }` in Rust; in Python
`nodal_db.RelevanceViolation`, a subclass of `ApiError`; the CLI exits
with code 1). The message lists the first 20 entities and why each was
checked:

```text
relevance rule refused the save: 2 entit(y/ies) without support
  flowGroup__unit__node "fg__u9__n1" (created): (unit, node) = (u9, n1) is not (1, 2) of any unit__inputNode or unit__outputNode
  flowGroup__unit__node "fg__u1__n1": its support unit__inputNode "u1__n1" was deleted; delete "fg__u1__n1" in the same save, or keep a supporting entity
```

The Python exception's `violations` is a list of dicts with `class`,
`entity`, `positions`, `elements` (the unsupported elements, by name),
`within` (the sources as `(class, positions)`), `cause` (`"created"`,
`"support_closed"` or `"rule_changed"`) and, for a closed support,
`support_class` and `support_entity`.

**Templates own the rules of the classes they declare**, as they own
roles: the apply sets each declared class's rules to exactly the
declared ones (a rule added by hand to a declared class is dropped), and
leaves undeclared classes alone. The sources must be classes the
template declares. The rules are part of the template's content hash,
`template export` writes them, and the plan lists as blocked a rule or a
seed the data would violate (`class "flowGroup__unit__node": relevance
rule (2, 3) within unit__inputNode (1, 2) | unit__outputNode (1, 2): 3
entit(y/ies) have no support (e.g. "fg__u9__n1": (u9, n1)); delete them
or create their support first (a migration step or the API)`).

**Reads, renames and deletes.** `class_relevance (class_id, class,
positions, target_class_id, target_class, target_positions)` lists one
row per source of every current rule (group the rows by `class_id` and
`positions` for the rules); `relevance_rule_current` and
`relevance_rule_asof(c)` are the table's mirrors. The advisory
`audit_relevance_violation (class_id, entity_id, positions,
element_ids)` lists the current entities that break a rule, for data
written outside the writer (plain SQL). Rules refer to classes by id, so
class and entity renames keep them. A class delete or purge closes the
rules of the class and the sources that name it; the delete and purge
counts list `relevance_rule`, and a delete without `cascade` names the
rules as blockers. A closed source still protects its dependents for
that save: deleting or purging a rule's only source class is refused
while the ruled class has entities it supported, and with
`delete_dependents` those entities are closed too. A rule dropped or
changed in the same save is judged as it stands at the save's end, so
dropping the rule and deleting its source class in one save passes.

### Locations and graph positions

An entity (0-D or N-D) can have a geographic **location**, `lat`, `lon`,
`alt` and `shape` (decimal degrees WGS 84, metres, and a geometry
document such as GeoJSON), and a **graph position**, `graph_x` and
`graph_y` in abstract layout units (x right, y down), shared by every
alternative. Read both from the `entity_details` view. A class's
[colours, shape, size and badge](#class-colours) and [arc direction](#arc-direction)
are the other presentation nodal-db stores; a template can carry those
([Colours and direction in templates](#colours-and-direction-in-templates)),
not locations or positions, which are data of the entities. None of the
four blocks a delete ([Presentation and deletes](#presentation-and-deletes)).

=== "Python"

    ```python
    db.commit_structural([
        {"op": "set_entity_location", "class": "node", "entity": "north",
         "lat": 60.17, "lon": 24.94},
        {"op": "set_entity_layout", "class": "node", "entity": "north",
         "position": (120.0, 80.0)},
    ], user="alice")
    db.set_entity_location("node", "north", alt=None, user="alice")
    db.set_entity_layout("node", "north", None, user="alice")  # clear
    ```

=== "Rust"

    `StructuralChange::SetEntityLocation { class, entity, lat, lon, alt,
    shape }`, each field a `Patch` (`Keep`, `Clear` or `Set(v)`), and
    `StructuralChange::SetEntityLayout { class, entity, position }`
    (`Some((x, y))` or `None`), or the own-commit verbs
    `verbs::set_entity_location` and `verbs::set_entity_layout`.

A location is a patch: a field left out (Python) or `Keep` (Rust) stays as
stored, `None` / `Clear` empties it. The result must have `lat` and `lon`
together and `alt` only with them; numbers must be finite, `lat` in
[-90, 90], `lon` in [-180, 180]. `shape` may stand alone and is stored
byte for byte. Clearing the last field removes the location. A graph
position has no range limit. Both store -0.0 as 0.0, are versioned per
entity, follow renames, and close with their entity without ever blocking
its delete. The names must exist (nothing is created); the outcome kinds
are `location` and `layout`, with the entity id. Setting a location or
position and deleting its entity (directly, with its class, or through an
element of an N-D entity) in one save is refused. A save of many
`set_entity_layout` items, such as a moved selection, is written as one
batch.

### Class colours

A class has a text colour, a fill and an outline, a shape, a size and a
badge, plus a visibility and an order, per **display mode**. The editor's
colours live in the mode `default`. Read them with
`entity_class_display('default')`: one row per current class, its colours,
shape, size and badge or NULL (no rows when the file has no mode
`default`).

The **shape** is how a graph draws the entities of the class: `hexagon` =
a hexagon with the name inside; `dot` = a small mark without a label box
(for a class whose entities are things on a line, such as a
`connection` in the middle of `connection__node__node`); `hidden` = no
mark at all: a relation such an entity is in the middle of is drawn as a
plain line, and the entity is reached through it. The shape `hidden` is
not the display status `hidden`: the class stays in the lists. The
**size** is how large: `small`, `normal` or `large`. The **badge** is
whether a graph marks the entities with a badge: `on` or `off`. Not
declared (NULL) = the client's default (`normal` for the size, `off` for
the badge). A client draws a word it does not know as its default.
Shape, size and badge are independent (a client may ignore the size of
a `dot`).

=== "Python"

    ```python
    db.commit_structural([
        {"op": "create_display_mode", "name": "default"},
        {"op": "set_class_display", "mode": "default", "class": "node",
         "font_color": "#000000", "background_color": "FFE0B0",
         "outline_color": "#804000"},
    ], user="alice")
    db.set_class_display("default", "node", display_status="greyed_out",
                         outline_color=None, user="alice")
    db.set_class_display("default", "connection", shape="dot",
                         size="small", badge="on", user="alice")
    ```

=== "Rust"

    `StructuralChange::CreateDisplayMode { name, description }` and
    `StructuralChange::SetClassDisplay { mode, class, display_status,
    display_order, font_color, background_color, outline_color, shape,
    size, badge }` (`display_status` an `Option<DisplayStatus>`, `None`
    keeps; the other fields `Patch`es), or the own-commit verbs
    `verbs::create_display_mode` and `verbs::set_class_display`. The words
    are `types::CLASS_SHAPES`, `types::CLASS_SIZES` and
    `types::CLASS_BADGES`.

=== "CLI"

    `nodal-db class set-display model.duckdb node --create-mode
    --font-color 000000 --background-color FFE0B0 --outline-color none`,
    `nodal-db class set-display model.duckdb connection --shape dot
    --size small --badge on`

Creating a mode is idempotent: an existing name (in any case) is a no-op.
A display change is a patch: a field left out stays as stored, `None` (or
`none` on the command line) clears it. Colours are `RRGGBB` or `#RRGGBB`
in any case and are stored as `#rrggbb`; anything else is refused. A
shape, a size or a badge is one of the words above in any case, stored in
lower case (`hexagon` set is stored as `hexagon` and `off` as `off`, not
as NULL); any other word,
`none` and `""` included, is refused, naming the class, the column and
the words. A stored word a build does not know (one a newer build added)
is kept when another field changes. A class left visible, with no order,
no colour, no shape, no size and no badge, has no row. The mode and the
class must exist (setting a display never creates the mode); the outcome
kinds are `display_mode`, with the mode id, and `class_display`, with the
class id. The colours follow a class rename and close with the class
without blocking its delete. Setting a class's display and deleting the
class in one save is refused. A template can declare a class's colours,
shape, size and badge (the mode `default`): see
[Colours and direction in templates](#colours-and-direction-in-templates).

### Arc direction

A class of two or more dimensions can declare the **direction** of its
arcs (its entities, drawn as arcs between their elements): `none`,
`forward`, `reverse` or `both`. Read the rules from the `class_direction`
view: one row per rule row, `(class_id, class, parameter, value_kind,
value_text, direction, parameter_dimension)`.

- `forward` = from the lower to the higher element position; `reverse` =
  the opposite; `both` = two-way; `none` = an arc with no direction mark.
- If a client shows only some elements of an entity, the order among the
  shown ones counts.
- An entity's direction is the one mapped to its value of the parameter.
  With no value, a cleared value or an unmapped value, it is the rule's
  default. The parameter's own default value is not used.
- A class without a rule is `none`.
- The rule is per class. The value may differ per alternative: the client
  resolves it like any other value. The core computes no direction
  itself.

A rule is fixed (a default only: in `unit__inputNode (unit, node)` the
flow runs from node to unit, so its rule is a fixed `reverse`) or maps
values of one parameter, with the default for the rest. The parameter is
one of the class's own, or, with a **dimension** `k`, a parameter of the
class at dimension `k` (a class, not a class set): an entity then takes
its value from its element at position `k`. `parameter_dimension` is
NULL for the class's own parameter (and for a fixed direction).

In FlexTool, `connection__node__node (connection, node, node)` reads
`transfer_method` of `connection`, its first dimension: `unidirectional`
is `forward` (from the first node to the second), every other value is
the default `both`.

=== "Python"

    ```python
    db.commit_structural([
        {"op": "set_class_direction", "class": "unit__inputNode",
         "direction": {"default": "reverse"}},
        {"op": "set_class_direction", "class": "connection__node__node",
         "direction": {"default": "both", "parameter": "transfer_method",
                       "dimension": 1,
                       "values": [{"value": "unidirectional",
                                   "direction": "forward"}]}},
    ], user="alice")
    db.set_class_direction("connection__node__node", None, user="alice")  # drop
    ```

=== "Rust"

    `StructuralChange::SetClassDirection { class, direction }`, with
    `direction` an `Option<ClassDirection>` (`None` drops the rule) and
    `ClassDirection { default, parameter, parameter_dimension, values }`
    (`parameter_dimension` an `Option<u32>`, 1-based; `values` a list of
    `(ScalarValue, Direction)`), or the own-commit verb
    `verbs::set_class_direction`.

=== "CLI"

    `nodal-db class set-direction model.duckdb connection__node__node
    --default both --parameter transfer_method --dimension 1
    --map string:unidirectional=forward`

The change is declarative: after it, the class's rule is exactly the
declaration (the order of `values` does not matter, and declaring the
same rule again is a no-op). Rows are a `default` row and one row per
mapped value (`value_kind` `string`, `bool` or `int`; `value_text` the
string as given, `true`/`false`, or a decimal integer); a value mapped to
`none` is stored. A rule that says only `none` (default `none`, no
parameter) is no rule. Refused: a rule that stores rows on a class with
fewer than two dimensions (a drop, or a rule of only `none`, on such a
class stores nothing and is a no-op, not a refusal, so a template can say
`direction: {default: none}` on any class), a parameter that is not one of the class's (or, with a dimension, of the
class at that dimension), a dimension past the class's last, a dimension
typed by a class set, a dimension without a parameter, values without a parameter
or a parameter without values, a value of a kind the parameter does not
declare as a scalar type or outside its value list, a value mapped
twice, and float, date-time or duration values. String values are data:
they are compared and stored byte for byte (no case folding, no Unicode
normalization). The class and the parameter must exist (created earlier
in the same save counts); the outcome kind is `class_direction`, with the
class id. The rule follows class and parameter renames and closes with
the class without blocking its delete (deleting the element class of a
dimension deletes the class over it, and so its rule); it does block a
delete of its parameter without `cascade` (with `cascade`, the class's
whole rule closes), whichever class the parameter belongs to. Setting a
rule and deleting its class, or the parameter it reads, in one save is
refused, even when the rule is re-sent unchanged and whichever class the
parameter belongs to; dropping the rule in the same save lets the
parameter's delete through.

#### Colours and direction in templates

A template class can carry its colours, shape, size, badge and
direction, with optional keys:

```yaml
classes:
  - name: connection
    colors: {fill: "#ffe0b0"}
    shape: dot
    size: small
    badge: "on"
  - name: connection__node__node
    dimensions: [connection, node, node]
    colors: {text: "#000000", fill: FFE0B0, outline: "#804000"}
    direction:
      default: both
      parameter: flow_mode
      values:
        - {value: one_way, direction: forward}
        - {value: two_way, direction: both}
    parameters:
      - name: flow_mode
        value_list: flow_modes
```

`colors` are the class's colours, `shape`, `size` and `badge` its shape,
size and badge, in the display mode `default` (the apply creates the mode
when a colour, a shape, a size or a badge needs it). The checks are those
above: colours are `RRGGBB` or `#RRGGBB` (a template hashes the same
whichever spelling it uses), a shape, a size or a badge is one of its
words in any case (`Dot` and `dot` hash the same; nodal-db reads a plain
`on` or `off` as the word, but quote them, `badge: "off"`, if another
YAML tool reads or rewrites the file: YAML 1.1 readers such as PyYAML
take them for booleans, and `false` is not a badge), and the direction's
parameter must be one
the template declares on the class, with values of its declared kinds
and in its value list. With `dimension: k` the parameter is one the
template declares on the class at dimension `k` instead (a class, not a
class set); FlexTool's rule reads `connection`'s `transfer_method`:

```yaml
    direction:
      default: both
      parameter: transfer_method
      dimension: 1
      values:
        - {value: unidirectional, direction: forward}
```

The apply sets a rule after the class's parameters exist.

**A template without a key has no opinion.** Unlike a class's role,
description or relevance rules, colours, shape, size, badge and
direction are not owned by the template just because it declares the
class. Re-applying the same template changes nothing. Applying a changed
template gives a declared class with a `colors`, `shape`, `size`,
`badge` or `direction` key exactly the declared value (a colour left out of
`colors` is cleared); a class without the key keeps what its users set;
classes the template does not declare are never touched. The keys are
independent: `colors: {}` keeps the shape, and `shape: none` keeps the
colours. Removing is explicit: `colors: {}` clears the class's three
colours, `shape: none`, `size: none` and `badge: none` remove the shape,
the size and the badge (and never create the mode), and `direction: {default: none}` (no
parameter) drops its rule. A colour row's visibility and order are never
the template's. `template export` writes the keys (a mapping whose value
is no longer declared, or a stored shape, size or badge this build does
not know, is left out, with a warning). A migration step that
drops or moves the direction parameter (`drop_parameter`,
`move_parameter`, the source of `merge_parameter`, or the source a
`rename_parameter` with `on_collision: drop_source` closes) closes every
rule naming it. A `rename_list_member` step (with its value rewrite, the
default) also renames the member in every direction rule that maps it
through a parameter using the list, the class's own or an element
class's: the old mapping is closed and a new one written, so the rule
keeps matching the rewritten values; the plan names those rules on the
step's line. `colors: null`, `shape: null`, `size: null`, `badge: null`
and `direction: null` are refused, and so is a bare key with nothing after it
(YAML reads that as null too): removal is only the explicit form above. A
`direction` needs its `default`. Setting colours, shape, size, badge or
direction by hand on a file made from a template needs no `allow_on_template`.

#### Presentation and deletes

Locations, graph positions, colours and direction rules are presentation:
they close with the object they belong to and never block its delete.

| Rows | Close with | Block a delete without `cascade` |
|---|---|---|
| a location, a graph position | the entity | no |
| a class's display rows (colours, shape, size, badge, visibility, order) | the class | no |
| a class's direction rule | the class | no |
| a direction rule | the parameter it maps | **yes**; with `cascade` the class's whole rule closes |

Rows that do not block are not in a delete's `blockers` (or the
preview's); they are counted in the outcome's `closed_out.per_table` and
the preview's `cascade.per_table`, like metadata links. The same rule
holds for `delete_dependents`, and a purge closes the rows with a closed
object and keeps them with a spared one. A direction rule blocks the
delete of its parameter, whichever class the parameter belongs to (the
class's own, or an element class read through a dimension): dropping the
rule, or moving it to another parameter, in the same save lets the
delete through. Setting any of these on an object and deleting that
object (directly, through its class, or through an element of an N-D
entity) in one save is refused, whatever `cascade` says.

### Renaming objects and editing descriptions

Five structural changes rename an object or revise its description:
`RenameAlternative`, `RenameScenario`, `RenameClass`,
`RenameParameter` and `RenameEntity` (Python ops `rename_alternative`,
`rename_scenario`, `rename_class`, `rename_parameter`,
`rename_entity`). Each takes the object's `current` name, a `new_name`
and an optional `description`; `RenameParameter` and `RenameEntity` also
take the `class` the parameter or entity belongs to. Entities have rules
of their own as well: see [Renaming entities](#renaming-entities).

```python
db.commit_structural([
    {"op": "rename_class", "current": "node", "new_name": "bus"},
    {"op": "rename_parameter", "class": "bus", "current": "demand",
     "new_name": "load", "description": "Hourly load, MW"},
], user="alice")
```

A rename keeps the object's id and closes the current row with a
same-id successor (`version + 1`), so history is continuous: values,
entities, dimensions, defaults and type declarations refer to the id
and follow the rename with no rewrite, an N-D class that uses a renamed
class as a dimension shows the new name, and `<table>_asof(commit)`
shows the old name at earlier commits. Class names are unique in the
database; parameter names are unique within their class.

- **What counts as a rename.** Any difference from the stored spelling
  after NFC is a rename, case-only and Unicode-form-only changes
  included (`"High" -> "HIGH"`), reported with the effect `Renamed`.
  Renaming to a name that is already a *different* live object (by the
  case-insensitive name identity) is refused; renaming an object to its
  own case-restyled spelling never collides with itself. A caller that
  wants case-only renames treated as nothing to do checks the stored
  spelling itself and skips the call.
- **Descriptions.** `new_name` equal to the stored spelling with a
  `description` revises only the description; the effect is `Updated`.
  A missing `description` (`None`) keeps the stored one, and `""` clears
  it: a stored description is never the empty string, anywhere in the
  database (creates and templates follow the same rule). The same name
  with no description change, or `""` on an object with no description,
  is `NoOp`; a call of only no-ops makes no commit (`commit_id` 0).
  `CreateClass` and `CreateEntity` (Python `create_class`,
  `create_entity`) also take a `description`, applied only when the
  class or entity is created: a create of an existing one is a `NoOp`
  that keeps the stored description (when one call creates the same
  entity twice, the first description wins). `RenameEntity` revises an
  entity's description.
- **Several changes in one call** apply in order. Address an object by
  the name it has at that point of the call: after `node -> bus`, a
  later item, segment or delete uses `bus`. A reference by the old name
  is refused (it would otherwise create a new, empty object or delete
  nothing), unless an earlier item of the call created a new object
  under that name. A rename may not take a name that an earlier rename
  of the same call freed, so swapping two names (`a -> t`, `b -> a`,
  `t -> b`) is refused: rename both to temporary names in one commit
  and to their final names in the next. A chain (`a -> b`, then
  `b -> c`) is one rename. A rename and an object delete of the same
  object in one call are refused; do them in separate calls. When a
  client stages creates and renames together, it should send the renames
  first: a create of an existing name does nothing, so a create sent
  before the rename of that name lands on the object being renamed.
- **Template-stamped databases.** On a database that a template stamped
  (the `template_name` database property), renaming a class or parameter is
  refused by default with `TemplateStampedRename`
  (`DbError::TemplateStampedRename`, `nodal_db.TemplateStampedRename`,
  an `ApiError` subclass). nodal-db cannot tell which classes and
  parameters the template declares, so the refusal covers all of them.
  The error lists every refused item (`change_index`, `kind` — `class`
  or `parameter` —, `class` (the parameter's class),
  `current`, `new_name`) so a client can ask its user once; to go ahead,
  resend the allowed items with `allow_on_template: true`
  (`"allow_on_template": True` in Python). Case-only renames,
  description edits and objects created in the same call need no flag.
  After such a rename, applying a *changed* template that still declares
  the old name stops with a message naming the rename (rename it back,
  or have the template rename it with a `rename_class` /
  `rename_parameter` hint) instead of creating a second, empty object
  under the old name; re-applying the same template does nothing. (So a
  rename keeps the template's certified content hash, while a purge or
  object delete of vocabulary withdraws it: the same template still
  counts as applied after a rename, and re-applying it would otherwise
  only re-create the old name.) A
  changed template also writes its own descriptions back over edited
  ones. A history-free extract forgets the old names, after which a
  changed template creates the old name anew.
- **Template documents.** The template-owned parameter groups and audit
  rules (the `presentation` and `audit_rules` database properties) name
  classes and parameters; a rename updates them in the same commit, and so
  does an object delete or a purge that closes them (see [Purge](#purge)).
- **Outside the database.** Names that other programs store (Arrow import
  files, results templates, saved SQL such as
  `read_parameter('node', 'demand')`) are not updated: after a rename a
  read by the old name returns no rows, and a write by it creates a new
  object. Update those references together with the rename.

### Renaming entities

`RenameEntity` (Python op `rename_entity`) renames one entity of a class
and/or revises its description, with the rules above:

```python
db.commit_structural([
    {"op": "rename_entity", "class": "node", "current": "n1",
     "new_name": "bus", "description": "Main bus"},
], user="alice")
```

The entity keeps its id, so its values, activations, location, graph
position, metadata links and the N-D entities that use it as an element
(its member links, for a group) all follow the rename;
`entity_asof(commit)` shows the old name at earlier commits. In
addition:

- **Uniqueness.** Entity names are unique within their class, compared
  case-insensitively. When the class is a member of a class set, the new
  name must also be free in every other member class of the set: an
  element of a set-typed dimension is found by its name in all member
  classes, so a shared name would make it ambiguous. Both are refused.
  For the same reason, a name freed by a rename earlier in the call is
  taken neither in the entity's own class nor in another class of a set
  the class belongs to (rename in two commits).
- **The old name in the same call.** A segment, a value delete, an
  object delete (by name or by element tuple), an activation, a
  `CreateEntity` element or a metadata item that uses the
  old name is refused, naming the new one. Without this a 0-D segment
  label spelled with the old name would create a new, empty entity.
  `CreateEntity` of the old name creates a new entity (a new id); after
  that, the old name refers to the new entity.
- **Deletes and purges.** A renamed entity cannot be object-deleted in
  the same call (by either name, through its class, or through an element
  whose delete would cascade to it); deleting an N-D entity that uses a
  renamed element is allowed. A purge of the entity's class keeps the
  renamed entity (it is part of the call) and closes its values that the
  call does not write.
- **Many renames.** A long run of consecutive `RenameEntity` items (20 or
  more) is applied as one batch, so renaming thousands of entities in one
  call takes seconds rather than minutes. The result is the same as
  applying them one by one.
- **Templates.** Entity renames need no `allow_on_template` flag; see
  [N-D entities](#n-d-entities-elements-names-and-duplicates) for what a
  later template apply does with a renamed seed entity.
- **A Spine re-import.** Importing the same Spine database again after a
  rename does not follow it: a renamed 0-D entity is created again under
  its old name, and an N-D entity whose element was renamed fails to
  import ("already exists with elements [u1, bus], not [u1, n1]"). Rename
  in the source as well, or purge and re-import. A re-import does not
  update descriptions.

#### N-D entities: elements, names and duplicates

An N-D entity's identity is its element tuple; its name is a separate,
stored string.

- **Names do not follow elements.** `CreateEntity` without a `name`
  derives one from the element names joined with `__` (`u1__n1`), once,
  at create time. Renaming an element does not rename the N-D entities
  that use it: after `n1 -> bus`, `u1__n1` keeps its name and its
  elements are `(u1, bus)`.
- **Never parse an N-D entity's name** to find its elements: after a
  rename the parsed name is wrong, and if a new `n1` is created later it
  points at the wrong entity without any error. Read the elements from
  the `entity_byname` view (`class`, `entity`, `entity_id`,
  `dimension_count`, `element_names`, `element_classes`; empty lists for
  a 0-D entity).
- **One entity per element tuple.** Two live entities of one class may
  not hold the same element tuple. `CreateEntity`, `ensure_entity` and
  the Spine importer follow this table:

  | Create | Result |
  |---|---|
  | explicit name that exists, same elements | `NoOp` |
  | explicit name that exists, other elements | refused ("already exists with elements …") |
  | new explicit name, elements free | created |
  | new explicit name, elements held | refused: "elements [u1, bus] already exist as \"u1__n1\"; duplicate element tuples are not allowed" |
  | no name, elements held by an entity with the derived name | `NoOp` |
  | no name, elements held under another name | refused: "… already exist as \"link\"; address it by that name" |
  | no name, elements free, derived name taken by another tuple | refused: "the derived name \"u1__n1\" is taken by an entity with elements [u1, bus]; give an explicit name" |
  | no name, elements free, derived name free | created |

  Elements are resolved first, so an unknown element is reported before
  anything else. Deleting or purging an N-D entity and creating its
  tuple again in one call is refused, also under a new name (deletes and
  purges run after the structural changes, so the tuple is still held):
  to give an N-D entity a new name, use `RenameEntity`; to replace it,
  use two calls. Uniqueness is enforced by nodal-db's writer, not by an
  index; files written before the rule (or by direct SQL) may hold
  duplicates. The advisory `audit_entity_tuple_dup` view lists them
  (class, element names, the holders' ids and names). They are left as
  they are and every other operation on them works, but a new create of
  such a tuple is refused (listing all holders), and template export
  refuses until they are resolved.
- **Member links and rules.** A group's
  [member links](#groups-and-membership-classes) are N-D entities under
  these rules: create one without a name to get the derived name
  (`north__n1`), and read its group and members from `group_member` or
  `entity_byname`, never from the name. A create is also checked against
  the class's [relevance rules](#relevance-rules) at the end of the save.
- **Templates and renamed seeds.** A template apply does not recognize
  renames. It creates what the template declares where it can and skips
  what it cannot, with a note in the plan and apply report: a 0-D seed
  that was renamed away is created again, empty, under its declared
  name; an N-D seed whose name is taken by an entity over other elements,
  or whose elements an entity already holds under another name, is
  skipped, and so are the seeds that depend on a skipped seed (an N-D
  seed over it, a member link of a skipped group). An apply with skips is not stamped converged
  (`template_content_hash` is withheld), so every later apply of the same
  template reports the skips again until they are resolved (by renaming
  back, deleting the clashing entity, or a template that drops the seed).
  Template validation refuses two seeds of a class with the same
  elements. Migration `run:` programs see renamed seed entities under
  their current names.

### Purge

A purge closes out everything in a named scope in one commit: all values
of a class, every entity, every alternative but some, every class.
Spine Toolbox users may know this as "purge before writing". **Most work
does not need it**: a write replaces the values it names, an object
delete removes one object with its dependents, and an import into a new
file starts empty. Use a purge when a source is the whole truth for a
scope and anything it no longer states must go.

=== "Python"

    ```python
    db.preview_purge([{"scope": "values", "class": "node"}])
    db.purge([{"scope": "values", "class": "node"}], user="alice")

    # Purge and re-import in one commit: a true replace.
    db.commit(segments=[...], structural=[...],
                      purges=[{"scope": "entities"}], user="alice")
    ```

=== "CLI"

    ```bash
    nodal-db purge demo.duckdb --scope values --class node --preview
    nodal-db purge demo.duckdb --scope classes --except node --user alice
    ```

    `--allow-outside-scope` and `--allow-on-template` are the two opt-ins;
    `template apply --recreate-removed` re-creates removed vocabulary.

=== "Rust"

    `api::purge` and `api::preview_purge`, or the `purges` channel of
    `api::commit` (`ChangeSet { purges, .. }`) with
    `types::PurgeRequest` and `types::PurgeScope`.

**Scopes.** Each request names one scope and its filters:

| Scope | Closes |
|---|---|
| `values` (`class`, `parameter` (needs `class`), `alternative`) | values of every tier and their value metadata |
| `entities` (`class`) | entities with everything keyed on them: values, activations, locations, graph positions, units, metadata, annotations, and the N-D entities that use them as elements (member links included) |
| `activations` (`class`, `alternative`) | activation rows |
| `alternatives` (`except`) | every alternative but those listed, with their values, activations and scenario rankings |
| `scenarios` | every scenario and its ranking |
| `classes` (`except`) | every class but those listed, with their entities, parameters, dimensions, display modes, direction rules, class-set membership, annotations, relevance rules (theirs, and the sources that name them), and the classes that use them as a dimension |
| `parameters` (`class`) | parameter definitions with their types, defaults, values, units, value metadata, annotations and the direction rules that map their values |
| `value_lists` (`except`) | every list but those listed, with its members and annotations |

Filter and `except` names are looked up as written (case-insensitively,
in NFC) after the call's structural changes and value writes (so a class
a segment of the same call creates is known, with nothing to close yet);
an unknown or empty name is refused, and so is a name that a rename
earlier in the same call replaced. A filter or flag the scope does not
take is refused too (Python and the CLI), since ignoring it would widen
the purge. Purges run last in the call, under its commit; the report's
`purges` list has one outcome per request (`closed_out`, `objects`,
`spared`, `unbound`). A purge that closes nothing and a call that also
writes nothing make no commit.

**True replace.** A purge closes everything in its scope *except
exactly what the same call writes*, at each scope's own level: the value
keys it writes (unchanged ones included), the activations and scenario
rankings it sets, and the objects it names or creates.
Sparing goes upward: a spared value keeps its entity, parameter and
alternative; a spared entity keeps its class and its elements; a spared
parameter keeps its class and the value list it binds. A spared object
keeps only its own row and identity (an N-D entity's elements, a
parameter's types and defaults, a list's members); everything else under
it closes unless the call states it too. So `entities` plus a
re-import keeps the re-imported entities and closes their unstated
values and activations. A re-import cannot move an N-D
entity's element tuple to a new name: the old holder is still live when
the create runs, so the create is refused (see [N-D entities: elements, names and
duplicates](#n-d-entities-elements-names-and-duplicates)); use `RenameEntity`. Three limits:

- A spared entity keeps its attachments: its location, its parameter
  units, its metadata links and its annotations. A call cannot re-state
  all of them, so closing them would lose them for good. They close only
  with an entity the purge closes.
- A spared class, parameter or value list keeps its display modes,
  class-set membership and annotations: nothing in a call re-states
  them, and a template does not carry them.
- The replace stops at identity: a spared parameter definition keeps its
  old types, description and value-list binding, because a create of an
  existing definition changes nothing.

Rows the call itself writes are never closed, and closed values follow
their definition's retention (the parameter's `retain_content`, unless
the call's `retain_content` option overrides it: `False` keeps no
content, `True` keeps it, as for a value delete). Structural rows and parameter defaults are always
kept in history.

**Reach outside the scope.** A request whose cascade would close objects
that no request of the call has in scope is refused, with nothing
written, and the error lists them per kind and class. The refusal comes
only after the call's writes have run (and been rolled back), so preview
first. The objects it lists are N-D entities of
other classes that use a purged entity as an element (a group's or a
member's member links among them), classes that keep
a purged class as a dimension (also through a class set), and, for
`value_lists`, the parameters outside every scope that still bind a
purged list. Add those objects to the call's scopes, or set
`"allow_outside_scope": True` on the request. For a bound list the flag
removes the binding: the definition gets a new version without its list,
its values stay as they are, and as-of reads before the purge still show
the binding. Only the value-list audit stops checking it, and an audit
rule whose selector lost its list is dropped. A later re-import does not
re-bind the definition.

**Relevance rules.** The [relevance check](#relevance-rules) runs after
the purges: a purge that closes the support of an entity it does not
close is refused (`RelevanceViolation`), as an object delete is. Purge
the dependents too, or use the save-level `delete_dependents` option.

**Template-stamped databases.** On a database a template stamped, a
`classes`, `parameters` or `value_lists` request that would close
vocabulary that existed before the call is refused with
`TemplateStampedPurge` (`DbError::TemplateStampedPurge`,
`nodal_db.TemplateStampedPurge`, an `ApiError` subclass), listing every
such request; resend it with `"allow_on_template": True`. Data scopes
need no flag, also for entities the template seeded, and re-creating
seeds is the template's (or the import's) job. An object delete of a
declared class or parameter, and `drop_value_list`, need no
`allow_on_template` (they name what they remove); a purge does, since
its scope covers vocabulary it does not name.

A purge, object delete or `drop_value_list` that closes vocabulary
withdraws the template's certified content hash, so the next apply of
**the same template** no longer skips as a no-op, and neither the same
nor a changed template re-creates what was removed: the apply stops with
"class `X` was removed locally in commit N: re-create it with
`recreate_removed`, or drop it from the template". Apply with
`recreate_removed=True` (Python), `ApplyOptions::recreate_removed` (Rust)
or `template apply --recreate-removed` (CLI) to re-create the removed
items with new ids; the plan notes each, and `template_plan` /
`template plan` take the same option to preview it. This applies to
object deletes and `drop_value_list` of declared items too: an apply
never re-creates them silently. Removals made by the template's
own migration steps and `run:` programs never block. For a `run:`
program, "its commits" means every commit since the template's last
commit up to the program's progress commit, so a removal some other
writer made in that window (for example while an interrupted apply was
waiting to be resumed) counts as the template's and does not block. After a
history-free extract the removal history is gone, and a changed template
re-creates such items silently again.

**Template documents.** A purge or object delete that closes classes or
parameters removes their names from the template's parameter groups and
audit rules in the same commit: a closed parameter's group entry, a rule
whose class or selector is gone, and a closed parameter from a rule's
requirements (a rule left with none goes too). When no rule is left the
audit rules document is removed.

**History and size.** A purge closes rows; it never removes them. As-of
reads before the purge see everything, no erasure marker is written, and
the file does not shrink: it grows by the closed rows' new versions until
[compaction](features.md#compaction). A purge is one transaction that
holds the database's write lock throughout: purging about 105 million
long-tier cells took about ten minutes and peaked at 3.4 GB of memory,
within the 6.4 GB DuckDB limit of an 8 GB budget (scalars and arrays are
far cheaper). Preview a large purge first: when a request's scope holds
more than 50 million long-tier cells plus array elements
(`purge::PURGE_LARGE_CELLS`, half that measured point), the preview and
the purge add a `purge_large` warning (`WarningKind::PurgeLarge`, with
`cells` and `threshold`). The purge still runs. Purging and re-importing on
every run without unchanged-value skipping grows the history by the
whole scope each time. To discard data for good, use
[Erase an alternative](#erase-an-alternative); to start over without the
history, [extract a database without its history](#extract-a-database-without-its-history)
or import into a new file.

**Preview.** `preview_purge` reports, per request, the objects and rows
(per table) it would close, its reach outside the scope and whether it
closes template vocabulary. A row an earlier request of the call covers
counts in that earlier request only, as in the commit. It writes
nothing, so nothing is spared: its counts are upper bounds of a call
that also writes. It does not run the [relevance
check](#relevance-rules) either: `relevance_rules` names the ruled
classes whose support the request closes (a rule of a class that stays,
whose source class loses entities). For those, the save refuses the
purge if an entity loses its support, and with `delete_dependents` it
closes those entities too; the preview's counts leave them out.

### Metadata and provenance

nodal-db records where data comes from and under which terms, in three
kinds of records and two kinds of links:

- **Sources** (a publication, a dataset, a measurement campaign) with a
  short unique name and descriptive fields (title, path or URL,
  edition, publisher, issued and retrieved dates, citation,
  description).
- **Licenses**, with a unique name, an `spdx` flag for names that are
  SPDX identifiers, and an optional ODRL policy (JSON-LD, stored as
  given). A source lists the licenses it is published under.
- **Pairs**: free `name = value` annotations (keywords, contributors,
  notes). A pair lives once and anything can link to it.
- **Object links** hang a source, a license or a pair on the dataset, an
  entity, a class, a parameter, an alternative, a scenario, a run, a
  value list, a unit, or on a source or license itself (a source derived
  from another, a license's own contributors).
- **Value links** hang a source or a pair on one value. A value reaches
  licenses through its sources.

Every link may carry a **role** (`primary_source`, `author`, ...). Roles
are created on purpose (`PutRole` / `put_role`); a link naming an unknown
role is refused, so a typo never becomes a role. A fresh file has no
roles. The recommended names, with the term each stands for:

| Role | Meaning |
|---|---|
| `author`, `publisher`, `maintainer`, `contributor` | Frictionless / DataCite contributor roles |
| `primary_source` | prov:hadPrimarySource |
| `adjustment` | a source that adjusted the primary one |
| `derived_from`, `edition_of`, `part_of` | relations between sources (prov:wasDerivedFrom, ...) |
| `declared` | what the data owner declared |

One target under two roles is two links; "no role" is one more.

All of it goes through the metadata channel of a save (`metadata=` in
Python, `ChangeSet::metadata` in Rust), in the same atomic commit as the
values. Items are `"op"`-keyed dicts:

=== "Python"

    ```python
    db.commit(metadata=[
        {"op": "put_source", "source": "Example dataset 2024",
         "fields": {"title": "Example dataset 2024 (fictional)", "issued": "2024-10-16"}},
        {"op": "put_license", "license": "Example-Licence-1.0", "fields": {"title": "Example licence 1.0 (fictional)"}},
        {"op": "set_source_licenses", "source": "Example dataset 2024", "licenses": ["Example-Licence-1.0"]},
        {"op": "put_role", "role": "primary_source"},
        {"op": "link", "subject": {"dataset": True},
         "target": {"source": "Example dataset 2024"}, "role": "primary_source"},
        {"op": "link_value",
         "value": {"class": "node", "parameter": "demand",
                   "alternative": "Base", "entity": "north"},
         "target": {"source": "Example dataset 2024"}},
        {"op": "set_property", "key": "title", "value": "Nordic grid model"},
    ], user="alice")
    ```

=== "Rust"

    ```rust
    use nodal_db_core::api::{commit, ChangeSet};
    use nodal_db_core::types::{LinkSpec, MetadataChange as M, Ref, RoleSel, Target, ValueAddr};

    let set = ChangeSet {
        metadata: vec![
            M::PutSource { source: Ref::Name("Example dataset 2024".into()), rename: None,
                           fields: Default::default() },
            M::LinkValue {
                value: ValueAddr { class: "node".into(), parameter: "demand".into(),
                                   alternative: "Base".into(), entity: "north".into() },
                link: LinkSpec { target: Target::Source(Ref::Name("Example dataset 2024".into())),
                                 role: RoleSel::NoRole },
            },
        ],
        ..Default::default()
    };
    commit(db_path, set, "alice", "provenance", Default::default())?;
    ```

A `put_*` of an unknown name creates the record; of a known one it
revises it to exactly the given fields (same id, a new version; nothing
when equal). Names of sources, licenses, roles, pair keys and property
keys are identifiers (case-insensitive, NFC, no edge whitespace); pair
values, titles, paths, citations and policies are stored verbatim. A
pair whose key differs from an existing key only in case is stored under
the existing spelling (with a `name_folded` warning); `rename_pair_key`
re-spells or renames every pair of a key at once.

#### New value versions: keep, set or clear

Value links belong to a **version** of the value. When a save gives a
value that has links a new version, it must say what the new version
keeps; there is no default:

- **keep**: the new version keeps the old version's links;
- **clear**: the new version has none;
- **set**: the new version has exactly the listed links.

Say it once for the whole save, per `(class, parameter, alternative)`
target, or per value; the value wins over the target, the target over
the save:

=== "Python"

    ```python
    db.write_parameter("node", "demand", "Base", batch, user="alice",
                       value_metadata="keep")
    db.commit(segments=[...], user="alice", metadata=[
        {"op": "value_metadata", "scope": "save", "action": "clear"},
        {"op": "value_metadata",
         "scope": {"class": "node", "parameter": "demand", "alternative": "Base"},
         "action": {"set": [{"source": "Example dataset 2024"}]}},
    ])
    ```

=== "CLI"

    ```bash
    nodal-db import update.arrows --db demo.duckdb --value-metadata keep
    ```

A save that changes such a value without a statement is refused as a
whole (`ValueMetadataUnstated`, Python `nodal_db.ValueMetadataUnstated`,
with `count` and up to ten `sample` names) and writes nothing. Values
without links, new values, unchanged writes and deleted values need no
statement. A save- or target-level `set` also annotates the new values
of the save ("everything in this import is from one source"); a value-level
`set` or `clear` also edits the links of an unchanged value. Next to a
keep, `link_value` / `unlink_value` add or remove single links; next to
a value-level `set` they are refused (a set is the exact list).
Template migrations that only re-spell stored strings keep the links.
`value_metadata_link_asof(c)` and `value_metadata_asof_named(c)` show
each version's links.

#### Deleting metadata

`delete_source`, `delete_license` and `delete_pair` refuse while links
remain (`restricted`, with blockers, nothing closed), judged on the state
after the save: links the same save removes do not block, links a keep
reopens do. With `"cascade": True` the links close with the record. A
source's license list and its own links close with it; a license is
also restricted by the sources published under it. A role is deleted
only when nothing uses it (rename it instead). One save may name an
object in one revise, rename or delete item only; links may name an
object the same save creates, but no other item may revise, rename or
delete it (create it in its final form, or change it in a later save).

Links never block deleting the object they hang on: deleting an entity,
class, parameter, alternative or scenario closes its links (and the
links of its values) with it. Erasing an alternative removes its links
physically; sources, licenses and pairs stay, with their history.

#### Database properties

Single-valued facts about the database live in `database_property`, one
current value per key:

- **core** keys the core writes; a save cannot set them:
    - `schema_version` (see [Versions and compatibility](versions.md)),
      `db_identity` (the file's identity UUID) and `created_by` (the
      nodal-db build that created the file, e.g.
      `nodal-db-core 0.1.0 (git 1a2b3c4d5e6f)` for a release build,
      `(dev)` for a local one);
    - the template stamp (`template_name`, `template_version`,
      `template_content_hash`, `template_migration_step`,
      `template_applied_commit`);
    - `presentation` and `audit_rules`: JSON documents the core and the
      editor share (parameter groups; conditional requirements). Their
      shape is internal to nodal-db and may change in 0.x; each carries a
      `"version"` member (now `1`) that changes when the shape does;
    - every key that starts with `nodal:` (in any case), a namespace
      reserved for future core keys;
- **tool** keys `<tool>:<name>` a tool owns (e.g. `flextool:frozen`).
  Every key with a `:` after its first character is a tool key, except
  the reserved `nodal:` keys, so a CURIE-style key such as `dct:title`
  is owned by a tool named `dct`; use the plain documented keys below for
  the dataset's own facts. A tool uses its own name as the prefix (as
  FlexTool does with `flextool:`);
- **user** keys, everything else. Documented keys, with their crosswalk:

| Key | Meaning | DCAT / Dublin Core / Frictionless |
|---|---|---|
| `identifier` | persistent identifier (DOI) | dct:identifier / `id` |
| `base_iri` | IRI root of the dataset's terms; survives an extract | void:uriSpace |
| `title`, `description` | the dataset's title and description | dct:title, dct:description / `title`, `description` |
| `version` | the dataset's own version label | dcat:version / `version` |
| `created` | creation date | dct:created / `created` |
| `homepage` | landing page | dcat:landingPage / `homepage` |
| `language` | language tag | dct:language |
| `semantic_context` | JSON-LD context of the IRIs the dataset uses | |
| `conforms_to` | the profile the dataset claims | dct:conformsTo |

Set or clear one with `set_property` (`"value": None` clears); read them
with `db.database_property(key)`, `db.database_properties()`, or the
`database_properties` view. Keywords, themes and contributors, which
have several values, are pairs linked to the dataset.

**Reads.** `value_metadata_named`, `object_metadata_named`,
`dataset_metadata`, `source_licenses_named`, `value_licenses` ("every
value under license X") and `database_properties` name everything; the
`*_current` / `*_asof(c)` mirrors of the eight tables show the rows.

### Read with SQL

Reads use SQL views and table macros. Any DuckDB client of version 2.0
or newer works (see [DuckDB version](#duckdb-version)). Open
the file **read-only** and close the connection when done:

```python
import duckdb

con = duckdb.connect("demo.duckdb", read_only=True)
try:
    print(con.sql("""
        SELECT entity, alternative, tier, idx1_ts, v_float
        FROM read_parameter('node', 'demand')
        ORDER BY entity, alternative, idx1_ts"""))
finally:
    con.close()
```

```text
┌─────────┬─────────────┬─────────┬─────────────────────┬─────────┐
│ entity  │ alternative │  tier   │       idx1_ts       │ v_float │
├─────────┼─────────────┼─────────┼─────────────────────┼─────────┤
│ north   │ Base        │ array   │ 2030-01-01 00:00:00 │    10.0 │
│ north   │ Base        │ array   │ 2030-01-01 01:00:00 │    12.0 │
│ ...     │             │         │                     │         │
│ north   │ high_demand │ array   │ 2030-01-01 00:00:00 │    14.0 │
│ ...     │             │         │                     │         │
│ south   │ Base        │ array   │ 2030-01-01 03:00:00 │     5.2 │
└─────────┴─────────────┴─────────┴─────────────────────┴─────────┘
```

`read_parameter(class, parameter)` returns every current value of one
parameter, across all alternatives, in one long shape: `idx1`…`idx4`
columns per index kind (`_text`, `_ts`, `_num`, `_ordinal`, `_coord`)
and `v_*` columns per value kind (`v_float`, `v_int`, `v_bool`, `v_str`,
`v_datetime`, …), then the period ends `idx1_end_ts`…`idx4_end_ts`
(a period index is `[idxN_ts, idxN_end_ts)`). New columns may be
appended at the end in later versions: select columns by name.
[The read surface](dev/read_surface.md) documents every column. The index columns are numbered by position; the
declared dimension names are in `parameter_type_dimension_current`. If you
filter array values on your own DuckDB connection, see
[DuckDB 2.0: filtered reads of long arrays](#duckdb-version) first.

Do not create a macro named like a DuckDB built-in function (`lower`,
`max`, `nextval`, `range`, …) in the file's `main` schema. DuckDB would
use it instead of the built-in in every later query on the file,
including the name lookups and unique indexes nodal-db relies on, so
nodal-db refuses to open such a file (`ShadowedBuiltin`, naming the
macro and the `DROP MACRO` statement that removes it) until you drop
it. Anything written to the file while the macro existed may have left
duplicate names that the name indexes no longer catch, so compact the
file after the drop (`nodal-db maintain compact FILE`): compaction
rebuilds the indexes and fails loudly on such a duplicate. Put your own
macros under another name or in another schema (`CREATE SCHEMA my;
CREATE MACRO my.lower(x) AS …`).

Commonly used parts of the read surface:

| Query | Returns |
|---|---|
| `read_parameter(class, parameter)` | current values of one parameter, all alternatives |
| `read_parameter_scalar(class, parameter)` | scalar values only; faster for large scalar parameters |
| `read_parameter_dense(class, parameter)` | dense-array values as lists with axis ids, for bulk reads |
| `read_value(class, parameter, entity[, alternative])` | one value, in `read_parameter`'s shape; all alternatives if `alternative` is omitted |
| `read_values(class, parameter, entities[, alternatives])` | a few values (lists of names), in `read_parameter`'s shape |
| `value_rows_for(parameter_definition_id, entity_ids, alternative_ids)` | the same by ids, in `value_rows`' shape |
| `resolved_value_rows(scenario)` | the winning value per (entity, parameter) in a scenario; nothing for a cleared winner or an entity inactive in the scenario (`include_inactive := TRUE` keeps inactive entities) |
| `scenario_value_resolved` | the winner per (scenario, entity, parameter) by id, with `cleared`, for every entity (join `entity_activation_resolved` for activity) |
| `entity_activation_resolved` | every entity's activation per scenario, with its reason (`active_source`) |
| `entity_activation_in(scenario)` | the same for one scenario, by name (faster than filtering the view) |
| `parameter_default_rows` | the declared scalar defaults by name (never applied by nodal-db) |
| `scenario_value_conflict` | values that compete within a scenario, before resolution |
| `scenario_contents(scenario)` | the entities active in a scenario, with their class and why (`include_inactive := TRUE`: every entity, with activation) |
| `value_rows`, `value_cells` | all current values as long rows |
| `<table>_asof(commit)` | a table as of an earlier commit, e.g. `value_scalar_asof(3)` |
| `value_array_asof_for(commit, parameter_definition_id, entity_id, alternative_id)` | one array value as of an earlier commit (see [Read history](#read-history)) |
| `commit_log` | the commit log: id, timestamp, user, message |
| `audit_health`, `audit_*` | integrity, completeness and maintenance reports |
| `nodal_read_surface()` | the version of the views and macros the file carries (see [Old files](#old-files-refresh-the-read-surface)) |

Scenario resolution:

```sql
SELECT entity, parameter, alternative, rank, idx1_ts, v_float
FROM resolved_value_rows('stress')
WHERE parameter = 'demand'
ORDER BY entity, idx1_ts;
```

```text
┌─────────┬───────────┬─────────────┬───────┬─────────────────────┬─────────┐
│ entity  │ parameter │ alternative │ rank  │       idx1_ts       │ v_float │
├─────────┼───────────┼─────────────┼───────┼─────────────────────┼─────────┤
│ north   │ demand    │ high_demand │     2 │ 2030-01-01 00:00:00 │    14.0 │
│ ...     │           │             │       │                     │         │
│ south   │ demand    │ Base        │     1 │ 2030-01-01 00:00:00 │     5.0 │
│ ...     │           │             │       │                     │         │
└─────────┴───────────┴─────────────┴───────┴─────────────────────┴─────────┘
```

`north` takes its demand from `high_demand` (rank 2); `south` has no
value there and falls back to `Base`.

The Python package also offers reads that manage the connection for you:

```python
db = nodal_db.open("demo.duckdb")
batch = db.read_parameter("unit", "capacity", "Base")    # pyarrow.RecordBatch
table = db.query("SELECT * FROM audit_health").read_all()  # pyarrow.Table
# a few values (the read_values macro): one entity in every alternative,
# then two entities in one alternative
coal = db.read_values("unit", "capacity", ["coal_plant"])
pair = db.read_values("unit", "capacity", ["coal_plant", "gas_plant"], ["Base"])
# cleared values are rows with value_kind "cleared"; leave them out:
vals = db.read_values("unit", "capacity", ["coal_plant"], drop_cleared=True)
# the declared defaults (nodal-db never applies them)
defaults = db.parameter_defaults("unit")                  # pyarrow.RecordBatch
```

`db.read_parameter` and `db.read_values` take `drop_cleared=True`; the
read macros take `drop_cleared := TRUE`; Rust has `api::read_parameter_with`
and `api::read_values_with` with `ReadOptions { drop_cleared }`.

`db.read_values(class, parameter, entities, alternatives=None)` follows
the rules of [Reading one value or a few](#reading-one-value-or-a-few);
Rust code calls `api::read_values` the same way.

For interactive browsing, the DuckDB CLI works too, provided it is
version 2.0 or newer: `duckdb -readonly demo.duckdb`, or `duckdb -ui
demo.duckdb` for the browser UI.

#### Reading one value or a few

`read_parameter` reads a whole parameter: a filter written outside it
(`WHERE entity = 'north'`) is applied after every array of the parameter
has been read. To read one entity, or a few, use `read_value` or
`read_values`. They return the same columns and rows as the filtered
`read_parameter`, but read only the arrays they need, so a point read
costs milliseconds instead of a read of every array of the parameter:

```sql
-- one value
SELECT idx1_ts, v_float FROM read_value('node', 'demand', 'north', 'Base');
-- one entity in every alternative (the alternative argument omitted)
SELECT alternative, idx1_ts, v_float FROM read_value('node', 'demand', 'north');
-- a few entities in two alternatives
SELECT * FROM read_values('node', 'demand', ['north', 'south'], ['Base', 'high_demand']);
```

- Names match case-insensitively, like the class and parameter names.
  Omitting the alternatives (or passing `NULL`) means every current
  alternative; an empty list means none.
- Keep the reads small: up to **50 value hits** per call, where a hit is
  an array value that exists for one of the (entity, alternative)
  pairs, so 17 entities in 3 alternatives is already 51. Above that the
  read falls back to scanning every array of the table, which costs as
  much as `read_parameter`; for a whole parameter use `read_parameter`
  (or `read_parameter_dense` in engine code).
- `value_rows_for(parameter_definition_id, entity_ids, alternative_ids)`
  is the same read by ids, with the columns of `value_rows`.
- Row order is unspecified, as for `read_parameter`: add an `ORDER BY`.
- They are not affected by the DuckDB 2.0 error on filtered array reads
  (see [the warning under DuckDB version](#duckdb-version)), so a filtered
  read of one or a few series, such as one series in one time window,
  works on any connection, whatever its settings.

### Opening files from others

A database file carries its own SQL: the views and macros of its read
surface. Whoever made the file could have replaced them, so a file you
were sent runs its author's SQL whenever it is read. nodal-db therefore
opens every connection with DuckDB's file, network and extension access
turned off: no reads or writes of other files (`read_csv`, `read_text`,
`COPY … TO`, `glob`, `ATTACH`), no HTTP, no extension install or
autoload, no persistent secrets. The configuration is locked, so no SQL
on the connection can turn this back on. The database file itself, its
`.wal` and DuckDB's temporary spill files work as usual; compaction and
extract may also attach the one source file they copy.

This applies to `db.query` too, so your own SQL there cannot read or
write other files. Run the query in nodal-db and do the file I/O on
your own DuckDB connection or in pyarrow:

```python
table = db.query("SELECT * FROM read_parameter('node', 'demand')").read_all()
pyarrow.parquet.write_table(table, "demand.parquet")
```

For a file you trust, `trusted=True` opens that one query's connection
with DuckDB's full access:

```python
db.query("SELECT * FROM read_csv('targets.csv')", trusted=True)
```

!!! warning "`trusted=True` trusts the file, not only your query"
    The file's own views and macros run on the same connection, so with
    `trusted=True` they get full access too: they can read any file you
    can read and make network requests. Use it only for files you made
    or trust. Rust code passes `conn::Access::Trusted` to
    `conn::with_read_retrying_as` for the same effect.

Your own DuckDB connection to a file someone sent you is not locked
down: open it with `config={"enable_external_access": False,
"autoload_known_extensions": False, "autoinstall_known_extensions":
False}` (Python) when you only read it.

The CLI also caps DuckDB's memory and threads for every database a
command opens, so a huge or crafted file cannot take the whole machine:
by default at most 50% of RAM (DuckDB's own default is 80%) and at most
8 threads. Set them with the global options `--memory-limit SIZE` (`4GiB`,
`25%`) and `--threads N`, e.g. `nodal-db --memory-limit 8GiB maintain
compact big.duckdb`. Under SLURM (`SLURM_MEM_PER_NODE`,
`SLURM_CPUS_ON_NODE` set) DuckDB sizes itself from the allocation
instead. DuckDB spills large sorts and joins to disk, so a lower limit
makes a large operation slower, not impossible.

Other inputs are bounded too: the importer refuses an Arrow-IPC file
larger than 16 GiB or one whose compressed buffers claim more than
2 GiB each, or 16 GiB in total, once decompressed, one whose dictionary
columns and dense rows would decode to more than 16 GiB, and entity
names or labels longer than 64 KiB (all E6). These limits are the
importer's own, separate from `--memory-limit`. A template
larger than 16 MiB or with flow collections (`[…]`, `{…}`) nested more
than 64 deep is refused before it is parsed.

### Read history

After the coal plant's capacity is updated from 400 to 450 in commit 5,
the old version is still there, closed out. `value_timeline` lists every
version of every value, in every tier:

```sql
SELECT entity_id, tier, version, valid_from_commit, valid_to_commit
FROM value_timeline WHERE tier = 'scalar' ORDER BY entity_id, version;
```

```text
┌───────────┬─────────┬─────────┬───────────────────┬─────────────────┐
│ entity_id │  tier   │ version │ valid_from_commit │ valid_to_commit │
├───────────┼─────────┼─────────┼───────────────────┼─────────────────┤
│         3 │ scalar  │       1 │                 2 │               5 │
│         3 │ scalar  │       2 │                 5 │            NULL │
│         4 │ scalar  │       1 │                 2 │            NULL │
└───────────┴─────────┴─────────┴───────────────────┴─────────────────┘
```

and an as-of read returns the content at an earlier commit:

```sql
SELECT entity_id, v_float FROM value_scalar_asof(3);   -- 400.0 and 250.0
SELECT * FROM read_parameter('unit', 'capacity');      -- the current state: 450.0 and 250.0
```

For one array value, `value_array_asof_for(commit, parameter_definition_id,
entity_id, alternative_id)` returns the rows of `value_array_asof(commit)`
for that key. It fetches a value that has not changed since `commit` by
index, in milliseconds; a value that changed after `commit` still scans
the stored history of every array, as `value_array_asof` does.

### Erase an alternative

Erasure physically removes all data of one alternative and leaves an
erasure marker, listed by the `audit_erasure` view (see
[Features](features.md#erasure-with-markers)). It
is intended for output databases, such as replacing the results of a
superseded run. Preview first:

=== "CLI"

    ```bash
    nodal-db erase-alternative demo.duckdb high_demand --preview
    nodal-db erase-alternative demo.duckdb high_demand --note "superseded" --user alice
    ```

    ```text
    would erase alternative 'high_demand' (id 2, identity current — will be closed):
      value_array                       1 rows
      scenario_alternative              1 rows
      total 2 rows, ~64 payload bytes (advisory)
      note: scenario 'stress' (id 1) loses a rank row
    ```

    `--expect-present NAME` makes the erase refuse unless the named
    replacement alternative exists.

=== "Python"

    ```python
    db.preview_erase_alternative("high_demand")
    db.erase_alternative("high_demand", user="alice", note="superseded")
    ```

=== "Rust"

    `erasure::preview_erase_alternative` and `erasure::erase_alternative`
    (or `erasure::erase_alternative_and_compact`).

After the erase, as-of reads at earlier commits fail:

```text
duckdb.InvalidInputException: Invalid Input Error: as-of 3 is unreliable:
content erased at a later commit — see erasure_marker / audit_erasure
```

`SELECT * FROM audit_erasure` shows what was erased, by whom and when.
The file shrinks only after compaction.

### Extract a database without its history

A [history-free extract](features.md#history-free-extract) writes a new
file with the current content of a database and none of its superseded
versions. The source file is only read.

=== "CLI"

    ```bash
    nodal-db extract demo.duckdb demo-slim.duckdb --note "for sharing"
    nodal-db extract demo.duckdb demo-at-3.duckdb --as-of 3
    ```

    On a tiny database the extract does not shrink and can even come out
    a little larger: a fixed per-file overhead dominates. The size gain
    grows with the amount of superseded history.

    ```text
    extracted the current state (commit 4) of demo.duckdb into demo-slim.duckdb
      source identity   ad485e98-1793-4189-b965-06d2f02f3c10
      extract identity  e4a3d2be-3de7-4675-b234-6046029c2829
      horizon commit 4, extract commit 5, horizon marker 1
      size 14.0 MiB -> 15.3 MiB; 5 rows left out, 0 unreferenced axes dropped
    note: the extract has a NEW database identity; as-of reads before commit 5 fail in it (the source keeps the full history)
    ```

=== "Python"

    ```python
    report = db.extract("demo-slim.duckdb", user="alice", note="for sharing")
    slim = nodal_db.open("demo-slim.duckdb")
    ```

    `as_of=3` extracts the state right after commit 3. The returned
    dict has the identities, the horizon and extract commits, the rows
    left out per table and the file sizes.

=== "Rust"

    `extract::extract(src, dest, &ExtractOpts { as_of, user, note })`,
    returning an `ExtractReport`.

To compact a database in place instead (keeping all history), use
`nodal-db maintain compact demo.duckdb` or `db.compact()`.

`--if-needed` (Python: `db.compact(if_needed=True)`) compacts only when
it is due: when the file has grown to three times its size after the
last compaction (`--growth`), or when 60 commits have landed since then
(`--max-commits`; the default grows with the file size above about
180 MiB, to 100 from about 560 MiB; `0` in the CLI or `None` in Python disables it). The commit count matters
even when the file does not grow: every commit makes each later open of
the file slightly slower until the next compaction. The size and commit
of the last compaction are kept in a `demo.duckdb.compaction-baseline`
file next to the database; keep it with the database or delete it, never
edit it.

```text
$ nodal-db maintain compact demo.duckdb --if-needed
demo.duckdb: no compaction needed (14.0 MiB; below the growth and commit thresholds)
```

A compaction usually makes the file smaller, but it does not have to: a
file that was compacted recently and has had few commits since is already
densely packed. With `--if-needed`, if the rebuilt file is not smaller,
nodal-db keeps the original file, prints a warning, and still records the
size and commit, so it does not try again until the next threshold. The
Python report then has `kept_original: True` and the rebuilt size in
`bytes_rebuilt`. A compaction due to the commit count is the exception:
it keeps the original only when the rebuilt file is larger, because it
pays off through faster opens even when the file stays the same size.
A plain `nodal-db maintain compact` (or `db.compact()`) always replaces
the file, because you asked for it, and prints a warning
when the result is not smaller. That is rare; the warning is there so
that you notice it.

On a very large database with a long history, a compaction takes minutes
(about six minutes for a 1.4 GB file with 228 million long-table rows).
It holds the database lock for that time, so run it when nobody needs to
write.

!!! note "Identity after swapping files"
    An extract is a new database with its own identity. If you replace
    your working file with its extract (extract, check the result, then
    move the extract to the old path), the database at that path now has
    a different identity than before. Anything that refers to the old
    identity, such as an output database that records which input
    database it was produced from, refers to the old file. Keep that
    file as the archive: the extract's horizon marker
    (`SELECT continuation_db FROM audit_erasure WHERE kind = 'horizon'`)
    names it, and its full history stays readable there.

### Import a Spine database

The `nodal_spine_import` package in `python/` imports a Spine Toolbox
database into a new nodal-db file. In 0.1.0 it is not published as a
package: run it from a checkout of this repository. It needs
`spinedb_api`, `pyarrow` and the `nodal_db` package installed, and the checkout's
`python/` directory on the Python path (for example
`PYTHONPATH=python python my_import.py`):

**Compatibility note.** nodal-db renders time-pattern positions with `;`
for AND within a clause and `,` for OR between clauses (for example
`M1-4;WD1-5,M9-10`). This matches the time-pattern notation used by Spine
Toolbox databases. (Time-pattern values are not imported yet; the
importer reports them.)

```python
from nodal_spine_import import SpineImporter, Profile

class MyProfile(Profile):
    template_name = "my_model"

report = SpineImporter("model.sqlite", "model.duckdb", MyProfile(),
                       user="alice", version="7").run()
print(report.summary())
```

```text
import model.sqlite -> model.duckdb [my_model @ 7]
counts: activation_rows=1, alternatives=2, classes=3, entities=4, ...
drift rows: 0
residue items: 0
```

`version` is the source schema version to record; a profile can instead
read it from the source by overriding `version_of`. The report lists
everything that could not be imported. The descriptions of classes,
parameters, alternatives, scenarios and entities are imported with
them.

**Metadata.** Spine's `metadata` entries become pairs (see
[Metadata and provenance](#metadata-and-provenance)), in one final
commit: an entry's key spelled two ways (`Source`, `source`) is one key
in its first spelling (the merge is residue), entity metadata becomes
entity links, value metadata becomes value links of the imported
version (a link of a value that was not imported is residue), and
entries nothing links to are linked to the dataset. Spine `source` and
`license` entries stay pairs. A profile can route a tool's own marker
entries to tool database properties by overriding `tool_property(name)`
(return `"<tool>:<name>"`, or `None` for an ordinary entry).

**Null values.** In a Spine database a null value in an alternative wins
its scenario rank like any value, so it masks the values of the
lower-ranked alternatives: the scenario has no value there. The importer
imports such a null as a [cleared value](features.md#cleared-values-no-value-here),
which does the same in nodal-db, and counts them as `values_cleared`. A
map whose entries are all null masks the lower alternatives in the same
way and is imported as a cleared value too. A single null entry inside a
map is no value at that index: nodal-db stores no null cells (see
[Absent, null, NaN and zero](features.md#absent-null-nan-and-zero)), so
the entry is left out and the report counts it ("N null map entries left
out"). A tool that lists a map's indexes as a set may notice the
difference; the values it reads are the same.

**Entity groups.** Spine's `entity_group` rows of a 0-D class X become
[group members](#groups-and-membership-classes): the class X gets the role
`group`, and a new class `X__X` (dimensions `[X, X]`, role `membership`,
description "Spine entity_group of X") gets one entity (group, member)
per row, under the derived name (`g__m`), in the structural commit. Spine
names may contain `__`, so two links can derive one name: (a, b__c) and
(a__b, c) both derive `a__b__c`. Links are named in (group, member)
order; a link whose derived name another link takes gets the first free
`<derived>_2`, `_3`, …, and the report lists it under "renamed links"
(the link is imported, not residue). Spine
has no group flag, so every entity of X counts as a group. The links have
no activation rows: a link is on by its class default and off when its
group or member is off, which is what a Spine reader sees once the
scenario filter drops an inactive entity. The report counts them as
`membership_links`. The rows of a class are not imported, and the report
says so, when X has dimensions ("entity_group rows of X not imported: X
has N dimensions; a group class must be 0-D") or when the source already
has a class named `X__X` ("entity_group rows of X not imported: class
name X__X is taken"); the importer invents no other class name.

**The import creates a new file, all or nothing.** The importer builds
the database in a temporary directory next to the target and moves it
to the target path only when every write has succeeded. If the import
fails, nothing is left at the target path and the temporary files are
removed. If the target path already exists, the import refuses to
start and leaves the existing file as it is.

**Duplicate keys.** Spine stores a map as two parallel lists, so a map
can repeat a key, for example `{"a": 1, "b": 2, "a": 3}`. A nodal-db
value holds one value per index, so the importer keeps the **last**
entry for a repeated key and imports the rest of the value normally.
This is the entry a Python `dict` built from the map keeps. As in a
`dict`, the key keeps the place where it first appears, which sets the
label order: `{"b": 1, "a": 2, "b": 3}` imports as `b = 3`, `a = 2`,
with `b` ordered before `a`. The same rule applies at every level of a
nested map. A repeated key in an
outer map keeps the last entry's whole sub-map; the earlier sub-maps
are not merged into it. A time stamp repeated in a time series is
treated the same way.

Each repeated key is a problem in the source data, so the importer
reports it as a warning: in `report.duplicate_keys`, in
`report.summary()`, and through Python's `logging` (logger
`nodal_spine_import`). The warning names the class, entity, parameter
and alternative, the path of keys down to the map level, every
conflicting entry with its position in that map, and which entry was
kept:

```text
duplicate keys: 1 (last entry kept)
  duplicate key: class 'hub', entity 'h1', parameter 'settings', alternative 'Base': key 'a' appears 2 times at the top level of the value (entry 0: 1.0; entry 2: 3.0); kept the last, entry 2. A map holds one value per key: fix the source so the key appears once.
```

The last entry is a choice, not necessarily what the author of the
source meant. Fix the source so that each key appears once, then
import again.

**Names with leading or trailing whitespace.** A nodal-db name must be
non-empty, have no leading or trailing whitespace, and contain no
control characters. Spine allows names such as `"coal "`, so the
importer removes the leading and trailing whitespace from the name of
every class, parameter, entity, alternative, scenario and value list,
and imports it under the trimmed name. Every reference uses the trimmed
name too: the dimensions of a class, the elements of an entity, the
alternatives of a scenario, activation rows, parameter values, and a
parameter's value list.

Only names are trimmed. Map keys (index labels), string values and value
list members are data and are imported as they are, except that nodal-db
stores names and map keys in Unicode NFC (see
[Names, labels and Unicode](#names-labels-and-unicode)). The importer does
not convert anything itself; the core does, and the import report counts
what it converted (`normalized identifiers` in `report.summary()`). Two
names of one kind that differ only in Unicode normalization (or in it
and case) stop the import, like a case collision. Two keys of one map
that differ only in this way are one label to nodal-db, so they are a
duplicate key: the last entry is kept and the warning in
`report.duplicate_keys` says the spellings differ only in Unicode
normalization.

Each trimmed name is reported as a warning, in the same places as a
duplicate key: in `report.trimmed_names`, in `report.summary()`, and
through the `nodal_spine_import` logger. The warning names the kind of
name, its class (for a parameter or an entity), the name as written in
the source, and the name it was imported as:

```text
trimmed names: 1 (imported without leading/trailing whitespace)
  trimmed name: entity 'g1 ' in class 'gadget' has leading or trailing whitespace; imported as 'g1'. Names in nodal-db are trimmed: fix the source name to stop this warning.
```

Trimming does not fix every name. The import stops with an error, and
leaves no database behind, when:

- trimming would give two names of the same kind the same name, for
  example the entities `"g1"` and `"g1 "` in one class, or the
  alternatives `"high"` and `" HIGH"` (names are compared without
  regard to case). The error lists the colliding names as written in
  the source;
- a name is empty once trimmed, for example `"  "`;
- a name contains a control character, such as a tab or a line break,
  anywhere but at its start or end.

## For integrators

Tools that read or write nodal-db databases must respect a few
boundaries. The full contract is in
[Building against nodal-db](dev/building_against_nodal-db.md); the
reasoning is in [Architecture](dev/architecture.md).

### Writing: two entry points

All writes go through the Rust core, reached in one of two ways:

1. **The core API**, directly from Rust (`nodal-db-core`) or through the
   Python package, which contains no logic of its own.
2. **`nodal-db import`** with an Arrow-IPC bulk file, from any language.

Do not write to the base tables with SQL, and do not reimplement the
canonical encoding, tier decision or history protocol in a client. These
are deterministic functions that must give identical results for every
writer. The conformance vectors in `conformance/` define them; any
implementation that touches canonical data must reproduce them exactly.

### Reading

**To read a model in Python or Rust, start with
[Read a model](read_a_model.md)**: its functions give the classes, entities,
scenarios and values as tables, without SQL. Use SQL for everything else.

Which versions a file and a build carry, and what a new release means
for existing files, is on [Versions and compatibility](versions.md).

Read through the views and table macros (`schema/070_*.sql` to
`schema/130_*.sql`), not the base tables. The base-table layout is not a
stable interface; the read surface is. [The read surface](dev/read_surface.md)
is its contract: what is public, which read to use, the column
conventions and a reference of every column. The [schema page](schema.md)
shows the tables for reference.

### Several reads of one state: a reader

Every read method opens the file, reads and closes it, so another program
may write between two of them. To read a whole model in one state, open a
reader:

=== "Python"

    ```python
    import polars as pl

    with db.reader(wait=20) as r:
        classes = pl.DataFrame(r.query("SELECT * FROM entity_class_current"))
        units = pl.DataFrame(
            r.query("SELECT * FROM entity_details WHERE class = ?", ["unit"])
        )
        head = r.head_commit   # for expect_commit= of a later write
    ```

=== "Rust"

    ```rust
    let reader = Reader::open(db_path, ReaderOptions::default())?;
    let units = reader.query(
        "SELECT * FROM entity_details WHERE class = ?",
        &[QueryValue::Text("unit".into())],
    )?;
    ```

- **Nobody can write the file while the reader is open**, in this program or
  another, so close it before long work of your own: read, leave the block,
  then compute. The time limit (600 s, `time_limit=`) releases the file of a
  reader that was forgotten; its later calls raise `TimeLimit`.
- **Your own program is refused too.** Every other nodal-db call on the
  file, a read or a second reader included, raises `Busy` with `holder ==
  "this_program"`. Write after the block.
- A file with an older read surface is read through the views of the
  installed nodal-db, so it needs no refresh (the first query then takes a
  few tenths of a second more). The
  [rules of the read surface](dev/read_surface.md) hold for `query`.
- Ctrl+C stops a running query. From another thread, `r.interrupt()` does;
  both are final for the reader.

!!! warning "Do not open the file in any other way meanwhile"
    While a reader is open, do not open its file in the same program in any
    other way: not with the `duckdb` module, not to copy it, to hash it or to
    look at its first bytes. On Linux, closing the file there ends the
    program's lock on it, and another program could then write under the
    reader. Each call of the reader looks at the size and the times of the
    file and raises `FileChanged` if its content may be another than at the
    opening. `touch`, `chmod` and `chown` count as a change, as a write or a
    copy over the file can look the same; a new or removed hard link (a backup)
    does not. One change is not noticed: another version of the file with the
    same size, time of modification, permissions and owner, written into it
    while such a link is made or removed, both between two calls.
    On Windows the lock cannot be lost in this way; other programs can read
    the file meanwhile, but not write it.

### Old files: refresh the read surface

The views and macros live inside each database file, as the nodal-db
that created the file wrote them. A newer nodal-db brings its own:

- **The next write upgrades the file** (about 0.2 s, once): nodal-db
  replaces the file's views and macros with its own before the write.
  Data and history are not touched and no commit is recorded. Your own
  views are kept. A table of yours that uses a name of nodal-db's views
  blocks the upgrade; the write still goes through and its report says
  so (`read_surface_warning`).
- **Reading without writing works**, but warns once per file and is a
  little slower: nodal-db reads the file through temporary copies of its
  own views where it needs them.
- **Upgrade a file you only read** with the command, or from Python:

```sh
nodal-db maintain refresh-views demo.duckdb --check   # report only; exit 0 current, 3 stale, 4 newer
nodal-db maintain refresh-views demo.duckdb
```

```python
db.read_surface_status()["status"]   # "current", "older", "missing", "newer", ...
db.refresh_read_surface()             # no-op when current
```

On your own DuckDB connection, `SELECT * FROM nodal_read_surface()`
shows the file's version (`contract_major`, `revision`, `ddl_hash`); an
error means the file predates versioning and should be refreshed. A
file written by a *newer* nodal-db is never downgraded by an older one,
except by compaction, which says so in its warning. Names of nodal-db's
views and macros are reserved: give your own objects other names.

!!! warning "Do not call table macros through an attached database"
    When one connection reads two nodal-db files (`ATTACH 'other.duckdb'
    AS other`), views work as expected: `other.value_scalar_current`
    reads `other.duckdb`. Table macros do not. DuckDB resolves the
    tables inside a macro in the connection's *default* database, so
    `other.value_scalar_asof(5)` or `other.read_parameter('unit',
    'capacity')` silently returns rows from the default database, with
    no error. To use a macro of another file, make it the default first
    (`USE other`, then switch back), or open the file on its own
    connection. Do not store a view that calls another database's macro.

### CLI exit codes

Scripts can tell the outcomes of a `nodal-db` command apart by its exit
code:

| Code | Meaning |
|---|---|
| 0 | success (also `--help` and `--version`) |
| 1 | an error: a missing or refused file, a refused write, a bad value the command checks itself. The message says what |
| 2 | a usage error: an unknown option, a missing argument or a value the argument parser rejects. Nothing was run |
| 75 | busy, retryable: the database is locked by another process, or a write conflict outlasted the retry budget (any command; for `import` this is error class E9). Nothing was written; run the command again later |

`nodal-db maintain refresh-views DB --check` reports instead of failing:

| Code | Meaning |
|---|---|
| 0 | the file's read surface is up to date |
| 3 | stale: older than this nodal-db's, missing (the file predates versioning), or the same version with other DDL (drift). `refresh-views` without `--check` refreshes it |
| 4 | newer than this nodal-db's: this build cannot refresh it; use a newer nodal-db |

An error during `--check` (for example a missing file) exits 1, and busy
exits 75, as for every command.

### Connection discipline

!!! warning "Hold connections per operation, never long-lived"
    DuckDB's file lock applies to readers too: while any process holds a
    connection to the file, even a read-only one, a writer cannot open it
    to commit. A notebook or GUI that keeps a connection open blocks
    every write until it closes.

    Open, query, close. Do not keep a connection open between queries.
    The Python `nodal_db.Database` handle follows this rule internally;
    it stores only the path. A [reader](#several-reads-of-one-state-a-reader)
    is one operation: it holds the file for the reads of one state, and its
    time limit ends it.

To detect new commits, poll the newest commit id with a short read:

```sql
SELECT max(id) FROM commit_log;
```

To write only if nobody else has committed since you read, pass the
commit id you read as `expect_commit`. The core checks it inside the
write transaction, so no other commit can slip in between the check and
the write. If the database has moved on, nothing is written and the call
fails with `Stale`:

=== "Python"

    ```python
    head = db.head_commit()
    # ... read, compute ...
    try:
        db.write_parameter("unit", "capacity", "Base", batch, user="alice",
                           expect_commit=head)
    except nodal_db.Stale as e:
        print(f"someone committed: expected {e.expected}, found {e.found}")
    ```

    `write_parameter`, `commit`, `commit_structural`, `delete_values`,
    `purge` and `template_apply` take `expect_commit`. `Stale` is a subclass of
    `ApiError`.

=== "Rust"

    ```rust
    let head = api::head_commit(db_path)?;
    let opts = WriteOptions { expect_commit: Some(head), ..Default::default() };
    let set = api::ChangeSet { segments, ..Default::default() };
    match api::commit(db_path, set, "alice", "", opts) {
        Err(DbError::Stale { expected, found }) => { /* reload, re-apply */ }
        other => { other?; }
    }
    ```

    Every `api` write entry point honors `WriteOptions::expect_commit`.
    `history::write_value` ignores it; inside a raw
    `conn::with_write_txn_retrying_opts`, pass `TxnOptions`.

The check is an exact match: a head *below* the expected id (the file was
replaced or restored from a backup) is also `Stale`. Compaction keeps
commit ids, so it never makes a write stale.

Expect contention. A writer that cannot get the lock fails with a
defined error (`DbError::Busy` in Rust, `nodal_db.Busy` in Python) after
a bounded retry; a reader may briefly fail to open while a commit is in
progress and should retry.

A database file made by another nodal-db schema version is reported as
`SchemaMismatch` (`DbError::SchemaMismatch { found, expected, .. }` in
Rust, `nodal_db.SchemaMismatch` with `found` and `expected` attributes
in Python, a subclass of `ApiError`): every write (of any kind) and
compaction, extract and erase refuse such a file up front, before
writing anything; reads are not checked. `found` is
the file's `schema_version`, `expected` this build's. It is never
retried. Re-create the database with this build (init, then import), or
use a nodal-db build that matches the file.

Compaction first folds a leftover `<db>.wal` (left by a writer that
crashed after committing) into the file. When DuckDB cannot replay or
remove that WAL (another file's WAL, an old one of this file, an
unreadable one, or the file cannot be opened read-write), compaction
refuses with `UnreplayableWal` (`DbError::UnreplayableWal { wal, cause }`
in Rust, `nodal_db.UnreplayableWal` with `wal` and `cause` attributes in
Python). Nothing is changed and the WAL is not deleted. Inspect it, move
it aside, then compact again.

### DuckDB version

!!! warning "Readers need DuckDB 2.0 or newer"
    Database files are written by the DuckDB engine bundled in the core,
    currently 2.0.0, in DuckDB's native 2.0 storage format, and the schema
    is verified on the 2.0 line. A 1.x DuckDB, such as an outdated
    standalone CLI or an older `duckdb` Python package, refuses to open
    the file with a storage-version error. The DuckDB 2.0 Python client
    needs Python 3.11 or later. Check with
    `duckdb --version` or `python -c "import duckdb; print(duckdb.__version__)"`.

!!! warning "DuckDB 2.0: filtered reads of long arrays can fail"
    On DuckDB 2.0.x, a query that filters `value_rows`, `value_cells`
    or `resolved_value_rows` (which reads `value_rows`) on array values,
    such as a time window
    (`WHERE idx1_ts BETWEEN …`) or a threshold (`WHERE v_float > …`),
    can fail with `INTERNAL Error: dict-surviving cache: …` on a
    database with several hundred long arrays (for example 8760 hourly
    values each). This is a DuckDB bug, not damaged data. The error also
    invalidates the database in your process: close every connection to
    the file, then connect again (a new connection opened while an old one
    is still open fails with "database has been invalidated").

    The core and the Python package (`db.query`, `db.read_parameter`)
    avoid it already. On your own DuckDB connection, turn off the
    setting that triggers it, either when you open the file or with
    `SET`:

    ```python
    con = duckdb.connect("demo.duckdb", read_only=True,
                         config={"debug_enable_caching_operators": "false"})
    ```

    ```sql
    SET debug_enable_caching_operators = false;
    ```

    If the file is already open in the same process, `config=` fails
    with a "different configuration" error: use `SET` on that connection
    instead. For the DuckDB CLI, run the `SET` statement first. Unfiltered reads,
    aggregates over a whole parameter and `read_parameter_dense` are
    not affected. Neither are `read_parameter`, `read_value` and
    `read_values`: filter those and no setting is needed; for one or a
    few series (one series in one time window) `read_value` and
    `read_values` are also much faster (see
    [Reading one value or a few](#reading-one-value-or-a-few)).

### Arrow versions

The core and the Python package are built against one pinned Arrow
version. Rust code should use the Arrow types re-exported from
`nodal_db_core::duckdb::arrow`. Python code can pass any object that
implements the Arrow PyCapsule interface (polars, pyarrow and others).
`pyarrow` 16 or later is needed only by the methods that return its objects
(`query`, `read_parameter`, `read_values`, `parameter_defaults`) and comes
with `pip install 'nodal-db[pyarrow]'`.
