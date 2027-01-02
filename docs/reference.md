# Reference

This page lists the public surface in one place: the Python methods, the
exceptions, the CLI commands, the change items a save can carry and the
fields of the reports that come back. [Using nodal-db](usage.md) explains
how to use them; the Python docstrings (`help(nodal_db.Database.commit)`)
and the Rust API docs give every detail.

## Python package

`import nodal_db`. A `Database` handle stores only the path; every method
opens a connection, does its work and closes it again.

### Module functions and constants

| Name | What it does |
|---|---|
| `nodal_db.init(path, *, default_alternative=None)` | Create a new database file with the embedded schema. Refuses a path that exists. Returns a `Database`. |
| `nodal_db.open(path)` | A `Database` handle for an existing file (checks that the file exists). |
| `nodal_db.normalize_identifier(s)` | `s` in NFC, as nodal-db stores names and labels. |
| `nodal_db.fold_name(s)` | The name fold nodal-db compares names with (DuckDB's `lower()`). |
| `nodal_db.UNICODE_VERSION` | The Unicode version of the normalization tables, `"16.0.0"`. |
| `nodal_db.__version__` | The package version. |
| `nodal_db.__build_commit__` | The git commit id a stamped build was made from (`just skin`, release builds); `None` for an unstamped dev build. |

### Writing

Every write takes `user` (required, non-empty) and most take `message`.
Writes that take `expect_commit` commit only when the head commit is
exactly that id, else they raise `Stale` with nothing written.

| Method | What it does |
|---|---|
| `commit(*, segments, structural, deletes, object_deletes, purges, metadata, user, message, retain_content, expect_commit, covered_writes, value_metadata, clears, delete_dependents)` | The one save: every channel in one atomic commit. All channels are optional; at least one must be non-empty. |
| `write_parameter(class_name, parameter, alternative, batch, *, user, message, domains, retain_content, expect_commit, value_metadata)` | Write one parameter's values for one alternative. |
| `commit_structural(changes, *, user, message, expect_commit)` | Structural changes only. |
| `delete_values(keys, *, user, message, expect_commit)` | Delete values by `(class, parameter, alternative, entity)` tuples. |
| `clear_values(keys, *, user, message, retain_content, expect_commit)` | Clear values by `(class, parameter, alternative, entity)` tuples: each gets a cleared value ("no value here"). |
| `purge(requests, *, user, message, retain_content, expect_commit, delete_dependents)` | Purges only. |
| `template_apply(template_path, *, user, message, programs, expect_commit, allow_retarget, allow_downgrade, recreate_removed)` | Apply a template (migration chain, then the additive diff). |
| `ensure_alternative(name, *, description, user)` | Create an alternative if absent; returns its id. |
| `ensure_class(name, dims=[], *, user)` | Create a class (0-D or N-D) if absent; returns its id. |
| `ensure_parameter(class_name, name, *, types, value_list, description, user)` | Create a parameter definition if absent; returns its id. |
| `ensure_entity(class_name, name=None, elements=[], *, user)` | Create an entity (0-D by name, N-D by elements) if absent; returns its id. |
| `set_scenario_alternatives(scenario, alternatives, *, user)` | Replace a scenario's alternative ranking. |
| `set_entity_activation(class_name, entity, alternative, active, *, user)` | Set (`True`/`False`) or clear (`None`) an entity's activation in an alternative. |
| `set_class_active_by_default(class_name, active_by_default, *, user)` | Set a class's default activation. |
| `set_class_role(class_name, role, *, user, allow_role_mismatch=False)` | Set a class's role: `"plain"`, `"group"` (0-D; its entities are groups), `"requires"` or `"excludes"` (2-D link classes), `"membership"` or `"membership_param"` (2 or more dimensions, a group class at dimension 1; `"membership"` has no parameter definitions); leaving a link role with entities needs `allow_role_mismatch=True`. |
| `set_relevance_rule(class_name, positions, within, *, user)` | Set a class's relevance rule on `positions` to exactly `within` (`[{"class", "positions"}, …]`, OR'ed; empty drops it); a save that leaves an entity without support raises `RelevanceViolation` (`.violations`). |
| `set_entity_location(class_name, entity, *, user, **fields)` | Patch an entity's geographic location: keywords `lat`, `lon`, `alt`, `shape` (left out keeps, `None` clears). |
| `set_entity_layout(class_name, entity, position, *, user)` | Set an entity's graph position `(x, y)`, or clear it with `None`. |
| `create_display_mode(name, *, description=None, user)` | Create a display mode if absent; returns its id. |
| `set_class_display(mode, class_name, *, user, **fields)` | Patch a class's presentation in an existing display mode: keywords `display_status` (`"visible"`, `"hidden"`, `"greyed_out"`; `None` keeps), `display_order`, `font_color`, `background_color`, `outline_color`, `shape` (`"hexagon"`, `"dot"`, `"hidden"`), `size` (`"small"`, `"normal"`, `"large"`), `badge` (`"on"`, `"off"`) (left out keeps, `None` clears). |
| `set_class_direction(class_name, direction, *, user)` | Set a class's arc-direction rule to exactly `direction` (`{"default", "parameter"?, "dimension"?, "values"?: [{"value", "direction"}]}`), or drop it with `None`. |
| `drop_value_list(name, *, user)` | Drop a value list that no definition binds. |
| `stamp_template_identity(name, version, *, allow_overwrite=False, user)` | Record `template_name` and `template_version`; a different existing stamp needs `allow_overwrite=True`. |
| `erase_alternative(alternative, *, user, note, expect_present)` | Physically remove one alternative's data, with an erasure marker. |
| `extract(dest, *, user, as_of, note)` | Write a history-free copy into a new file. |
| `compact(*, if_needed, growth, max_commits)` | Rewrite the file densely packed. |
| `refresh_read_surface(*, allow_downgrade=False)` | Replace an older read surface with this build's; `allow_downgrade=True` also replaces a newer one (development only). |

The `ensure_*`, `set_*` and `create_display_mode` methods make no commit
when nothing changes.

`retain_content` decides what the versions a call replaces or closes
keep: `None` (the default) follows each parameter's own
`retain_content` setting, `False` keeps no content (each replaced
version stays in history only as a content-less stub), and `True` keeps
the content even where the parameter's setting says not to. New
versions are written either way, and values equal to the stored ones
are not rewritten.

`delete_dependents=True` applies to the whole save: the entities its
object deletes and purges leave without relevance support are closed
too, transitively, and listed in the report's `"deleted_dependents"`,
instead of raising `RelevanceViolation`. The widened deletes keep the
object-delete guards and the save's strictest options: the save raises
`ApiError` when a dependent has a value the save writes or was created,
revised or given an activation in it, when an object delete has
`"cascade": False` and a dependent has dependent rows or N-D entities
that use it, or when a purge lacks `allow_outside_scope` and a
dependent has N-D entities that use it. An entity created without
support, or left without it by a rule change, is refused either way.

### Reading and previews

`query`, `read_parameter`, `read_values` and `parameter_defaults` return
pyarrow objects and need the optional package `pyarrow`
(`pip install 'nodal-db[pyarrow]'`); without it they raise `ImportError`.
Everything else works without it.

| Method | What it returns |
|---|---|
| `reader(*, wait=2.0, time_limit=600.0, threads=1, memory_limit=None)` | A [`Reader`](#the-reader): one connection for several reads of the same state. |
| `query(sql, *, trusted=False)` | A `pyarrow.RecordBatchReader` for one read-only query. |
| `read_parameter(class_name, parameter, alternative, *, drop_cleared=False)` | One parameter in one alternative, as a `pyarrow.RecordBatch`; `drop_cleared=True` leaves out cleared values. |
| `read_values(class_name, parameter, entities, alternatives=None, *, drop_cleared=False)` | A few values; `None` reads every alternative. |
| `parameter_defaults(class_name=None)` | The declared scalar defaults (`parameter_default_rows`), as a `pyarrow.RecordBatch`; nodal-db never applies them. |
| `head_commit()` | The newest commit id (0 on an empty log). |
| `db_identity()` | The database's identity UUID. |
| `database_property(key)` / `database_properties()` | One / every current database property. |
| `read_surface_status()` | The file's read-surface status (`current`, `missing`, `older`, `drift`, `newer`). |
| `preview_purge(requests)` | What purge requests would close (upper bounds; relevance not checked, `relevance_rules` names the rules reached). |
| `preview_object_deletes(keys)` | What object deletes would close or be blocked by. |
| `preview_erase_alternative(alternative, *, expect_present)` | Row counts and a size estimate of an erase. |
| `template_plan(template_path, *, recreate_removed=False)` | The plan a `template_apply` would run, as a dict. |
| `template_export(*, json=False)` | The database's template document as a string: YAML, or JSON with `json=True`. |
| `path` | The file path of the handle (a read-only property). |

### The reader

`db.reader(...)` opens the file at once and holds it until the end of its
`with` block; see [Several reads of one state](usage.md#several-reads-of-one-state-a-reader)
for what that means for writers.

| Argument | Meaning |
|---|---|
| `wait` | Seconds to wait for a file that is in use, with a try every 50 ms; then `Busy`. `0` tries once. |
| `time_limit` | Seconds from the opening to the close, your own work in the block included. When it ends, the running query is stopped and the file released; later calls raise `TimeLimit`. `None`: no limit. |
| `threads` | DuckDB's threads, 1 to 1024. |
| `memory_limit` | DuckDB's text, such as `"4GiB"`. A query that needs more raises `OutOfMemory`; nothing is spilled to disk. |

| Attribute or method | What it is |
|---|---|
| `path`, `schema_version`, `head_commit` | The file's path, its schema version (a text) and its newest commit id, which fits `expect_commit`. |
| `properties` | The current database properties, as a dict. |
| `structure()` | A `Structure`: the tables `classes`, `class_sets`, `parameters`, `types`, `value_lists`, `list_members`, `alternatives`, `scenarios` and `metadata`. |
| `entities(scenario=None, classes=None)` | The entities with their elements, and whether each is active in the scenario. |
| `activity()` | What each alternative says about the activity of an entity. |
| `value_keys(scenario=None, classes=None)` | One row for each stored value, with its size and whether it wins in the scenario. |
| `values(keys, part_size=150000)` | An iterator over the values of these keys: each `ValuePart` has the tables `scalars`, `series`, `entries` and `axes`. |
| `query(sql, values=())` | One SQL query, with `values` for its `?` (numbers, texts, truth values, `None`), as an `ArrowTable`. |
| `interrupt()` | Stop the reader for good, from any thread: the running call and later ones raise `Interrupted`. |
| `close()` | Release the file; may be repeated. The end of the `with` block does it too. |

An `ArrowTable` has `column_names`, `len()` and the Arrow PyCapsule
interface: `polars.DataFrame(t)` and `pyarrow.table(t)` take it. It outlives
the reader. [Read a model](read_a_model.md) shows the functions in use and has
[all columns](read_a_model.md#all-columns).

### Exceptions

Every nodal-db error derives from `NodalDbError`. Catch `Busy` and
`Conflict` to retry; catch `ApiError` for everything the caller can fix.

```text
NodalDbError
├── Busy                    the file is in use; retry shortly (path, waited, holder)
├── Conflict                a write-write conflict outlasted the retry budget; retry
├── ApiError                a batch, name or argument the core cannot accept
│   ├── Stale               expect_commit did not match the head (expected, found)
│   ├── SchemaMismatch      the file has another schema version (found, expected, remedy; strings)
│   ├── NotNodalDb          the file is no nodal-db database (path, reason)
│   ├── UnknownName         a reader has no such scenario, class or value key (kind, name)
│   ├── CoveredWrite        a write and an object delete covering it in one call
│   ├── WriteAndDeleteSameKey  a write and a delete of the same value in one call
│   ├── ClearUnknownReferent   a clear names a class, parameter, alternative or entity that does not exist
│   ├── ClearConflict          a clear and a write or delete of the same value in one call
│   ├── UndeclaredValueType a batch matches none of the declared value types
│   ├── ValueMetadataUnstated  a changed value with metadata links needs a statement
│   ├── ReadSurfaceStale    a read needs a view the file's older read surface lacks
│   ├── RelevanceViolation  a save would leave entities without relevance support (violations)
│   ├── TemplateStampedRename  a class/parameter rename on a template-stamped file
│   └── TemplateStampedPurge   a vocabulary purge on a template-stamped file
├── VersionTooOld           the bundled DuckDB is older than the verified line, or than the file (path)
├── SchemaError             the schema directory could not be read
├── DatabaseError           a DuckDB error, passed through
│   ├── Damaged             the file's content cannot be read (path, cause)
│   ├── NoPermission        the file or its .wal may not be read (path, cause)
│   └── OutOfMemory         a reader's query needs more memory (path, cause)
├── ShadowedBuiltin         the file defines a macro named like a DuckDB built-in
├── UnreplayableWal         a leftover WAL that cannot be replayed (wal, cause)
├── FileChanged             the file was written or replaced under an open reader (path)
├── TimeLimit               a reader's time limit ended (path, limit)
├── Interrupted             a reader was stopped by interrupt() (path, limit)
├── CanonError              a value could not be canonicalized or encoded
├── ArrowError              an Arrow import or compute error
└── InternalError           damaged stored data or a failed internal check
    └── Inconsistent        a reader found content that no nodal-db write leaves (what, problems, names, keys)
```

`ReadSurfaceStaleWarning` (a `UserWarning`) is issued once per process
and file when a file's read surface is older than this build's.
`NotNodalDb`, `Damaged`, `NoPermission`, `OutOfMemory`, `FileChanged`, `TimeLimit` and
`Interrupted` come from a [reader](#the-reader); the other calls report the
same states as `ApiError` or `DatabaseError`. `Busy.holder` is
`"other_program"`, or `"this_program"` while this program has a reader open
on the file. `Inconsistent.problems` is a list of dicts, described in
[Read a model](read_a_model.md#a-file-that-another-program-left-broken).
`nodal_db.open()` on a missing file raises `ApiError`. Each exception's
docstring lists its attributes.

## Change items

A save (`commit`, or `api::commit` with a `ChangeSet` in Rust) carries
seven channels, applied in this order: structural changes, value writes
(`segments`, then `clears`), value deletes, object deletes, purges,
metadata. Items are
dicts in Python; the Rust types are in `nodal_db_core::types`.

### Segments, deletes and object deletes

| Channel | Item |
|---|---|
| `segments` | `{"class", "parameter", "alternative", "batch", "domains"?}`; `batch` is an Arrow batch or table, or a list of them (one per value type) |
| `deletes` | `(class, parameter, alternative, entity)` |
| `clears` | `(class, parameter, alternative, entity)`: a cleared value; every name must exist |
| `object_deletes` | `{"kind": "entity" \| "parameter" \| "alternative" \| "class" \| "scenario", "class"?, "name" \| "elements", "cascade": bool}` |

### Structural changes (`structural`, keyed on `"op"`)

| `op` | Keys (`?` = optional) |
|---|---|
| `create_alternative` | `name`, `description`? |
| `rename_alternative` | `current`, `new_name`, `description`? |
| `create_scenario` | `name`, `description`? |
| `rename_scenario` | `current`, `new_name`, `description`? |
| `set_scenario_alternatives` | `scenario`, `alternatives` (ranked list) |
| `set_entity_activation` | `class`, `entity`, `alternative`, `active` (`True`/`False`; `None` clears) |
| `create_class` | `name`, `dims` (class names), `description`?, `role`? |
| `set_class_role` | `class`, `role`, `allow_role_mismatch`? |
| `set_relevance_rule` | `class`, `positions` (1-based), `within` (`[{"class", "positions"}, …]`; empty or absent drops the rule) |
| `set_entity_location` | `class`, `entity`, `lat`?, `lon`?, `alt`?, `shape`? (left out keeps the field, `None` clears it) |
| `set_entity_layout` | `class`, `entity`, `position` (`(x, y)`; `None` clears; the key is required) |
| `create_display_mode` | `name`, `description`? |
| `set_class_display` | `mode`, `class`, `display_status`? (`"visible"`, `"hidden"`, `"greyed_out"`; left out or `None` keeps), `display_order`?, `font_color`?, `background_color`?, `outline_color`?, `shape`?, `size`?, `badge`? (left out keeps, `None` clears) |
| `set_class_direction` | `class`, `direction` (required: `{"default", "parameter"?, "dimension"?, "values"?: [{"value", "direction"}]}`, or `None` to drop the rule) |
| `rename_class` | `current`, `new_name`, `description`?, `allow_on_template`? |
| `create_parameter` | `class`, `name`, `types`? (list of type dicts, as `ensure_parameter`), `value_list`?, `description`? |
| `rename_parameter` | `class`, `current`, `new_name`, `description`?, `allow_on_template`? |
| `create_entity` | `class`, `name`? and/or `elements`?, `description`? |
| `rename_entity` | `class`, `current`, `new_name`, `description`? |

A rename with `new_name == current` and a `description` revises only the
description; `description: ""` clears it.

### Purges (`purges`)

`{"scope", <filters>, "allow_outside_scope"?, "allow_on_template"?}`.
Scopes and their filters: `values` (`class`, `parameter`, `alternative`),
`entities` (`class`), `activations` (`class`, `alternative`),
`alternatives` (`except`), `scenarios`,
`classes` (`except`), `parameters` (`class`), `value_lists` (`except`).

### Metadata (`metadata`, keyed on `"op"`)

| `op` | Keys |
|---|---|
| `put_source` | `source`, `new_name`?, `fields`? (`title`, `issued`, …) |
| `put_license` | `license`, `new_name`?, `fields`? (`title`, `path`, `spdx`, `policy`) |
| `set_source_licenses` | `source`, `licenses` |
| `create_pair` | `name`, `value` |
| `revise_pair` | `pair` (`[name, value]`), `value` |
| `rename_pair_key` | `current`, `new_name` |
| `put_role` | `role`, `new_name`?, `description`?, `iri`? |
| `set_property` | `key`, `value` (`None` clears) |
| `delete_source` / `delete_license` / `delete_pair` | `source` / `license` / `pair`, `cascade`? |
| `delete_role` | `role` |
| `link` / `unlink` | `subject`, `target`, `role`? |
| `link_value` / `unlink_value` | `value` (`{"class", "parameter", "alternative", "entity"}`), `target`, `role`? |
| `value_metadata` | `scope` (`"save"`, `{class, parameter, alternative}` or `{…, entity}`), `action` (`"keep"`, `"clear"` or `{"set": [target, …]}`) |

Targets: `{"source": ref}`, `{"license": ref}`, `{"pair": [name, value]}`
or `{"id": n, "kind": "source" | "license" | "pair"}`; a `ref` is a name
or an id. Subjects: `{"dataset": True}`, `{"entity": [class, name]}`,
`{"class": name}`, `{"parameter": [class, name]}`, `{"alternative": name}`,
`{"scenario": name}`, `{"run": id}`, `{"source": ref}`,
`{"license": ref}`, `{"value_list": name}`, `{"unit": name}`.

Clearing differs by channel: a description is cleared with
`description: ""`, a property with `set_property` and `value: None`, and
a `put_*` revises a record to exactly the fields given (fields left out
are cleared).

The rule for omitted fields: in the rename and `set_*` items a field
that is `None` or left out means "leave as is"; it means "clear" only
where the tables above say so (`active`, `included`, a property's
`value`, the location, layout and display fields, a direction). A `put_*` item is a full replace: the fields it leaves out are
cleared.

## Reports

Every save returns a report (a dict in Python, `types::WriteReport` in
Rust):

| Field | Meaning |
|---|---|
| `commit_id` | the new commit, or 0 when nothing changed (no commit was made) |
| `values_written`, `values_unchanged` | values written (or deleted, or cleared); values equal to the stored ones and skipped |
| `values_cleared` | cleared values written (also counted in `values_written`) |
| `rows_written`, `rows_closed` | physical rows inserted; rows closed out |
| `axes_created`, `axes_reused` | axis rows created; existing axes reused |
| `tiers` | the tiers written (`scalar`, `array`, `long`) |
| `warnings` | see [Warnings](#warnings) |
| `structural`, `object_deletes`, `purges`, `metadata` | one outcome per item of that channel |
| `value_links` | `kept`, `set`, `cleared`, `closed_by_delete`, `carried` |
| `read_surface_warning` | why the read-surface refresh before the write failed, else `None` |

### Index fields

Each outcome and warning names the item it is about by its position in
the call's list for that channel:

| Field | Position in |
|---|---|
| `change_index` | `structural` (structural outcomes, `TemplateStampedRename` items) |
| `segment_index` | `segments` (`dropped_by_delete` warnings of writes, `UndeclaredValueType`) |
| `clear_index` | `clears` (`dropped_by_delete` warnings of clears) |
| `key_index` | `deletes`, `clears` or `object_deletes` (object-delete outcomes, delete warnings, `CoveredWrite`, `WriteAndDeleteSameKey`, `ClearUnknownReferent`, `ClearConflict`) |
| `request_index` | `purges` (purge outcomes, `purge_large` warnings, `TemplateStampedPurge` items) |
| `item_index` | `metadata` (metadata outcomes) |

### Outcomes and effect tags

| Outcome | Fields |
|---|---|
| structural | `change_index`, `kind`, `id`, `effect` |
| object delete | `key_index`, `kind`, `status`, then `closed_out` (`deleted`) or `blockers` (`restricted`) |
| purge | `request_index`, `closed_out`, `objects`, `spared`, `unbound` |
| metadata | `item_index`, `kind`, `id`, `effect`, `links_closed`, `blockers` |

Structural `kind`: `alternative`, `scenario`, `scenario_ranking`,
`activation`, `entity`, `class`, `parameter`, `relevance_rule`,
`location` and `layout` (the entity id), `display_mode` (the mode id),
`class_display` and `class_direction` (the class id). Metadata
`kind`: `source`, `license`, `source_licenses`, `pair`, `role`,
`property`, `link`, `value_link`, `value_metadata`.

| `effect` | Meaning |
|---|---|
| `created` | a new object was created |
| `renamed` | an object got a new name (same id) |
| `updated` | an existing object changed (a description, a ranking, a flag, fields) |
| `no_op` | it was already so; nothing was written |
| `cleared` | a setting was removed (an activation, a property, a location, a graph position, a class's display row or direction rule) |
| `deleted` | a metadata record or link was deleted |
| `restricted` | a delete without `cascade` was blocked by links (`blockers`) |
| `dropped_by_delete` | the item's subject was deleted by the same call (`covered_writes="delete_wins"`) |

Structural outcomes use `created`, `renamed`, `updated`, `no_op` and
`cleared`; metadata outcomes use all eight. An object-delete `status` is
`deleted`, `restricted` or `not_found`.

### Warnings

Every warning has `kind`, `object_type`, `name` and `id`, plus the extra
keys of its kind. `object_type` names what the warning is about: `class`,
`parameter`, `alternative`, `entity`, `scenario`, `parameter_type`,
`value_list`, or a group (`value`, `column`, `segment`,
`structural`, `purge`, `value_metadata_link`, `object_metadata_link`).

| `kind` | Extra keys | When |
|---|---|---|
| `auto_created` | — | a write named a class, parameter, alternative, entity or parameter type that did not exist, and it was created; `id` is the new row |
| `timezone_normalized` | `column`, `tz` | a time-zone-aware timestamp column was stored as its UTC instant; the zone was dropped |
| `unknown_referent` | `key_index`, `level` | a value delete named something that does not exist; `level` is `class`, `parameter`, `alternative` or `entity`; the key was skipped |
| `nothing_to_delete` | `key_index` | a delete found no live value or link |
| `dropped_by_delete` | `segment_index` (a write) or `clear_index` (a clear), `by`, `key_index` | a write or clear was dropped because a delete of the same call covers it (`covered_writes="delete_wins"`); `by` is the covering delete's list, `deletes` or `object_deletes` (always `object_deletes` for a clear) |
| `text_normalized` | `what`, `count`, `written`, `stored` | names or labels were normalized to NFC; `what` is `name` or `label` |
| `name_folded` | `what`, `count`, `written`, `stored`, `spellings` | a name resolved case-insensitively to an object stored with another spelling |
| `purge_large` | `request_index`, `cells`, `threshold` | a purge's scope is large (one long transaction); not a refusal |

## CLI

`nodal-db --help` and `nodal-db <command> --help` list every option. The
global options `--memory-limit SIZE` and `--threads N` cap DuckDB for
every database a command opens.

| Command | What it does |
|---|---|
| `init DB [--default-alternative NAME] [--template FILE] [--user NAME]` | Create a new database; optionally create an alternative and load a template (`--user` is the template load's author) |
| `import FILE --db DB [--alternative] [--class] [--parameter] [--user] [--message] [--retain-content \| --no-retain-content] [--value-metadata keep\|clear]` | Import an Arrow-IPC bulk file in one commit; `--class` / `--parameter` assert that every segment targets them; `--no-retain-content` keeps replaced versions only as content-less stubs, `--retain-content` keeps their content even where the parameter's setting says not to (neither: the parameter's setting) |
| `purge DB --scope SCOPE [filters] [--preview] …` | Close out everything in one scope |
| `erase-alternative DB NAME [--preview] [--note] [--expect-present NAME] [--user]` | Physically remove one alternative's data |
| `extract SRC DEST [--as-of N] [--note] [--user]` | Write a history-free copy into a new file |
| `class set-role DB CLASS ROLE [--allow-role-mismatch] [--user]` | Set a class's role (`plain`, `group`, `requires`, `excludes`, `membership` or `membership_param`); leaving a link role with entities needs `--allow-role-mismatch` |
| `class set-relevance DB CLASS --positions P,… [--within CLASS:Q,…]… [--user]` | Set a class's relevance rule on the positions (no `--within` drops it) |
| `class set-display DB CLASS [--mode M] [--create-mode] [--display-status S] [--display-order N\|none] [--font-color C\|none] [--background-color C\|none] [--outline-color C\|none] [--shape hexagon\|dot\|hidden\|none] [--size small\|normal\|large\|none] [--badge on\|off\|none] [--user]` | Set a class's visibility, order, colours (`RRGGBB` or `#RRGGBB`), shape, size and badge in a display mode (default `default`); a left-out option keeps the value, `none` clears it |
| `class set-direction DB CLASS [--default D] [--parameter P] [--dimension K] [--map KIND:VALUE=D]… [--user]` | Declare a class's arc direction (`none`, `forward`, `reverse`, `both`): fixed, or mapped from the string, bool or int values of a parameter of the class, or with `--dimension K` of the class at dimension K (`--map string:unidirectional=forward`); the rule replaces the class's rule, and `none` alone drops it |
| `maintain compact DB [--if-needed [--growth F] [--max-commits N]]` | Rewrite the file densely packed |
| `maintain refresh-views DB [--check \| --allow-downgrade]` | Replace an older read surface; `--check` only reports; `--allow-downgrade` also replaces a newer one (development only) |
| `template load FILE --db DB [--user] [--message]` | Load a template into a new database |
| `template plan FILE --db DB [--recreate-removed]` | Print what an apply would do, and the commit id to pin it to |
| `template apply FILE --db DB [--user] [--message] [--expect-commit N] [--recreate-removed]` | Apply a template; `--expect-commit` refuses unless the database is at the planned commit |
| `template export DB [--out FILE] [--json]` | Write the database's template (YAML, or JSON) |

Exit codes: 0 success, 1 error, 2 usage error (bad arguments), 75 busy
(retry later); `maintain refresh-views --check` exits 0 up to date, 3
stale or 4 newer. Details are in
[Using nodal-db](usage.md#cli-exit-codes).
