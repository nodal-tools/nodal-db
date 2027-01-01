# The read surface

To read a model in Python or Rust, use the
[reading functions](../read_a_model.md). Use SQL for other languages, for
single questions, history, audits and display data.

Reading a nodal-db database is reading SQL: the views and table macros
of [`schema/070`–`130_*.sql`](https://github.com/nodal-tools/nodal-db/tree/main/schema)
are the public read interface, for any language and any DuckDB client.
This page states which of them are public, the rules every reader
follows, which read to use for what, the column conventions, and how the
surface is versioned. The base tables are not part of it: their layout
may change with any schema version.

To see which version of the read surface a file carries:

```sql
SELECT * FROM nodal_read_surface();
-- contract_major | revision | ddl_hash
```

A missing `nodal_read_surface()` means the file predates versioning
(see [Versions and old files](#versions-and-old-files)).

## What is public

Every view and macro has exactly one class. The class is written in the
DDL as a tag on the line directly above its `CREATE`
(`-- @surface: stable`), so a class change is reviewed in the same diff
as the object.

| Class | What it is | What may change without a contract-major bump |
|---|---|---|
| **stable** | The API: a documented name, parameters, columns (name, type, order) and semantics. | New columns appended at the end; new objects; speed-ups and bug fixes that keep the documented semantics. |
| **mirror** | `<table>_current` and `<table>_asof(c)`: one base table's real (non-generated) columns under one validity predicate. | Columns follow the table, so they change only with a schema version. Select them by name. The mirror names are stable. |
| **advisory** | The `audit_*` reports. A non-empty result is a finding, one row per finding (`audit_health` and `audit_erasure` are inventories). | Their columns may change in any revision: display or count them, never decode them by position. |
| **internal** | Helpers the stable objects are built from (`axis_param_*`, `axis_parametric`, `axis_position_stored*`, `value_array_cells`, `entity_activation_own`, `entity_activation_own_in`, `deact_edge`, `entity_element_closure`, `entity_inactive_in`, `entity_activation_resolved_in`). | Anything, including removal. Not for outside readers. |

Read through stable and mirror objects, never through internal ones and
never through the base tables. The [reference](#reference) below lists
every stable object with its columns and types, the mirrors and the
reports; internal objects are not listed.

**Surface names are reserved.** Every name in `070`–`130` (and every
retired one, listed in `schema/read_surface_retired.txt`) belongs to
nodal-db. A view of yours with such a name is replaced when nodal-db
refreshes the file; a table of yours with such a name blocks the refresh
(your writes still go through, with a warning). Give your own objects
other names, for example a prefix of your tool's.

## Rules for every reader

- **Hold connections per operation: open, query, close.** DuckDB's file
  lock covers readers too: an idle read-only connection (a notebook, a
  GUI tab) blocks every writer until it closes. To notice new commits,
  poll `dataset_version` (or `SELECT max(id) FROM commit_log`) with a
  short read. See [connection discipline](../usage.md#connection-discipline).
  For several reads of one state from Python or Rust, use a
  [reader](../usage.md#several-reads-of-one-state-a-reader).
- **Row order is unspecified** for every object: add an `ORDER BY`. The
  order of a stable object's **existing** columns is guaranteed, but new
  columns may be appended at the end in any revision: tolerate extra
  trailing columns. `INSERT INTO t SELECT * FROM read_parameter(…)` into
  a fixed-width table, a `UNION ALL` against an older snapshot or an
  equality test on an Arrow schema break when a column is appended;
  select the columns you need by name. A view of yours written as
  `SELECT *` over a stable object widens silently when it gains a column.
  Select mirror and advisory columns by name.
- **Do not create temporary objects with surface names.** A
  `CREATE TEMP VIEW` or `CREATE TEMP MACRO` named like a surface object
  shadows it everywhere on that connection, also inside every other view
  and macro of the file and when qualified as `main.`.
- **Never call a table macro through an attached database.**
  `other.read_parameter(…)` silently reads the *default* database's
  tables. Make the other file the default (`USE other`, then switch
  back) or open it on its own connection; never store a view that calls
  another file's macro. Views of an attached file are fine: they bind to
  their own file.
- **DuckDB 2.0 dict-cache bug.** On your own connection, run
  `SET debug_enable_caching_operators = false` before filtering
  `value_rows`, `value_cells` or `resolved_value_rows` on array values
  (details under [DuckDB version](../usage.md#duckdb-version)).
  `read_parameter`, `read_value`, `read_values` and `value_rows_for` are
  immune on any connection. The core and the Python package set it for
  you.
- **DuckDB 2.0 or newer** is needed to open the file.
- **Names are case-insensitive** in every name argument (class,
  parameter, entity, alternative, scenario, display mode). An unknown
  name returns zero rows, never an error.
- **Never parse an N-D entity's name** to find its elements. A name
  derived from the element names (`u1__n1`) is stored once, at create
  time, and does not follow renames of its elements; a parsed name can
  silently point at the wrong entity. Join `entity_byname`, which lists
  every current entity with its element names and classes in position
  order.

## Which read to use

| You need | Use | Why not the others |
|---|---|---|
| Every value of one parameter, rendered | `read_parameter(class, parameter)` | It reads only that parameter; `value_rows` pays for every axis in use in the file. |
| One parameter, scalars only, large | `read_parameter_scalar(class, parameter)` | No tier union, no axis work. |
| One parameter, arrays as lists (engine hot path) | `read_parameter_dense(class, parameter)` | No unnest: render the indices from your cached dictionaries. |
| One value, or a few, by name | `read_value`, `read_values` | An index fetch: milliseconds instead of a read of every array. Up to **50 value hits** per call (a hit is an existing array value for one (entity, alternative) pair; 17 entities in 3 alternatives is 51, a full scan). |
| The same by ids | `value_rows_for(parameter_definition_id, entity_ids, alternative_ids)` | |
| Everything current, by ids | `value_rows` (rendered) or `value_cells` (positions only) | For bulk export, not for point reads. |
| One scenario's winners | `resolved_value_rows(scenario)` | It still reads `value_rows` (a full scan; the dict-cache rule applies). A cleared winner has no row, nor has an entity inactive in the scenario (`include_inactive := TRUE` keeps those; see [Activation](#activation)). |
| One scenario's winners by id, cleared ones included | `scenario_value_resolved` (`cleared` column) | Fetch the payloads of the winners you need with `value_rows_for` or `read_values`. It lists inactive entities too: join `entity_activation_resolved` on (`scenario_id`, `entity_id`). |
| Which entities are active in a scenario, and why | `entity_activation_in(scenario)` | It computes that one scenario; `entity_activation_resolved` (every scenario, same columns) costs that much only when filtered by a constant `scenario_id`. |
| One scenario's entities with their activation, membership links included | `scenario_contents(scenario)` (by name) | It computes that one scenario. A group's members are entities of a membership class (dimension 1 the group class): see [Groups and membership classes](../usage.md#groups-and-membership-classes). |
| A group's members | `group_member` (`link_id`, `group_entity_id`, `member_ids`, `member_names`) | It reads every membership class; join `link_id` to `entity_activation_in(scenario)` for whether a membership holds in a scenario. |
| A class's relevance rules | `class_relevance` (one row per source) | Group by `class_id`, `positions`; see [Relevance rules](../usage.md#relevance-rules). |
| A class's arc direction rule | `class_direction` (one row per rule row: `class_id`, `class`, `parameter`, `value_kind`, `value_text`, `direction`, `parameter_dimension`) | Group by `class_id`; the `default` row is the direction of an unmapped value; `parameter_dimension` NULL means the class's own parameter, k the parameter of the entity's element at dimension k; a class with no rows is `none`. See [Arc direction](../usage.md#arc-direction). |
| Entities with their description, location and graph position | `entity_details` (one row per current entity: `class`, `entity`, `entity_id`, `description`, `lat`, `lon`, `alt`, `shape`, `graph_x`, `graph_y`) | NULL where an entity has no location or position. The rows alone are in the mirrors `entity_location_current` and `entity_layout_current` (and their `_asof(c)`); see [Locations and graph positions](../usage.md#locations-and-graph-positions). |
| A class's colours, shape, size, badge, visibility and order | `entity_class_display(mode_name)`; the editor's colours are the mode `'default'` | One row per current class (no rows when the mode does not exist); colours `font_color` (text), `background_color` (fill), `outline_color` (column 8) as `#rrggbb` or NULL; `shape` (column 9: `hexagon`, `dot`, `hidden`), `size` (column 10: `small`, `normal`, `large`) and `badge` (column 11: `on`, `off`), NULL = not declared (the client's default: `normal` for the size, `off` for the badge; a client draws a word it does not know as its default). The raw rows: `entity_class_display_mode_current`. See [Class colours](../usage.md#class-colours). |
| The declared defaults | `parameter_default_rows` | nodal-db never applies a default; see [Cleared values and defaults](#cleared-values-and-defaults). |
| Competing values, candidates | `scenario_value_conflict`, `scenario_value_candidate`, `scenario_value_resolved` | |
| An N-D entity's elements, by name | `entity_byname` | Its name is not a reliable spelling of its elements. |
| Which classes hold groups (empty groups included), and their members | `entity_class_current WHERE role = 'group'`; the membership classes `WHERE role IN ('membership', 'membership_param')` | See [Class roles](../usage.md#class-roles). |
| Past state | `<table>_asof(c)`, `value_array_asof_for(c, …)` | They fail loudly instead of answering when an erasure removed content of that commit. |
| Every position of every axis | `axis_position` | For audits and exports only: it expands every axis of the file, so never join it in a read path. |

## Column conventions

These hold for every stable object with value columns (`value_cells`,
`value_rows`, `value_rows_for`, `read_parameter`, `read_value`,
`read_values`, `resolved_value_rows`):

- `tier` is one of `scalar`, `long`, `array`.
- `value_kind` is one of `float`, `int`, `bool`, `string`, `date_time`,
  `duration`, `cleared`. Exactly the `v_*` column(s) of the kind are
  non-NULL: `v_float`, `v_int`, `v_bool`, `v_str`, `v_datetime`, and for
  a duration both `v_dur_months` and `v_dur_micros`; for `cleared`, none
  (see [Cleared values and defaults](#cleared-values-and-defaults)).
- `idx1_*` … `idx4_*` are the indices of dimensions 1 to 4, NULL beyond
  the value's rank and for kinds the axis does not have: `idxN_text` for
  label and time-pattern axes, `idxN_ts` for datetime and period axes,
  `idxN_end_ts` for period axes (the period is `[idxN_ts, idxN_end_ts)`),
  `idxN_num` for integer axes, `idxN_coord` for float axes. `idxN_ordinal`
  is the semantic sort key of the dimension (NULL for scalars).
- Two column orders exist for the same index columns, and both are kept:
  `value_rows` and `value_rows_for` group them per dimension
  (`idx1_text, idx1_ts, idx1_end_ts, idx1_num, idx1_ordinal, idx1_coord,
  idx2_…`); `read_parameter`, `read_value` and `read_values` group them
  per kind (`idx1_text … idx4_text, idx1_ts … idx4_ts, …`), with the
  period ends `idx1_end_ts … idx4_end_ts` after the value columns.
- Scalar rows have positions `iN_pos = 0` (not NULL) and NULL axis ids.
- Ids (`entity_id`, `parameter_definition_id`, …) are stable within one
  file but neither dense, ordered nor portable between files.
  `value_array_current.array_id` is a storage handle, never an identity.
- `content_hash` (`value_array_current`, `value_array_asof`; not in
  `value_array_asof_for`) is the array payload's XXH3-64 hash over its
  element bits, a write-path accelerator: never an identity, never a
  proof of equality, NULL when unknown (rows written by plain SQL,
  history stubs).
- Types: the generated reference lists each column's DuckDB type. The
  stable objects use `BIGINT`, `INTEGER`, `SMALLINT`, `DOUBLE`,
  `BOOLEAN`, `VARCHAR`, `TIMESTAMP` and the lists `DOUBLE[]`, `BIGINT[]`;
  the `content_hash` mirrors use `UBIGINT` (an engine without unsigned
  64-bit integers holds the same 64 bits as a signed `BIGINT`; compare
  hashes for equality only, [Canonical encoding §2](canonical_encoding.md)).
- Timestamps are naive (`TIMESTAMP`, no time zone). Commit times
  (`commit_log.timestamp`) are UTC.
- **Quote the names that are SQL keywords.** The base table `commit`,
  the columns `user` and `timestamp` (`commit_log`) and `values`
  (`read_parameter_dense`, `value_array_asof_for`, the `value_array`
  mirrors) are keywords in SQL. DuckDB accepts most of them unquoted,
  other engines do not (in PostgreSQL an unquoted `user` is the session
  user, a silent wrong answer). Write `"commit"`, `"user"`,
  `"timestamp"` and `"values"`.

## Cleared values and defaults

A **cleared value** states that an alternative has no value for an
entity's parameter. It is stored as a current row of the scalar tier with
`value_kind = 'cleared'`, every `v_*` column NULL and no index; it takes
part in scenario resolution like any value.

- **Per-alternative reads** (`value_cells`, `value_rows`,
  `value_rows_for`, `read_parameter`, `read_parameter_scalar`,
  `read_values`, `read_value`) show it as a row with `tier = 'scalar'`,
  `value_kind = 'cleared'` and every index and value column NULL, also
  for an indexed parameter. The table macros take
  `drop_cleared := TRUE` to leave such rows out (default `FALSE`);
  the Python and Rust reads have the same option.
- `read_parameter_dense` reads the array tier only, so it never shows a
  cleared value (nor a scalar value). If you resolve scenarios yourself
  from dense reads, take the winners from `scenario_value_resolved`.
- **Resolution**: `value_keys`, `scenario_value_candidate`,
  `scenario_value_resolved` and `scenario_value_conflict` carry a
  `cleared` column. A winner with `cleared` true means the scenario has
  no value for that entity and parameter: it masks every lower-ranked
  alternative. `resolved_value_rows(scenario)` returns no row for it.
- **History**: `value_timeline` has a `cleared` column; the mirrors
  (`value_scalar_current`, `value_scalar_asof(c)`) show the rows as
  stored.

A parameter's **default** (`default_value`) is a declared fallback that
nodal-db never applies: no read or resolution view substitutes it for a
missing or cleared value. Whether it applies is the reading
application's choice. `parameter_default_rows` lists the scalar
defaults by name (with `parameter_definition_id` for joins with the
id-level resolution views). `audit_missing_required_value` counts a
default as satisfying `required` ("complete for a consumer that applies
the declared default") and a cleared winner as no value.

## Activation

An entity is **active** or **inactive** in each scenario.
`entity_activation_resolved` lists every (scenario, entity) with `active`
(`entity_activation_in(scenario)`: the same columns for one scenario, by
name; an unknown name gives no rows)
and the reason, `active_source`:

| `active_source` | Meaning |
|---|---|
| `own` | the entity's own activation row (`entity_alternative`) in the highest-ranked alternative of the scenario that has one |
| `propagated` | no own row; an entity it requires through a [requires link](../usage.md#links-requires-and-excludes) that applies in the scenario is explicitly deactivated. A group's deactivation does not propagate: its membership links go by the element rule, its members stay. Only an explicit deactivation propagates (not an entity off by its class default or by the element rule; `audit_requires_violation` lists those requires cases), and an own row stops it |
| `default` | neither: the class's `active_by_default` |
| `element` | an N-D entity with an inactive element (by any of the three above, also through nested N-D elements, but not through a link). This wins over the entity's own active row, and it does not propagate further |

A **link** (an entity of a class with role `requires` or `excludes`) is
only ever `own` or `default`: its activation says whether the link applies
in the scenario, and neither propagation nor the element rule changes it.
A **member link** (an entity of a class with role `membership` or
`membership_param`, dimension 1 the group) is an ordinary N-D entity:
`own`, `default` or `element` (its group or a member is inactive). A
group's deactivation reaches its member links by the element rule and
never the members; `audit_group_cycle` (structural) lists groups that are
members of themselves through member links.

Activation rows of alternatives outside the scenario play no part.

- `resolved_value_rows(scenario)` leaves out the values of entities
  inactive in the scenario. `include_inactive := TRUE` keeps them; the
  trailing `active` column says which rows are active (always true
  without the option).
- `scenario_contents(scenario)` lists the entities active in the
  scenario, `(entity, entity_class, active, active_source)`; membership
  links are entities like any other. This is what a model should get.
  `include_inactive := TRUE` lists every entity with its activation, as
  an editor shows them. `scenario_diff(a, b)` lists the entities whose
  activation differs, `(entity_class, entity, active_a, active_b)`.
- `requires_edge`, `excludes_edge` and the propagation read only links of
  classes with role `requires` / `excludes`: the role is the switch.
- `audit_excludes_violation` lists, per scenario, the excludes links that
  apply and whose two entities are both active; `audit_requires_violation`
  the requires links that apply where the requiring entity is active and
  the required one inactive for any reason (propagation carries only
  explicit deactivations, so this lists b off by its class default or by
  the element rule, and a kept on by its own row); `audit_requires_cycle`
  the entities that require themselves through requires links.
- The id-level views (`scenario_value_candidate`,
  `scenario_value_resolved`, `scenario_value_conflict`) list every entity;
  join `entity_activation_resolved` on (`scenario_id`, `entity_id`) for
  activity.
- The per-alternative reads (`read_parameter`, `read_values`,
  `value_rows`, …) know nothing of scenarios and are not filtered.
- Defaults are not applied to an inactive entity: it has no values in the
  scenario.

This matches spinedb_api's scenario filter, group members included (a
member link is an N-D entity: off with its group or a member, while the
members stay as they are), with one difference that is a nodal-db
concept: requires links propagate (links themselves exempt from the
element rule).

## The commit log

`commit_log` (stable) lists every commit of the file, one row each:

| Column | Type | Meaning |
|---|---|---|
| `id` | `BIGINT` | the commit id: the validity edge every versioned row cites (`valid_from_commit`, `valid_to_commit`). Increasing in commit order; not necessarily dense. |
| `timestamp` | `TIMESTAMP` | when the commit was written, naive UTC, microseconds |
| `user` | `VARCHAR` | the author the writer gave |
| `message` | `VARCHAR` | the commit message, or NULL |

The log is append-only: no operation changes or removes a row, erasure
included (an erasure records an `erasure_marker` row in its own commit).
A history-free extract starts a new log in a new file. Order history by
`id`, never by `timestamp`: the clock of the writing machine can go
backwards.

## Versions and old files

The read surface lives **inside each database file**: `init` writes the
views and macros of the nodal-db that creates the file, and the file
keeps them. `nodal_read_surface()` says which:

- `contract_major` increases with every breaking change. It is `1` in
  release 0.1.0 and `2` from 0.2.0 (the link roles replaced
  `realizes_edge`). Through 0.x a bump is announced in the release notes
  (`CHANGELOG.md`); from 1.0.0 on it needs a major release
  ([Versions and compatibility](../versions.md)). Breaking changes are: a stable object, column or parameter removed or
  renamed, a stable column's type or position changed, a table macro
  parameter inserted before an existing one or appended without a default,
  a parameter's default removed or changed, a documented
  semantics changed (case sensitivity, the NULL conventions, the
  alternative default), or a mirror removed or renamed while its table
  remains. A mirror removed together with its table, or a mirror whose
  columns change, goes with a `SCHEMA_VERSION` bump instead (the mirrors
  follow the tables). This list is the one statement of the rule; the
  generator's gate enforces it.
- `revision` increases with every change to the surface DDL, breaking or
  not: appended columns, new objects, faster bodies, bug fixes, any
  change to an advisory or internal object.
- `ddl_hash` identifies the exact DDL text (comments aside).

What nodal-db does with a file whose surface differs from its own:

- **An older file is upgraded by the next write.** Before a write,
  nodal-db replaces the file's views and macros with its own (about
  0.2 s, once), in its own transaction. Data and history are not
  touched and no commit is recorded. Views of your own are kept; a table
  of yours with a reserved name blocks the upgrade, and the write report
  says so (`read_surface_warning`). `nodal-db maintain refresh-views
  FILE` (Python `db.refresh_read_surface()`) upgrades a file you only
  read; `--check` only reports (exit code 0 current, 3 stale, 4 newer;
  see [CLI exit codes](../usage.md#cli-exit-codes)).
- **Reads through nodal-db work on an older file** and warn once per
  file (Python: `nodal_db.ReadSurfaceStaleWarning`; CLI: on stderr).
  nodal-db's own reads (`read_parameter`, `read_values` in Rust and
  Python) use temporary copies of this build's objects they need, which
  costs about 15 ms per read; other reads (Python `db.query`, Rust
  `conn::with_read`) use the file's own objects, and a read that needs an
  object or a macro parameter the file lacks is retried through
  temporary copies (`db.query`, `conn::with_read_retrying`) or fails with
  `ReadSurfaceStale` (`conn::with_read`). From 1.0.0 the objects of one
  contract major are compatible; **through 0.x a revision may change what
  an object returns** (revision 9: `resolved_value_rows` leaves out
  inactive entities; contract 2, revision 10: links of the `requires` and
  `excludes` roles; contract 3, revision 11: the membership table and its
  views are gone, `scenario_contents` and `scenario_diff` are reshaped),
  so on an older file such a read returns the older
  answer until the file is refreshed. A file of another contract major is always read
  through this build's objects. Do not `ATTACH` another nodal-db file
  inside such a read: the temporary copies would shadow its views too.
- **A newer file is never downgraded** by an older nodal-db's writes;
  its reads use the file's newer objects within the same major.
  Compaction is the exception: it rebuilds the file with its own build's
  objects and warns; the newer nodal-db upgrades the file again on its
  next write.
- **Your own DuckDB connection** gets none of this: check
  `SELECT * FROM nodal_read_surface()` (an error means the file predates
  versioning) and run `nodal-db maintain refresh-views FILE` or any
  write with a current nodal-db.

The committed listing `schema/read_surface_contract.tsv` holds every
column of every stable, mirror and advisory object; the generator
(`just docs-gen`) refuses to rewrite it for a breaking change without the
matching bump, and a test fails when the DDL changed without a revision
bump. How to change a surface object is in
[Engine rules §9](engine_rules.md#9-changing-a-read-surface-object).

## Reference

--8<-- "_generated/read_surface.md"
