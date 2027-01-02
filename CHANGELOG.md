# Changelog

All notable changes to nodal-db are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the package
version follows [Semantic Versioning](https://semver.org/). Each GitHub
release copies its section of this file as its release notes.

## [Unreleased] (0.2.0)

**Breaking: schema version 13.** Files made by 0.1.0 (schema 8), or by a
development build of 0.2.0 (schema 9, 10, 11 or 12), cannot be written, compacted
or extracted by this release: re-create them (`nodal-db init`, then import
the data again). There is no migration before 1.0.0. Read-surface
contract 3.11 (`contract_major` 3, `revision` 11): the `entity_class`
mirrors gain a column (`role`), the `entity_class_display_mode` mirrors
gain `outline_color`, `shape`, `size` and `badge`, the new `relevance_rule`, `entity_layout` and
`direction_rule` tables have mirrors, and the `membership` mirrors go
with their table (these go with the schema version); the stable view
`entity_details` is new and `entity_class_display` gains columns 8 to
11, `outline_color`, `shape`, `size` and `badge`; `realizes_edge` is replaced by `requires_edge`, the
membership views are removed, and `scenario_contents` and
`scenario_diff` change their columns (breaking, hence contract 3).
Summary for 0.1.0 users: group membership is now stored as N-D entities
of classes with the new `membership` roles, a group's deactivation no
longer switches its members off, refinement links became `requires`
links with the reverse orientation, classes can declare relevance
rules that every save must satisfy, and the core writes and serves entity
locations, graph positions, class colours, shapes, sizes and badges and arc
direction (for an editor's entity table and network graph), none of which blocks a delete.

### Added

- **A reader: one connection on which a whole model is read.**
  `db.reader(wait=2.0, time_limit=600.0, threads=1, memory_limit=None)` in
  Python, `model_read::Reader` in Rust. Every call in its `with` block sees
  the same state of the file, and nobody can write the file until the block
  ends, or at the latest when the time limit ends, which also stops a running
  query. `query(sql, values)` binds values to the `?` of a query and returns
  an `ArrowTable`, which polars, pyarrow and every other library with the
  Arrow PyCapsule interface take; a file with an older read surface is read
  through the views of the installed version. `interrupt()` stops a reader
  from another thread, and Ctrl+C ends a running query and the wait for a
  busy file. While a reader is open, other calls of the same program on the
  file raise `Busy` after 1.9 s.
- **Functions that read a model**, without SQL: `structure()`,
  `entities(scenario, classes)`, `activity()`,
  `value_keys(scenario, classes)` and `values(keys)` on a reader, in Python
  and Rust. They give the classes, parameters, alternatives and scenarios,
  which entities are active in a scenario, which values it has, and the
  values themselves in parts of a few MiB: time series as one list of
  numbers each, in the order of their keys, with the time zone, calendar and
  coordinate reference system of the keys. Their tables are a contract
  of the package: within a minor version they keep their columns, types,
  order and meaning. An unknown scenario, class or value key raises
  `UnknownName`; a file that another program left broken raises
  `Inconsistent`, which says what is wrong (`what`) and gives the facts of
  every fault in `problems`: the names, what is missing and its id, and for a
  value that cannot be read its key, its form and the reason. New page: "Read
  a model".
- **The Python package has types**: a stub file for the whole module, for
  editors and type checkers.
- The Python writing functions take the texts of polars (`string_view`) and
  `large_string`, so a polars table can be written as it is.
- **Errors that say what is wrong with a file**, raised by the reader:
  `NotNodalDb` (`reason`), `Damaged`, `NoPermission`, `OutOfMemory`,
  `TimeLimit`, `Interrupted` and `FileChanged` (the file was written or
  replaced while the reader was open on it; a new time of modification, other
  permissions or another owner count as a change, a hard link does not), and
  `UnreplayableWal` for a `.wal` of another file or of another state of the file, and `VersionTooOld` for a file of a newer DuckDB (`path`).
  For every call, `Busy` has the attributes `path`, `waited` and `holder`
  (`"other_program"` or `"this_program"`), and `SchemaMismatch` has `remedy`
  (`"recreate"` or `"update"`). In Rust, `DbError::Busy` and
  `DbError::UnreplayableWal` have new fields.
- `nodal_db.__build_commit__`: the git commit a stamped build was made
  from (`None` for an unstamped dev build), and the `just skin` recipe that
  rebuilds the skin in `.venv` from the checkout, stamped with HEAD.
- **Class roles.** `entity_class` has a `role` column: `plain` (the
  default), `group` (a 0-D class whose entities are groups), `requires`
  or `excludes` (2-D link classes, below), `membership` or
  `membership_param` (the classes of a group's members, below). It is
  versioned with the class row, follows renames and is checked against the
  class's shape on every path that sets it. Set it with
  `CreateClass { role }` / `SetClassRole` structural changes (Python ops
  `create_class` with `role`, `set_class_role`); with the verb
  `verbs::set_class_role` / Python `db.set_class_role(class_name, role)`;
  with the CLI `nodal-db class set-role DB CLASS ROLE`; and in templates
  with a class's `role:` (templates own the roles of the classes they
  declare; export writes them). The one override,
  `allow_role_mismatch` (CLI `--allow-role-mismatch`), lets a link class
  with links leave its role.
- **Links: `requires` and `excludes` (replacing `refinement`).** A link is
  an entity (a, b) of a 2-D class with role `requires` ("a requires b": in
  a scenario where the link applies, an explicit deactivation of b, own
  or propagated, switches a off unless a has its own row) or `excludes`
  ("a excludes b": no effect on resolution; the advisory view
  `audit_excludes_violation (scenario_id, link_id, entity_id,
  excluded_id)` lists the scenarios where the link applies and both are
  active). A link applies per its own activation rows only (else its
  class's `active_by_default`): a scenario can switch a link off, links
  are exempt from the element rule (their parameters stay in
  `resolved_value_rows` while an endpoint is inactive; an entity with a
  link as an element looks at the link, not through it), and links are
  never switched off by propagation. Stable views `requires_edge
  (link_id, entity_id, required_id)` and `excludes_edge (link_id,
  entity_id, excluded_id)`; advisory `audit_requires_cycle (entity_id)`
  and `audit_requires_violation (scenario_id, link_id, entity_id,
  required_id)`: propagation carries only explicit deactivations (b's own
  inactive row, or one propagated to b), so the audit lists the requires
  links that apply where a is active and b is inactive for another reason
  (class default, element rule) or a's own row keeps it on.
  What links mean (representations, network reduction, cross-tool
  mappings) is the tools' convention: see the usage guide's examples.
- **Membership classes: roles `membership` and `membership_param`.** A
  group's members are the entities of a class with one of these roles: 2
  or more dimensions, a class of role `group` at dimension 1 (not a class
  set); an entity (g, m2, …, mn) says the tuple (m2, …, mn) is a member of
  the group g, so a member can be a tuple (a flow-group arc `(unit, node)`)
  or a group (nesting). A `membership` class has no parameter definitions
  (refused on every path: `CreateParameter`, `ensure_parameter`, the
  template loader, and a value write or bulk import that would
  auto-create one, E6); `membership_param` has them. Member links are
  ordinary N-D entities: the element rule (switching a group off drops
  its member links, never the members), their own activation rows, the
  class default. Role changes: `membership → membership_param` always;
  the reverse, or entering `membership` from any role, only without
  parameter definitions; a class leaves `group` only while no membership
  class has it at dimension 1 (no override: change their role first,
  earlier in the same save; a template apply orders its role revisions
  that way and reports the conflicts as plan blockers). Python
  `create_class` / `set_class_role` and the CLI `class set-role` accept
  both roles; templates declare them with `role:` (dimension 1 must be a
  class the template declares `role: group`) and seed members as entities
  of the membership class. Stable view `group_member (class_id, link_id,
  group_entity_id, member_ids, member_names)`: every current member link,
  its group and its member tuple in position order (no activation: join
  `link_id` to `entity_activation_resolved`). Advisory
  `audit_group_cycle (entity_id)`: groups that are, through membership
  links whose members are groups, members of themselves.
- **Relevance rules.** A class-level rule that an entity's elements at
  some of its dimension positions must be the elements at given positions
  of a current entity of another class: e.g. a flow-group member
  `flowGroup__unit__node (fg, u, n)` must have its `(u, n)` as
  `(1, 2)` of some `unit__inputNode` or `unit__outputNode`. A rule is
  (class, positions) with one or more sources (class, positions), OR'ed;
  several rules of one class must all hold. Set with the structural
  `SetRelevanceRule { class, positions, within }` (Python op
  `set_relevance_rule`, method `db.set_relevance_rule(class_name,
  positions, within, *, user)`, CLI `nodal-db class set-relevance DB
  CLASS --positions 2,3 --within unit__inputNode:1,2 …`, verb
  `verbs::set_relevance_rule`); an empty `within` drops the rule. Checked
  statically (positions in range and distinct, as many on each source,
  compatible dimension types, no self-source, no source twice; positions
  are stored in canonical form, ascending), and on the data once, at the
  end of every save (after the object deletes and purges, like a deferred
  foreign key; also `ensure_entity` and the template apply): a save that
  leaves an entity without support is refused with the new
  `DbError::RelevanceViolation { violations }` (Python
  `nodal_db.RelevanceViolation`, a subclass of `ApiError`, with
  `.violations`), naming each entity, its unsupported elements and why it
  was checked (created, its support deleted, the rule changed). Deleting
  a supporting entity alone is refused; deleting it with its dependents,
  or an element of both (the N-D cascade), passes. A rule over entities
  without support is refused (no override). A file without rules pays one
  statement per save. Storage: the new table `relevance_rule` (one row
  per source, versioned; class ids, so renames follow); a class delete or
  purge closes the rules of the class and the sources that name it (purge
  and delete counts list `relevance_rule`; a restricted class delete
  names it as a blocker). A closed source still protects its dependents
  for that save: deleting a rule's only source class is refused while
  the entities it supported exist (with `delete_dependents` they are
  closed too); a rule dropped in the same save protects nothing. Reads: stable `class_relevance (class_id, class,
  positions, target_class_id, target_class, target_positions)`, advisory
  `audit_relevance_violation (class_id, entity_id, positions,
  element_ids)` (violations written outside the writer), mirrors
  `relevance_rule_current` and `relevance_rule_asof(c)`. Templates declare
  rules per class (`relevance: [{positions, within: [{class,
  positions}]}]`, sources declared in the template); the template owns the
  rules of its declared classes (an apply resets hand-set rules there),
  the rules are part of the content hash, export writes them, and a rule
  or seed the data would violate is a plan blocker.
- **`delete_dependents`, a save option.** An opt-in that applies to the
  whole save (`WriteOptions::delete_dependents`; Python `commit(...,
  delete_dependents=True)` and `purge(..., delete_dependents=True)`; CLI
  `purge --delete-dependents`): the entities its object deletes and
  purges leave without relevance support are closed too, transitively
  when a closed dependent supported others, and listed in the new
  `WriteReport::deleted_dependents` (class, entity, id, the support it
  lost, the rows closed; Python `"deleted_dependents"`). Without it the
  save is refused (RESTRICT, the default). The widened deletes keep the
  object-delete guards and the save's strictest options (`cascade:
  false`, a purge without `allow_outside_scope`): a dependent they cannot
  close refuses the save. Entities created without support, or left
  without it by a rule change, are refused either way. The purge preview
  does not run the check: its new `PurgePreview::relevance_rules`
  (Python `"relevance_rules"`, a line of `purge --preview`) names the
  ruled classes whose support a request closes.
- **The Spine importer imports entity groups.** The `entity_group` rows of
  a 0-D class X become membership links: X gets the role `group` and a new
  class `X__X` (`[X, X]`, role `membership`) one entity (group, member)
  per row, with no activation rows; the report counts them as
  `membership_links`. A link whose derived name `g__m` another link takes
  (Spine names may contain `__`) gets `g__m_2`, `_3`, …, listed in the
  report's `renamed_links`. Rows of an N-D class, or of a class whose `X__X`
  name the source already uses, stay in the residue (before, every
  `entity_group` row was residue).

- **Editor support: entity locations, graph layout, class colours and
  arc direction** (schema 11; for a GUI that shows entities in a table
  and draws them as a network graph). See
  [Using nodal-db](https://nodal-tools.github.io/nodal-db/usage/),
  "Locations and graph positions", "Class colours", "Arc direction".
  - **Schema.** New table `entity_layout` (one shared graph position per
    entity, 0-D or N-D: `graph_x`, `graph_y` in abstract layout units, x
    right, y down; versioned, not per alternative, separate from the
    geographic `entity_location`); new column
    `entity_class_display_mode.outline_color` (beside `font_color`, the
    text, and `background_color`, the fill); new table `direction_rule` (a
    class's arc direction: a `default` row and optional rows mapping the
    string, bool or int values of one parameter to `none`, `forward`,
    `reverse` or `both`; `parameter_dimension` NULL for the class's own
    parameter, k for a parameter of the class at dimension k). Mirrors
    `entity_layout_current` / `_asof(c)` and `direction_rule_current` /
    `_asof(c)`; `audit_dangling_ref` and `audit_health` cover both tables;
    compaction and the history-free extract carry them.
  - **Reads.** New stable view `entity_details`: one row per current
    entity, `(class, entity, entity_id, description, lat, lon, alt, shape,
    graph_x, graph_y)`, NULL where missing. New stable view
    `class_direction (class_id, class, parameter, value_kind, value_text,
    direction, parameter_dimension)`, one row per current rule row.
    `entity_class_display(mode_name)` returns `outline_color` as column 8
    (columns 1–7 unchanged).
  - **Locations and graph positions.** Structural changes
    `SetEntityLocation { class, entity, lat, lon, alt, shape }` (each field
    a new `Patch<T>`: `Keep`, `Clear` or `Set`; `lat` and `lon` together,
    `alt` only with them, `lat` in [-90, 90], `lon` in [-180, 180], `shape`
    stored byte for byte) and `SetEntityLayout { class, entity, position }`
    (`Some((x, y))`, or `None` to clear; no range limit), outcome kinds
    `location` and `layout` (the entity id). Numbers must be finite; -0.0
    is stored as 0.0. A run of `SetEntityLayout` items (a moved selection)
    is applied as one batch: 1000 moves on a file of 10^4 entities commit
    in 0.08 to 0.16 s (release; 2.4 to 3.8 s item by item).
  - **Class colours.** Structural changes `CreateDisplayMode { name,
    description }` (idempotent, unique by name fold, the name rule of
    `CreateAlternative`) and `SetClassDisplay { mode, class,
    display_status, display_order, font_color, background_color,
    outline_color }` (`display_status` a new `DisplayStatus`: `Visible`,
    `Hidden` or `GreyedOut`, `None` keeps; the other fields `Patch`es),
    outcome kinds `display_mode` (the mode id) and `class_display` (the
    class id). Colours are `RRGGBB` or `#RRGGBB` in any case, stored as
    `#rrggbb`; anything else is refused, naming the class and the column.
    A class left visible with no order and no colour has no row. The
    editor's colours live in the mode `default`; `SetClassDisplay` never
    creates the mode.
  - **Arc direction.** Structural change `SetClassDirection { class,
    direction }` (`direction` a new `ClassDirection { default, parameter,
    parameter_dimension, values }`, or `None` to drop the rule; directions
    a new `Direction`: `None`, `Forward`, `Reverse`, `Both`), outcome kind
    `class_direction` (the class id). Declarative: the class's rule
    becomes exactly the declaration, fixed (no parameter) or a default plus
    the directions mapped to values of one parameter: the class's own, or
    with `parameter_dimension: Some(k)` (1-based) a parameter of the class
    at dimension k, read from the entity's element there (FlexTool:
    `connection__node__node` reads `connection`'s `transfer_method` at 1).
    An entity's direction is the one mapped to its value; with no value, a
    cleared or an unmapped value, the rule's default (never the
    parameter's default); a class without a rule is `none`. Refused: a
    rule that stores rows on a class with fewer than two dimensions (a
    drop or a `none`-only rule there is a no-op), an unknown parameter, a
    dimension past the last, typed by a class set, or without a parameter,
    values without a parameter or a parameter without values, a value of
    a kind the parameter does not declare as a scalar type or outside its
    value list, a value mapped twice, a float, date-time or duration value.
    String values are stored and compared byte for byte. A rule of only
    `none` is no rule.
  - **Common to the four.** Strict names: nothing is auto-created (a class,
    entity, mode or parameter created earlier in the same save counts);
    effects `created`, `updated`, `cleared`, `no_op`, and a save of only
    no-ops makes no commit; everything follows renames. Setting any of
    them and deleting the object it belongs to (or the parameter a rule
    reads, even with the rule re-sent unchanged) in one save is refused. Python structural ops and methods
    `set_entity_location`, `set_entity_layout`, `create_display_mode`,
    `set_class_display`, `set_class_direction` (a key left out keeps the
    field, `None` clears it; the direction as a dict `{"default",
    "parameter", "dimension", "values": [{"value", "direction"}]}`), Rust
    verbs of the same names, and the CLI commands `nodal-db class
    set-display` (`--create-mode` creates the mode in the same commit) and
    `nodal-db class set-direction` (`--default`, `--parameter`,
    `--dimension`, `--map KIND:VALUE=DIRECTION`).
  - **Templates carry class colours and arc direction.** Two optional keys
    on a template class: `colors: {text, fill, outline}` (the display mode
    `default`, created by the apply when needed) and `direction: {default,
    parameter, dimension, values: [{value, direction}]}`, checked as the
    structural changes are (the parameter one the template declares on
    the class, or with `dimension` on the class at that dimension). **An
    absent key is no opinion** (unlike a class's role or description): a
    changed template sets the declared keys exactly and leaves alone the
    colours and direction users set on classes without the key;
    `colors: {}` and `direction: {default: none}` remove them, and `null`
    (a bare key included) is refused. Templates without the keys keep their content hash;
    colour spellings hash alike. `template export` writes both keys, and
    a migration step that drops or moves the direction parameter closes
    every rule naming it; `rename_list_member` renames the member in the
    rules that map it.
  - Presentation rows no longer block deletes: see "Changed".
- **Class shape and size** (for a network graph that draws
  some classes' entities as small marks, such as a `connection` standing
  in the middle of its line). New columns
  `entity_class_display_mode.shape` (how a graph draws the class's
  entities: `hexagon` = a hexagon with the name inside, `dot` = a small
  mark without a label box, `hidden` = no mark, see below) and `size` (how large: `small`, `normal`,
  `large`); NULL = not declared, the client's default (`normal` for the
  size). No CHECK: the core checks the words against
  `types::CLASS_SHAPES` and `types::CLASS_SIZES` (any case, stored in
  lower case; `none` is reserved), so a new word is not a schema change;
  a stored word the build does not know is kept. Shape and size are
  independent. `entity_class_display(mode_name)` returns them as columns
  9 and 10. `SetClassDisplay` gains the `Patch` fields `shape` and `size`
  (a row with only a shape or a size is a row; refused words name the
  class, the column and the words), the Python op keys and method
  keywords `shape` and `size`, and `nodal-db class set-display --shape
  hexagon|dot|hidden|none --size small|normal|large|none`. Template classes take
  the keys `shape` and `size` beside `colors`, with its rules: absent = no
  opinion, `none` removes, `null` is refused; in the content hash only
  when present; `template export` writes them (an unknown stored word is
  left out with a warning). Compaction and the extract carry them; a
  display row never blocks a delete.
- **The shape `hidden` and a class badge.** `CLASS_SHAPES`
  gains `hidden`: no mark in a graph (a relation such an entity is in the
  middle of is drawn as a plain line, and the entity is reached through
  it); it is not the display status `hidden`. A new column
  `entity_class_display_mode.badge` (`on` or `off`; NULL = not declared,
  which a client draws as `off`), built like `size`: checked against
  `types::CLASS_BADGES` (no CHECK), independent of the other display
  fields, column 11 of `entity_class_display(mode_name)`, the
  `SetClassDisplay` field `badge`, the Python op key and keyword `badge`,
  `nodal-db class set-display --badge on|off|none`, and the template
  class key `badge` (absent = no opinion, `none` removes, `null`
  refused; in the content hash only when present; written by `template
  export`). Compaction and the extract carry it; it never blocks a
  delete.

- **nodal-db runs on Windows.** The core, the command line and the Python
  package are built and tested there. A file that another program holds is
  told by the system's error code, whatever the language of the system, so
  it is waited for and reported as `Busy` as on the other systems; compaction
  and extract wait for a program that holds a file for a moment (a virus
  scanner). A checkout of the sources needs no symbolic links.

### Changed

- **`pyarrow` is optional in the Python package (behaviour change).**
  `pip install nodal-db` no longer installs it. `query`, `read_parameter`,
  `read_values` and `parameter_defaults` return its objects and raise
  `ImportError`, which says what to install, where it is missing: use
  `pip install 'nodal-db[pyarrow]'`. Writing and everything on a reader work
  without it.
- **Presentation never blocks a delete (behaviour change).** An
  entity's location (`entity_location`) and graph position
  (`entity_layout`), and a class's display-mode rows
  (`entity_class_display_mode`) and direction rule (`direction_rule`), no
  longer block a `cascade: false` delete: they close with their object,
  are counted in the outcome's `closed_out.per_table` and the preview's
  `cascade.per_table`, and are absent from `blockers`, like metadata
  links (before, a location or a display row made the delete
  `restricted`). The same rule applies to `delete_dependents`. A direction
  rule does block a `cascade: false` delete of the parameter it maps; a
  `cascade: true` delete closes the class's whole rule with it. Purges
  close these rows with a closed object and keep them with a spared one.
- **Group membership is stored as N-D entities, not as membership rows.**
  A group's members are the entities of a membership class, an N-D class
  of role `membership` or `membership_param` whose dimension 1 is the
  group class (e.g. `region__node` over `[region, node]`): add a
  member with `CreateEntity`, exclude it in an alternative with its own
  activation row, remove it with an object delete. Such a link follows
  the element rule like any N-D entity: it is inactive where its group or
  its member is inactive, whatever its own row says. **A group's
  deactivation no longer propagates to its members** (behaviour change);
  a tool that wants "group off, members off" declares `requires` links
  (member, group). Only `requires` links propagate.
- **`scenario_contents` and `scenario_diff` change their columns
  (breaking).** `scenario_contents(scenario, include_inactive := FALSE)`
  returns `(entity, entity_class, active, active_source)`: the `in_group`
  column and the flattening of nested groups are gone, and membership
  links are listed as entities of their class. `scenario_diff(a, b)`
  returns `(entity_class, entity, active_a, active_b)`, one row per
  entity whose activation differs; membership changes show as activation
  changes of membership links.
- **Rust API (breaking for struct literals and exhaustive matches):**
  `StructuralChange::CreateClass` gains `role: Option<ClassRole>`, and
  the template IR's `Class` gains `role: ClassRole` and `relevance`
  (all serde-defaulted, so JSON/YAML inputs are unaffected). New
  `StructuralChange::SetClassRole`, `StructuralChange::SetRelevanceRule`,
  `StructuralKind::RelevanceRule`, `DbError::RelevanceViolation`,
  `types::ClassRole`, `types::RelevanceSource`,
  `types::RelevanceViolation` and `types::ViolationCause`; for the editor
  support above, `StructuralChange::{SetEntityLocation, SetEntityLayout,
  CreateDisplayMode, SetClassDisplay, SetClassDirection}`,
  `StructuralKind::{Location, Layout, DisplayMode, ClassDisplay,
  ClassDirection}`, `types::{Patch, DisplayStatus, ClassDirection,
  Direction}`, and the template IR's `Class` gains `colors` and
  `direction`.
- `CreateClass` on an existing class now refuses a stated `role` that
  differs from the class's role (before, a re-stated class was a NoOp);
  without `role` it stays a NoOp.

### Removed

- **The `membership` table** and everything built on it: the structural
  change `StructuralChange::SetMembership` (Python op `set_membership`)
  and `types::EntityAddr`, the structural outcome kind `membership`, the
  purge scope `memberships` (`PurgeScope::Memberships`, CLI `--scope
  memberships --group-class`), template seed memberships (a template
  with `seed.memberships` fails to load: seed entities of the membership
  class instead), and the read-surface objects `membership_current`,
  `membership_asof`, `membership_resolved`, `membership_flat`,
  `membership_base_flat` and `audit_membership_cycle` (the names stay
  reserved; a file made before this change is of schema 8 or 9 and is
  refused as of another schema version: re-create it). A purge of
  `entities` now reaches the membership links of a purged entity as N-D
  entities of another class (the reach-outside-scope refusal), where it
  used to close membership rows silently.
- The `refinement_classes` core database property and the 0.1.0
  refinement links: `realizes_edge (coarse_id, fine_id)` and
  `audit_realizes_cycle` are replaced by the `requires` role with the
  reverse orientation (a 0.1.0 refinement link (coarse, fine) is a
  requires link (fine, coarse)), `requires_edge` and
  `audit_requires_cycle`; a link now applies per its own activation rows,
  and links are exempt from the element rule. `refinement_classes` is no
  longer a reserved key.
- `verbs::set_class_refinement` / Python `db.set_class_refinement`
  (replaced by `set_class_role`) and the constant
  `verbs::REFINEMENT_CLASSES_KEY`.

### Fixed

- `preview_purge` of an empty list is an empty preview; it was a parser error.

- **Scenario resolution no longer computes every scenario to answer for
  one, nor re-reads every edge per nesting level** (same results).
  `entity_activation_in`, `resolved_value_rows`, `scenario_contents` and
  `scenario_diff` resolved the activation (and `resolved_value_rows` the
  values) of all scenarios before keeping one; they now filter by the
  scenario first. The deactivation fixpoint reads its edges once and
  iterates over the edges into entities with edges out only. On a model
  of 162 000 entities, 133 000 (group, member) pairs of the 0.1.0
  membership table, 51 scenarios and a 100-deep group chain (medians of 5
  interleaved runs on a loaded host): one scenario's activation 12.4 s →
  0.07 s, the chain scenario's 278 s → 0.2 s, every scenario's 271 s →
  5 s, `scenario_contents` 3.6 s → 0.3 s, `scenario_diff` 78 s → 0.3 s,
  the activation-based completeness audits 270-290 s → 5 s. New internal
  macros `deact_edge_in`, `scenario_value_candidate_in` and
  `scenario_value_resolved_in` define the corresponding views (engine
  rules 13-15); `requires_edge_in` and `excludes_violation_in` follow the
  same rules.

## [0.1.0] - 2026-12-09

The first public release, for test users.

### Versions

| Version | 0.1.0 |
|---|---|
| Package (the Rust crates, the `nodal-db` CLI, the `nodal-db` Python package) | 0.1.0 |
| Schema version (the table layout of the files it writes) | 8 |
| Read-surface contract (`SELECT * FROM nodal_read_surface()`) | 1.9 (`contract_major` 1, `revision` 9) |
| Bulk import format (`nodal:format_version`) | 1.0 |

See [Versions and compatibility](https://nodal-tools.github.io/nodal-db/versions/).

**Compatibility policy through 0.x.** The 0.x releases are for test users.
A release that changes the schema version cannot open files of the
previous one: re-create them (`nodal-db init`, then import the data
again). There are no migrations before 1.0.0. These notes say whenever
the schema version, the read-surface `contract_major` or the bulk format
major changes.

### Platforms

- Python wheels on PyPI (`pip install nodal-db`) for Linux x86_64
  (manylinux_2_28, glibc 2.28 or newer) and macOS arm64 (11.0 or newer),
  CPython 3.11 or newer (one abi3 wheel per platform), plus the sdist.
- `nodal-db` CLI binaries for the same two platforms, attached to the
  GitHub release.
- The Rust crates are not on crates.io yet (planned from 0.2).
- The Spine importer (`python/nodal_spine_import`) is not packaged: run
  it from a checkout of the repository.

### Features

- **A database format in DuckDB files**: classes (with multi-dimensional
  classes over other classes), entities, parameters with declared value
  types, value lists, alternatives and scenarios with ranked alternatives,
  entity activation and group membership.
- **Typed value storage, readable with plain SQL**: scalars, dense arrays
  and long (row-per-cell) values over datetime, integer and label
  dimensions; the core picks the storage tier. Any DuckDB 2.0 client
  reads the data through stable views and table macros (the read
  surface), such as `read_parameter`, `value_rows` and `value_cells`.
- **One canonicalizer**: every writer (Rust, the CLI, Python) goes through
  the same pipeline, so the same data always produces the same stored
  bytes and content hashes.
- **Cleared values**: an alternative can state that a parameter has *no
  value* (`ChangeSet::clears` / `api::clear_values` in Rust,
  `db.commit(clears=…)` / `db.clear_values` in Python, the bulk
  `nodal:form = cleared` segment). In scenario resolution a cleared value
  wins or loses by rank like any value and masks the lower-ranked
  alternatives; a deleted value lets them through. The resolution views
  carry a `cleared` column, `resolved_value_rows` leaves cleared winners
  out, and the per-alternative reads show cleared rows unless asked to
  drop them (`drop_cleared`). A clear and a write or delete of the same
  value in one save are refused (`ClearConflict`); a clear an object
  delete covers is refused, or dropped with a `dropped_by_delete` warning
  under `covered_writes="delete_wins"`. The Spine importer imports a null value (and
  a map whose entries are all null) as a cleared value, and leaves a
  single null map entry out with a counted report line.
- **Entity activation in scenario resolution**: an entity is active in a
  scenario by its own activation row of the highest-ranked alternative,
  else by deactivation propagated from a group or a coarse entity of a
  refinement link, else by its class's `active_by_default`; an N-D entity
  with an inactive element (transitively through nested N-D elements) is
  inactive whatever its own row says (`entity_activation_resolved`, or
  `entity_activation_in(scenario)` for one scenario,
  `active_source = 'element'`), as in spinedb_api's scenario filter.
  `resolved_value_rows(scenario)` leaves out the values of entities
  inactive in the scenario; `include_inactive := TRUE` keeps them, and its
  trailing `active` column says which. The id-level views
  (`scenario_value_resolved`, …) list every entity: join
  `entity_activation_resolved` for activity. `scenario_contents(scenario)`
  likewise lists only active entities and memberships in active groups
  unless `include_inactive := TRUE`. A file made by an earlier
  build keeps its older views until a write with this build or
  `nodal-db maintain refresh-views FILE` (Python
  `db.refresh_read_surface()`) refreshes them; until then a plain query
  of `resolved_value_rows` returns the older, unfiltered rows (the
  core's own reads warn; a query using `include_inactive` is retried
  through this build's views).
- **Declared defaults**: a parameter's `default_value` is a declared
  fallback the store never applies; `parameter_default_rows` (Python
  `db.parameter_defaults()`) lists the scalar defaults by name.
- **Append-only history** with as-of reads at any commit; long values are
  diffed per cell, and an unchanged write makes no new version (a call
  that changes nothing makes no commit).
- **One atomic save** (`api::commit` in Rust, `Database.commit` in Python)
  carrying value writes, structural changes (creates, renames, scenario
  rankings, activations, memberships), value and object deletes, purges
  and metadata, with machine-readable warnings and per-item outcomes.
- **Metadata**: sources, licences, roles, key-value pairs and properties,
  linked to objects and to individual values.
- **Templates**: load a vocabulary (classes, parameters, value lists) from
  YAML or JSON, plan and apply updates to a populated database, export it
  back.
- **Maintenance**: purge (versioned close-out of a scope), hard erasure of
  one alternative with a trace, history-free extract into a new file,
  compaction, and read-surface refresh.
- **Bulk import** of Arrow-IPC files (`nodal-db import`), atomic in one
  commit.
- **CLI exit codes**: 0 success, 1 error, 2 usage error (bad
  arguments), 75 busy (retry later); `maintain refresh-views --check`
  also exits 3 (stale) or 4 (newer than this nodal-db).
