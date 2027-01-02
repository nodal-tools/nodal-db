# Architecture

This page maps the system's structure and its invariants, with the
reasoning behind each major decision. It is a map, not the contract:
**the code and the conformance suite are authoritative**. The
executable contract is the
[`conformance/`](https://github.com/nodal-tools/nodal-db/tree/main/conformance)
directory together with the Rust test suite; module-level doc comments
in `crates/nodal-db-core/src/` carry the detail for each component. If
this page and the code disagree, the code wins and this page should be
fixed.

For what nodal-db does from a user's point of view, see
[Features](../features.md) and [Using nodal-db](../usage.md). For the
rules a client tool must follow, see
[Building against nodal-db](building_against_nodal-db.md).
Before changing the schema, core SQL, indexes, sequences, storage or compaction, read [Engine rules](engine_rules.md).

## 1. System shape

One DuckDB file is the database. Around it:

- **`nodal-db-core`** (Rust library,
  [`crates/nodal-db-core`](https://github.com/nodal-tools/nodal-db/tree/main/crates/nodal-db-core))
  — the writer library and the **single canonicalizer**. Every write,
  from any client, ends in this crate.
- **`nodal-db` CLI**
  ([`crates/nodal-db-cli`](https://github.com/nodal-tools/nodal-db/tree/main/crates/nodal-db-cli))
  — `init` (schema embedded at compile time; `--template` loads a
  template right after), `import` (the
  [Arrow-IPC bulk format](arrow_import_format.md)), `erase-alternative`,
  `extract` (a history-free copy into a new file), `maintain compact`,
  `purge`, `maintain refresh-views` and `template load` / `plan` /
  `apply` / `export` (`template apply` runs a template's migrations and
  reconcile). It is the write boundary for clients in languages without
  bindings.
- **Python skin** (`nodal_db`,
  [`crates/nodal-db-py`](https://github.com/nodal-tools/nodal-db/tree/main/crates/nodal-db-py))
  — a thin PyO3/maturin wrapper over the core: it marshals Arrow data in
  and out and translates errors into Python exceptions, with no logic of
  its own. Python *readers* do not need it; they query the SQL views
  with the `duckdb` package.
- **egui editor** — developed in a separate repository, so that it
  cannot reach core internals. It depends on `nodal-db-core`, reads
  through the SQL views and writes through the core API. Its
  per-entity reads (one entity, a few, in one or all alternatives) go
  through `api::read_values` (the `read_values` macro); the bulk display
  of a whole parameter goes through `read_parameter`. *In
  development.*

The API rule is **Arrow in, Arrow out**: values cross the API as Arrow
arrays and plain data, never as a hierarchy of value-object classes.
This is a deliberate one-way decision; it keeps the API identical
across Rust, Python and the bulk format.

## 2. Storage layer: the DuckDB schema

[`schema/`](https://github.com/nodal-tools/nodal-db/tree/main/schema)
holds the executable DDL as numbered SQL files applied in lexical order.
There is one file set and three appliers: `schema/build.py`,
`nodal_db_core::schema_init`, and the compile-time embedded copy used by
the CLI and the Python skin (a census test asserts the embedded list
matches `schema/*.sql`).

- `001` meta (commit log, erasure markers, sequences, database properties,
  the metadata pool, sources, licenses, roles and links) · `010`
  entities/classes/dimensions · `020` alternatives/scenarios · `030`
  parameter definitions · `040` axes (including parametric float and
  datetime axes, and the CRS property) · `050` value tables (three storage tiers
  plus the `_hist` twin of the dense-array tier) · `055` provenance (`run`) ·
  `060` display modes · `065` semantic annotations
- `070`–`130` the read surface: `_current` views, read macros
  (`read_parameter`, `value_rows`, …), scenario and activation
  resolution, completeness, `_asof` history views, and the audit views
  (`audit_health` and others); `130` records the read-surface version.
  Validation is *reporting*, not
  constraints: questionable data is surfaced by audit views rather than
  rejected at write time, so a partly finished model can always be
  stored.
- `900` bootstrap seed.

Design points:

- **Append-only history everywhere** via `valid_from_commit` /
  `valid_to_commit`. A row of the `commit` table is the validity edge:
  every change made in one commit carries that commit's id.
- **Scenario resolution is done in views.** Alternatives are stacked by
  rank, and activation propagation (requires edges, `requires_edge`: the links of the classes whose `entity_class.role`
  is `requires`, never a naming rule, that apply in the scenario by
  their own activation rows) is a recursive view. Group membership adds
  no rule: member links are N-D entities of `membership` classes and
  follow the element rule. The activation rule (own row, propagation, class default, N-D
  elements) has one definition, the internal macro `entity_inactive_in`,
  which `entity_activation_resolved` and `resolved_value_rows` both read. Structural *resolution* lives
  in SQL; value *transforms* stay in tool code.
- **Units and CRS are expressed, never asserted**: they are carried and
  hashed with the data, never converted.

The [schema page](../schema.md) shows the generated table diagram.

The schema is verified by `schema/smoke_test.py`, which
includes hostile-data regressions: it plants corruptions and asserts
that the right constraint or audit fires. Run it with the project-local
`.venv/bin/python`; its DuckDB version must match the engine bundled in
the core (currently 2.0.0).

Engine facts the code relies on (DuckDB 2.0):

- **Files are created in the native 2.0 storage format** (tag `v2.0.0+`
  in `duckdb_databases()`), by every create path: `schema_init`, the CLI
  `init`, the Python skin, compaction's rebuild, and `schema/build.py`
  (gated to DuckDB >= 2.0). Readers need DuckDB 2.0 or newer. The format
  matters for speed: on a 1.5-format file every write to `value_array`
  logs the whole list column to the WAL and stalls the commit on a
  checkpoint; on a native file the same commit takes milliseconds.
  `tests/storage_format.rs` guards this. DuckDB 2.0 still writes an old
  1.5-format file in its old format, so a stale local file keeps the slow
  path until it is rebuilt: `compaction::compact` always writes a native
  file, or re-create the file.
- **A failed statement aborts the surrounding transaction** (DuckDB 2.0
  default: every error invalidates it, including catalog and binder
  errors). Probe-and-continue inside a write transaction is not allowed:
  any "try this statement, fall back on error" step must run before
  `BEGIN` or in its own transaction.
- **Bulk inserts bind one list per column.** Long cells are written as
  `INSERT … SELECT (?::BIGINT[])[u.k], …, u.v_float, … FROM (SELECT
  unnest(?::T[]) …) u`: each per-cell column is one list, and the per-key
  columns (key triple, member binding, axis ids) are short per-key lists
  indexed by a per-cell key ordinal `k`, up to 16 384 cells per
  execution. With the `unnest`s in a FROM subquery rather than in the
  outer select list, a large value inserts about twice as fast. An array
  payload is one bound `?::DOUBLE[]` (a set of arrays, one nested
  `?::DOUBLE[][]`); a materialized axis's child rows are one columnar
  statement per kind. The statement text does not
  depend on the number of cells, so it is prepared once per transaction
  (through the write connection's statement cache, capacity 64). DuckDB
  2.0 parses a statement with thousands of placeholders slowly, which is
  why one placeholder per cell is avoided. Two engine behaviours the code
  relies on: several `unnest`s in one select list zip by position and
  pad a shorter list with NULL **silently**, so every execution first
  checks that each bound list has the chunk's length, and that every key
  ordinal is in range, since an out-of-range `list[k]` also reads NULL
  silently (in every build, failing with `DbError::Internal`); and with
  the default
  `preserve_insertion_order` the rows land in list order, which keeps a
  freshly written long value's rows in canonical cell order. The write
  connection never changes that setting. A cell diff appends the cells
  it inserts after the value's other rows, so a value's current rows are
  in cell order only until its first partial rewrite; compaction's
  clustering restores the order. **Value rows have no physical-order
  contract**: every reader that needs cell order orders by positions
  (`ORDER BY idx1_ordinal, …` on `read_parameter`), and the core's own
  readers sort or key by position.
- **Point lookups are sequential scans; value writes and deletes are
  set-based.** DuckDB 2.0 never scans through a multi-column index (so the
  value tables carry no key-triple index; their one-current unique indexes
  are integrity, not access paths, and their column order is chosen for
  size: the columns that are constant within a value first, the
  highest-fan-out column last, guarded by `tests/long_index_size.rs`)
  nor through any index on a VIRTUAL
  generated column (`cur_name`, `cur_cls`): each per-key value statement
  scans the table, zone-map pruned, at a floor of roughly 0.5–1 ms. So a commit buffers
  its values per tier and writes each buffer in set-based rounds, one
  writer per tier: `history::write_scalars`, `write_longs` and
  `write_arrays`. A round is one probe per tier for the live state
  (scalar first, then long, then array, the per-key precedence) and the
  versions, the per-key close-out for a tier transition, one close-out
  `UPDATE` per retention mode (for arrays: the pre-image copy and one
  `UPDATE` in place, keyed by `array_id`), and one columnar `INSERT`;
  the keys bind as zipped lists. Rounds are bounded at 16 384 keys and,
  for long values, 16 384 cells (262 144 elements for arrays); a larger
  value is a round of its own. A round of one key binds the probes and
  close-outs as point filters, which are cheaper at that size; the long
  insert has one form for every size. A value's axes are deduplicated
  when it is buffered, in value order, so axis ids are minted exactly as
  a key-by-key writer would. A segment's entity names are resolved the
  same way: one lookup per segment (none for names an earlier segment of
  the commit resolved), one columnar `INSERT … RETURNING` for the
  missing ones. All buffers are flushed after the last segment and
  before the deletes, which run as one set-based round too
  (`history::delete_values`): the class, parameter and alternative
  names resolve once per spelling, each class's entity names in one
  lookup, then the three live probes and one close-out per tier and
  retention mode.

## 3. Workspace map

Cargo workspace, three crates: `nodal-db-core`, `nodal-db-cli`,
`nodal-db-py`. Modules in `crates/nodal-db-core/src/`:

| Module | Responsibility |
|---|---|
| `types` | Plain, owned, FFI-friendly data types for the pipeline; the Python skin wraps them directly. |
| `encoding` | Canonical byte encoding of axes and values, and the XXH3-64 content hash. Pure, no database. |
| `canon` | The canonicalization pipeline: NULL elimination → axis derivation → row-major sort → tier. Pure over Arrow arrays. |
| `tier` | Pipeline step 4: the deterministic scalar / array / long decision and payload shaping. |
| `reconstruct` | Dense flat payload → logical long rows; the inverse of `tier`, bit-compatible with the SQL views. |
| `error` | The one `DbError` for the database-facing layer. |
| `schema_init` | Apply `schema/*.sql` in numbered order (`build.py` in Rust) and the embedded schema list. |
| `conn` | Connection discipline: open-work-close, a per-path in-process lock, bounded-backoff retry, write transactions that stamp the commit row. |
| `model_read` | The public `Reader`: one read-only connection on which a whole model is read, the checks of its opening, `query`; in `functions` the reading functions, whose tables `model_read_contract.tsv` fixes. |
| `reader` | What holds a `Reader` together: the kept connection with its path lock, the guard thread (time limit, interrupt), and the one function that sorts DuckDB's error texts. |
| `axis` | Content-verified axis deduplication (the hash narrows, byte equality decides). |
| `history` | The history write protocol: from/to close-out, array `_hist` pre-image, version counter, tier transitions; the columnar-bind bulk inserts; one set-based writer per tier and the set-based delete (rounds per commit). |
| `api` | The public write/read surface: `commit`, `write_parameter`, `write_segments`, `delete_values`, `commit_structural`, `delete_objects`, `preview_object_deletes`, `read_parameter`, `read_values`, `db_identity`. |
| `object_delete` | Close-out of objects and their dependents, driven by one leg registry (cascade, RESTRICT report and preview cannot drift apart). |
| `relevance` | Relevance rules: the static check of a rule against class shapes (one function for the structural applier and the template validator), the one writer of `relevance_rule` rows, and the end-of-save data check every saving path calls. |
| `entity_position` | The one writer of `entity_location` and `entity_layout` (`SetEntityLocation`, `SetEntityLayout`): strict lookup, the patch rules, close + successor, the db-free checks `prepare_structural` runs. |
| `entity_layout_set` | The set path of a run of 20 or more consecutive `SetEntityLayout` items: one snapshot, a Rust simulation with the item rules, at most four writes (identical rows and outcomes, tested). |
| `class_display` | The one writer of `display_mode` and `entity_class_display_mode` (`CreateDisplayMode`, `SetClassDisplay`), `canonical_color` (the `#rrggbb` form) and `canonical_word` / `expected_words` (the one check of a shape, size or badge against `types::CLASS_SHAPES` / `CLASS_SIZES` / `CLASS_BADGES`), shared with the template loader, reconcile and export. |
| `class_direction` | The one writer of `direction_rule` (`SetClassDirection`): the db-free shape checks (shared with the template validator), the class / parameter / value-list checks, the declarative row diff. |
| `structural` | The structural (non-value) write path: create/rename alternatives and scenarios, scenario ranking, activation, entity / class / parameter creation, and class / parameter renames and description revisions (with the per-call rename checks and the rewrite of the name-keyed template documents). |
| `verbs` | Idempotent single-purpose write verbs (`ensure_entity`, `set_scenario_alternatives`, …) used by template migration programs and importers; thin wrappers over the `structural` and `api` paths. |
| `erasure` | Hard erasure of one alternative's data, with an `erasure_marker` trace, in one transaction. |
| `compaction` | Physical repack: rebuild into a fresh file, full-content self-check, atomic rename. |
| `extract` | History-free extract: a new file with the content valid at one commit, the referenced axes only, and a `kind='horizon'` erasure marker; the source is only read. |
| `rebuild` | Crate-private machinery shared by `compaction` and `extract`: the per-table catalog maps (insertion order, generated columns, clustering keys, extract selection classes), the read-only source attach, the sequence restore, durability helpers. |
| `template` | The template loader: parse and validate the YAML/JSON template format, load into a fresh database, reconcile against a populated one (plan / apply with hints and `run:` migration programs), export. |

`crates/nodal-db-cli/src/`: `main` (verb dispatch), `template` (the
`template` subcommands), and `import`, the Arrow-IPC reader. `import` is
a *thin structural adapter*: it decodes the container, upcasts
timestamps, expands dense segments and makes one `write_segments`
call. It never canonicalizes anything itself.

The core re-exports its `duckdb` crate (and thus `duckdb::arrow`) so
downstream code compiles against exactly one Arrow version. The CLI's
IPC reader needs Arrow's `ipc` feature, which `duckdb` does not enable,
so the workspace adds a direct `arrow` dependency pinned to exactly the
version `duckdb` re-exports; Cargo unifies the two into one crate. A
`duckdb` upgrade therefore means bumping `duckdb`, `arrow` and
`arrow-pyarrow` together (see the comments in the workspace
`Cargo.toml`).

## 4. The write path and the one canonicalizer

**Invariant: never add a writer path that bypasses the canonicalization
pipeline.** The tier and the canonical encodings are deterministic
functions of the data. Two independent canonicalizers drift, and drift
breaks history diffs, axis deduplication, and byte equality between
writers. Hence there are exactly two write boundaries: the
`nodal-db-core` API in-process (directly or through the Python skin),
and `nodal-db import` for everything else. Both end in the same code.

The pipeline:

1. **NULL elimination** — NULL means absent. There is no "present but
   null" cell, so a writer that sends explicit NULLs and one that omits
   the tuples produce the same result. Value cells are read here too:
   value floats are normalized (see below), and a timestamp (value or
   coordinate) outside the store's range, 290309 BC to 294247 AD
   (DuckDB's TIMESTAMP span), is rejected rather than stored.
2. **Axis derivation** — axes come *from the data*: the distinct present
   coordinates per dimension, sorted by kind. Regular progressions are
   always stored in parametric form (start, step, length). Label
   ordinals come from the caller's ordered domain (an in-process
   argument, or the `nodal:label_domain` field metadata in the bulk
   format).
3. **Row-major sort** in declared-dimension order.
4. **Tier decision** — rank 0 → scalar; rank ≥ 1, float-valued, full
   Cartesian grid → dense array; otherwise → long (one row per cell).
   The *library* decides; callers never pick a tier.

Then come content-verified axis deduplication (`axis`) and the history
write protocol (`history`), all inside one atomic, conflict-retried
commit whose `commit` row is the validity edge. Name resolution on the
value path **auto-creates missing names with a loud, machine-readable
warning**: end-user tools choose their own policy, and the library
neither guesses silently nor hard-blocks. The structural path resolves
strictly and errors on a missing referent.

**Unchanged writes are skipped.** Before it closes out or inserts
anything, the history protocol compares each value with the key's
current stored value, in the same probe statements it already runs
(scalar: the grouped scalar probe; long: the per-position probe that is
also the version source; array: the narrow live probe as a prefilter,
then the payload by `array_id`). The comparison is on the *stored
columns*, not on a second canonicalization or a hash: the new side is
exactly what the encoder would insert, the stored side is read raw, and
equal means the same tier, binding (`parameter_type_id`), axis ids, and
per row or cell the same `value_kind` and payload bits, with the row's
content retained. For arrays the live probe also reads the stored payload
hash (`content_hash`, XXH3-64 of the payload's element bits): a stored
hash that differs from the new payload's proves "changed" without
fetching the payload, but only the bytes prove "unchanged" (a matching
or NULL hash falls through to the byte compare), so a wrong stored hash
costs one version, never a write. Every doubt errs toward "changed": a
false "changed" costs one extra version, a false "unchanged" would
silently drop a write. A long value is diffed cell by cell: when every current cell
shares one set of axis ids, one value kind and one binding, equal to
the new value's, only the changed and removed cells are closed out (one
UPDATE joined on the bound positions, in chunks of 16 384) and only the
changed and added cells are inserted; otherwise, or when every cell
changed, the whole value is closed by the key-level UPDATE. A one-key
diff that closes more cells than it keeps (at most 16 384 kept) closes
"every current cell but the kept ones" instead, an anti-join at the
key-level UPDATE's per-row cost. The
per-position probe streams the stored cells through Arrow into a
compact position-sorted vector (32 bytes per cell, no per-row string;
about 180 MB for a 4.6 million-cell value) and the diff is a sort-merge
with the new value's cells, which canon emits in position order. On
top, `commit` and its wrappers make no commit for
a call that provably changed nothing (every item reported a known
no-op: unchanged values, deletes that found nothing, structural no-ops,
object deletes that found nothing, no auto-create); the transaction is
rolled back and the report carries `commit_id` 0, so the head and the
polling cookie do not move. The check is an allow-list, so a new
outcome or channel commits until it is classified. A write and a delete
of the same value in one call is refused up front, and so is a write
of a value that an object delete in the same call would cascade over
(the cascade closes only rows older than the commit, so it would keep
the cells the write just inserted). A caller can opt out of both
refusals with `WriteOptions::covered_writes = DeleteWins`: the deletes
are then resolved inside the transaction before the first segment and
every write they cover is dropped before it is resolved or buffered
(reported as a `DroppedByDelete` warning, which the no-op check treats
as a no-op), so the cascade never meets a row this commit wrote. The
drop stands only if a covering delete takes effect (a value delete, or
an object delete that ends `Deleted` or whose target did not exist);
otherwise, as for a RESTRICT delete that ends `Restricted`, the call is
refused and rolled back. Under either policy an object delete that
reaches an object a structural change of the same call created, renamed
or revised is refused, since the same-commit guard would leave the row
that change wrote live. Direct `history`
callers in their own transaction still commit.

**Entity renames and element tuples.** Entity rows are the largest
identity table (10^5 to 10^6 rows), so their structural writes avoid
per-item scans. `RenameEntity` has one revision site
(`template::reconcile::revise_entity_row`): the current row is read
through the fenced name index (`api::ENTITY_ROW_LOOKUP_SQL`, which also
returns its `rowid`; see engine rule 3), closed by that `rowid` guarded by
its id, span and current-row filter, and followed by a same-id successor
at `version + 1`; a row this commit wrote is edited in place. Closing by
`rowid` stays fast as successor rows widen the `id` zone maps at the
table's tail (measured on 10^6 entities after 10^5 revisions: about
2.6 ms per close, against 4.5 ms by `id`). A run of 20 or more
consecutive `RenameEntity` items takes a set path
(`entity_rename_set`): one statement reads every name the run can look
up, the items are checked in Rust against that snapshot and the run's own
changes with the per-item rules and messages, and one set close, one
insert and one in-place update write the rows (10^4 renames: about 3 s
instead of 90 to 140 s). Per-item and set paths write identical rows
(tested). A run of 20 or more consecutive `SetEntityLayout` items (a
moved selection) takes the same kind of set path (`entity_layout_set`):
one entity snapshot, one read of the current layout rows and their
highest closed versions, a Rust simulation with the per-item rules, then
at most four writes (close, delete, in-place update, insert). 1000 moves
on 10^4 entities: 0.08 to 0.16 s instead of 2.4 to 3.8 s item by item
(release). Any name the snapshot cannot resolve sends the whole run
through the per-item path, so errors are the per-item ones. N-D entity creates enforce one live entity per element tuple
per class through a per-call tuple index (`entity_tuple`): the first N-D
create of a class loads only the tuples whose first element is among the
call's creates of that class (one statement, after resolving those
element names by fenced lookups below 20 names or one set statement
from 20), so the guard costs a constant number of statements per call
and class. The template executor uses the same index as a backstop
behind the plan's seed skips.

Canonical encodings: axes and values serialize to a pinned byte layout
hashed with **XXH3-64, seed 0**. The hash is only an accelerator:
deduplication narrows by hash and then compares bytes, so a hash
collision can never attach values to the wrong axis. An array value's
payload hash is stored on its row (`value_array.content_hash`, and in
`value_array_hist`) and only narrows the skip-unchanged compare
("Unchanged writes are skipped", above). The byte layouts are pinned by
the vectors in
[`conformance/encoding_vectors`](https://github.com/nodal-tools/nodal-db/tree/main/conformance/encoding_vectors)
and
[`conformance/value_vectors`](https://github.com/nodal-tools/nodal-db/tree/main/conformance/value_vectors).

## 5. Value model

- **Three storage tiers, one logical shape**: values with no index as
  scalars (`value_scalar`); float values on a complete grid as a dense
  array, one flat row-major `DOUBLE[]` per value against shared axes
  (`value_array`); everything else (incomplete grids, non-float values)
  in long format, one row per cell (`value_long`). Both the dense array
  and the long tier go up to four dimensions. The schema also has a
  `BIGINT[]` column on `value_array` for integer grids, which the read
  views decode but the core does not write yet, so integer values use
  the long tier. Readers never see the tier; the views present one long
  format. See [storage tiers](../features.md#storage-tiers), and
  [Design rationale: value storage](design_rationale.md) for the
  alternatives considered and the performance trade-offs.
- **Axes are content-addressed and immutable**, in the spirit of CF
  coordinate variables: shared by foreign key, deduplicated by content,
  parametric where regular so reconstruction is bit-exact. The
  parametric float-axis reconstruction rule (no fused multiply-add,
  fixed operand order) is evaluated in two places, the SQL views and
  Rust, so it is pinned by a conformance fixture whose inputs give a
  different result under FMA.
- **History is a hybrid**: scalar and long tiers version rows in place
  with from/to commits; the dense-array tier keeps only live rows and copies
  pre-images to a `_hist` twin, entirely in SQL so the engine guarantees
  atomicity. Version counters are partitioned per tier per key and
  checked by the `audit_history_tiling` view.
- **Dense arrays are fetched by `array_id`.** DuckDB uses an index scan
  only for a single-column key, so `value_array` has a surrogate
  `array_id` primary key next to the `UNIQUE` key triple. The writer
  resolves a value's `array_id` on narrow columns and keys every
  statement that touches the list payload (the pre-image copy, the
  in-place update, the delete) by it; the read macros do the same with a
  self-join. `array_id` is a physical handle, never canonical content: it
  is minted only by its sequence (through the column default for a
  one-key write; a set-based round draws its ids from the sequence first,
  sorts them and assigns them in input order, so they are the ids
  key-by-key inserts would mint), never updated, copied verbatim
  into `_hist` and by compaction, and checked by
  `audit_array_id_coherence` (one id, one key triple). Its sequence steps
  by 2, which keeps id sets non-contiguous so lookups use the index.
  Compaction re-creates sequences with their full specification
  (increment included) so the stride survives.
- **Single-key indexes are used only behind a fence.** DuckDB 2.0 scans
  through an index only when the scan carries that one filter and nothing
  else that statistics cannot drop. Single-name entity lookups therefore
  query the `ix_entity_lname` expression index (`lower(name)`) alone in a
  subquery fenced by `OFFSET 0` and apply the class and current-row
  filters outside it (axis dedup does the same with `axis_hash` and the
  axis kind). That is an optimizer behaviour, not a documented contract, so
  `crates/nodal-db-core/tests/entity_name_index_scan.rs` checks the
  production statements with `EXPLAIN ANALYZE` on a fixture with several
  classes and closed-out rows, next to an unfenced negative control.
  Every other plain index was dropped; a new one needs such a guard.
- **Float normalization**: the canonicalization pipeline stores every
  `-0.0` as `+0.0` and every value NaN as the one quiet NaN
  (`0x7ff8000000000000`), using the same function the canonical encoding
  uses, so stored bits and content hashes cannot disagree. NaN is a legal
  *value* but never a legal axis coordinate.
- **Text normalization**: identifiers are NFC, data text is bytes. Names
  (classes, entities, parameters, alternatives, scenarios, value lists,
  units, class sets) and index labels are converted to Unicode NFC
  (Unicode 16.0.0) at the writer boundary, before any comparison,
  lookup or store, by the one function `text::nfc` that the encoder also
  uses; NFC-equal spellings are one identifier and read back in NFC.
  String values, list members, descriptions and messages are stored and
  compared byte for byte. A write that normalized something carries a
  `TextNormalized` warning. The axis writer refuses an axis with a
  non-NFC or repeated label (a path that bypassed canon). The
  normalization data is vendored (`conformance/unicode/`): a test checks
  the pinned `unicode-normalization` crate against it for every code
  point, and the Python oracle normalizes with its own code over it, so
  neither depends on a platform's Unicode version.
- The rank cap is 4.
- **Cleared values** (`types::CLEARED_KIND`): a value can also be
  *cleared*, a scalar-tier row with `value_kind = 'cleared'`, every
  `v_*` NULL and no member binding, meaning "this alternative has no
  value". It is not a NULL cell (NULL ≡ absent still holds for cells):
  it is a value with no measure, written only by the scalar writer
  (`history::ScalarWrite { value: None }`, encoded by `VCols::of_opt`,
  the one encoder) from the `clears` channel of `api::commit`. Because
  it is an ordinary scalar row, history, tier transitions (a clear over
  an indexed value closes that tier in the same commit), skip-unchanged,
  retention, erasure, compaction, extract, purge and object delete need
  no code of their own. Resolution treats it as a candidate like any
  value; a cleared winner means the scenario has no value. Clears resolve
  their names strictly (no auto-create, `DbError::ClearUnknownReferent`)
  after the segments of the call, and join the commit's scalar buffer.
  Defaults: a `default_value` is a declared fallback the store never
  applies (`parameter_default_rows` lists the scalar ones).

## 6. Concurrency and connection discipline

**Invariant: hold connections per operation, never long-lived.**
DuckDB's file lock is symmetric: while any read-write connection is
open, other read-write *and* read-only opens fail, and an idle read-only
handle (a GUI, a notebook) blocks a writer's read-write open just as
much, starving every commit. So everything is open → work → close:

- `conn::with_write_txn` holds the read-write lock only for the span of
  one commit; `with_read` opens a fresh read-only connection per query.
- Both refuse a path that is not an existing file before opening it (a
  read-write open would otherwise create an empty database), and a write
  whose `commit` insert fails on a file without a `commit` table reports
  "not an initialized nodal-db database" instead of DuckDB's catalog error.
- Change detection is **commit polling**: a poller makes a short
  read-only query of the newest commit id between writer commits. There
  is no notification channel and no long-lived watcher connection.
- **Optimistic concurrency is a write option, not a poll.** A writer that
  read the database at commit `c` and wants to write only if nobody
  committed since passes `WriteOptions::expect_commit = Some(c)` (the
  `api` entry points; `conn::TxnOptions` for a raw transaction). The check
  runs inside the write transaction, right after `BEGIN` and before the
  `commit` row: if the head (`COALESCE(max(id), 0)`) is not exactly `c`,
  the transaction rolls back and the call fails with `DbError::Stale
  { expected, found }`, with nothing written, no commit row and no
  sequence value used. The rule is `!=`, so a file replaced or restored
  under the caller (head below `c`) is stale too; compaction preserves
  commit ids and never is. The check and the write share one transaction
  under the exclusive file lock and the per-path mutex, so no commit can
  land between them; a separate pre-commit poll could not give that.
  `Stale` is never retried. The template apply's plan→apply guard
  (`ApplyOptions::expect_commit`) uses the same check.
- Contention is *defined behavior*: bounded-backoff retry, surfacing as
  `DbError::Busy` rather than a panic or hang. The write-conflict retry
  matches on the `Conflict` substring, because DuckDB's exact message
  depends on the operation (`Conflict on update!` for an UPDATE,
  `Conflict on tuple deletion!` for a DELETE).
- **In-process serialization**: DuckDB's file lock excludes other
  *processes* only. Two threads opening the same file get independent
  database instances whose commits can silently merge or be lost. Every
  open-use-close therefore first takes a process-global per-path mutex.
- **A reader is one operation.** `model_read::Reader` is the one thing that
  holds a connection over several calls, because a model read must see one
  state. What keeps the invariant true is its time limit (600 s by default):
  a guard thread stops the running query and closes the file, also when no
  call runs. The reader keeps the per-path lock with the connection, so the
  lock is an object (`conn::PathLock`) that can be moved between threads and
  released by the guard thread, not a `Mutex`. Another ordinary call is
  waited for as long as it runs; a reader for 1.9 s, then `DbError::Busy`
  with `BusyHolder::ThisProgram`.
- **Nothing opens the file a second time under a reader**, not even to look
  at its first bytes. POSIX `fcntl` locks belong to the process: closing
  *any* descriptor of the file drops all of them, and another program could
  write under the reader. So reads are refused as well as writes, and the
  reader's own checks that need the bytes run only after a failed opening,
  while it holds the per-path lock and no connection.
- **A fork** gives the child the memory of the lock and the reader, but not
  the `fcntl` lock or the guard thread. The per-path lock therefore notes
  the process id (the parent's is free in the child), and a reader of the
  parent refuses its calls there and is never closed there.

The model is single-writer. If this proves insufficient, the intended
next step is a serving process that owns the file, not a change to the
discipline. The client-side rules are in
[Using nodal-db](../usage.md#connection-discipline).

## 7. Deletion, erasure and the change model

Value deletes, structural changes, object deletes, purges and metadata
ride the same atomic commit as value writes (`api::commit`, which
every wrapper calls). The order inside
the transaction: structural changes, value writes (segments, then
clears), value deletes, object deletes, purges, then the metadata channel (`metadata.rs`): pool creates
and revisions, the keep / set / clear statements and value-link items,
object links, pool deletes. The write path records which values got a
new version (only for targets that carry value links, read once per
attempt), and the metadata phase refuses a changed annotated value
without a statement. Value links belong to a value version: a new
version closes them and a keep reopens them at the same commit, so link
spans tile with value versions. Metadata links never block an object
delete; they close with the object through the same registry legs.
Blocking is a property of the leg (`DepLeg::blocks`), not of its table:
the presentation an object carries (an entity's location and layout, a
class's display-mode rows and direction rule) closes with it without
blocking, while a direction rule's leg to the parameter it maps blocks. `property.rs` is the one writer of
`database_property`, `metadata.rs` of the other metadata tables. Object deletion
(alternative / parameter / entity / class) closes out the object row and
its dependents via one **leg registry**, so the preview counts, the
RESTRICT report and the cascade updates are generated from the same
table and cannot drift. Deletes are close-outs: history survives.

**Purge** (`purge.rs`) runs the same leg registry in **set form**.
Every leg holds a predicate template (key column, optional indirect
table, optional filter), rendered per id (`= ?`, what the object delete,
its preview and erasure run) or against a transaction-local `TEMP` id
table; the set form shares the per-id form's SET list and same-commit
guard, so a scope of any size closes in O(legs + depth) statements. Per
request the purge fills two sets per object kind: the **dependent set**
(the scope, grown by the cascade edges in an iterative frontier) and the
**close set** (the dependent set minus the call's survivors: what it
names, creates or writes, spared upward to what their identity
references). The close set drives object rows and identity legs; the
dependent set drives dependent legs, each with the survivor anti-join of
its grain (value keys, activation pairs, rankings);
descriptors of vocabulary and an entity's attachments (location, units,
metadata links, annotations) run over the close set, so a spared object
keeps them. The frontier of the
close set reaching a survivor is an internal error. Values close through
a predicate-scoped statement per tier and retention mode, on the same
SET lists `history.rs` closes every value with (one close-out
definition), with retention per definition read before any close and
arrays copied and deleted by `array_id`. The preview counts the same
steps' rows instead of running them.

Template reconcile classifies removals by the commit that closed them:
every template-apply and migration-step commit writes the reserved
metadata key `template_applied_commit` (a `run:` program's progress
commit records its commit range), and a declared class, parameter or
value list closed by any other commit is *removed locally*, which blocks
a changed apply until `recreate_removed`. A local close of vocabulary
also withdraws `template_content_hash`, so the same template replans.

**Relevance rules** (`relevance.rs`) are checked once per save, after
the purges and before the metadata channel, by `relevance::check(conn,
c)`, which every saving path calls (`api::commit`, `ensure_entity`, the
template apply and each of its migration steps). Like a deferred foreign
key, the check is order-independent: it reads what commit `c` touched
from the rows (entities created or closed at `c`, rules changed at `c`),
not from per-call bookkeeping, and runs one anti-join per affected rule.
A file without rules pays one probe statement. A save that leaves an
entity without support fails with `DbError::RelevanceViolation` and
rolls back; the save-level `delete_dependents` option widens the save's
deletes to those entities instead.

What cascades is decided by one question: does the delete punch a hole
in a live N-dimensional container? The cascade follows those edges and
the preview shows the full blast radius before anything is written.
In-place structural *reshape* (changing a parameter's dimensions while
keeping its values) is not supported; the supported route is close-out
and recreate.

**Invariant: history is append-only, with one sanctioned exception.**
Rows are closed out, never updated in place. Physical removal exists
only as `erasure::erase_alternative` (CLI: `nodal-db erase-alternative`),
which removes every row keyed on one alternative, of any validity, and
writes an `erasure_marker` row in the same transaction. The removed
rows carry no close-out edge; the marker is their trace. The `commit`
log, the alternative's identity row (closed, not removed), `run`
provenance and axes are retained. As-of reads that would silently span
removed content fail loudly on the marker. History may be removed with
a trace; it may never be rewritten. Erasing is intended for discarding
results that are about to be regenerated, not for curated input data.
See [erasure with markers](../features.md#erasure-with-markers).

The other writer of `erasure_marker` rows is the history-free extract
(`extract::extract`), and it removes nothing: it never writes its source.
It builds a new file whose lineage is "the source's commits up to H,
then the extract commit E", and records what that file leaves out with a
`kind='horizon'` marker (`horizon_commit` = H, `continuation_db` = the
source's identity) in E. The new file becomes visible (by a no-clobber
publish) only after that marker is written. Version counters are kept
as they are, and `audit_history_tiling` is horizon-aware per key.

## 8. Compaction

DuckDB's single-file storage never shrinks the file, so
`compaction::compact` rebuilds it: create a fresh temporary database
with the schema, attach the original read-only, copy every base table in
foreign-key order (clustered with current rows first, see below), restore sequence
state, run a full-content self-check, fsync, and atomically rename over
the original. It is non-destructive (all history, commits and axes
survive at the query level) and crash-safe by construction: the original
is only read until the final rename. The one exception comes first: a
`<db>.wal` left by a writer that crashed after committing is folded into
the original before anything is copied (a read-write open, `CHECKPOINT`,
close: DuckDB's own crash-safe recovery), never deleted. A WAL that
cannot be replayed or removed refuses the compaction with
`DbError::UnreplayableWal` and touches nothing: on DuckDB 2.0.0 a
foreign WAL or an older generation of the file's own WAL fails the
read-write open, a WAL with an unreadable header survives the
checkpoint, and any other failed open or checkpoint (a read-only file, a
WAL held open on Windows) lands there too. An ordinary write would
discard an unreadable-header WAL anyway; compaction refuses all the
same, since only a person can tell whether a WAL matters. A WAL that
appears while compacting (another process wrote) aborts the compaction
before the swap with the retryable `DbError::Busy`. So the swap never
removes a WAL, and no crash can leave the original without its WAL's
commits. Compaction holds the per-path lock
for the whole operation and runs outside any write transaction, so a
failed compaction can never roll back a commit.
`erasure::erase_alternative_and_compact` chains an erase with a compaction.
The CLI verb is `nodal-db maintain compact`; Python has
`Database.compact()`.

**When to compact: `compact_if_due`.** Two costs grow between
compactions. The file accretes dead blocks (every commit's checkpoint
strands some), and every read-write commit-checkpoint cycle adds a
roughly constant cost (≈1.2 ms, measured) to every *later* open of the file, while
barely moving its byte size. `compaction::compact_if_due(db, policy,
head)` gates on both, cheapest first:

1. no usable baseline ⇒ compact (establishes it);
2. the byte gate: the file is at least `growth_factor` (3.0) times its
   size right after the last compaction ⇒ compact;
3. the commit-count backstop: at least `N` commits since the last
   compaction ⇒ compact. `N` is 60 for files up to ≈180 MiB and grows with
   the size to 100 from ≈560 MiB (`size_scaled_max_commits`: the amortized
   optimum √(2·C/g) with the repack cost C estimated from the size and g =
   2.4 ms per commit for a save's two opens, clamped to 60..100). The
   per-open growth does not shrink with the file size (≈+63 ms after 50
   commits and +108 ms after 100 on both a 20 MiB and a 96 MiB file), so
   the clamp sets the open-time budget: at most ≈+70 ms (N = 60) to
   ≈+110 ms (N = 100) over the compacted open. This middle setting is
   preferred over a tighter budget (N = 30..40, ≈+50 ms): it trades
   somewhat slower opens for fewer multi-second repacks of large
   files. A head below
   the recorded commit means the baseline belongs to another file
   (restored or replaced) ⇒ compact. The backstop works around a DuckDB
   catalog growth issue
   ([duckdb/duckdb#27808](https://github.com/duckdb/duckdb/issues/27808)),
   the source of the per-open cost above.

The baseline lives in a sidecar file `<db>.compaction-baseline` (two
lines, `bytes=` and `commit=`), never in the database: a `metadata` row
would need a commit of its own. Every repack and every extract writes
both values, the commit read on the new file itself. A sidecar written
by an older build (bytes only) is adopted with the current head, not
compacted. The no-op path is two `stat`s and a sidecar read when the
caller passes the head (the editor passes the commit id of the save it
just made); with `head = None` the gate opens the database read-only
once to read it (the CLI's `--if-needed`, Python's
`compact(if_needed=True)`). A failed repack updates nothing, so a
per-save caller holds a `compaction::CompactionBackoff`, which skips the
gate for `max(5, N/5)` commits after a failure instead of retrying a
1-9 s repack on every save. `CommitBackstop::Off` in the policy leaves
the byte gate alone.

**Clustering order.** The copy sorts every versioned table by
`(valid_to_commit IS NULL) DESC, valid_to_commit, <keys>,
valid_from_commit` (`rebuild::cluster_order`): the current rows form one
contiguous prefix in key order (they all tie on a NULL `valid_to_commit`),
and the closed rows follow, grouped by the commit that closed them. The
first cut sorted the closed rows by key, which interleaves the versions of
every cell. On a history-heavy long table that made compaction *grow* the
file (1.81 → 2.94 GB at 228 M rows), for two reasons. DuckDB keeps a
hidden persistent index (an ART) for every `REFERENCES` constraint, not
listed in `duckdb_indexes()`, and with one commit's row ids scattered the
two commit-FK indexes of `value_long` grew about 9×. And the commit
columns and `version` lost their run-length encoding. By close commit,
the same file compacts to 1.38 GB. The trade: a closed row no longer sits
next to the other versions of its cell, so key-filtered history reads
prune less, and the closed rows gain min/max pruning on
`valid_to_commit`. The size is pinned by
`tests/compaction.rs::compact_shrinks_history_heavy_long_table` and
measured by `benches/compaction_size.rs`.

**Size guard.** Before the swap, the rebuilt file's on-disk size (after
its checkpoint and close, so its WAL is empty) is compared with the
source's, both measured as the file plus its WAL
(`compaction::keeps_original`). The growth and no-baseline triggers
(`compact_if_due`) keep the original when the
rebuild is not smaller. The commit-count backstop keeps it only when the
rebuild is strictly larger: the backstop exists to reset the per-commit
open cost, which barely shows in the byte size, so an equal-size rebuild
still pays off and is swapped in (with a `warning`). A kept original
deletes the temporary file and still resets the baseline to the
original's size and the head, so the commit backstop waits another `N`
commits instead of repeating the repack on every save. The report says
`swapped: false`, `kept_original: true`, with the discarded size in
`bytes_rebuilt` and a `warning`. Keeping the original is the same path
as a failed self-check: the original is never written. An explicit
`compaction::compact` (the CLI's `maintain compact` without
`--if-needed`, Python's `compact()`) swaps anyway and sets `warning`.

A full compaction of a very large history-heavy file takes minutes
(about 6 minutes at 1.4 GB, 228 M long rows), most of it the per-row
foreign-key checks of the copy. A per-save caller must not run
`compact_if_due` on its UI thread.

The history-free extract (`extract::extract`, CLI `nodal-db extract`)
uses the same rebuild machinery (the crate-private `rebuild` module) to
build a *new* file instead of replacing the original: each base table
has a selection class (commit log, trace tables, versioned rows, the
array tier, axes), the selection SQL is generated from that map and used
both for the copy and for the self-check, only the axes the carried
values reference are copied, and the sequences are restored to the
source's state. Before it writes its own commit it compares every
table's selection with the copy and the joining views (resolution
and activation, effective units) between source and copy.
The new file is published with a hard link, so an existing file is
never replaced. Table macros are never called through the attached
source: DuckDB would resolve them in the copy's catalog. Compaction
never consults the extract's selection map, so a schema change can not
make a compaction on the commit path fail on it.

## 9. Testing

Three legs, run through `just` (`just` is the quick gate, `just full`
the release gate that adds the `#[ignore]`d slow tests and benchmarks):

1. **Schema smoke suite** (`.venv/bin/python schema/smoke_test.py`; it
   prints its own pass count): builds a demo model, exercises resolution, activation,
   history and audits, then plants hostile-data corruptions and asserts
   that the right constraint or audit fires.
2. **Rust suite** (`cargo test --workspace`): unit tests, integration
   tests in
   [`crates/nodal-db-core/tests`](https://github.com/nodal-tools/nodal-db/tree/main/crates/nodal-db-core/tests),
   and end-to-end CLI tests that drive the real binary.
3. **The conformance suite is the executable contract.**
   [`conformance/`](https://github.com/nodal-tools/nodal-db/tree/main/conformance)
   holds encoding vectors, value vectors, pipeline cases,
   history-protocol cases (all six directed tier transitions),
   reconstruction fixtures, and an independent Python oracle that checks
   that a second implementation produces identical bytes.

The benchmark gate lives in `crates/nodal-db-core/benches/`, with
results recorded in
[`benches/RESULTS.md`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/benches/RESULTS.md);
it is re-run at each DuckDB upgrade. Dense-array point reads go through
the `array_id` index: `read_parameter_dense` and `value_cells` resolve
the key triple to `array_id` on narrow columns, then fetch the list
payload by an index scan. The rendered point reads `read_value`,
`read_values` and `value_rows_for` fold the resolved ids into one list
first, so they stay on the index for 0 to 50 value hits, including a
value that does not exist and a parameter with no arrays. Reads of more
than 50 values at once still scan the payload of the whole table, as do
point reads through `value_rows` and `value_array_asof`, whose outer
filters never reach their scans; a point read through `read_parameter`
reads every array of its parameter. The
index-scan choice is made at run time and depends on engine heuristics,
so `crates/nodal-db-core/tests/array_id_index_scan.rs` and
`point_read_index_scan.rs` check it with `EXPLAIN ANALYZE` on every
`cargo test`, including negative controls that show the fallback for
dense ids and for 51 keys ([engine rules](engine_rules.md) §2 and §6).

Coordinates are rendered without expanding axes: a read computes a
parametric coordinate from the cell's own position with the scalar
macros `axis_param_ts`, `axis_param_num` and `axis_param_coord`, and
joins stored (child-table) positions only for the axes current values
use (`axis_position_stored_in_use`). `axis_position`, every position of
every axis, is built from the same blocks and serves audits, extract and
users. Before this, every `value_rows` and `read_parameter` call paid for
every axis in the file. `crates/nodal-db-core/tests/axis_render_scaling.rs`
checks that the work of each read does not grow with axis positions, and
`axis_render_equality.rs` that the rendering is bit-identical to the
expansion it replaced ([engine rules](engine_rules.md) §7).

CI runs `cargo test --workspace` and the schema smoke suite.

## 10. Status

For the current state of the code, see the
[commit history](https://github.com/nodal-tools/nodal-db/commits/main),
the [Releases page](https://github.com/nodal-tools/nodal-db/releases) and
the [CI runs](https://github.com/nodal-tools/nodal-db/actions/workflows/ci.yml).
The components described on this page are implemented except for the
following:

- **In development**: the editor (separate repository).
- **Planned**: pruning history in place
  (an extract is the supported way to drop history today).
- **Not planned for now** (design left open, no code): a serving
  process, value inheritance, symbols, structured units, in-place
  reshape.

