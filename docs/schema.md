---
hide:
  - toc
---

# Schema

nodal-db is a DuckDB schema plus a Rust core that writes into it. The
schema lives in [`schema/*.sql`](https://github.com/nodal-tools/nodal-db/tree/main/schema),
applied in file order by `schema/build.py` (the Rust core embeds the same
files). It is domain-agnostic: "node", "unit" or "generator" are not tables
but `entity_class` and `parameter_definition` *rows*, loaded from a
template.

The diagrams and view tables on this page are **generated** from that DDL
(`scripts/docs/gen_schema.py`), so they track the schema exactly; CI fails
if they go stale.

## Layers

The DDL files form layers, each building on the ones before:

| Files | Layer |
| --- | --- |
| 001_meta | The append-only `commit` log, the `erasure_marker` trace, the single-valued `database_property` table, and the metadata tables: the `metadata_pair` pool, `source`, `license`, `source_license`, `metadata_role`, and the `object_metadata_link` / `value_metadata_link` link tables. |
| 010_entities | Entity classes (N-dimensional, with a role), class-sets, relevance rules, entities, their elements and locations. |
| 020_alternatives | Alternatives, scenarios (rank-ordered alternatives) and entity activation. |
| 030_parameters | Units registry, value lists, parameter definitions, per-entity unit overrides, declared parameter types. |
| 040_axes | Shared, immutable axis objects (time grids, periods, labels, …) that array values index into. |
| 050_values | The three storage tiers — scalar, dense array (one flat list per value), long (one row per cell) — and the definition-level default/prefill mirrors. |
| 055–065 | Run provenance, authored display modes, and the ontology crosswalk (`semantic_annotation`). |
| 070–130 | Views and table macros only: current state, the unified read surface, scenario resolution, completeness, history (as-of), audits, and the read-surface version (`130`). |

### Conventions that apply to every table

- **Versioned rows.** Mutable tables carry `valid_from_commit` /
  `valid_to_commit` (both `REFERENCES commit(id)`) and a `version`. A row
  is current while `valid_to_commit IS NULL`; edits close the old row and
  append a new one, so history is never rewritten. (The dense-array tier is the
  exception: `value_array` holds current rows only and superseded ones move
  to its `value_array_hist` twin.) These versioning columns and their
  commit edges are omitted from the diagrams below to keep them legible.
- **Stable ids, not primary keys.** Versioned rows share their `id` across
  versions, so `id` is not a `PRIMARY KEY` there and DuckDB cannot enforce
  foreign keys into those tables. Real primary keys exist only on tables
  whose rows are never versioned: the append-only `commit`, `axis` (and its
  per-kind child tables), `run` and `erasure_marker`, plus `value_array`,
  which holds current rows only.
- **`array_id`, the dense-array row handle.** `value_array`'s primary key
  is a surrogate `array_id`; the key triple (`entity_id`,
  `parameter_definition_id`, `alternative_id`) stays the logical identity
  and is enforced by a `UNIQUE` constraint. `value_array_hist` carries the
  same `array_id` as its first column, copied from the live row it
  superseded. An `array_id` is a physical handle, not an identity: it
  stays the same while a value is replaced in place, a delete or tier
  change followed by a new write gets a new one, and ids are never
  re-used. Ids are non-contiguous by design (the sequence steps by 2,
  which keeps id sets non-contiguous so lookups use the index); do not
  assume they are dense, ordered by time or portable between databases.
  The table-shaped views `value_array_current` and `value_array_asof`
  show the column; the logical read surface (`read_parameter*`,
  `value_cells`, `value_rows`) does not.
  To read one array's payload in plain SQL, resolve the id on the narrow
  columns first and fetch the list by it, or use `read_parameter_dense`:

  ```sql
  SELECT p.values
  FROM value_array k JOIN value_array p USING (array_id)
  WHERE k.entity_id = 42 AND k.parameter_definition_id = 7
    AND k.alternative_id = 1;
  ```

  A filter on the key triple directly on the list-carrying scan
  (`SELECT values FROM value_array WHERE entity_id = …`) reads the list
  data of the whole table instead. For one value rendered as rows (axis
  positions and values), use `read_value` / `read_values` (by name) or
  `value_rows_for` (by id), which fetch the payload by `array_id` too.
- **`content_hash`, the array payload hash.** `value_array` and
  `value_array_hist` carry a `UBIGINT` `content_hash`: XXH3-64 (seed 0)
  of the payload's elements, each as its 64 bits in 8 bytes
  little-endian, in stored order, and nothing else (no key, no axes, no
  length or type tag). It is an accelerator for skipping unchanged
  writes, never an identity and never a proof of equality: a stored
  hash that differs from a new payload's shows the payload changed, while
  equal hashes prove nothing (the writer then compares the numbers).
  NULL means unknown (a row written by plain SQL, or a history stub,
  which keeps no payload). The table-shaped views `value_array_current`
  and `value_array_asof` show it; `value_array_asof_for` and the logical
  read surface do not.
- **Unsigned hashes.** The `content_hash` columns of `axis`,
  `value_array` and `value_array_hist` are `UBIGINT`. An engine without an
  unsigned 64-bit type holds the same 64 bits as a signed `BIGINT` (two's
  complement: a value `v ≥ 2^63` is stored as `v − 2^64`); hashes are
  compared for equality only, never ordered. See
  [Canonical encoding §2](dev/canonical_encoding.md).
- **The commit log.** `commit` is append-only and immutable: `id`
  (increasing), `timestamp` (naive UTC), `user`, `message`. Read it
  through the stable view `commit_log`
  ([The read surface](dev/read_surface.md#the-commit-log)).
- **Names that are SQL keywords.** The table `commit` and the columns
  `user`, `timestamp` and `values` are keywords in SQL. DuckDB accepts
  most of them unquoted, other engines do not: quote them (`"commit"`,
  `"user"`, `"timestamp"`, `"values"`).
- **`version` is an `INTEGER`** (1, 2, … per key).
- **Locations.** `entity_location.lat` and `lon` are decimal degrees in
  WGS 84 (EPSG:4326), north and east positive; `alt` is optional and is metres above
  mean sea level (heights above ground, such as a hub height, belong in
  parameters). `shape` is a geometry document (for
  example GeoJSON) the core stores but does not interpret.
- **Reserved tables.** `run` (production provenance) has no write API
  yet; its columns may change when one is designed. The object types
  `commit`, `list_value`, `class_set` and `display_mode` of
  `object_metadata_link`, and the `aggregation` methods of
  `parameter_type` (the CF cell methods), are accepted by the schema but
  not written by the core yet.
- **One current row, case-insensitive names.** Hidden generated `cur_*`
  columns back unique indexes that allow exactly one current row per id
  and case-insensitive name uniqueness; they are omitted from the diagrams.

### Reading the diagrams

- **Solid edge** — a `FOREIGN KEY` declared in the DDL and enforced by
  DuckDB (always into `commit` or `axis`).
- **Dashed edge** — a reference implied by the column name (`*_id`), not
  enforced by the engine. Most of these are checked after the fact by the
  `audit_dangling_ref` view.
- Boxes without columns are tables from another group, shown for context.
- The value tables all reference the same few tables, so each gets its own
  small diagram instead of one tangled one.
- Wide tables show only their key columns; every column of every table is
  listed in the collapsible **Columns** block under each diagram.

## Tables

--8<-- "_generated/schema_diagrams.md"

## Views and table macros

Readers normally query views and macros rather than the base tables: the
`*_current` views are the default read surface, and the `*_asof(c)` macros
reconstruct any past commit. Purposes below are taken from the DDL comments.

--8<-- "_generated/schema_views.md"
