# Engine rules: DuckDB storage, ids and indexes

nodal-db relies on a few DuckDB behaviours that are easy to break by
accident. When one breaks, nothing raises an error: the file gets bigger,
a commit gets slower, a query falls back to a full scan, or a read of one
scenario computes all of them. This page
lists the rules that keep those failures from happening, why each one
exists, and the test that guards it.

**Read this before you change** any of:

- the schema DDL (`schema/*.sql`), including indexes and sequences, and
  the scenario-resolution views and macros (§13-§15);
- SQL statements in the core (`crates/nodal-db-core/src/`), especially
  ones that read or write `value_array` or look up entities by name;
- how database files are created, rebuilt or compacted, or how
  connections to them are opened;
- the bundled DuckDB version (see also
  [DuckDB upgrades](https://github.com/nodal-tools/nodal-db/blob/main/CONTRIBUTING.md#duckdb-upgrades)
  in `CONTRIBUTING.md`).

A change to any of these is also performance-sensitive: run the A/B perf
gate (`just perf-gate`, see "Performance gates" in `CONTRIBUTING.md`)
before merging it.

The rules describe DuckDB 2.0. Several of them depend on optimizer or
storage behaviour that DuckDB does not document as a contract, so the
guard tests are the real contract: if a DuckDB upgrade changes the
behaviour, a guard fails, and the rule has to be re-evaluated. For the
wider system design, see [Architecture](architecture.md).

## 1. Files use DuckDB's native 2.0 storage format

**Rule.** Every database file is created in DuckDB's native 2.0 storage
format (tag `v2.0.0+` in `duckdb_databases()`). Never set
`storage_compatibility_version`. Readers therefore need DuckDB 2.0 or
newer.

**Why.** On a file in the older 1.5 format, every write to `value_array`
logs the whole list column to the write-ahead log (about 121 MiB for a
single-array write at the scale of a model's results), and every second
commit triggers a checkpoint that takes seconds. On a native 2.0 file the
same commit takes milliseconds. The measurements are in
[`scripts/bench/RESULTS_results_path.md`](https://github.com/nodal-tools/nodal-db/blob/main/scripts/bench/RESULTS_results_path.md).
DuckDB 2.0 keeps writing an existing 1.5-format file in the old format,
so a stale file stays slow until it is rebuilt (compaction always writes
a native file).

**Guards.**
[`crates/nodal-db-core/tests/storage_format.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/tests/storage_format.rs)
and the storage-format check in `schema/smoke_test.py`.

**Related: open time grows with commits.** Each read-write
commit-and-checkpoint cycle adds a roughly constant cost to every later
open of the file, while barely changing its size. This is a DuckDB
catalog growth issue tied to foreign keys
([duckdb/duckdb#27808](https://github.com/duckdb/duckdb/issues/27808)):
it scales with the number of foreign keys to the written table and does
not depend on the file size. With 75 foreign keys to `commit` it is
about 1.1–1.25 ms per commit per open (about 0.9 ms with fewer foreign
keys in an earlier schema), and it grows faster than linearly after about 50 commits (measured
on compacted 20 MiB and 96 MiB files: +51 ms after 40 commits, +108 ms
after 100). A data-only rebuild (`COPY FROM DATABASE`) does not reset
it. The core's compaction does, which is why `compact_if_due` has a
commit-count backstop next to its byte-growth gate (see
[Architecture, §8 Compaction](architecture.md#8-compaction)). Its N, 60
commits rising to 100 on files from about 560 MiB, bounds the growth to
about +70 ms (up to +110 ms on the largest files) over the compacted
open. Do not remove the backstop because a file's size looks fine: size
is not what it protects. **Re-measure trigger:** a DuckDB bump that
includes duckdb PR #28176, which removes the growth (measured on a PR
build: flat over 300 cycles). Then the backstop can go back to the byte
gate alone, or to a much larger N.

## 2. Array payloads are read through `array_id`, and ids stay odd

**Rule.** A statement that reads or writes `value_array`'s list columns
is keyed by `array_id`, never by the key triple (entity, parameter,
alternative). Resolve the `array_id` first, on narrow columns, then
touch the payload. Every `array_id` comes from the sequence
`seq_value_array`, which steps by 2: either through the column default
or by drawing ids with `nextval` ahead of a set-based insert. The only
other source is a verbatim copy of existing ids (compaction, extract).
No code path invents ids, and any re-creation of the sequence keeps its
full specification, increment included, so the stride and the parity of
the ids survive.

**Why.** Given a dense, contiguous set of ids, DuckDB rewrites the
lookup into a range filter, and the read silently falls back to a full
scan of the payload, about 100 times slower. The stride keeps id sets
non-contiguous so lookups stay on the primary-key index. Keying a
payload statement by the key triple has the same effect: the scan reads
the list columns of every row it considers. There is no error in either
case, only a slow read.

**Inside a macro, fold the key set into one scalar list.** A macro that
resolves its keys through joins (`read_values`, `value_rows_for`) fetches
the payloads with

```sql
WHERE p.array_id = ANY(coalesce((SELECT list(DISTINCT va.array_id) FROM … ), [-1]))
```

DuckDB plans this as a SEMI join of the payload scan against the
unnested list with a dynamic IN filter, which is an index scan for 0 to
50 keys, in every case measured: a hit, a miss, a parameter with no
arrays at all. Three details matter:

- `[-1]` stands in **only for an empty list** (`coalesce`). Appended to a
  non-empty list, a sentinel takes one of the 50 dynamic-filter slots, so
  50 real keys become 51 and the scan goes sequential. -1 is below every
  zone map, so the empty case prunes to nothing.
- `DISTINCT`: a repeated input key would take another slot (50 ids listed
  twice became a sequential scan).
- Never a `UNION ALL SELECT -1` sentinel: inside a macro whose keys come
  through joins it fell back to a full payload scan even on hits.

Above 50 keys (`dynamic_or_filter_threshold`, a user setting) the read is
a sequential scan: correct, but as slow as a whole-parameter read. The
user docs state the limit in value hits, not names.

A bulk close-out (a purge) resolves the `array_id`s of its scope on the
narrow columns into a transaction-local table first, then copies the
pre-images and deletes by `array_id`: a scan of the payload, as any
whole-scope read is, but never keyed by the key triple.

**Guards.**
[`crates/nodal-db-core/tests/array_id_index_scan.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/tests/array_id_index_scan.rs)
(checks the plans of the production statements with `EXPLAIN ANALYZE`)
and
[`crates/nodal-db-core/tests/point_read_index_scan.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/tests/point_read_index_scan.rs)
(the point-read macros: 0 to 50 keys, duplicates, the omitted-alternative
default, a time-window filter on top, and a 51-key negative control that
must stay sequential).

## 3. An index is an access path only for a lone single-key filter

**Rule.** DuckDB 2.0 scans through an index only when:

- the index key references exactly one base column. This excludes every
  multi-column index, and every index on this schema's `cur_*` and
  `ce`/`cp`/`ca` virtual columns, because those all reference
  `valid_to_commit` as well as a key; and
- the scan carries that one filter and no other filter that statistics
  cannot drop (DuckDB's `table_scan.cpp` falls back to a sequential scan
  when `FilterCount() != 1`).

So:

- Never add a plain (non-unique) index without an `EXPLAIN ANALYZE`
  guard test on a realistic fixture.
- Query a single-key index behind an `OFFSET 0` fence, which stops the
  optimizer from pushing the other filters into the indexed scan:

  ```sql
  SELECT … FROM (SELECT … FROM t WHERE key = ? OFFSET 0)
  WHERE <other filters>
  ```

**Why.** Small fixtures (one class, no history) hide the problem:
statistics prove the extra filters always true, drop them, and the index
is used. On a real file the same query is a sequential scan, with no
error. The fence is an optimizer behaviour, not a documented DuckDB
contract, so the guard test is the contract. If a DuckDB upgrade breaks
the fence, the fallbacks to try, in order, are listed in the doc comment
on `ENTITY_NAME_LOOKUP_SQL` in
[`crates/nodal-db-core/src/api.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/src/api.rs).

**Guards.**
[`crates/nodal-db-core/tests/entity_name_index_scan.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/tests/entity_name_index_scan.rs)
(production SQL, a fixture with several classes and closed-out rows, and
an unfenced negative control),
[`crates/nodal-db-core/tests/array_id_index_scan.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/tests/array_id_index_scan.rs),
and the index census in `schema/smoke_test.py`, which lists the plain
indexes exactly, so adding one requires a deliberate edit there.

## 4. Unique-index key order is a size decision

**Rule.** In a unique index, no column that can be constant within a
value may trail. Put the columns that are constant within a value first
and the column that varies most last.

**Why.** DuckDB's index (an adaptive radix tree) shares the key bytes
that rows have in common and stores each row's remaining bytes after its
last branch point. Trailing constants (positions beyond the value's
declared rank, the high zero bytes of each position, a per-value id) are
therefore paid on every row. Uniqueness does not depend on column order,
so the order is purely a size choice. The long tier's `one_current_long`
index cost 58–86 bytes per current row in the order
`(ce, cp, ca, c1, c2, c3, c4)` and 10–18 bytes in the current order
`(c4, c3, c2, ca, cp, ce, c1)`, with identical semantics. A wrong order
fails silently: the file is just bigger. The measurements are in
[Design rationale: value storage](design_rationale.md).

**Guards.**
[`crates/nodal-db-core/tests/long_index_size.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/tests/long_index_size.rs)
(fails when the order or a DuckDB upgrade makes the index grow),
[`crates/nodal-db-core/tests/metadata_schema.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/tests/metadata_schema.rs)
(the value-link index `uq_value_metadata_link`, targets and roles first
and the entity last, at 10^5 links against the reverse order: about 24
against 126 bytes per link) and the key-order checks in
`schema/smoke_test.py`.

## 5. Every connection turns off DuckDB's caching operators

**Rule.** Every connection the core opens (and the CLI's one direct
open) gets its configuration from `conn::core_config`, which sets
`debug_enable_caching_operators = false`. Never open a connection with a
bare `Config::default()` or `Connection::open` in library code.

**Why.** DuckDB 2.0 has a bug in its caching operators. The query shape
that hits it is a join over dense ids that DuckDB runs as a perfect hash
join, then `unnest` of a list longer than 2048 elements whose length is
not a multiple of 2048, then a selective filter. In nodal-db that is
`value_rows` (or `value_cells`, or `resolved_value_rows`, which reads
`value_rows`) on 8760-long array values with a time
window (`WHERE idx1_ts BETWEEN …`) or a threshold (`WHERE v_float > …`),
on a file with several hundred such arrays. (`read_parameter` had the
shape too until it got its own parameter-scoped body, which fetches
payloads as §6 requires.) The query fails with
`INTERNAL Error: dict-surviving cache: global dictionary column 0
changed identity …`, and the error invalidates the whole database
instance, so every other connection on it fails too. No data is
damaged. DuckDB 1.5.5 is not affected; 2.0.0 and the 2.0.1 pre-releases
up to 2026-10-21 are, and so are the 2.0.1 and 2.1.0 pre-releases of
2026-10-29/30. Upstream: the same throw site as DuckDB issue
[#27940](https://github.com/duckdb/duckdb/issues/27940) (our UNNEST
trigger is reported there); its fix, PR
[#27979](https://github.com/duckdb/duckdb/pull/27979) (open on
2026-11-06), also fixes our case (verified on a build of the PR). Once a
DuckDB release ships it, the tripwire test below fires.

Turning the caching operators off avoids the bug, at no measurable
cost: the A/B perf gate passed every metric against the code without
the setting (quick scale, 2026-10-26). In the DuckDB source the
setting also stops pipelines from reusing operator and sink state when
they re-run (as in the recursive CTEs of the resolution views): fresh
state is built instead, which changes speed, not results. The setting does not
reach users who open the file with their own DuckDB connection; the
[usage guide](../usage.md#duckdb-version) tells them to set it
themselves. The setting is tagged `debug_` in DuckDB, so a release may
rename or remove it; every core open then fails with a clear error, and
the upgrade has to deal with it.

**Guards.**
[`crates/nodal-db-core/tests/duckdb_dict_cache_guard.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/tests/duckdb_dict_cache_guard.rs):

- `raw_duckdb_still_has_the_bug` is a deliberate tripwire. It runs a
  three-statement repro on a plain connection and asserts that DuckDB
  still fails. When a DuckDB upgrade fixes the bug, it fails with "the
  DuckDB dict-cache bug appears fixed; remove the
  debug_enable_caching_operators workaround".
- `core_connection_reads_filtered_arrays_correctly` builds a file with
  800 arrays of 8760 values, checks that a time-window `value_rows` read
  fails on a plain connection, then checks the exact result through the
  core's read connection and that the core's read and write
  connections carry the setting.

**Removing the workaround,** once the tripwire fires on an upgrade:

1. Drop the `.with("debug_enable_caching_operators", "false")` line from
   `conn::core_config` (keep the function: it is the one place every
   open gets its configuration).
2. Delete `duckdb_dict_cache_guard.rs`, or keep its core test as a plain
   regression test of filtered array reads.
3. Remove this section and the warning in the usage guide (or narrow it
   to the DuckDB versions that still have the bug).
4. Run the perf gate (`just perf-gate`) with the DuckDB bump.

## 6. No build-side column through an UNNEST

**Rule.** In a statement that unnests array payloads, no column produced
by a join's build side may pass through the UNNEST. In practice:

- fetch the payloads only through a SEMI join (`= ANY(list)` or `IN`
  with a subquery), whose output is its probe side, the payload scan;
- take every column that is unnested or passed through from the payload
  scan itself;
- do every other lookup (axis lengths, names) after the unnest.

The self-join form `k JOIN value_array p ON p.array_id = k.array_id`
with `k`'s columns passed through, which `value_array_cells` (and through
it `value_cells` and `value_rows`) uses, is excluded for new code.
`read_parameter` follows the rule: it fetches its parameter's payloads
through the same key-list SEMI join as the point-read macros.

**Why.** This is the shape of the DuckDB 2.0 dict-cache bug of §5: the
`array_id` self-join runs as a perfect hash join (the ids are dense) and
emits its build-side columns as a global dictionary; passed through an
UNNEST of lists whose length is not a multiple of 2 048 and followed by
a selective filter, they raise `INTERNAL Error: dict-surviving cache …`
and invalidate the database instance. §5 protects the core's own
connections, but not a user's: the SQL macros are the public read
surface, and a direct-SQL user opens the file with DuckDB's defaults. A
macro that follows this rule works on any connection, which is why the
user docs point direct-SQL users to `read_value` / `read_values` for
filtered reads of one or a few series. The rule also keeps new code
correct when the §5 workaround is removed after an upgrade.

**Guards.**
[`crates/nodal-db-core/tests/point_read_index_scan.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/tests/point_read_index_scan.rs):

- a structural check over the plans of the point-read macros and
  `read_parameter`: below every
  UNNEST, the only joins on the column path are SEMI, ANTI or MARK (only
  their probe side is followed; aggregates and CTE scans are barriers).
  It flags `value_array_cells` as a self-check;
- a data guard on a 1 000 x 8 760-cell fixture with dense ids, on a raw
  DuckDB connection with default settings (never the core's open, which
  turns caching off, §5): the macros and `read_parameter` return the
  exact counts under both failing filters, while `value_rows` under the
  same filter still
  raises (the positive control). When an upgrade fixes the bug, the
  positive control fails together with §5's tripwire: re-evaluate this
  rule then (it costs nothing to keep).

## 7. Read paths never expand parametric axes

**Rule.** A read path (`value_rows`, `read_parameter`, the point-read
macros, anything that renders coordinates) never joins an expansion of
every axis in the file. In practice:

- render a parametric dimension through its one `axis_parametric` row
  and the scalar macros `axis_param_ts`, `axis_param_num` and
  `axis_param_coord`, applied to the cell's own position, with the
  expansion's range as a join condition
  (`pos >= 0 AND pos < length`, so an out-of-range position renders
  NULL and the row is kept);
- join stored (child-table) positions only through
  `axis_position_stored_in_use(pd_id)`, which filters the `axis` scan and
  the child-table scan to the axes current values reference (of one
  parameter, or of every parameter with `NULL`);
- never put a pre-filter in front of an `unnest(range(length))` and rely
  on it reaching the axis scan;
- `axis_position` (every position of every axis) is for audits, extract
  and users, not for read paths.

The scalar macros are the only definition of the parametric arithmetic;
`encoding.rs` mirrors them and `roundtrip_duckdb.rs` pins the two
bit-for-bit through `axis_position`.

**Why.** `axis_position` expands every parametric axis with
`unnest(range(length))` and unions every stored position. `value_rows`
joined it once per dimension, and DuckDB 2.0's `common_subplan`
optimizer materialized the expansion once and built five hash tables of
it, whatever the read touched: with 500 extra 8 760-step axes (unused, or
used by another parameter) every `value_rows` or `read_parameter` call
cost 0.5 to 1.5 s more, scalar reads included. A pre-filter in front of
the expansion (`WHERE axis_id IN (…)`) is pushed below the UNNEST only
when the optimizer estimates the UNNEST as large; in one measured plan it
was not, and the expansion ran in full.

**What it costs.** `value_rows` is a view and cannot see the caller's
filter, so its in-use axis set covers every current value: each call
scans the long and array tiers' key columns once (the set is evaluated
once per query) and hash-builds the stored positions of every axis in
use. On a one-axis file that is a few tens of milliseconds per call, and
it grows with the current long tier (about one key-column scan of it per
call). Measured on the perf gate's quick synthetic file (one axis, a
`value_rows` point read of one 8 760-cell long value): +12 to +13 % per
call, about 6 ms on 50 ms (`rd_vr_point_long`, 2026-11-05, release
build). On a file whose values own many stored axes (irregular series,
each with its own axis) a `value_rows` point read pays for all of their
positions: slower than the expansion it replaced in that one shape.
Engine reads go through `read_parameter` and the point-read macros, not
`value_rows`. `read_parameter` filters every tier scan by its parameter
and passes that parameter to `axis_position_stored_in_use`, so its cost
does not depend on other parameters' axes; it still joins the stored
positions of all of its own axes, also for a rank-1 value in each of the
four dimension joins.

**Exception: the point-read macros' `ap`.** `value_rows_for` (behind
`read_value` and `read_values`) still filters `axis_position` by the
read value's own axes (`ap`). The filter is key-scoped, which a point
read needs; it works through a runtime join filter that reaches the
`axis` scans, which is an optimizer outcome, so it is guarded:
`point_read_axis_positions_are_limited_to_the_values_axes` in
`point_read_index_scan.rs` fails when the expansion stops being limited
to the value's axes. Moving it to the arithmetic blocks with a key-scoped
stored filter would need its own measurement first; a parameter-scoped
set (`axis_position_stored_in_use(pd)`) is not an option there, it made
point reads 2.5 to 19 times slower.

**Guards.**
[`crates/nodal-db-core/tests/axis_render_scaling.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/tests/axis_render_scaling.rs)
(work counters of each read before and after adding 200 x 2 000-position
axes of each sort: unused parametric, unused stored, parametric in use,
and stored in use, which is asserted for `read_parameter` of the other
parameters only, since `value_rows` pays for it as described above; no
read plan contains an UNNEST over `axis`) and
[`crates/nodal-db-core/tests/axis_render_equality.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/tests/axis_render_equality.rs)
(the rendering, bit for bit, against the pre-change text frozen in
`tests/fixtures/axis_render_oracle.sql`; it also covers the two copies
of the stored-position legs, in `axis_position_stored` and
`axis_position_stored_in_use`, which must not drift apart). The perf
gate's `synth_axes` metrics measure the same reads on a file with 500
axes of each sort.

## 8. Name identity is DuckDB's `lower()`, and `types::fold` is it

**Rule.** Two names (entities, classes, parameters, alternatives,
scenarios, value lists, units, class sets, dimension names) are the same
name when their NFC forms (§10) are equal under DuckDB's `lower()`: the
`cur_name` columns, their unique indexes, every SQL resolver and the
read-surface macros apply it. On the bundled engine `lower()` is exactly
Unicode 15.1.0 Simple_Lowercase_Mapping, one code point to one, with no
context rule (no final sigma). `types::fold` is a copy of that mapping
from the vendored table (`conformance/unicode/lower_simple_15.1.0.txt`,
generated into `fold_table.rs`), proven equal to the engine's `lower()`.
Every name compare in Rust calls `types::fold` and nothing else; in
Python, `nodal_db.fold_name` (the same function) on
`nodal_db.normalize_identifier` output. Never compare names with another
case mapping: a workspace `clippy.toml` bans `to_lowercase`,
`to_uppercase`, `to_ascii_lowercase`/`uppercase`, `make_ascii_lowercase`/
`uppercase` and `eq_ignore_ascii_case` on `str`, `char`, `u8` and `[u8]`
(those that exist), and a tokenizer scan bans `str.lower`/`casefold`/
`upper` (called or passed, as in `key=str.lower`) in the Spine importer. The few non-name uses (SQL keywords, `value_kind` tags,
reserved Arrow column names) carry a commented `#[allow]`.

**Why.** The database's check (a unique index, a resolver) and the
core's pure checks (duplicate targets, collision checks before any SQL,
an editor's "new or existing?" display) must agree, or a name the core
calls new resolves in SQL to an existing object and overwrites it, or a
pure check passes two names that then collide mid-transaction. Rust's
own `to_lowercase` is a different function (full lowercase with
SpecialCasing, the final-sigma rule, the toolchain's Unicode version;
they differed on 56 code points and final sigma), and so is Python's.
Keeping DuckDB's function as the identity means no schema change: every
existing file is already consistent with it, and `lower(name) =
lower('...')` stays exact for SQL users. The consequences are documented
for users (usage guide, "Names, labels and Unicode"): final sigma is an
ordinary letter (`ΟΔΟΣ` = `οδοσ` ≠ `οδος`), `ß` ≠ `ss`, `İ` = `I` = `i`,
and the 27 Unicode 16 case pairs are case-sensitive. The fold's Unicode
version (15.1) differs from the NFC tables' (16.0, §10); NFC stability is
unaffected.

Identity is tied to the bundled engine: a DuckDB release that updates
`lower()` changes which names collide. That is an identity change, made
deliberately (CONTRIBUTING "DuckDB upgrades"), never silently.

**Guards.**
[`crates/nodal-db-core/tests/duckdb_lower_guard.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/tests/duckdb_lower_guard.rs)
compares `types::fold` with `lower()` on every Unicode scalar value
(exhaustive). Equality on every string also needs `lower()` to be the
per-code-point concatenation (no context rule); that part is tested, not
proven: on strings built for each context rule Unicode defines (final
sigma, the dot-above rules) and on a sample of 20,000 random strings. It
also checks the runtime check below.
`tests/fold_table.rs` checks the Rust table against the vendored file,
`tests/name_fold_agreement.rs` that random cased names resolve in a
commit as `fold` predicts, and `tests/name_folded.rs` the `NameFolded`
warning (a reference resolved to an object spelled differently). At run
time, `types::check_engine_fold` runs once per process on the first write
connection: `lower()` of one string holding every Unicode scalar value,
compared code point by code point with the fold's table, then `lower()`
of a few context strings (final sigma, `İ`), each compared whole (about
50 ms in a release build); on a mismatch (a patched or replaced engine in
a consumer's build) every write is refused. It is the one check
that runs in a downstream build, which never runs this repo's tests.

**A file must not shadow a built-in.** Every core open
(`conn::open_with_retry`, `schema_init`, the CLI's erase pre-check, and
the rebuild's `ATTACH` of a source) runs `conn::guard_builtins` before
any core SQL: a macro in a `main` schema whose name is a DuckDB
built-in's of the same family (a scalar macro against scalar, aggregate,
window and macro built-ins, a table macro against table functions)
refuses the file with `DbError::ShadowedBuiltin { name, schema, kind }`
(Python `nodal_db.ShadowedBuiltin`); the message gives the `DROP MACRO
main."…"` statement. Why: DuckDB resolves an unqualified function name
in the file's `main` schema before the built-ins, and a macro persists
in the file. A `CREATE MACRO lower(x) AS …` run with direct SQL then
replaces `lower()` on every later connection, read-only ones included,
inside the `cur_name` generated columns, the `lower(name)` indexes,
every resolver and view, and the engine check above (which would pass a
hijacked `lower()` or cache a refusal for the whole process). Verified
on DuckDB 2.0.0: the unique index on `cur_name` then admits a second
`foo` beside `Foo`; any spelling (`"LOWER"`) and `CREATE OR REPLACE`
with another arity capture the name too; `max`, `count(x)`, `list`,
`nextval`, `chr`, the operators `+`, `||`, `~~` (`LIKE`) and `->>`, and
the table function `range` are shadowed the same way, so every built-in
name is guarded. Not shadowing, and allowed: the comparison operators
(`=`, `<>`, `<`, `IS DISTINCT FROM`, …; DuckDB binds them as
comparisons), pragma names, a macro in another schema (not on the search
path), a table macro named like a scalar built-in, and TEMP macros
(connection-local; the core never shares a connection).

The guard cannot repair what was written while such a macro existed: a
duplicate name another client inserted stays after the macro is dropped
(DuckDB records no dependency, so the drop succeeds), with index keys
that no longer match their rows. Compaction rebuilds every index from
the rows and fails loudly on it (`UNIQUE constraint violation: duplicate
key …`), so the message tells the user to compact after the drop.

Cost: the listing (`system.main.duckdb_functions()`, ~13 ms) is cached
per process by path and file state (size, mtime, inode, ctime of the
file and its WAL), stamped before and after the open and cached only
when the two agree. An unchanged file costs a few `stat` calls; a file
another client changed (a WAL-only change included) is listed on its
next open. A commit of the core's own write cycles, whose SQL is all
core-owned (the `api` entry points: saves, imports, structural commits,
object deletes; erasure; the verbs; the template apply), re-stamps the
file as clean; the public closure family (`conn::with_write_txn` and its
retrying forms) runs a caller's SQL and never re-stamps. The re-stamp is an explicit
`CHECKPOINT` on the held RW connection after `COMMIT`, the stamp, the
close, then a re-stat, and the stamp is recorded only if the close left
it unchanged. Sound because the guard passed at this open, the cycle's
SQL is core-owned (its own rows and vetted DDL, never a user macro), and
the stamp is taken while the RW connection holds the file's lock. This
holds for core-routed access only (as for `TxnOptions::expect_commit`):
a second DuckDB instance in the same process (Python's own `duckdb`
module on the same file) shares the process's POSIX locks and could
change the file between the open and the stamp. Measured
(2026-11-03, release, medians of 200 single-value saves, 3 runs): +3.0
to +5.3 ms per save (3–5 %), −22 ms on the next open (~90 → ~67 ms),
a trade made deliberately in favour of faster opens. A no-op save (rolled back) and a failed
cycle record nothing (the stamp of their open still holds or the next
open lists). Compaction (and its leftover-WAL fold), extract and
`schema_init` use their own connections and do not re-stamp: the next
open lists. The core's temp files leave the cache when they go, and it
is capped.

Fully qualified `system.main.lower(…)` escapes a shadow (`main.lower`,
`lower` and `system.lower` do not; a file may create a `system` schema,
which makes `system.lower` ambiguous), but it would have to reach every
`lower()` in the DDL, the views and the core, and a user's own queries
stay unqualified, so the guard is the rule. On a DuckDB upgrade, a new
built-in named like one of the read surface's own macros would make the
guard refuse every file (CONTRIBUTING "DuckDB upgrades"). Guards:
[`tests/shadowed_builtin_guard.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/tests/shadowed_builtin_guard.rs)
(the refusal on write, read, compaction, extract and init after a cached
clean check; spellings, families and operators; the DROP hint as given,
for awkward file names; what is allowed; the listing count per open; which writers re-stamp; a
WAL-only change; the shadow is real; compaction refuses a duplicate
written under the macro) and
[`tests/shadowed_builtin_engine_check.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/tests/shadowed_builtin_engine_check.rs)
(a shadowed file as a process's first write is refused before the
engine check and does not poison it). Every fresh file passing the guard
(the whole suite) shows the read surface defines no macro named like a
built-in.

Out of reach (recorded, not fixed): a third-party engine with a different
`lower()` (a Python `duckdb` a user queries with) reads the index keys our
engine persisted, so an index-scan lookup there could miss a row a scan
finds. Reads only.

## 9. Changing a read-surface object

**Rule.** Every change to a view or macro in `schema/070`–`120_*.sql`
bumps the read-surface `revision` in `schema/130_read_surface.sql`, in
the same commit, together with its `ddl_hash`; a breaking change to a
stable object also bumps `contract_major`. One exception: while the
current revision is unreleased (newer than the revision of the last
release, see `CHANGELOG.md`), a further change re-hashes it in place
instead of bumping again, so a release carries one revision per round of
changes. Files written by a development build at that revision refresh
on their next write, because the hash differs (see **Why**). The first
change after a release always bumps. Procedure:

1. Edit the DDL. A new object gets its class tag on the line directly
   above its `CREATE` (`-- @surface: stable|mirror|advisory|internal`;
   classes in [The read surface](read_surface.md#what-is-public)). A new
   listed table macro gets an entry in `DUMMY_ARGS` in
   `scripts/docs/gen_schema.py` (explicit arguments, typed so the macro
   binds: the listing is read with `DESCRIBE SELECT * FROM macro(…)`).
2. Run `cargo test -p nodal-db-core --test read_surface`: the hash test
   fails and prints the new hash. Increase `revision` by one and paste
   the hash into `130_read_surface.sql`. Comment-only and
   whitespace-only edits keep the hash; a tag edit does not.
3. Run `just docs-gen`. It rewrites the reference and the committed
   listing `schema/read_surface_contract.tsv`, and refuses when the
   change is breaking without the matching bump:
   - the breaking changes and the bump each needs (`contract_major`, or
     `SCHEMA_VERSION` for mirrors that change or go with their table)
     are listed once, in [The read surface](read_surface.md#versions-and-old-files);
   - columns appended at the end, new objects, a parameter appended to a
     table macro with a default (`name := …`), any change to an advisory
     or internal object: the revision bump of step 2 is enough. The
     listing records a defaulted parameter as `name:=<default>`, so a
     removed or changed default needs the major bump.
   A stable column whose type changes with no DDL edit (a DuckDB upgrade
   that infers a literal or an aggregate differently) is fixed with an
   explicit `CAST` in the DDL, not with a bump.
4. A removed or renamed object goes into
   `schema/read_surface_retired.txt` (never delete a line), so the
   refresh drops it from older files instead of leaving it with a stale
   body.
5. Commit the DDL, `130_read_surface.sql`, the listing and the generated
   docs together.

**Why.** The views and macros live inside each database file. A fix to a
view reaches existing files only through the refresh: the core compares
the file's `nodal_read_surface()` with its own on every write cycle (one
query) and, when the file is older, replaces its surface with its own
in a transaction of its own before the write. Without the revision bump
an old file looks current and keeps the old body forever. Two
development builds with different DDL at the same revision refresh each
other's files on every write (~0.2 s each); release revisions are unique
because the hash test forces a bump and two parallel bumps conflict in
`130_read_surface.sql`.

**Mechanics the refresh relies on** (`crates/nodal-db-core/src/read_surface.rs`):
DuckDB 2.0 records no dependencies of views or macros, so objects drop
in any order and views of users over surface objects survive (they bind
by name at query time). Drops are `IF EXISTS`, per the kind the file
has, and never `CASCADE` (it would drop users' views the day DuckDB
starts tracking those dependencies). DDL is transactional: a refresh
killed at any point leaves the old or the new surface, never a mix.
Temporary objects shadow file objects everywhere on a connection,
including inside the file's own views and through `main.`; the read
overlay depends on that, and it is why an overlay is never installed on
a connection that attaches another nodal-db file.

**Guards.**
[`crates/nodal-db-core/tests/read_surface.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/tests/read_surface.rs)
(the hash, the tag census, the listing header, the pinned "does not
exist" error text, the refresh of a file built from the frozen old DDL in
`tests/fixtures/read_surface_v0/`, user views surviving, a user table
blocking with a warning, overlays, newer files, extract and compaction),
the CLI's kill test in
[`crates/nodal-db-cli/tests/refresh_views_cli.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-cli/tests/refresh_views_cli.rs),
`just docs-check` (the listing and the reference are current) and the
contract-gate check in `schema/smoke_test.py`.

## 10. Identifiers reach SQL in NFC; SQL never normalizes

**Rule.** Names and index labels are stored in Unicode NFC (Unicode
16.0.0), and every name bound into a lookup (`cur_name = lower(?)`,
`lower(name) = lower(?)`, the `read_values` name lists) is NFC before it
is bound. Both are done in Rust by `text::nfc`, at the API entry points
(`commit` and its wrappers, the verbs, erasure, the template
loader, `read_parameter`, `read_values`). Never normalize in SQL: no
`nfc_normalize` (or another DuckDB string function) in the schema, a
view, a macro or a core statement. String values are not identifiers and
are never normalized.

**Why.** Name identity is `lower()` over the stored bytes (§8): if a
stored name and a lookup argument differ only in Unicode normalization,
the lookup misses and the write path auto-creates a second, identical-
looking object. NFC on both sides makes the spellings one name.
DuckDB's `nfc_normalize` uses the bundled engine's own Unicode tables,
which are not pinned to 16.0.0 and move with an engine bump; a
canonical path that used it could split a name the Rust side treats as
one (characters added in recent Unicode versions normalize differently). Direct-SQL users may use
`nfc_normalize` for ad-hoc queries (the usage guide says so), never the
core.

**Guards.** `crates/nodal-db-core/tests/unicode_text_rule.rs` (an NFD
name is stored in NFC and found by both spellings through every lookup
path; an NFD dimension name, in a batch column or in a declaration
(template, structural `CreateParameter`, `ensure_parameter`),
is stored in NFC and matches by either spelling; NFD labels read back in NFC; stored label bytes do not depend on
write order) and `crates/nodal-db-core/tests/text_nfc.rs` (the crate's
tables against the vendored Unicode 16.0.0 data for every code point,
and `text::nfc` against the official NormalizationTest).

## 11. Types and names stay portable to other engines

**Rule.** The file format is DuckDB's, but its contents are kept
expressible in other SQL engines:

- **No new unsigned columns.** The three `content_hash` columns
  (`axis`, `value_array`, `value_array_hist`) are the only `UBIGINT`s.
  An engine without an unsigned 64-bit type stores the same 64 bits as a
  signed `BIGINT` (two's complement: `v ≥ 2^63` becomes `v − 2^64`).
  Hashes are compared for equality only: never order, range-filter or
  aggregate them, in the core or in a view. The conformance vectors keep
  them as decimal `u64`
  ([Canonical encoding §2](canonical_encoding.md)).
- **No new identifiers that are SQL keywords.** The table `commit` and
  the columns `user`, `timestamp` and `values` predate this rule and
  stay. DuckDB accepts them unquoted in most places, so the DDL and some
  core SQL do not quote them; SQL meant for readers (docs, examples,
  error hints) quotes them (`"commit"`, `"user"`, `"timestamp"`,
  `"values"`), and the read-surface docs tell readers to.
  In PostgreSQL an unquoted `user` is the session user (a silent wrong
  answer) and `values` must be quoted.

**Why.** A mirror of a file in another engine (an export, a server
copy) should need a type map, not a redesign. The hashes are write-path
accelerators that can be recomputed, so the bit-cast costs nothing;
equality is the only operation that survives the signed reinterpretation
unchanged.

**Guards.** None automated: a review rule for DDL changes. The vectors
in `conformance/` pin the hash values as unsigned decimals.

## 12. A file's SQL runs without file, network or extension access

**Rule.** Every connection the core opens gets, from `conn::config_for`
(behind `conn::core_config`), `enable_external_access = false`,
`autoload_known_extensions = false`, `autoinstall_known_extensions =
false`, `allow_persistent_secrets = false` and
`allow_community_extensions = false`, and `SET lock_configuration =
true` right after the open (`conn::open_with_retry_as`), before the
shadowing guard (§8) or any other SQL runs. Never open a connection
around these, and never add a `SET` to a core path (it fails on the
locked connection). The one sanctioned exception is `conn::Access::Trusted`
(Python `db.query(..., trusted=True)`), an explicit per-call opt-in for a
caller's own query on a file it trusts; it opens with DuckDB's defaults
and no lock.

A reader's connection (`conn::open_for_reader`) also turns the spill
directory off (`temp_directory = ''`), so a read leaves no folder beside the
file. In the configuration this stands *before* `enable_external_access =
false`, after which DuckDB refuses it, as it does a later `SET` (verified on
2.0.0).

The rebuild's temp connection (compaction, extract), which `ATTACH`es its
source, needs a different order, verified on DuckDB 2.0.0:
`allowed_paths` cannot be set in the config ("before the database is
started") nor once external access is off ("Cannot change allowed_paths
when enable_external_access is disabled"). So `conn::open_for_rebuild`
opens with external access on (autoload, autoinstall, secrets and
community extensions already off), then `SET allowed_paths = ['<src>',
'<src>.wal']`, `SET enable_external_access = false`, `SET
lock_configuration = true`, and only then attaches the source
(`rebuild::attach_source_ro`, with the same absolute UTF-8 spelling of
the path, `conn::attach_path`).

**Why.** A database file carries its own views and macros, and the core
calls some of them by name: `nodal_read_surface()` on every read and
before every write, the read macros of a file that claims a current
surface, and, during compaction and extract, whatever the source file
put under a base table's name (a view reads as a table). The shadowing
guard (§8) only stops a macro named like a built-in. With DuckDB's
defaults a file someone sent you could therefore read any local file
(`read_text`, `glob`), make HTTP requests (autoloaded `httpfs`), install
and load signed extensions (the bundled engine is built with autoload
and autoinstall on), use the user's persistent secrets, or start
DuckDB's UI server, on every core open. With the lock-down those fail
with DuckDB's `Permission Error` (or a missing-function error for an
extension), and a locked configuration refuses every `SET`, so no SQL
can lift it. The database file, its WAL and DuckDB's spill directory are
not external access: a sort larger than `memory_limit` still spills.

**Guards.**
[`crates/nodal-db-core/tests/untrusted_file_lockdown.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/tests/untrusted_file_lockdown.rs)
(a marker that calls `read_text` fails reads, status and the write
connection; a base table replaced by such a view fails compaction and
extract; no core connection installs or loads an extension; no `SET`
unlocks it; `Access::Trusted` reads and the next locked call does not),
[`lockdown_spill.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/tests/lockdown_spill.rs)
(a spilling sort under a 64 MiB limit, compaction and extract still
attach), and the CLI's `tests/security_cli.rs` (`refresh-views --check`
on such a file). A DuckDB upgrade that renames a setting fails every
open loudly.

## 13. A scoped reader takes scoped inputs

**Rule.** A view or macro that answers for one scenario (`*_in(sid)`, a
by-name macro such as `entity_activation_in`, `resolved_value_rows`,
`scenario_contents`, `scenario_diff`) builds every input that depends on
the scenario from a macro that filters by that scenario **before** any
window or recursion: `scenario_value_candidate_in`,
`scenario_value_resolved_in`, `deact_edge_in` (the `requires` edges
that switch an entity off), `requires_edge_in` (the requires links that
apply, by their own rows), `entity_activation_own_in`. Never join the
selected scenario to the output of an all-scenario view (`deact_edge`,
`requires_edge`, `scenario_value_resolved`, `entity_activation_resolved`)
inside such a reader. The all-scenario views are defined by their macro
with `NULL` (`… FROM deact_edge_in(NULL)`), so each rule has one
definition.

**Why.** DuckDB 2.0 pushes a constant filter on a window's partition
column through the window (`scenario_value_resolved WHERE scenario_id =
7` reads one scenario), but not a join key or a scalar subquery: a
scenario joined to the view's output arrives after the window has run for
every scenario. The activation rule took its edges from `deact_edge` that
way, so `entity_activation_in` of one scenario resolved the edges of all
of them: 12.4 s instead of 0.07 s (interleaved medians) on a model of
162 000 entities, 133 000 (group, member) edges and 51 scenarios
(`scenario_contents` 3.6 s → 0.3 s; `resolved_value_rows` of one
scenario resolved every scenario's values the same way). The edges then
came from the membership table, since removed (0.2.0); the `requires`
edges and the value resolution have the same shape. Nothing fails; the
cost grows with the number of scenarios.

**Guards.**
[`crates/nodal-db-core/tests/resolution_scaling.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/tests/resolution_scaling.rs)
`a_scoped_read_does_not_grow_with_other_scenarios`: the `EXPLAIN
ANALYZE` work (rows produced, summed over the plan) of every scoped read
stays within 1.25x after 30 more scenarios are added (an unscoped edge
set made it 4-7x). Results:
[`resolution_equality.rs`](https://github.com/nodal-tools/nodal-db/blob/main/crates/nodal-db-core/tests/resolution_equality.rs)
compares every scoped macro and view with the pre-change text, frozen in
`tests/fixtures/resolution_oracle.sql`, on randomized files. At model
scale, the perf gate's `rd_ml_scenario` (fixture `memlinks`: ~16 000
entities, a tenth of them membership links, requires links, 10
scenarios) times one scenario's `entity_activation_in` and
`scenario_contents`; it replaces the `rd_mb_*` metrics of the membership
table.

## 14. A fixpoint reads materialized edges, and only the edges it can follow

**Rule.** In a recursive CTE:

- every CTE the recursive term reads (edges, own rows, activation) is
  declared `AS MATERIALIZED`;
- the fixpoint runs over the edges it can follow further, not over all
  of them: the activation rule (`entity_inactive_in`) propagates over the
  `requires` edges into entities that have edges out and no own row
  (`_ia_mid`), then takes one last step over all edges. That gives the
  same pairs as one fixpoint over every edge (each path's intermediate
  entities have edges out, so every step but the last is a step between
  them). The cycle audits (`audit_requires_cycle`, `audit_group_cycle`)
  read their edges MATERIALIZED and use the recursive `UNION` as the cycle
  guard.

**Why.** DuckDB re-runs a recursive CTE's term once per iteration, one
iteration per nesting level, and with the caching operators off (§5) it
rebuilds every operator's state each time. A CTE read only in the
recursive term is inlined into it, so the edge query (a window over the
edge rows for every scenario) ran on every iteration: a 100-deep chain
took 278 s for one scenario's activation. `MATERIALIZED` computes it
once (~0.6 s), but each iteration still hash-builds the whole edge set:
all-scenario activation took ~25 s and the cycle audit ~22 s, almost all
of it rebuilding 6.7 million edges 100 times. With the fixpoint over the
edges between propagating entities, the chain scenario takes 0.2 s and
those two reads ~5 s and ~4 s (271 s and 24 s before the fix). (Measured
on the membership table's group chains, removed in 0.2.0; the `requires`
fixpoint has the same shape.) `MATERIALIZED` is an optimizer
instruction, not a documented contract, so the work bound is guarded.

**Guards.** `resolution_scaling.rs`
`recursive_reads_do_not_grow_with_nesting_depth`: every recursive read,
of one scenario and of all of them, on files whose requires chain (and
group-link chain) is 10 and 120 deep (20 000 other member links equal),
stays within 2x the shallow work plus 10 rows per pair of the deep
chain's own closure (reintroducing either bug makes it several-fold: ~5x
for a fixpoint over every edge, up to ~9x for inlined edge CTEs); the
group-link chain is a membership class, so `audit_group_cycle` walks it.
The equality test above, and §13's `rd_ml_scenario` (its requires links
are one level deep: depth is the scaling test's job).

## 15. An all-scenario recursive view is computed per scenario

**Rule.** A view that flattens or propagates over scenarios and that
readers filter by `scenario_id` is a `LATERAL` over the current scenarios
calling its scoped macro (`entity_activation_resolved`,
`audit_excludes_violation`, `audit_requires_violation`), so a constant
`scenario_id` filter reaches the recursion.

**Why.** A filter on a recursive CTE's output is not pushed into the
recursion: a flattening view filtered `WHERE scenario_id = 7`
flattened every scenario (20 s on the model of §13, for the membership
table's `membership_flat`, removed in 0.2.0) before the filter dropped
all but one. Through the `LATERAL`, DuckDB filters the scenario scan first and
computes that one scenario (0.15 s). Unfiltered, the `LATERAL` is
decorrelated into one computation over all scenarios, at the cost of the
plain view. Whether the filter reaches through also depends on the
macro's shape, and nothing fails when it does not: the first two forms of
`excludes_violation_in` (a correlated `NOT EXISTS` over
`entity_inactive_in`, then MATERIALIZED CTEs holding the scenario
selection and the inactive set) both computed every scenario under the
`LATERAL` (10x the work with 30 more scenarios); the plain join form
(unpivot the links' ids, one join to the inactive set, `GROUP BY`) does
not. Put every new per-scenario view in the guard.

**Guards.** `resolution_scaling.rs` (`entity_activation_resolved`,
`audit_excludes_violation` and `audit_requires_violation` filtered by a
constant `scenario_id` are among the scoped reads of §13's guard) and
`resolution_equality.rs`. At model scale, §13's `rd_ml_scenario`
(`entity_activation_in`, the scoped form).
