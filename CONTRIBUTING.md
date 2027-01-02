# Contributing

Thank you for your interest in nodal-db. Issues and pull requests are
welcome at <https://github.com/nodal-tools/nodal-db>. For a larger change,
open an issue first so the design can be discussed before you write the
code. nodal-db is licensed under the EUPL-1.2 (see `LICENSE` and the
README); contributions are accepted under the same licence.

How the system is built, and the invariants a change must keep, are in
the developer docs: [Architecture](docs/dev/architecture.md),
[Engine rules](docs/dev/engine_rules.md) and
[Design rationale](docs/dev/design_rationale.md).

## Dev setup

You need:

- **Rust** (stable; the workspace is a Cargo workspace of three crates:
  `nodal-db-core`, `nodal-db-cli` and the Python skin `nodal-db-py`).
  The core bundles DuckDB and compiles it from source on the first build
  (several minutes; see below).
- **Python 3.11+** (the DuckDB 2.0 Python client requires it; the
  skin's wheels are abi3-py311) and **DuckDB 2.0** (`duckdb==2.0.0` in
  `dev-requirements.txt` / `docs-requirements.txt`, matching the engine
  the core bundles). `just venv` creates `.venv` (smoke suite and
  conformance oracles, which `cargo test` uses), `just docs-venv`
  creates `.venv-docs` (the docs site).
- [`just`](https://github.com/casey/just) for the task recipes in
  `justfile`, and [`maturin`](https://www.maturin.rs) to build the
  Python skin.
- On Windows, the C++ compiler of Visual Studio (the Build Tools are
  enough) and nothing else: an ordinary checkout will do. The one link of
  the repository, `crates/nodal-db-core/schema`, may be a text file there;
  the core's build script then takes `schema/` itself. Where this guide says
  `.venv/bin/python`, read `.venv\Scripts\python`; the recipes of the
  `justfile` need a Unix shell.
- Optionally [`sccache`](https://github.com/mozilla/sccache): with it,
  rebuilding the bundled DuckDB in a new target directory takes seconds
  instead of minutes.

Building:

```bash
cargo build --workspace                      # core, CLI, skin (as a cdylib)
cargo run -p nodal-db-cli -- --help          # the CLI
cd crates/nodal-db-py && maturin develop     # the skin, into the active venv
just skin                                    # the skin into .venv, release, stamped with HEAD
```

Sibling repos (nodal-db-flextool) run on this checkout's `.venv`, so after
every merge to `main` run `just skin`: it rebuilds the skin from the checkout
and stamps it with the commit (`nodal_db.__build_commit__`), which their tests
compare against `git rev-parse --short=12 HEAD` here to refuse a stale skin.

The first build compiles the bundled DuckDB: about 4 minutes on a
32-core machine, considerably longer on a laptop. Later builds reuse it.

## Testing

| Command | Tier | What runs |
|---|---|---|
| `just t <args>` | targeted | forwards to `cargo test`, e.g. `just t -p nodal-db-core canon` |
| `just` (or `just test`) | quick gate, every change | `cargo test --workspace` (slow `#[ignore]` tests skipped), the schema smoke suite, the perf-gate tool's unit tests |
| `just perf-gate` | pre-merge, perf-sensitive changes | paired A/B ratios against the merge-base ("Performance gates" below) |
| `just full` | pre-release | the above with the slow tests, the index-scan guards on a release build and the release perf gate |

The Python skin is tested from the outside, through a built wheel:

```bash
cd crates/nodal-db-py && maturin develop && pip install pytest 'duckdb>=2.0' polars
pytest crates/nodal-db-py/tests        # the skin
pytest python/tests                    # the Spine importer (needs spinedb_api)
```

Slow tests are marked `#[ignore = "slow: pre-release tier"]`, so they
drop out of the quick gate; tag any new slow test the same way.

### Testing rules

1. **Tests build their databases from fixtures (JSON, schema, API
   calls), never from a checked-in binary database.** A checked-in
   `.duckdb` file lags the schema and silently covers less than it
   seems to.
2. **Curated fixture files are extended, not rewritten.** Add cases
   through the extension mechanism (separate overlay files or an
   `extend_*` hook), so existing cases keep testing what they tested.
3. **Parity tests gate rewrites.** When a component is reimplemented
   (for example a faster path replacing a reference path), keep the
   reference as an oracle and gate the new path with equality or
   tolerance parity tests.
4. **Every write goes through the one core.** A test, tool or binding
   never writes value rows with its own encoder; the canonical encodings
   are deterministic functions of the data, and two implementations of
   them drift.

## Code style and checks

Before opening a PR, run:

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
ruff check python crates/nodal-db-py/tests scripts
```

(`just check` runs the first two plus `cargo check`.) CI runs the same
gates.

- Public items carry doc comments that stand on their own: say what the
  item does and its contract, and link to the public docs where more is
  needed.
- **SQL lambdas: use `lambda x: ...` syntax only.** The single-arrow form
  `x -> ...` is disabled by default in DuckDB 2.0 and removed in 2.1.
- Read `docs/dev/engine_rules.md` before changing the schema DDL, core
  SQL, indexes, sequences, storage or compaction.

## Resource caps

DuckDB sizes every instance to the machine by default: as many threads as
cores and a memory limit of 80 % of RAM, per instance. A test binary runs
many tests at once, each with its own instance, so the repo bounds this
in `.cargo/config.toml [env]` for every `cargo test`, `cargo run` and
`cargo bench` started in it:

| variable | value | effect |
|---|---|---|
| `SLURM_CPUS_ON_NODE` | 4 | DuckDB threads per instance (DuckDB reads it when it creates an instance) |
| `SLURM_MEM_PER_NODE` | 8000 | DuckDB memory_limit = 80 % of 8 000 MB per instance |
| `RUST_TEST_THREADS` | 8 | at most 8 tests at once per test binary |

A value in your environment wins: `SLURM_CPUS_ON_NODE=8 cargo test`,
`RUST_TEST_THREADS=32 cargo test`; an empty `SLURM_*` value runs DuckDB
uncapped. `cargo run -p nodal-db-cli -- import …` and the criterion
benches run at 4 DuckDB threads too; set the variables empty to measure
the engine as shipped. 4 rather than 1 keeps DuckDB's parallel operators
running in tests. `tests/duckdb_env_caps.rs` fails if a DuckDB release
stops reading the variables. `just full` runs inside a systemd user scope
with `MemoryMax=14G` and no swap (`NODAL_FULL_MEMORY_MAX=20G` or `=off`
to change it).

## DuckDB upgrades
A DuckDB bump is a matched bump: the bundled engine (`duckdb` in the
root `Cargo.toml`) and the Python pins (`dev-requirements.txt`,
`docs-requirements.txt`) move together; when the bump changes the arrow
version duckdb-rs re-exports, so do the `arrow` and `arrow-pyarrow` pins
(and through them `pyo3`; see the comments in `Cargo.toml`). The engine
behaviours the code relies on (storage format, `array_id` parity, index
access paths, index key order, the caching-operators workaround, axis
rendering in read paths) are listed with their guards in
[`docs/dev/engine_rules.md`](docs/dev/engine_rules.md); read it before
changing the schema, core SQL, indexes, sequences, storage or compaction,
and re-check it after a bump. After one:
- Run `just perf-gate PRE_BUMP_MAIN WORKTREE` before merging (a bump is
  the canonical perf-sensitive change; both arms compile their own
  DuckDB), then `just full`. Besides the slow tests and the release perf
  gate, it runs the index-scan guards (`array_id_index_scan`,
  `entity_name_index_scan`, `point_read_index_scan`) on a release-built
  engine. They check optimizer behaviour, not a documented contract, and
  fail loudly when it changes; their failure messages say what to
  re-evaluate.
- If `duckdb_env_caps` fails, the new DuckDB no longer sizes its thread
  pool and memory limit from `SLURM_CPUS_ON_NODE` / `SLURM_MEM_PER_NODE`:
  the `cargo test` caps and the perf gate's caps (which refuses to start
  then) need another mechanism ("Resource caps" below).
- If `duckdb_dict_cache_guard`'s tripwire fails ("the DuckDB dict-cache
  bug appears fixed"), remove the `debug_enable_caching_operators`
  workaround as described in engine_rules.md §5. If every core open
  fails on that setting, the new DuckDB renamed or dropped it: check
  whether the bug is fixed before deciding what replaces it. The
  dict-cache data guard in `point_read_index_scan` fails with it (its
  positive control no longer raises): re-evaluate engine_rules.md §6
  then.
- If every core open fails with `ShadowedBuiltin` after the bump, the
  new DuckDB added a built-in function named like one of the read
  surface's own macros (engine_rules.md §8, "A file must not shadow a
  built-in"): rename the macro (a read-surface change, §9), do not
  weaken the guard.
- If `just docs-check` reports the read-surface listing
  (`schema/read_surface_contract.tsv`) stale after the bump with no DDL
  change, the new DuckDB infers a column type differently (a literal or an
  aggregate). A stable column's type is part of the contract: add an
  explicit `CAST` in the DDL to keep the old type (then bump the
  read-surface revision), do not bump the contract major.
- **A change to `lower()` is a change to name identity.** Name identity
  is DuckDB's `lower()`, and the core's `types::fold` is a verified copy
  of it (engine_rules.md §8). If `duckdb_lower_guard` fails after the
  bump, the new engine lowercases some code points differently, so names
  that were two may now be one (or the reverse). Do not edit the guard;
  instead, in the bump branch:
  1. find the engine's new Unicode version (the guard lists the code
     points that changed), download that release's `UnicodeData.txt`,
     pin its SHA-256 in `conformance/unicode/gen_lower_table.py` and
     regenerate the table and `fold_table.rs`;
  2. report collisions in the dev files: names whose new folds coincide
     within one kind (and class) were two objects and would now be one;
     each needs a rename before the files are used with the new build;
  3. compact the dev files: the `lower(name)` indexes (`ix_entity_lname`
     and the `uq_*_name` unique indexes over `cur_name`) persist keys the
     old engine computed, so an index lookup could miss a row a scan
     finds; compaction rebuilds every index from the DDL;
  4. record the change (CHANGELOG.md, the usage guide's examples of the
     rule) and tell downstream users: their files need the same check.
  A build that links a different engine without these steps refuses
  every write (`types::check_engine_fold`, once per process).

## Changing the read surface
Every change to a view or macro in `schema/070`–`120_*.sql` bumps the
read-surface revision in `schema/130_read_surface.sql` (the
`read_surface` test prints the new hash) and regenerates the contract
listing and reference with `just docs-gen`, which refuses a breaking
change without a contract-major bump. The procedure, and why it is what
brings a fix to existing files, is in
[`docs/dev/engine_rules.md` §9](docs/dev/engine_rules.md#9-changing-a-read-surface-object). Two local
builds whose surface DDL differs at the same revision refresh each
other's files on every write (about 0.2 s each): bump the revision in a
branch as soon as its DDL changes.

## Unicode version bumps
Names and index labels are stored in NFC under **Unicode 16.0.0**, the
version the canonical encoding pins
([`docs/dev/canonical_encoding.md`](docs/dev/canonical_encoding.md)
§3.4.1.1). Three things hold it: the exact
`unicode-normalization = "=0.1.24"` pin (the crate's tables;
`tests/text_nfc.rs` asserts the version), the vendored data in
`conformance/unicode/` (`nfc_table_16.0.0.txt` and the official
`NormalizationTest-16.0.0.txt.gz`, written by `gen_nfc_table.py` from
the UCD files), and the oracle's own normalizer
(`conformance/oracle/nfc16.py`), which reads that table. Never normalize
with another implementation (CPython's `unicodedata`, DuckDB's
`nfc_normalize`): their Unicode versions follow the interpreter or the
engine.

A bump is a rehash-class change
([canonical encoding](docs/dev/canonical_encoding.md) §2.4), deliberate
and in one branch:

1. Download the new release's `UnicodeData.txt`,
   `DerivedNormalizationProps.txt`, `CompositionExclusions.txt` and
   `NormalizationTest.txt` from `https://www.unicode.org/Public/<V>/ucd/`,
   set `VERSION` in `gen_nfc_table.py`, run it, and rename the table and
   test file references (`text_nfc.rs`, `nfc16.py`).
2. Move the `unicode-normalization` pin to the release with those
   tables and update the asserted `UNICODE_VERSION`. `text_nfc.rs` then
   checks the crate against the new table for every code point.
3. Update the version-guard encoding vectors 22-24 by hand (their
   expected bytes are the old version's on purpose) and add guards for
   the new version, computed independently of both implementations.
4. Existing databases: re-normalize every stored name and label with the
   new tables (only strings with characters unassigned in the old
   version can change), recompute the affected axis hashes, and report
   names or labels that now collide. No tool does this yet; it has to
   be written with the bump.

## Write-path equivalence check
A change to the write path that is meant to leave the stored data alone
(a refactor, a performance change) is checked against the code before it
with `scripts/check/write_equivalence/check.py`, the randomized
counterpart of the write-path golden (`tests/write_path_golden.rs`):

```
python3 scripts/check/write_equivalence/check.py OLD_REV [NEW_REV|WORKTREE] \
    [--seeds 1,2,3] [--commits 100] [--big]
```

It builds the workload crate next to it against the core of each
revision (release, one shared target directory, binaries cached per
commit and workload), runs the same seeded random API workload with both (segments of
every tier and value kind under several class and alternative spellings,
structural creates, value deletes with misses and duplicates, erasure,
direct `history` writes) and compares every commit's report or error and
every row of every table, apart from the commit timestamps and the
`db_identity` row. It exits non-zero on the first difference and prints
it. The first build compiles the bundled DuckDB (minutes); a run of three
seeds at the default 100 commits takes a few minutes more. `--big` adds
rounds that cross the write path's chunk and round thresholds (slower).
The workload uses API present since `73e70d6`.

Two modes compare a core that skips unchanged writes with one that
versions them: `--fresh-values` makes every written cell differ from its
stored value and makes no call that could change nothing, so the outputs
must still be byte-identical (the changed path is untouched);
`--logical` runs a repeat-heavy workload and compares only the logical
state (current values after every call, as-of values at every call
boundary, reports without commit ids and counts), and requires the new
arm to have no more history rows and no audit finding the old arm lacks.
An as-of row may be a content-less stub in one arm only (the arms version
different spans): an old-arm stub matches any content, a new-arm stub
only when the old arm shows at most one distinct content across that
stub's whole span and a stub somewhere in it. See `check.py`.

## Performance gates
Performance is judged by **paired A/B
ratios on one host**, never against absolute milliseconds recorded on
another machine. The millisecond numbers in `benches/RESULTS.md` and the
criterion benches (`just bench`) are information only. The gate builds the code before your change
(BASE) and with it (CAND), runs both on the same fixtures, interleaved, and
compares their times. Each arm builds its fixtures with its own core and
then compacts the database fixtures with that same core
(`compact = true` in `metrics.toml`). Without that, a fixture built
through hundreds of commits carries their open-time growth
(duckdb#27808), and a metric that opens it several times measures the
fixture's history instead of the code. The compaction and extract inputs
(`hheavy`, `xsrc`) are left as built.

**When to run it.** Before merging a branch that touches the write path,
the read macros, the schema or its indexes, SQL in the core, compaction or
extract, or bumps DuckDB (the canonical perf-sensitive change: BASE =
pre-bump main):

```
just perf-gate                      # BASE = merge-base with main, CAND = working tree, --quick
just perf-gate BASE CAND --quick    # any two revisions (CAND may be WORKTREE)
just perf-gate --metrics 'wr_*'     # a subset (comma-separated globs; --list shows all)
```

The first run compiles the bundled DuckDB once (minutes; at most 8 cargo
jobs, and ~20 s per arm when `sccache` is installed); arms, fixtures and
binaries are cached under `target-ab/` (gitignored). `--full` uses the
criterion gate's fixture sizes instead of a tenth of them.

**The release gate** (`just full`) runs `ab.py --release
--advance-baseline`: BASE is the commit in `scripts/bench/ab/BASELINE` (the
last passing release run), CAND is HEAD (a clean tree; with uncommitted
changes, the working tree, and nothing advances). Each metric runs at its
`release_scale` (`metrics.toml`): quick for most, full for the ones whose
cost depends on file size (the dense, model-load, scalars-loader and long
scan reads, the CHECKPOINT cycles, the import, compaction and extract and
their sizes); the axis-rendering metrics run quick only, which detects
their regression class at 1.3-5.6x. The size metrics are gated from the
file sizes the compaction and extract samples already produce. When every
metric passes (exit 0; an `--allow`ed metric counts, and its reason goes
into the block), BASELINE moves to HEAD: commit it together with the run's
block in `crates/nodal-db-core/benches/RESULTS.md` ("A/B gate runs"), so
the chain of release-to-release ratios stays visible. Only a complete run
advances it: the release suite (or `--full`), no `--metrics` subset, BASE
= BASELINE, and no uncommitted change in the gate itself
(`scripts/bench/ab/`, `scripts/lib/`). In a
release run, a metric whose API the baseline has and HEAD lacks is an
ERROR rather than SKIPPED (an API removal, or a stale probe in
`capabilities.toml`). Each pre-merge gate tolerates
a few percent; the release gate is what catches several of them adding up.

**How a metric is judged.** Each metric (`scripts/bench/ab/metrics.toml`)
is one harness mode, run in its own process per sample. After a warm-up
sample per arm, pairs of samples run in counterbalanced order, and the
statistic is the median of the per-pair ratios CAND / BASE with its exact
order-statistic 95 % interval. A metric stops at the first pre-fixed look
(6, 11, 21 pairs) that decides it: PASS when the interval's upper bound is
at most the metric's threshold, FAIL when its lower bound is above it.
Thresholds: 1.05 for in-process reads and lookups, 1.10 for anything with
a commit, an open or a CHECKPOINT, 1.02 for file sizes. A speed-up is
reported but never gates. A FAIL is re-measured by an independent run and
stays a FAIL only if that run fails too. Every sample also checks its
result (row counts, read-back of written keys) and prints a digest of the
logical result; the two arms' digests must be equal. A row digest is
compared over the columns both arms have, by position, so a column
appended to a read macro (a read-surface revision) is not a wrong result;
a changed value in an existing column still is.

**Write metrics measure the steady-state save.** Because each sample is a
new process, every `wr_*` sample first does one untimed write of one
scalar to a scratch file (harness `warm_process`). The core's
once-per-process costs, such as the engine fold check of engine_rules
§8 (~35–45 ms in a release build), are therefore paid outside the timed
region. Per-file costs, such as the built-in guard's listing of the
metric's own file, stay timed. One metric, `wr_cold_first_write`, skips
the warm-up and times a fresh process's first write. It is where a
change to the cost that every short-lived writer pays (a CLI write, a
Python script) shows up. A new write mode gets the warm-up automatically,
as long as its name starts with `wr_`.

**Verdicts and exit status** (the table and `target-ab/runs/*/results.json`):

| exit | verdict | meaning |
|---|---|---|
| 0 | PASS / ALLOWED / SKIPPED | no regression above the thresholds |
| 1 | FAIL | a confirmed regression |
| 2 | INCONCLUSIVE / FLAKY / LOAD-DRIFT | undecided after 21 pairs; a FAIL the rerun did not confirm; the host load changed > 2x twice. Look, rerun on a quieter host |
| 3 | ERROR | a build or harness error, or a refused start |
| 4 | WRONG RESULT (arm: kind) | a result check failed (`numbers`), an arm broke a bound that its metric holds (`time`, `memory`; the numbers are right), or the arms' results differ; overrides everything |

`SKIPPED (base lacks X)`: the metric needs an API one of the revisions does
not have (`scripts/bench/ab/capabilities.toml`, detected in the source).

**Accepting a regression.** `--allow METRIC="reason"` turns that metric's
FAIL (or INCONCLUSIVE, FLAKY, LOAD-DRIFT) into ALLOWED with the reason in
the table and `results.json`; copy the reason into the PR. `--allow` never
covers WRONG RESULT.

**The gate's footprint.** Every sample runs with DuckDB capped at 4
threads (1 for `rd_long_scan_17pct`, whose few-ms scan is bimodal when
threaded) and a memory_limit of 8.9 GiB, every fixture build at 8 threads
(`[settings]` in `metrics.toml`): the runner sets `SLURM_CPUS_ON_NODE` /
`SLURM_MEM_PER_NODE`, which DuckDB reads when it creates an instance, so
the caps reach both arms, old baselines, raw connections and the arm's
CLI alike. Before the fixtures, each arm's binary must report exactly
these caps, else the run stops (exit 3). Both arms always share the caps,
so ratios stay comparable; absolute milliseconds differ from an uncapped
run. A sample then averages 1-2.4 cores, ~5 at a burst.

**The host.** The load rules count only the *foreign* load: the busy
cores of every other process (busy CPU from `/proc/stat` minus the gate's
own and its samples' CPU), so the gate's own samples and builds never
count against it. The gate refuses to start when other processes keep
more than nproc/4 cores busy over 5 s and warns above nproc/8; `--force`
runs anyway and marks the results FORCED. The check repeats after the
builds, with no waiting. A metric's run whose foreign load (median of its
first 3 pairs vs its last 3) changes more than 2x is rerun once, then
LOAD-DRIFT; loads below nproc/16 cores count as nproc/16, so a desktop's
own small bursts are not a drift. Under load the per-pair
noise rises from ~2 % to 8-15 %, and 1.05 metrics then end INCONCLUSIVE.
Per pair the results record the foreign and gate cores, CPU pressure (PSI)
and the 1-minute load average (information only), and the run the CPU
governor and boost flag; it warns when the governor is not `performance`
(it changes nothing). `--cpus LIST` runs both arms under `taskset` (DuckDB
does not see the affinity mask, but its thread count is the cap anyway).

**A/A calibration.** `just perf-gate HEAD HEAD --aa` builds one revision
twice with different salts (two binaries, two fixture sets) and must PASS
every metric; `--aa-salt K` draws another pair. Its ratios are the host's
noise and code-layout floor. Run it when the host, the toolchain or the
bundled DuckDB changes, or when a FAIL looks spurious; not on every gate
run.

**Adding a metric.** Add a harness mode (`scripts/bench/ab/harness/`,
public API only, setup untimed) that checks its result and returns a
`Sample` with a digest of the logical result, then a `metrics.toml` entry
with its class, fixtures and `check` (the runner refuses a metric without
one). If the mode needs an API a baseline may lack, add a capability with
a source probe. `just perf-gate-test` runs the tool's own tests;
`ab.py --self-test --inject METRIC=1.15|wrong|wrongvalue` checks that the
whole pipeline catches a slowdown or a wrong result.

## Release builds
A release or CI build of the CLI or the Python wheel sets
`NODAL_DB_GIT_COMMIT` to the commit it builds, so every file it creates
records it in the `created_by` property:

```bash
NODAL_DB_GIT_COMMIT=$(git rev-parse --short=12 HEAD) cargo build --release -p nodal-db-cli
NODAL_DB_GIT_COMMIT=$(git rev-parse --short=12 HEAD) maturin build --release   # in crates/nodal-db-py
```

Without it (every local build) the value is `nodal-db-core <version> (dev)`.
The core's `build.rs` only reads the variable; it never runs git.

## Docs
The documentation site is built with [Zensical](https://zensical.org) from
`docs/` (config: `zensical.toml`) and published to GitHub Pages by
`.github/workflows/docs.yml` on every push to `main`; PRs build it in
strict mode. Docs tooling lives in its own venv: `just docs-venv` once, then
`just docs` (regenerate + live preview) or `just docs-build`.

The schema diagrams and view tables on the Schema page are **generated**:
`scripts/docs/gen_schema.py` builds `schema/*.sql` into DuckDB and writes
`docs/_generated/*.md` (never edit those by hand). After any schema change,
run `just docs-gen` and commit the result — CI's `--check` step fails on
stale output.

## PR checklist

- [ ] `cargo fmt`, `cargo clippy -D warnings` and the rustdoc gate are clean.
- [ ] `just` (the quick gate) passes; Python changes also pass the skin's
      and the importer's pytest suites.
- [ ] New behaviour has tests; a new slow test carries the `#[ignore]` tag.
- [ ] A schema change regenerates `docs/_generated/` (`just docs-gen`),
      and a read-surface change bumps the revision ("Changing the read
      surface" above).
- [ ] A change to the write path, the read macros, the schema, core SQL,
      compaction, extract or the DuckDB version has a perf-gate run
      (`just perf-gate`; paste the table, with the reason for any
      `--allow`).
- [ ] User-visible changes are described in the docs and in
      `CHANGELOG.md` under "Unreleased".
