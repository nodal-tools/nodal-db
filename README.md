# nodal-db

A general-purpose database format for structured, versioned modelling data:
a DuckDB schema plus an all-Rust core (canonicalizing writer library,
`nodal-db` CLI) for storing model inputs, alternatives and scenarios, and
aggregated outputs, with append-only history. Its first use case is
energy-system modelling. Documentation:
<https://nodal-tools.github.io/nodal-db/> (sources in `docs/`); see
`CONTRIBUTING.md` for development setup.

## Install

Release 0.1.0 ships the Python package on PyPI and the `nodal-db` CLI on
[GitHub Releases](https://github.com/nodal-tools/nodal-db/releases), for
Linux x86_64 (manylinux_2_28) and macOS arm64:

```bash
pip install nodal-db          # the Python package (import nodal_db); Python 3.11+
```

The CLI binary is a single file: download the archive for your platform
from the release page and put `nodal-db` on your `PATH`. To build from
source instead, see `CONTRIBUTING.md`.

The Spine importer (`python/nodal_spine_import`, converts a Spine
database into a nodal-db file) is not packaged in 0.1.0: run it from a
checkout of this repository (see the
[usage guide](https://nodal-tools.github.io/nodal-db/usage/)).

## Read a model

[Read a model](https://nodal-tools.github.io/nodal-db/read_a_model/) shows
in five minutes how a Python or Rust program gets the classes, entities,
scenarios and values of a file as tables, without SQL.

## Versions and compatibility

Release 0.1.0 is the first public release; the 0.x releases are for test
users. A release carries four versions: the package version (semver,
shared by the crates, the `nodal-db` CLI and the `nodal-db` Python
package), the schema version of the files it writes (an integer, now
`8`), the read-surface contract (`SELECT * FROM nodal_read_surface()`)
and the bulk import format version (`1.0`). Through 0.x a new schema
version means re-creating files (init + import, no migrations);
migrations start at 1.0.0. Details:
[Versions and compatibility](docs/versions.md).

## Development

Building and testing are described in `CONTRIBUTING.md`. In short, with
[`just`](https://github.com/casey/just) (recipes in `justfile`):

| Command | Tier | What runs |
|---|---|---|
| `just t <args>` | targeted | forwards to `cargo test`, e.g. `just t -p nodal-db-core canon` |
| `just` (or `just test`) | quick gate | `cargo test --workspace` (slow `#[ignore]` tests skipped) + schema smoke + the perf-gate tool's unit tests |
| `just perf-gate` | pre-merge, perf-sensitive branches | paired A/B ratios of your change against its merge-base, on this host (`--quick`, ~10 min on a quiet host; see CONTRIBUTING "Performance gates") |
| `just full` | release gate | the above **with** `--include-ignored` slow tests, the index-scan guards on a release build, and the A/B perf gate against the last passing release run (each metric at its release scale: quick for most, full where cost depends on file size); inside a 14 GB memory ceiling when `systemd-run --user` works |
| `just bench` | recording | the criterion benches (informational numbers, no verdicts) |

The quick gate is what you run on every change; `just full` is for pre-release.
Slow tests are marked `#[ignore = "slow: pre-release tier"]` so they drop out
of the quick gate automatically — tag any new slow test the same way. The first
build compiles the bundled DuckDB (about 4 minutes on a 32-core machine,
considerably longer on a laptop; reused thereafter). `just venv` creates the
Python venv the smoke suite and conformance oracles need.

Every `cargo test` (and `cargo run` / `cargo bench`) in the repo runs with
DuckDB capped at 4 threads and an 8 000 MB memory basis per instance, and
at most 8 tests at once per test binary (`.cargo/config.toml [env]`); a
value in your environment wins. See CONTRIBUTING "Resource caps".

## Inspecting a database

DB files are written by the bundled **DuckDB 2.0.0** engine, in its native 2.0
storage format. A reader must be DuckDB 2.0 or newer; a 1.x DuckDB (the
machine's standalone CLI may lag) refuses the file with a storage-version error
(`version number 999`). The DuckDB 2.0 Python client needs Python 3.11+.

First make one to look at (or point the commands at any `.duckdb` file):

```bash
rm -f /tmp/demo.duckdb                     # init refuses an existing path
nodal-db init /tmp/demo.duckdb             # or: cargo run -p nodal-db-cli -- init /tmp/demo.duckdb
# ... then `nodal-db import` some data, or inspect a smoke/test DB.
```

### Easiest: the project venv (guaranteed version-matched, no install)

The `.venv` DuckDB is pinned to 2.0.0, so it always matches the file. Open
**read-only** so you never contend with a writer for the single-writer lock:

```bash
# One-off query:
.venv/bin/python -c "import duckdb; \
  print(duckdb.connect('/tmp/demo.duckdb', read_only=True).sql('SHOW TABLES'))"

# Interactive shell:
.venv/bin/python -q
>>> import duckdb; c = duckdb.connect('/tmp/demo.duckdb', read_only=True)
>>> c.sql("SELECT * FROM read_parameter('node', 'demand') WHERE alternative = 'Base'")
```

### DuckDB CLI + web UI (needs a 2.0 CLI)

The standalone CLI gives an interactive shell and a local web table browser.
Update it to 2.0 first (the version manager's `latest` may be stale):

```bash
curl https://install.duckdb.org | sh      # installs/updates the latest CLI
~/.duckdb/cli/latest/duckdb --version      # confirm >= v2.0.0

duckdb -readonly /tmp/demo.duckdb          # interactive SQL, read-only
duckdb -ui /tmp/demo.duckdb                # opens the web UI in a browser
```

Inside an already-open CLI you can also launch the browser UI with
`CALL start_ui();`.

### Useful starter queries

The schema exposes read macros and audit views rather than raw tables — prefer
these:

```sql
SHOW TABLES;                                    -- every table and view
SELECT * FROM read_parameter('<class>', '<parameter>');  -- values, any tier, all alternatives
SELECT * FROM value_rows;                        -- current values as long rows
SELECT * FROM value_cells;                       -- array/long cells expanded
SELECT * FROM audit_health;                      -- integrity + maintenance health, one row per table group
SELECT * FROM commit_log ORDER BY id;            -- the write/version history (user, message, UTC time)
```

Note: `cargo test` builds throwaway DBs in tempdirs (gone after the run) — use
`nodal-db init` / `import` to make a persistent file to browse.

## License

Copyright (c) 2026 Nodal-Tools Oy.

nodal-db is licensed under the [European Union Public Licence v1.2 (EUPL-1.2)](https://joinup.ec.europa.eu/collection/eupl/eupl-text-eupl-12); see [`LICENSE`](LICENSE).

### What this means in practice

This section explains how we, the copyright holders, interpret the license for this project. Where it gives you more freedom than the license text alone, it is an additional permission from us as the licensor, and you may rely on it. It never takes away any right the license gives you.

**You may freely:**

- Use the schema and tools for any purpose, including commercial use.
- Use them unmodified in internal systems and in hosted or SaaS products, without any obligation to publish your own code. If you give others access to nodal-db's functionality, keep the copyright and license notices intact and point to where its source is available (a link to this repository is enough).
- Build your own applications, queries, reports and integrations on top of the schema. These are your own works and are not covered by this license.

**Your data is yours.** Data stored in databases that use this schema is not a derivative work and is not covered by this license. A database file necessarily contains the schema definitions; you may share, publish or sell such database files on terms of your choice, and the schema they contain creates no license obligations for you or for the recipients.

**If you modify nodal-db's files** (schema definitions, migrations or tool source code) and distribute them, or make them available to others over a network (for example as part of a hosted service), you must publish those modified files under the EUPL-1.2 (or, where the EUPL's compatibility clause applies, under a compatible licence listed in its Appendix).

Files you write yourself (such as your own additional tables, extensions or application code) are not covered, provided they do not include modified copies of nodal-db's files. Unmodified copies of nodal-db's files that you include remain under the EUPL-1.2 with their notices intact.

### Questions

If you are unsure whether your use case creates obligations, please open an issue. We are happy to clarify.
