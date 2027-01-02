# Building against nodal-db

This page is for anyone writing a tool that reads from or writes to a
nodal-db database (a script, a pipeline, an editor, a solver adapter) in
any language. It states the rules that bind every client. For system
context see [Architecture](architecture.md); for worked examples see
[Using nodal-db](../usage.md#for-integrators).

## The one rule that is never waived

**Never reimplement canonicalization client-side.** The canonical
encodings, the value tier decision, axis deduplication and the history
protocol are deterministic functions owned by the Rust core
(`nodal-db-core`). Two independent implementations of them drift, and
drift silently breaks history diffs, axis sharing and byte equality
between writers. Everything below follows from this.

## Writing: two entry points, no third

1. **The core API** (`nodal-db-core`), directly from Rust or through
   bindings over it, such as the Python package `nodal_db`. Bindings
   marshal data and translate errors; they contain no logic.
2. **`nodal-db import`**, the CLI's Arrow-IPC bulk boundary. Build Arrow
   tables in any language, write them as described in the
   [Arrow-IPC import format](arrow_import_format.md), and hand the file
   to the CLI; the core does all canonical work in one atomic commit.

Do not write to the base tables with SQL. There is no wire protocol for
writes to implement, by design. If your use case needs interactive
writes from a language without bindings, raise it in an issue; the
answer will be a served API, not a protocol document.

## Reading: SQL is the API

- Read through the **views and table macros**
  ([`schema/070`–`130_*.sql`](https://github.com/nodal-tools/nodal-db/tree/main/schema)),
  not the base tables. The base-table layout is not a stable interface;
  the read surface is. [The read surface](read_surface.md) is its
  contract: which objects are public, the rules for readers, which read
  to use, the column conventions, the versioning, and a generated
  reference of every stable object's columns and types.
- Each file carries the read surface of the nodal-db that created or last
  wrote it (`SELECT * FROM nodal_read_surface()`). nodal-db upgrades an
  older file on its next write and reads it through its own definitions
  meanwhile; on your own connection, check the version and run
  `nodal-db maintain refresh-views FILE` when it is old. See
  [Versions and old files](read_surface.md#versions-and-old-files).
- **Hold connections per operation: open, query, close.** DuckDB's file
  lock covers readers too: an idle read-only handle (a notebook, a GUI
  tab) blocks every writer commit until it closes. See
  [connection discipline](../usage.md#connection-discipline).
- To detect new commits, poll the newest commit id with a short read
  rather than holding a connection open to watch. To write only if
  nobody committed since you read, pass that commit id as
  `expect_commit` on the write: the check runs inside the write
  transaction and fails with `Stale` (`DbError::Stale`,
  `nodal_db.Stale`) without writing anything.
- Expect busy and conflict outcomes. The core reports writer contention
  as a defined error (`DbError::Busy` in Rust, `nodal_db.Busy` in
  Python) after a bounded retry, not as a hang. Readers may briefly fail
  to open while a commit is in progress and should retry.
- A file made by another nodal-db schema version is a defined error
  too: `SchemaMismatch` (`DbError::SchemaMismatch { found, expected, .. }`,
  `nodal_db.SchemaMismatch`, an `ApiError` subclass) from every write,
  which refuses such a file before writing anything, and from
  compaction, extract, erase and the read-surface refresh. Match the variant,
  not the message text. See
  [connection discipline](../usage.md#connection-discipline).
- Compaction can refuse a file whose leftover `<db>.wal` cannot be
  replayed or removed: `UnreplayableWal`
  (`DbError::UnreplayableWal { wal, cause }`, `nodal_db.UnreplayableWal`).
  It is not retryable as is; tell the user to move the WAL aside. A
  compaction that finds a new WAL just before its swap (another process
  wrote meanwhile) fails with `Busy` and can be retried.
- A file that defines a macro named like a DuckDB built-in function in
  its `main` schema (a `CREATE MACRO lower(x) AS …` run with direct SQL)
  is refused by every open: `ShadowedBuiltin`
  (`DbError::ShadowedBuiltin { name, schema, kind }`,
  `nodal_db.ShadowedBuiltin` with `name`, `schema` and `kind`
  attributes; `schema` is `"main"`). Not retryable as is: the user drops
  the macro (the message gives the statement), then compacts the file,
  which fails loudly on a duplicate name written while the macro
  existed.
- A value batch whose type the parameter does not declare is refused
  with nothing written: `UndeclaredValueType`
  (`DbError::UndeclaredValueType`, `nodal_db.UndeclaredValueType`, an
  `ApiError` subclass) naming the segment, target, first entity, entity
  count and the batch's type. One segment may carry batches of several
  declared types (one parameter and alternative, values of several types
  in one commit); each group of batches with the same column types is
  checked on its own. See
  [Values of several types for one parameter](../usage.md#values-of-several-types-for-one-parameter).
- Renames keep ids, so store ids (or re-read names) rather than caching
  class and parameter names across commits. Within one call, address an
  object by the name it has at that point (after a rename, its new name);
  send renames before creates; swap two names over two commits. On a
  template-stamped database a class or parameter rename is refused with
  `TemplateStampedRename` (`DbError::TemplateStampedRename`,
  `nodal_db.TemplateStampedRename`, an `ApiError` subclass) listing every
  refused item; resend the ones the user allows with
  `allow_on_template: true`. See
  [Renaming objects](../usage.md#renaming-objects-and-editing-descriptions).
- A purge of classes, parameters or value lists on a template-stamped
  database is refused the same way with `TemplateStampedPurge`
  (`DbError::TemplateStampedPurge`, `nodal_db.TemplateStampedPurge`, an
  `ApiError` subclass) listing every refused request; resend with
  `allow_on_template: true`. An object delete of a declared class or
  parameter, and `drop_value_list`, need no flag. See
  [Purge](../usage.md#purge).
- Clients that apply templates: after a purge, an object delete or a
  `drop_value_list` removed a declared class, parameter or value list, an
  apply of the same or a changed template refuses with "… was removed
  locally in commit N …" until it runs with `recreate_removed`
  (`ApplyOptions::recreate_removed`, Python `recreate_removed=True`, CLI
  `--recreate-removed`), which re-creates the items with new ids. Ask the
  user before passing it; `plan_with` / `template_plan(...,
  recreate_removed=True)` previews the result.
- **Never call a table macro through an attached database.** Views of
  an attached file (`ATTACH … AS other`, then `other.<view>`) read that
  file, but a table macro called as `other.<macro>(…)` resolves its
  tables in the connection's default database and silently returns that
  database's rows. Make the other file the default with `USE other`
  (and switch back afterwards), or open it on its own connection; never
  store a view that calls another database's macro. A test pins this
  DuckDB behaviour, so an engine upgrade that changes it is noticed.
- Use DuckDB 2.0 or newer to read; see
  [DuckDB version](../usage.md#duckdb-version).

## The executable specification

[`conformance/`](https://github.com/nodal-tools/nodal-db/tree/main/conformance)
holds language-neutral test vectors (canonical encodings, value
encodings, pipeline cases, history protocol, reconstruction of array
values) and an independent Python oracle. Any implementation that
touches canonical data, including a future port, is correct only if it
reproduces these vectors exactly. The vectors are the specification;
the README files in the subdirectories explain the vector formats.

## Error reference

Every error a client should handle is a defined variant of `DbError` in
Rust and an exception class in Python (all derive from
`nodal_db.NodalDbError`; the full tree is on the
[Reference](../reference.md#exceptions) page). Match the variant or the
class, never the message text.

| Rust | Python | What to do |
|---|---|---|
| `Busy` | `Busy` | the file is locked; retry later (the CLI exits 75). `holder` `"this_program"`: close your own reader first |
| `Conflict` | `Conflict` | a write conflict outlasted the retry budget; retry (the CLI exits 75) |
| `Stale` | `Stale` | `expect_commit` did not match; re-read and re-apply |
| `SchemaMismatch` | `SchemaMismatch` | the file has another schema version; re-create it or use a matching build |
| `ReadSurfaceStale` | `ReadSurfaceStale` | refresh the file's read surface |
| `CoveredWrite`, `WriteAndDeleteSameKey` | same names | split the writes and deletes into separate calls, or use `covered_writes="delete_wins"` |
| `UndeclaredValueType` | `UndeclaredValueType` | the batch's type is not declared for the parameter |
| `ClearUnknownReferent` | `ClearUnknownReferent` | a clear names something that does not exist; create it first (a structural change of the same call counts) |
| `ClearConflict` | `ClearConflict` | a clear and a write or delete of the same value in one call; keep one of them |
| `ValueMetadataUnstated` | `ValueMetadataUnstated` | say what new versions of linked values keep (`value_metadata`) |
| `TemplateStampedRename`, `TemplateStampedPurge` | same names | ask the user, then resend with `allow_on_template` |
| `ShadowedBuiltin` | `ShadowedBuiltin` | drop the offending macro, then compact |
| `UnreplayableWal` | `UnreplayableWal` | move the leftover WAL aside, then compact (or read the file without it) |
| `NotNodalDb` | `NotNodalDb` | the path is not a nodal-db file; `reason` says what it is |
| `UnknownName` | `UnknownName` | the file has no such scenario or class (`kind`, `name`) |
| `Inconsistent` | `Inconsistent` | another program changed the file by SQL: show `what` and `names`, restore or repair it; `problems` has the facts of each fault |
| `NoPermission`, `Damaged` | same names | get the right to read `path`; restore the file from a copy |
| `OutOfMemory` | `OutOfMemory` | raise the reader's `memory_limit`, or read less at a time |
| `TimeLimit`, `Interrupted` | same names | the reader has ended; open a new one |
| `Api` | `ApiError` | a caller-contract problem; the message says which |
| `NewerDuckdb` | `VersionTooOld` | use a newer nodal-db |
| `VersionTooOld`, `SchemaDir`, `Duckdb`, `Canon` / `Encode`, `Arrow`, `Internal` and the axis errors | `VersionTooOld`, `SchemaError`, `DatabaseError`, `CanonError`, `ArrowError`, `InternalError` | not retryable; report them |

The Python classes from `Stale` to `TemplateStampedPurge` (and
`ClearUnknownReferent`, `ClearConflict`) are `ApiError` subclasses, so `except nodal_db.ApiError` also catches them.

