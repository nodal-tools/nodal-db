//! `nodal-db import` — the Arrow-IPC bulk-format importer (the format and its
//! error classes E1–E10: `docs/dev/arrow_import_format.md`). The importer is a
//! thin adapter: parse container → validate metadata → structurally normalize
//! (dictionary decode, s/ms→µs timestamp upcast, dense→long expansion) → ONE
//! `core::api::commit` call. It NEVER re-canonicalizes: every transformation
//! here is structural (unit arithmetic on the same instant, order-preserving
//! coordinate pairing), never an interpretation of the data.

use std::collections::HashSet;
use std::io::Cursor;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{anyhow, bail, Result};
use arrow::array::{
    Array, ArrayRef, Float64Array, Int64Array, ListArray, PrimitiveArray, StringArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampSecondArray,
};
use arrow::compute::cast;
use arrow::datatypes::{ArrowTimestampType, TimestampMillisecondType, TimestampSecondType};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow::ipc::reader::StreamReader;
use arrow::record_batch::RecordBatch;

use nodal_db_core::api::{commit, ChangeSet, ClearKey, Segment};
use nodal_db_core::canon::timestamp_in_range;
use nodal_db_core::error::DbError;
use nodal_db_core::reconstruct::expand_dense_row;
use nodal_db_core::types::{
    Action, FoldedSpelling, MetadataChange, Scope, Tier, WarningKind, WriteOptions,
};

/// Compile-time proof (risk R2) that the pinned direct `arrow` and the
/// `duckdb::arrow` re-export are ONE crate: an IPC-read batch crosses into the
/// core's duckdb::arrow-typed signature with no conversion. If the versions
/// ever diverge, this function stops compiling — the intended tripwire.
#[allow(dead_code)]
fn arrow_versions_unify(
    b: arrow::record_batch::RecordBatch,
) -> nodal_db_core::duckdb::arrow::record_batch::RecordBatch {
    b
}

/// Schema-level metadata keys this reader knows; any other `nodal:`
/// key is warn-and-ignore.
const KNOWN_SCHEMA_KEYS: [&str; 7] = [
    "nodal:format",
    "nodal:format_version",
    "nodal:segment_count",
    "nodal:class",
    "nodal:parameter",
    "nodal:alternative",
    "nodal:form",
];
/// Field-level metadata keys this reader knows.
const KNOWN_FIELD_KEYS: [&str; 1] = ["nodal:label_domain"];

pub struct ImportArgs {
    pub file: PathBuf,
    pub db: PathBuf,
    pub alternative: Option<String>,
    pub class: Option<String>,
    pub parameter: Option<String>,
    pub user: Option<String>,
    pub message: String,
    /// `WriteOptions::retain_content`: `--retain-content` / `--no-retain-content`.
    pub retain_content: Option<bool>,
    pub value_metadata: Option<ValueMetadataArg>,
}

/// `--value-metadata`: the save-scope keep / clear statement of the import.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum ValueMetadataArg {
    Keep,
    Clear,
}

/// A retryable import failure (E9: the database was busy or write
/// conflicts persisted); `main` exits 75 for it.
#[derive(Debug)]
pub(crate) struct Retryable(pub String);

impl std::fmt::Display for Retryable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Retryable {}

pub fn run(args: &ImportArgs) -> Result<()> {
    // The commit author is a CLI usage concern, resolved before the container
    // is even read (critique F5): a missing author is not a payload error and
    // must not wear an E-class after a possibly-large decode.
    let user = resolve_user(args)?;
    require_db(&args.db)?;

    let size = std::fs::metadata(&args.file)
        .map_err(|e| anyhow!("cannot read {}: {e}", args.file.display()))?
        .len();
    if size > MAX_INPUT_BYTES {
        bail!(
            "{}: {size} bytes is more than the importer reads in one file ({} GiB); \
             split the data into several imports",
            args.file.display(),
            MAX_INPUT_BYTES >> 30
        );
    }
    let bytes = std::fs::read(&args.file)
        .map_err(|e| anyhow!("cannot read {}: {e}", args.file.display()))?;
    // E1: not an IPC stream — empty file or the IPC *file* (Feather) magic.
    if bytes.is_empty() {
        bail!(
            "E1: {} is empty (0 bytes) — not an Arrow IPC stream",
            args.file.display()
        );
    }
    if bytes.len() >= 6 && &bytes[..6] == b"ARROW1" {
        bail!(
            "E1: {} is in the Arrow IPC *file* (Feather / random-access) format; \
             this importer accepts only the IPC *stream* format \
             (pyarrow: pa.ipc.new_stream, not new_file)",
            args.file.display()
        );
    }

    // Before any decoding: no compressed buffer may declare more decompressed
    // bytes than the importer allows (arrow reserves the declared size up
    // front, so a crafted prefix would abort the process).
    check_decompressed_sizes(&bytes)?;

    let raws = split_segments(&bytes)?;

    // Per-segment metadata validation (E2–E5), then container-level integrity:
    // version agreement (E3), segment_count agreement + actual-count (E10),
    // duplicate targets (E7). All validation is front-loaded (§9.2) — no DB is
    // touched until the whole container has been validated and normalized.
    let metas: Vec<SegMeta> = raws
        .iter()
        .map(|r| parse_meta(r.ordinal, &r.schema))
        .collect::<Result<_>>()?;

    let first_version = metas[0].version;
    let first_count = metas[0].segment_count;
    for m in &metas {
        if m.version != first_version {
            bail!(
                "E3: segments disagree on nodal:format_version ({}.{} vs {}.{})",
                first_version.0,
                first_version.1,
                m.version.0,
                m.version.1
            );
        }
        if m.segment_count != first_count {
            bail!(
                "E10: segments disagree on nodal:segment_count ({first_count} vs {})",
                m.segment_count
            );
        }
    }
    if first_count != raws.len() as u64 {
        bail!(
            "E10: container holds {} segment(s) but every segment declares \
             nodal:segment_count = {first_count} — truncation or mis-assembly suspected",
            raws.len()
        );
    }

    // E7: duplicate (class, parameter, alternative) target, case-insensitive
    // (§4.2 — core name resolution folds via DuckDB lower(), which is Unicode;
    // alternative names carry no ASCII charset CHECK, so the fold here must be
    // Unicode too or Ä/ä-aliased targets slip past — critique F3).
    // A `cleared` segment has its own target set: it may share its target
    // with one value segment, with disjoint entities (checked below).
    let mut targets: HashSet<(String, String, String)> = HashSet::new();
    let mut cleared_targets: HashSet<(String, String, String)> = HashSet::new();
    let mut segments: Vec<Segment> = Vec::with_capacity(raws.len());
    let mut clears: Vec<ClearKey> = Vec::new();
    // Per cleared segment: its target, the folded names it clears, its
    // ordinal.
    type ClearedSet = ((String, String, String), HashSet<String>, usize);
    let mut cleared_sets: Vec<ClearedSet> = Vec::new();
    let mut budget = DecodeBudget::default();
    for (raw, meta) in raws.iter().zip(&metas) {
        let alternative = effective_alternative(raw.ordinal, meta, args)?;
        assert_flags(raw.ordinal, meta, args)?;
        if meta.form == Form::Cleared {
            let target = (
                fold_name(&meta.class),
                fold_name(&meta.parameter),
                fold_name(&alternative),
            );
            if !cleared_targets.insert(target.clone()) {
                bail!(
                    "E7: duplicate cleared target {}:{} (alternative {:?}) across segments \
                     (comparison is case-insensitive)",
                    meta.class,
                    meta.parameter,
                    alternative
                );
            }
            let names = cleared_entities(raw, meta, &mut budget)?;
            let folded: HashSet<String> = names.iter().map(|n| fold_name(n)).collect();
            cleared_sets.push((target, folded, raw.ordinal));
            clears.extend(names.into_iter().map(|entity| ClearKey {
                class: meta.class.clone(),
                parameter: meta.parameter.clone(),
                alternative: alternative.clone(),
                entity,
            }));
            continue;
        }
        if !targets.insert((
            fold_name(&meta.class),
            fold_name(&meta.parameter),
            fold_name(&alternative),
        )) {
            bail!(
                "E7: duplicate target {}:{} (alternative {:?}) across segments \
                 (comparison is case-insensitive)",
                meta.class,
                meta.parameter,
                alternative
            );
        }
        let batches = normalize_segment(raw, meta, &mut budget)?;
        segments.push(Segment {
            class: meta.class.clone(),
            parameter: meta.parameter.clone(),
            alternative,
            batches,
            // Domains ride exclusively in `nodal:label_domain` field metadata
            // (§7.1) — the in-process arg is empty by spec.
            domains: vec![],
        });
    }

    // E7: an entity both written by a value segment and cleared by a cleared
    // segment of the same target.
    for (target, folded, ordinal) in &cleared_sets {
        for seg in &segments {
            let st = (
                fold_name(&seg.class),
                fold_name(&seg.parameter),
                fold_name(&seg.alternative),
            );
            if st != *target {
                continue;
            }
            for b in &seg.batches {
                let Some(names) = b.column(0).as_any().downcast_ref::<StringArray>() else {
                    continue;
                };
                if let Some(n) = names
                    .iter()
                    .flatten()
                    .find(|n| folded.contains(&fold_name(n)))
                {
                    bail!(
                        "E7: segment {ordinal} ({}:{}) clears entity {n:?}, which a value \
                         segment of the same target writes: an entity is either written or \
                         cleared in one import",
                        seg.class,
                        seg.parameter
                    );
                }
            }
        }
    }

    let opts = WriteOptions {
        retain_content: args.retain_content,
        ..Default::default()
    };
    let n_segments = segments.len() + cleared_sets.len();
    // The import's keep / clear statement (one save-scope item of the
    // metadata channel, through the one write entry point).
    let metadata = match args.value_metadata {
        None => vec![],
        Some(v) => vec![MetadataChange::ValueMetadata {
            scope: Scope::Save,
            action: match v {
                ValueMetadataArg::Keep => Action::Keep,
                ValueMetadataArg::Clear => Action::Clear,
            },
        }],
    };
    let set = ChangeSet {
        segments,
        clears,
        metadata,
        ..Default::default()
    };
    let report = commit(&args.db, set, &user, &args.message, opts).map_err(|e| match e {
        // E9: busy / conflict budget exhausted at commit (exit 75).
        DbError::Busy { .. } | DbError::Conflict { .. } => {
            anyhow::Error::new(Retryable(format!("E9: {e}")))
        }
        // Everything else the core rejects is the E6 malformed-payload
        // class (core-surfaced canonicalization errors, §9.1).
        other => anyhow!("E6: {other}"),
    })?;

    // Success summary + warnings (warnings MUST be printed — decision B).
    let tiers: Vec<&str> = report
        .tiers
        .iter()
        .map(|t| match t {
            Tier::Scalar => "scalar",
            Tier::Array => "array",
            Tier::Long => "long",
        })
        .collect();
    if report.commit_id == 0 {
        // Every value equal to the stored one: the core made no commit
        // (skip_unchanged_writes_PLAN D1), so the message is not recorded.
        say!(
            "imported {}: no changes (nothing committed), {} segment(s), {} value(s) unchanged",
            args.file.display(),
            n_segments,
            report.values_unchanged,
        );
    } else {
        say!(
            "imported {}: commit {}, {} segment(s), {} value(s) written ({} cleared), \
             {} unchanged, {} row(s) written, axes {} created / {} reused, tiers [{}]",
            args.file.display(),
            report.commit_id,
            n_segments,
            report.values_written,
            report.values_cleared,
            report.values_unchanged,
            report.rows_written,
            report.axes_created,
            report.axes_reused,
            tiers.join(", ")
        );
    }
    for w in &report.warnings {
        match &w.kind {
            WarningKind::AutoCreated => {
                say!(
                    "warning: auto-created {} {:?} (id {})",
                    w.object_type,
                    w.name,
                    w.id
                )
            }
            WarningKind::TimezoneNormalized { column, tz } => say!(
                "warning: timezone-normalized column {column:?} (tz {tz}); \
                 stored as the UTC-µs instants unchanged"
            ),
            // Import never issues deletes, but the match is exhaustive: surface
            // these consistently if the shared write path ever emits one.
            WarningKind::UnknownReferent { key_index, level } => {
                say!("warning: unknown {level} for delete key {key_index} (skipped)")
            }
            WarningKind::NothingToDelete { key_index } => {
                say!("warning: nothing to delete for key {key_index} (no live value)")
            }
            WarningKind::DroppedByDelete { .. } => {
                say!(
                    "warning: write of {} dropped (a delete in the call covers it)",
                    w.name
                )
            }
            WarningKind::ClearDroppedByDelete { clear_index, .. } => {
                say!(
                    "warning: clear {clear_index} of {} dropped (a delete in the call covers it)",
                    w.name
                )
            }
            WarningKind::TextNormalized {
                what,
                count,
                written,
                stored,
            } => say!(
                "warning: {count} {what}(s) of {} stored in Unicode NFC, e.g. {written:?} as \
                 {stored:?} (spellings that differ only in normalization are one {what})",
                w.name
            ),
            // Summarized below, once per spelling across the segments.
            WarningKind::NameFolded { .. } => {}
            // Import never purges; the match is exhaustive.
            WarningKind::PurgeLarge {
                request_index,
                cells,
                threshold,
            } => say!(
                "warning: purge request {request_index} covers {cells} cells (more than \
                 {threshold})"
            ),
        }
    }
    for line in name_folded_lines(&report.warnings) {
        say!("{line}");
    }
    Ok(())
}

/// The `NameFolded` warnings of one import, one line per object type
/// instead of one per segment: the core lists each segment's folded
/// references (`spellings`, each a written spelling and the row it
/// resolved to), and a name is counted once per (object type, row,
/// spelling) however many segments refer to it. The row id keeps two
/// objects that share a spelling apart (entities of different classes).
fn name_folded_lines(warnings: &[nodal_db_core::types::Warning]) -> Vec<String> {
    struct Group<'a> {
        object_type: &'a str,
        names: Vec<&'a FoldedSpelling>,
        seen: HashSet<(i64, &'a str)>,
        places: Vec<String>,
    }
    let mut groups: Vec<Group<'_>> = Vec::new();
    for w in warnings {
        let WarningKind::NameFolded {
            what, spellings, ..
        } = &w.kind
        else {
            continue;
        };
        let i = match groups.iter().position(|g| g.object_type == w.object_type) {
            Some(i) => i,
            None => {
                groups.push(Group {
                    object_type: &w.object_type,
                    names: Vec::new(),
                    seen: HashSet::new(),
                    places: Vec::new(),
                });
                groups.len() - 1
            }
        };
        let g = &mut groups[i];
        g.places.push(if w.name.is_empty() {
            what.clone()
        } else {
            format!("{what} {}", w.name)
        });
        for s in spellings {
            if g.seen.insert((s.id, s.written.as_str())) {
                g.names.push(s);
            }
        }
    }
    groups
        .into_iter()
        .filter(|g| !g.names.is_empty())
        .map(|g| {
            let first = g.names[0];
            let shown: Vec<&str> = g.places.iter().take(3).map(String::as_str).collect();
            let more = if g.places.len() > 3 {
                format!(", and {} more", g.places.len() - 3)
            } else {
                String::new()
            };
            format!(
                "warning: {} {} name(s) matched an existing {} spelled differently (names \
                 are case-insensitive), e.g. {:?} is stored as {:?} (id {}); in {} \
                 place(s): {}{more}",
                g.names.len(),
                g.object_type,
                g.object_type,
                first.written,
                first.stored,
                first.id,
                g.places.len(),
                shown.join(", ")
            )
        })
        .collect()
}

/// Resolve the commit author: `--user` if given (must be
/// non-blank), else the first of `USER`/`USERNAME`/`LOGNAME` whose value is
/// non-blank — a set-but-empty variable falls through. No source
/// at all is a plain CLI usage error, not an E-class payload error.
/// `pub(crate)`: the ONE author-resolution rule for every verb (`import`,
/// `template`, `init --template`).
pub(crate) fn resolve_user_from(explicit: Option<&str>) -> Result<String> {
    if let Some(u) = explicit {
        let u = u.trim();
        if u.is_empty() {
            bail!("--user must be non-empty");
        }
        return Ok(u.to_string());
    }
    ["USER", "USERNAME", "LOGNAME"]
        .iter()
        .find_map(|key| {
            std::env::var(key)
                .ok()
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        })
        .ok_or_else(|| {
            anyhow!(
                "no commit author: --user was not given and none of USER/USERNAME/LOGNAME \
                 is set to a non-blank value (pass --user <name>)"
            )
        })
}

/// `--db` must name an existing database (created by `nodal-db init`). A plain
/// usage error with no E-class, checked before any work: DuckDB's read-write
/// open would otherwise create an empty file at a typo'd path. `pub(crate)`:
/// every verb that takes an existing database uses it.
pub(crate) fn require_db(db: &std::path::Path) -> Result<()> {
    if !db.is_file() {
        bail!(
            "--db {}: no such database file (create it with `nodal-db init`)",
            db.display()
        );
    }
    Ok(())
}

fn resolve_user(args: &ImportArgs) -> Result<String> {
    resolve_user_from(args.user.as_deref())
}

// ---------------------------------------------------------------------------
// Container framing: segment loop with per-segment EOS verification (§2.2/.1)
// ---------------------------------------------------------------------------

struct RawSegment {
    ordinal: usize,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
}

fn split_segments(bytes: &[u8]) -> Result<Vec<RawSegment>> {
    let mut out: Vec<RawSegment> = Vec::new();
    let mut pos = 0usize;
    while pos < bytes.len() {
        let ordinal = out.len() + 1;
        // Plain (unbuffered) StreamReader: `try_new_buffered` reads ahead past
        // the segment boundary and breaks the resume-at-position loop (§2.2).
        let mut cursor = Cursor::new(&bytes[pos..]);
        let reader = StreamReader::try_new(&mut cursor, None).map_err(|e| {
            if ordinal == 1 {
                anyhow!("E1: not an Arrow IPC stream: {e}")
            } else {
                anyhow!(
                    "E6: trailing bytes after segment {} do not begin a valid IPC stream: {e}",
                    ordinal - 1
                )
            }
        })?;
        let schema = reader.schema();
        let mut batches = Vec::new();
        for b in reader {
            batches.push(b.map_err(|e| anyhow!("E6: segment {ordinal}: {e}"))?);
        }
        let consumed = cursor.position() as usize;
        let end = pos + consumed;
        // Truncation defense (§2.2.1): every stock reader treats a bare EOF at
        // a message boundary as a clean end of stream, so EOS-terminated must
        // be distinguished from bare-EOF-terminated here — by walking the
        // message frames, never by comparing raw trailing bytes: a batch body
        // whose last 8 bytes coincidentally equal the EOS sequence must not
        // pass for a terminator (critique F1).
        match classify_termination(&bytes[pos..end])
            .map_err(|e| anyhow!("E6: segment {ordinal}: {e}"))?
        {
            Termination::Eos => {}
            Termination::LegacyEos => bail!(
                "E10: segment {ordinal} ends with the legacy (pre-Arrow-0.15) 4-byte \
                 end-of-stream marker, not the 8-byte marker the format requires \
                 — likely a legacy-format IPC stream; rewrite it with a \
                 modern Arrow writer"
            ),
            Termination::BareEof => bail!(
                "E10: segment {ordinal} is not terminated by the end-of-stream marker \
                 — truncation suspected (producer crash before close?)"
            ),
        }
        pos = end;
        out.push(RawSegment {
            ordinal,
            schema,
            batches,
        });
    }
    Ok(out)
}

/// The largest input file the importer reads (it reads the whole file into
/// memory first).
const MAX_INPUT_BYTES: u64 = 16 << 30;
/// The largest decompressed size one compressed buffer may declare: arrow
/// reserves the declared size before it decompresses, so the prefix, not the
/// real content, decides the allocation. 2 GiB is more than one column
/// buffer of a 32-bit-offset Arrow array can address.
const MAX_DECOMPRESSED_BUFFER: u64 = 2 << 30;
/// The largest decompressed size all compressed buffers of one file may
/// declare together.
const MAX_DECOMPRESSED_TOTAL: u64 = 16 << 30;

/// Walk every IPC message frame of the whole container (all segments; the
/// frame layout is [`classify_termination`]'s) and refuse (E6) a compressed
/// record or dictionary batch whose buffers declare more decompressed bytes
/// than [`MAX_DECOMPRESSED_BUFFER`] each or [`MAX_DECOMPRESSED_TOTAL`]
/// together. Each compressed buffer starts with its decompressed length as
/// a little-endian `i64` (`-1`: stored uncompressed). Runs before any
/// `StreamReader`, so a crafted prefix can never reach arrow's allocation.
/// Frames it cannot walk are left to the reader, which reports them.
fn check_decompressed_sizes(bytes: &[u8]) -> Result<()> {
    const CONT: [u8; 4] = [0xff; 4];
    let mut pos = 0usize;
    let mut total: u64 = 0;
    while pos + 4 <= bytes.len() {
        let word: [u8; 4] = bytes[pos..pos + 4].try_into().unwrap();
        let (meta_len, header) = if word == CONT {
            if pos + 8 > bytes.len() {
                return Ok(());
            }
            (
                i32::from_le_bytes(bytes[pos + 4..pos + 8].try_into().unwrap()),
                8usize,
            )
        } else {
            (i32::from_le_bytes(word), 4usize)
        };
        if meta_len == 0 {
            // An end-of-stream frame; the next segment (if any) follows.
            pos += header;
            continue;
        }
        let Ok(meta_len) = usize::try_from(meta_len) else {
            return Ok(());
        };
        let Some(meta_end) = pos
            .checked_add(header + meta_len)
            .filter(|&e| e <= bytes.len())
        else {
            return Ok(());
        };
        let Ok(msg) = arrow::ipc::root_as_message(&bytes[pos + header..meta_end]) else {
            return Ok(());
        };
        let Ok(body_len) = usize::try_from(msg.bodyLength()) else {
            return Ok(());
        };
        let Some(body_end) = meta_end.checked_add(body_len).filter(|&e| e <= bytes.len()) else {
            return Ok(());
        };
        let batch = msg
            .header_as_record_batch()
            .or_else(|| msg.header_as_dictionary_batch().and_then(|d| d.data()));
        if let Some(batch) = batch.filter(|b| b.compression().is_some()) {
            let body = &bytes[meta_end..body_end];
            for buf in batch.buffers().into_iter().flatten() {
                let (Ok(off), Ok(len)) =
                    (usize::try_from(buf.offset()), usize::try_from(buf.length()))
                else {
                    continue;
                };
                if len < 8 {
                    continue;
                }
                let Some(prefix) = off.checked_add(8).and_then(|end| body.get(off..end)) else {
                    continue;
                };
                let declared = i64::from_le_bytes(prefix.try_into().unwrap());
                if declared == -1 {
                    continue;
                }
                let declared = u64::try_from(declared).map_err(|_| {
                    anyhow!(
                        "E6: a compressed buffer in the IPC message at byte {pos} declares \
                         a negative decompressed length ({declared})"
                    )
                })?;
                if declared > MAX_DECOMPRESSED_BUFFER {
                    bail!(
                        "E6: a compressed buffer in the IPC message at byte {pos} declares \
                         {declared} decompressed bytes, more than the importer accepts for \
                         one buffer ({} GiB)",
                        MAX_DECOMPRESSED_BUFFER >> 30
                    );
                }
                total = total.saturating_add(declared);
                if total > MAX_DECOMPRESSED_TOTAL {
                    bail!(
                        "E6: the compressed buffers of this file declare more than {} GiB \
                         of decompressed data in total; split the data into several imports",
                        MAX_DECOMPRESSED_TOTAL >> 30
                    );
                }
            }
        }
        pos = body_end;
    }
    Ok(())
}

/// How the byte range a `StreamReader` consumed terminates.
enum Termination {
    /// A genuine 8-byte end-of-stream frame (continuation sentinel + zero
    /// metadata length) exactly at the reader's stop position.
    Eos,
    /// A pre-Arrow-0.15 4-byte EOS frame (zero length, no continuation prefix)
    /// at the stop position — a well-formed *legacy* stream, which the format
    /// nevertheless rejects (the 8-byte marker is normative).
    LegacyEos,
    /// The range ends at a message boundary with no EOS frame: bare-EOF
    /// truncation (producer crash before close).
    BareEof,
}

/// Walk the IPC message frames of one consumed segment range and classify its
/// termination. Each frame is a 4-byte continuation sentinel + 4-byte metadata
/// length (legacy: length only), the flatbuffer metadata, then
/// `Message.bodyLength()` body bytes — so the walk lands exactly on every
/// message boundary the reader saw, and only a real EOS *frame* at the stop
/// position counts as termination.
fn classify_termination(seg: &[u8]) -> Result<Termination> {
    const CONT: [u8; 4] = [0xff; 4];
    let mut pos = 0usize;
    loop {
        if pos + 4 > seg.len() {
            return Ok(Termination::BareEof);
        }
        let word: [u8; 4] = seg[pos..pos + 4].try_into().unwrap();
        let (meta_len, header) = if word == CONT {
            if pos + 8 > seg.len() {
                return Ok(Termination::BareEof);
            }
            (
                i32::from_le_bytes(seg[pos + 4..pos + 8].try_into().unwrap()),
                8usize,
            )
        } else {
            // Pre-0.15 framing: the length arrives without a continuation
            // sentinel (arrow-rs reads both; the format accepts only modern).
            (i32::from_le_bytes(word), 4usize)
        };
        if meta_len == 0 {
            // An EOS frame — genuine only when it sits exactly at the stop
            // position (an EOS the reader read past cannot terminate anything).
            return Ok(if pos + header == seg.len() {
                if header == 8 {
                    Termination::Eos
                } else {
                    Termination::LegacyEos
                }
            } else {
                Termination::BareEof
            });
        }
        let meta_len = usize::try_from(meta_len)
            .map_err(|_| anyhow!("bad metadata length {meta_len} in IPC frame at byte {pos}"))?;
        let meta_end = pos
            .checked_add(header + meta_len)
            .filter(|&e| e <= seg.len())
            .ok_or_else(|| anyhow!("IPC frame at byte {pos} overruns the segment"))?;
        let msg = arrow::ipc::root_as_message(&seg[pos + header..meta_end])
            .map_err(|e| anyhow!("invalid IPC message flatbuffer at byte {pos}: {e}"))?;
        let body_len = usize::try_from(msg.bodyLength())
            .map_err(|_| anyhow!("negative bodyLength in IPC message at byte {pos}"))?;
        pos = meta_end
            .checked_add(body_len)
            .filter(|&e| e <= seg.len())
            .ok_or_else(|| anyhow!("IPC message body at byte {pos} overruns the segment"))?;
    }
}

// ---------------------------------------------------------------------------
// Segment schema metadata (§3, §4)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum Form {
    Long,
    Dense,
    /// One `entity` column: each listed entity's value of the target is
    /// cleared (a cleared value: "this alternative has no value").
    Cleared,
}

struct SegMeta {
    class: String,
    parameter: String,
    alternative: Option<String>,
    form: Form,
    version: (u32, u32),
    segment_count: u64,
}

fn parse_meta(ordinal: usize, schema: &Schema) -> Result<SegMeta> {
    let md = schema.metadata();

    // E2: format id.
    match md.get("nodal:format").map(String::as_str) {
        Some("nodal-db-bulk") => {}
        Some(other) => {
            bail!("E2: segment {ordinal}: nodal:format is {other:?}, expected \"nodal-db-bulk\"")
        }
        None => bail!("E2: segment {ordinal}: nodal:format metadata key is missing"),
    }

    // E3: version (MAJOR.MINOR; reader supports major 1, any minor — §3.2).
    let ver = md
        .get("nodal:format_version")
        .ok_or_else(|| anyhow!("E3: segment {ordinal}: nodal:format_version is missing"))?;
    let version = parse_version(ver)
        .map_err(|e| anyhow!("E3: segment {ordinal}: bad nodal:format_version {ver:?}: {e}"))?;
    if version.0 != 1 {
        bail!(
            "E3: segment {ordinal}: format version {ver} has major {} but this reader \
             supports major 1 only — no fallback parsing is attempted",
            version.0
        );
    }

    // Required keys (E4) + segment_count value sanity (E10).
    let count_raw = md
        .get("nodal:segment_count")
        .ok_or_else(|| anyhow!("E4: segment {ordinal}: nodal:segment_count is missing"))?;
    let segment_count: u64 = match count_raw.parse() {
        Ok(n) if n >= 1 => n,
        _ => bail!(
            "E10: segment {ordinal}: nodal:segment_count {count_raw:?} is not a positive integer"
        ),
    };
    let class = md
        .get("nodal:class")
        .ok_or_else(|| anyhow!("E4: segment {ordinal}: nodal:class is missing"))?
        .clone();
    let parameter = md
        .get("nodal:parameter")
        .ok_or_else(|| anyhow!("E4: segment {ordinal}: nodal:parameter is missing"))?
        .clone();
    let form = match md.get("nodal:form").map(String::as_str) {
        Some("long") => Form::Long,
        Some("dense") => Form::Dense,
        Some("cleared") => Form::Cleared,
        Some(other) => bail!(
            "E4: segment {ordinal} ({class}:{parameter}): unknown nodal:form {other:?} \
             (this reader supports long | dense | cleared; a newer format minor version may \
             add forms)"
        ),
        None => bail!("E4: segment {ordinal} ({class}:{parameter}): nodal:form is missing"),
    };
    let alternative = md.get("nodal:alternative").cloned();

    // E5 (warning, not error): unknown nodal:-namespaced keys; keys outside
    // the namespace are foreign tools' business and ignored silently.
    for key in md.keys() {
        if key.starts_with("nodal:") && !KNOWN_SCHEMA_KEYS.contains(&key.as_str()) {
            say!("warning: segment {ordinal}: ignoring unknown metadata key {key:?} (E5)");
        }
    }
    for field in schema.fields() {
        for key in field.metadata().keys() {
            if key.starts_with("nodal:") && !KNOWN_FIELD_KEYS.contains(&key.as_str()) {
                say!(
                    "warning: segment {ordinal}: ignoring unknown metadata key {key:?} \
                     on field {:?} (E5)",
                    field.name()
                );
            }
        }
    }

    Ok(SegMeta {
        class,
        parameter,
        alternative,
        form,
        version,
        segment_count,
    })
}

/// `MAJOR.MINOR`, decimal, no leading zeros.
fn parse_version(s: &str) -> Result<(u32, u32)> {
    let parts: Vec<&str> = s.split('.').collect();
    if parts.len() != 2 {
        bail!("expected MAJOR.MINOR");
    }
    let mut nums = [0u32; 2];
    for (i, p) in parts.iter().enumerate() {
        if p.is_empty() || !p.chars().all(|c| c.is_ascii_digit()) {
            bail!("non-decimal component {p:?}");
        }
        if p.len() > 1 && p.starts_with('0') {
            bail!("leading zero in component {p:?}");
        }
        nums[i] = p.parse()?;
    }
    Ok((nums[0], nums[1]))
}

/// The segment's alternative: metadata if present, else the CLI flag; both present ⇒ must match
/// case-insensitively; neither ⇒ E4.
fn effective_alternative(ordinal: usize, meta: &SegMeta, args: &ImportArgs) -> Result<String> {
    match (&meta.alternative, &args.alternative) {
        (Some(m), Some(f)) => {
            // The core's name fold (engine rule 8) of the NFC names the core
            // stores (the text rule, `nodal_db_core::text`).
            if fold_name(m) != fold_name(f) {
                bail!(
                    "E4: segment {ordinal} ({}:{}): nodal:alternative {m:?} conflicts with \
                     --alternative {f:?} (neither takes precedence: they must match, case-insensitively)",
                    meta.class,
                    meta.parameter
                );
            }
            Ok(m.clone())
        }
        (Some(m), None) => Ok(m.clone()),
        (None, Some(f)) => Ok(f.clone()),
        (None, None) => bail!(
            "E4: segment {ordinal} ({}:{}): no alternative — neither nodal:alternative \
             metadata nor --alternative was given",
            meta.class,
            meta.parameter
        ),
    }
}

/// The core's name identity of a user-typed name: `types::fold` of its NFC
/// form, exactly how the core resolves it (engine rules 8 and 10). Every name
/// compare in the importer goes through this.
fn fold_name(s: &str) -> String {
    nodal_db_core::types::fold(&nodal_db_core::text::nfc(s))
}

/// `--class` / `--parameter` are assertions, not selectors: a
/// non-matching segment is an error, never skipped. Compared by the core's
/// name identity (`fold_name`): the names are Unicode.
fn assert_flags(ordinal: usize, meta: &SegMeta, args: &ImportArgs) -> Result<()> {
    if let Some(c) = &args.class {
        if fold_name(c) != fold_name(&meta.class) {
            bail!(
                "E4: segment {ordinal} targets class {:?} but --class {c:?} was asserted",
                meta.class
            );
        }
    }
    if let Some(p) = &args.parameter {
        if fold_name(p) != fold_name(&meta.parameter) {
            bail!(
                "E4: segment {ordinal} targets parameter {:?} but --parameter {p:?} was asserted",
                meta.parameter
            );
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Payload normalization (§5 long, §6 dense) — structural only, never
// interpretive: dictionary decode, s/ms→µs upcast, dense→long expansion.
// ---------------------------------------------------------------------------

fn normalize_segment(
    raw: &RawSegment,
    meta: &SegMeta,
    budget: &mut DecodeBudget,
) -> Result<Vec<RecordBatch>> {
    let ordinal = raw.ordinal;
    let tag = format!("segment {ordinal} ({}:{})", meta.class, meta.parameter);

    // A segment whose batches total zero rows is an error (§2.3): no zero-row
    // write, no metadata-only auto-create.
    let total_rows: usize = raw.batches.iter().map(RecordBatch::num_rows).sum();
    if total_rows == 0 {
        bail!(
            "E6: {tag}: zero rows across {} record batch(es) — nothing to import",
            raw.batches.len()
        );
    }

    check_name_tripwires(&tag, &raw.schema)?;

    match meta.form {
        Form::Long => {
            // Row numbers in messages are relative to the segment, not to the
            // record batch: producers think in tables, batch splits are arbitrary.
            let mut row_offset = 0usize;
            raw.batches
                .iter()
                .map(|b| {
                    let r = normalize_long_batch(&tag, b, row_offset, budget);
                    row_offset += b.num_rows();
                    r
                })
                .collect()
        }
        Form::Dense => raw
            .batches
            .iter()
            .map(|b| expand_dense_batch(&tag, b, budget))
            .collect(),
        Form::Cleared => unreachable!("cleared segments are read by cleared_entities"),
    }
}

/// The entity names of a `cleared` segment (§ "Cleared form"): exactly one
/// column, `utf8` (dictionary-encoded `utf8` is decoded), no null or empty
/// name, no entity twice (compared by the core's name identity), at least
/// one row. Any violation is E6.
fn cleared_entities(
    raw: &RawSegment,
    meta: &SegMeta,
    budget: &mut DecodeBudget,
) -> Result<Vec<String>> {
    let tag = format!(
        "segment {} ({}:{})",
        raw.ordinal, meta.class, meta.parameter
    );
    let ncols = raw.schema.fields().len();
    if ncols != 1 {
        bail!(
            "E6: {tag}: a cleared segment has exactly one column (the entity names), got {ncols}"
        );
    }
    let field = &raw.schema.fields()[0];
    // The reserved column names are an ASCII vocabulary, not user names.
    #[allow(clippy::disallowed_methods)]
    if field.name().eq_ignore_ascii_case("value") {
        bail!("E6: {tag}: a cleared segment's one column is the entity column, not \"value\"");
    }
    let mut out: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for b in &raw.batches {
        // Dictionary-encoded names decode through the one decoder, which
        // checks the longest referenced name and charges the import's decode
        // budget BEFORE decoding (as for long and dense segments).
        let (_, col) = decode_encodings(&tag, field, b.column(0), true, budget)?;
        if col.data_type() != &DataType::Utf8 {
            bail!(
                "E6: {tag}: the entity column of a cleared segment must be utf8, got {}",
                col.data_type()
            );
        }
        let names = col
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| anyhow!("E6: {tag}: the entity column is not a utf8 array"))?;
        for n in names.iter() {
            let Some(n) = n else {
                bail!("E6: {tag}: null entity name in a cleared segment");
            };
            if n.trim().is_empty() {
                bail!("E6: {tag}: empty entity name in a cleared segment");
            }
            if n.len() > MAX_NAME_BYTES {
                bail!(
                    "E6: {tag}: an entity name of {} bytes is longer than {MAX_NAME_BYTES}",
                    n.len()
                );
            }
            if !seen.insert(fold_name(n)) {
                bail!(
                    "E6: {tag}: entity {n:?} is listed twice in a cleared segment (names are \
                     compared case-insensitively)"
                );
            }
            out.push(n.to_string());
        }
    }
    if out.is_empty() {
        bail!("E6: {tag}: zero rows — nothing to clear");
    }
    Ok(out)
}

/// A column literally named `entity`/`value` (case-insensitively) at a
/// position other than its slot is E6 (the SHOULD-names are tripwires whenever
/// present); both names absent entirely draws a warning.
// The case-insensitive matches here are on the reserved Arrow column names
// `entity`/`value` (an ASCII vocabulary), not on user names.
#[allow(clippy::disallowed_methods)]
fn check_name_tripwires(tag: &str, schema: &Schema) -> Result<()> {
    let ncols = schema.fields().len();
    let mut saw_entity = false;
    let mut saw_value = false;
    for (i, field) in schema.fields().iter().enumerate() {
        if field.name().eq_ignore_ascii_case("entity") {
            saw_entity = true;
            if i != 0 {
                bail!(
                    "E6: {tag}: column named {:?} at position {i}, but the entity column \
                     must be position 0 (columns are positional; the name \"entity\" is \
                     reserved for the first)",
                    field.name()
                );
            }
        }
        if field.name().eq_ignore_ascii_case("value") {
            saw_value = true;
            if i != ncols - 1 {
                bail!(
                    "E6: {tag}: column named {:?} at position {i}, but the value column \
                     must be the last (columns are positional; the name \"value\" is \
                     reserved for the last)",
                    field.name()
                );
            }
        }
    }
    if !saw_entity && !saw_value {
        say!(
            "warning: {tag}: no column named 'entity' or 'value' — columns are \
             interpreted positionally"
        );
    }
    Ok(())
}

/// The most decoded bytes one import may produce from dictionary columns and
/// the dense expansion together (the same total as
/// [`MAX_DECOMPRESSED_TOTAL`]): the importer holds every decoded batch until
/// the one commit.
const MAX_DECODED_TOTAL: u64 = MAX_DECOMPRESSED_TOTAL;
/// The longest entity name or label the importer accepts, in bytes.
pub(crate) const MAX_NAME_BYTES: usize = 64 << 10;

/// The running decoded-size account of one import ([`MAX_DECODED_TOTAL`]).
#[derive(Default)]
struct DecodeBudget {
    used: u64,
}

impl DecodeBudget {
    fn charge(&mut self, tag: &str, what: &str, bytes: u64) -> Result<()> {
        self.used = self.used.saturating_add(bytes);
        if self.used > MAX_DECODED_TOTAL {
            bail!(
                "E6: {tag}: decoding {what:?} would bring the import to more than {} GiB \
                 of decoded data (dictionary values repeated by their keys, or dense rows \
                 expanded); split the data into several imports",
                MAX_DECODED_TOTAL >> 30
            );
        }
        Ok(())
    }
}

/// The size a dictionary column decodes to: for string or binary values the
/// bytes of the value each key references (plus an offset per row), else
/// the value width per row. Computed from the keys and the dictionary,
/// without decoding. Returns `(decoded bytes, longest referenced value)`.
fn dictionary_decoded_bytes(col: &ArrayRef) -> (u64, u64) {
    use arrow::array::AsArray;
    let Some(dict) = col.as_any_dictionary_opt() else {
        return (0, 0);
    };
    let rows = dict.len() as u64;
    let values = dict.values();
    if values.is_empty() {
        return (0, 0);
    }
    let lens: Option<Vec<u64>> = match values.data_type() {
        DataType::Utf8 => Some(
            values
                .as_string::<i32>()
                .offsets()
                .windows(2)
                .map(|w| (w[1] - w[0]).max(0) as u64)
                .collect(),
        ),
        DataType::LargeUtf8 => Some(
            values
                .as_string::<i64>()
                .offsets()
                .windows(2)
                .map(|w| (w[1] - w[0]).max(0) as u64)
                .collect(),
        ),
        DataType::Binary => Some(
            values
                .as_binary::<i32>()
                .offsets()
                .windows(2)
                .map(|w| (w[1] - w[0]).max(0) as u64)
                .collect(),
        ),
        _ => None,
    };
    match lens {
        Some(lens) => {
            let (mut total, mut longest) = (0u64, 0u64);
            for &k in &dict.normalized_keys() {
                total = total.saturating_add(lens[k] + 8);
                longest = longest.max(lens[k]);
            }
            (total, longest)
        }
        None => {
            let width = values.get_array_memory_size() as u64 / values.len() as u64;
            (rows.saturating_mul(width.max(8)), 0)
        }
    }
}

/// Refuse (E6) a string in an entity or label column longer than
/// [`MAX_NAME_BYTES`].
fn check_name_lengths(tag: &str, what: &str, col: &ArrayRef) -> Result<()> {
    if let Some(s) = col.as_any().downcast_ref::<StringArray>() {
        let longest = s
            .offsets()
            .windows(2)
            .map(|w| (w[1] - w[0]).max(0) as usize)
            .max()
            .unwrap_or(0);
        if longest > MAX_NAME_BYTES {
            bail!(
                "E6: {tag}: {what} holds a string of {longest} bytes; names and labels may \
                 be at most {} KiB",
                MAX_NAME_BYTES >> 10
            );
        }
    }
    Ok(())
}

/// Decode a dictionary-encoded column to its plain value type; reject
/// run-end encoding (forbidden in 1.0, MUST-reject).
///
/// `cast`'s default `safe: true` (failure → NULL) is harmless here: the target
/// is the dictionary's own value type, so the value cast is the identity, and
/// unpacking is a `take` by keys that errors on an out-of-range key rather
/// than nulling it. A NULL key decodes to NULL, which is the cell's meaning.
///
/// The decoded size is charged to `budget` BEFORE the cast: a dictionary
/// lets a few bytes of keys reference one long value millions of times, so
/// the decoded column can be far larger than anything the file declares.
fn decode_encodings(
    tag: &str,
    field: &Field,
    col: &ArrayRef,
    name_column: bool,
    budget: &mut DecodeBudget,
) -> Result<(Field, ArrayRef)> {
    match field.data_type() {
        DataType::RunEndEncoded(_, _) => bail!(
            "E6: {tag}: column {:?} is run-end encoded — not supported in format \
             1.0; write it plain or dictionary-encoded",
            field.name()
        ),
        DataType::Dictionary(_, value_type) => {
            let (decoded, longest) = dictionary_decoded_bytes(col);
            if name_column && longest > MAX_NAME_BYTES as u64 {
                bail!(
                    "E6: {tag}: column {:?} holds a string of {longest} bytes; names and \
                     labels may be at most {} KiB",
                    field.name(),
                    MAX_NAME_BYTES >> 10
                );
            }
            budget.charge(tag, field.name(), decoded)?;
            let plain = cast(col, value_type).map_err(|e| {
                anyhow!(
                    "E6: {tag}: cannot decode dictionary column {:?}: {e}",
                    field.name()
                )
            })?;
            Ok((field.clone().with_data_type((**value_type).clone()), plain))
        }
        _ => Ok((field.clone(), col.clone())),
    }
}

/// The µs target type for an accepted wire timestamp: `Second` and
/// `Millisecond` upcast losslessly (integer multiply on the same instant);
/// `Nanosecond` is rejected with the fix named; tz is preserved.
fn microsecond_target(tag: &str, field: &Field) -> Result<Option<DataType>> {
    match field.data_type() {
        DataType::Timestamp(TimeUnit::Nanosecond, _) => bail!(
            "E6: {tag}: column {:?} is timestamp[ns]; nanosecond truncation is lossy and \
             never silent — cast to microseconds producer-side \
             (pandas: .astype(\"datetime64[us]\"))",
            field.name()
        ),
        DataType::Timestamp(unit, tz) => {
            if *unit == TimeUnit::Microsecond {
                Ok(None) // already µs
            } else {
                Ok(Some(DataType::Timestamp(TimeUnit::Microsecond, tz.clone())))
            }
        }
        _ => Ok(None),
    }
}

/// µs multiplier for an accepted wire timestamp unit; `None` for ns (rejected
/// by `microsecond_target` / the dense gate before this is reached).
fn micros_factor(unit: &TimeUnit) -> Option<i64> {
    match unit {
        TimeUnit::Second => Some(1_000_000),
        TimeUnit::Millisecond => Some(1_000),
        TimeUnit::Microsecond => Some(1),
        TimeUnit::Nanosecond => None,
    }
}

/// Upcast the valid slots of one s/ms timestamp array to µs with
/// `checked_mul`, requiring each result to lie in the store's timestamp range.
/// Null slots are skipped (the bits under a null are unspecified) and stay
/// null. `Err((row, raw))` names the first failing slot.
fn upcast_slots<T: ArrowTimestampType>(
    col: &ArrayRef,
    factor: i64,
) -> std::result::Result<TimestampMicrosecondArray, (usize, i64)> {
    let a = col
        .as_any()
        .downcast_ref::<PrimitiveArray<T>>()
        .expect("field type and array type agree");
    let mut values: Vec<i64> = Vec::with_capacity(a.len());
    for (row, &v) in a.values().iter().enumerate() {
        if a.is_null(row) {
            values.push(0); // masked by the null buffer
            continue;
        }
        match v.checked_mul(factor).filter(|u| timestamp_in_range(*u)) {
            Some(u) => values.push(u),
            None => return Err((row, v)),
        }
    }
    Ok(TimestampMicrosecondArray::new(
        values.into(),
        a.nulls().cloned(),
    ))
}

/// Checked s/ms→µs upcast of one long-form column. NOT `arrow::compute::cast`:
/// its default `safe: true` turns an overflowing multiply into NULL, and a
/// NULL value cell is legal absence — the cell would vanish with exit 0.
/// Same checked multiply as the dense path, plus the store's range
/// (`canon::TS_MIN_US..=TS_MAX_US`). The timezone is preserved so the core
/// still reports the normalization. `row_offset` makes the reported
/// row relative to the segment.
fn upcast_ts_checked(
    tag: &str,
    role: &str,
    field: &Field,
    col: &ArrayRef,
    entity: Option<&StringArray>,
    row_offset: usize,
) -> Result<ArrayRef> {
    let DataType::Timestamp(unit, tz) = field.data_type() else {
        bail!("E6: {tag}: column {:?} is not a timestamp", field.name());
    };
    let factor = micros_factor(unit).expect("ns is rejected before the upcast");
    let (unit_name, res) = match unit {
        TimeUnit::Second => ("s", upcast_slots::<TimestampSecondType>(col, factor)),
        TimeUnit::Millisecond => ("ms", upcast_slots::<TimestampMillisecondType>(col, factor)),
        _ => unreachable!("only s/ms columns are upcast"),
    };
    match res {
        Ok(arr) => Ok(Arc::new(arr.with_timezone_opt(tz.clone())) as ArrayRef),
        Err((row, raw)) => {
            let ent = entity
                .filter(|e| row < e.len() && !e.is_null(row))
                .map(|e| format!(" (entity {:?})", e.value(row)))
                .unwrap_or_default();
            bail!(
                "E6: {tag}: {role} column {:?}, row {}{ent}: timestamp[{unit_name}] value {raw} \
                 overflows the supported timestamp range when converted to microseconds \
                 (×{factor}); supported timestamps run from 290309 BC to 294247 AD",
                field.name(),
                row_offset + row
            )
        }
    }
}

/// Normalize one long-form batch: dictionary decode, type gate for dims
/// and value, s/ms→µs upcast, label-domain presence.
/// Field metadata is preserved throughout. A NaN VALUE is a legal stored value
/// — the core canonicalizes it; only NaN axis/coordinate floats are
/// rejected, and no dimension column here is float.
fn normalize_long_batch(
    tag: &str,
    batch: &RecordBatch,
    row_offset: usize,
    budget: &mut DecodeBudget,
) -> Result<RecordBatch> {
    let ncols = batch.num_columns();
    if ncols < 2 {
        bail!("E6: {tag}: long form needs at least (entity, value) columns, got {ncols}");
    }
    let rank = ncols - 2;
    if rank > 4 {
        bail!("E6: {tag}: rank {rank} exceeds the cap of 4");
    }

    let mut fields: Vec<Field> = Vec::with_capacity(ncols);
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(ncols);
    for i in 0..ncols {
        let (field, col) = decode_encodings(
            tag,
            batch.schema().field(i),
            batch.column(i),
            i < ncols - 1,
            budget,
        )?;
        let (field, col) = if i == 0 {
            (field, col) // entity column: the core validates Utf8 + nulls
        } else {
            // Dim or value column: gate the type, upcast timestamps.
            let is_value = i == ncols - 1;
            let ok = match field.data_type() {
                DataType::Timestamp(_, _) => true, // unit gated below
                DataType::Int64 => true,
                DataType::Utf8 => true,
                DataType::Float64 | DataType::Boolean if is_value => true,
                other => bail!(
                    "E6: {tag}: {} column {:?} has unsupported Arrow type {other:?} \
                     (accepted: {})",
                    if is_value { "value" } else { "dimension" },
                    field.name(),
                    if is_value {
                        "float64, int64, bool, utf8, timestamp[s|ms|us]"
                    } else {
                        "timestamp[s|ms|us], int64, utf8"
                    }
                ),
            };
            debug_assert!(ok);
            if let Some(target) = microsecond_target(tag, &field)? {
                let up = upcast_ts_checked(
                    tag,
                    if is_value { "value" } else { "dimension" },
                    &field,
                    &col,
                    cols.first()
                        .and_then(|c| c.as_any().downcast_ref::<StringArray>()),
                    row_offset,
                )?;
                (field.with_data_type(target), up)
            } else {
                (field, col)
            }
        };
        if i == 0 {
            check_name_lengths(tag, "the entity column", &col)?;
        } else if i < ncols - 1 {
            check_name_lengths(tag, &format!("label dimension {:?}", field.name()), &col)?;
        }
        // §7.2: a label dimension without nodal:label_domain is E6.
        if i > 0
            && i < ncols - 1
            && field.data_type() == &DataType::Utf8
            && !field.metadata().contains_key("nodal:label_domain")
        {
            bail!(
                "E6: {tag}: label dimension {:?} has no nodal:label_domain field \
                 metadata (required on every label dimension)",
                field.name()
            );
        }
        fields.push(field);
        cols.push(col);
    }

    // §5.3.1: a NaN VALUE is accepted — it is a real stored value the core
    // canonicalizes (to one quiet NaN), not absence (absence is a NULL cell).
    // Only NaN in an axis/coordinate float is illegal, and no dimension column
    // here is float, so nothing is rejected on the NaN axis at this boundary.

    let schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new(schema, cols).map_err(|e| anyhow!("E6: {tag}: {e}"))
}

// ---------------------------------------------------------------------------
// Dense form (§6): one row = one entity's complete value; the importer
// expands to logical-long via the core's expand_dense_row (the write-direction
// inverse of reconstruct — same row-major law, one implementation).
// ---------------------------------------------------------------------------

/// One dense coordinate, typed. `Ts` is always µs (upcast during extraction).
#[derive(Clone, PartialEq, Eq, Hash)]
enum Coord {
    Ts(i64),
    Int(i64),
    Label(String),
}

impl Coord {
    fn describe(&self) -> String {
        match self {
            Coord::Ts(v) => format!("timestamp {v}µs"),
            Coord::Int(v) => v.to_string(),
            Coord::Label(s) => format!("{s:?}"),
        }
    }
}

/// A dense dimension's declared child kind (post-gate), with the µs factor
/// for timestamp upcast and the preserved tz.
enum DimKind {
    Ts { factor: i64, tz: Option<Arc<str>> },
    Int,
    Label,
}

fn expand_dense_batch(
    tag: &str,
    batch: &RecordBatch,
    budget: &mut DecodeBudget,
) -> Result<RecordBatch> {
    let ncols = batch.num_columns();
    if ncols < 3 {
        bail!(
            "E6: {tag}: a rank-0 dense segment is meaningless — use long form; \
             got {ncols} column(s)"
        );
    }
    let rank = ncols - 2;
    if rank > 4 {
        bail!("E6: {tag}: rank {rank} exceeds the cap of 4");
    }

    // Decode top-level encodings, then gate the shapes.
    let mut fields: Vec<Field> = Vec::with_capacity(ncols);
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(ncols);
    for i in 0..ncols {
        let (f, c) = decode_encodings(
            tag,
            batch.schema().field(i),
            batch.column(i),
            i == 0,
            budget,
        )?;
        if i == 0 {
            check_name_lengths(tag, "the entity column", &c)?;
        } else if let Some(list) = c.as_any().downcast_ref::<ListArray>() {
            if i < ncols - 1 {
                check_name_lengths(
                    tag,
                    &format!("label dimension {:?}", f.name()),
                    list.values(),
                )?;
            }
        }
        fields.push(f);
        cols.push(c);
    }

    let entity = cols[0]
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| {
            anyhow!(
                "E6: {tag}: dense entity column must be Utf8, got {:?}",
                fields[0].data_type()
            )
        })?;

    // Dimension columns: List<T> with T per §5.2 (ns rejected, s/ms upcast);
    // label dims must carry nodal:label_domain on the OUTER field (§7.3).
    let mut dim_kinds: Vec<DimKind> = Vec::with_capacity(rank);
    for d in 0..rank {
        let field = &fields[d + 1];
        let DataType::List(child) = field.data_type() else {
            bail!(
                "E6: {tag}: dense dimension {:?} must be List<...>, got {:?}",
                field.name(),
                field.data_type()
            );
        };
        let kind = match child.data_type() {
            DataType::Timestamp(TimeUnit::Nanosecond, _) => bail!(
                "E6: {tag}: dimension {:?} is List<timestamp[ns]>; cast to microseconds \
                 producer-side (pandas: .astype(\"datetime64[us]\"))",
                field.name()
            ),
            DataType::Timestamp(unit, tz) => DimKind::Ts {
                factor: micros_factor(unit).expect("ns is rejected above"),
                tz: tz.clone(),
            },
            DataType::Int64 => DimKind::Int,
            DataType::Utf8 => {
                if !field.metadata().contains_key("nodal:label_domain") {
                    bail!(
                        "E6: {tag}: label dimension {:?} has no nodal:label_domain field \
                         metadata (required on the outer list field of every label \
                         dimension)",
                        field.name()
                    );
                }
                DimKind::Label
            }
            other => bail!(
                "E6: {tag}: dense dimension {:?} has unsupported element type {other:?} \
                 (accepted: timestamp[s|ms|us], int64, utf8)",
                field.name()
            ),
        };
        dim_kinds.push(kind);
    }

    // Value column: List<Float64> only in 1.0 (§6.5).
    let value_field = &fields[ncols - 1];
    match value_field.data_type() {
        DataType::List(child) if child.data_type() == &DataType::Float64 => {}
        other => bail!(
            "E6: {tag}: dense value column must be List<Float64> in format 1.0, \
             got {other:?}"
        ),
    }
    let value_list = cols[ncols - 1]
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();

    // Expand row by row (one row = one entity, §6.1).
    let nrows = batch.num_rows();
    let mut seen_entities: HashSet<String> = HashSet::new();
    let mut out_entity: Vec<String> = Vec::new();
    let mut out_dims: Vec<Vec<Coord>> = vec![Vec::new(); rank];
    let mut out_values: Vec<f64> = Vec::new();

    for row in 0..nrows {
        if entity.is_null(row) {
            bail!(
                "E6: {tag}: null entity in dense row {row} (nulls are not allowed anywhere \
                 in the dense form)"
            );
        }
        let ent = entity.value(row).to_string();
        // §6.4: each entity at most one row per segment (folded like the core).
        if !seen_entities.insert(fold_name(&ent)) {
            bail!("E6: {tag}: entity {ent:?} appears in more than one dense row");
        }

        // Per-dimension coordinate lists.
        let mut dim_lists: Vec<Vec<Coord>> = Vec::with_capacity(rank);
        for d in 0..rank {
            let list = cols[d + 1].as_any().downcast_ref::<ListArray>().unwrap();
            if list.is_null(row) {
                bail!(
                    "E6: {tag}: null {:?} dim list in dense row {row} (entity {ent:?})",
                    fields[d + 1].name()
                );
            }
            let coords = extract_coords(
                tag,
                fields[d + 1].name(),
                &dim_kinds[d],
                &list.value(row),
                row,
                &ent,
            )?;
            // A zero-length dim list would expand the whole row to zero long
            // tuples — the entity would vanish without error, violating §9.3's
            // no-silent-drop rule (critique F2). The spec never legalizes an
            // empty list; reject it as the E8 shape-law class.
            if coords.is_empty() {
                bail!(
                    "E8: {tag}: empty {:?} dim list in dense row {row} (entity {ent:?}) — \
                     an empty dim list would expand the entity to nothing; absence is \
                     expressed in long form, never by an empty dense axis",
                    fields[d + 1].name()
                );
            }
            // §6.2: entries within each dim list must be distinct (E8).
            let mut seen: HashSet<&Coord> = HashSet::new();
            for c in &coords {
                if !seen.insert(c) {
                    bail!(
                        "E8: {tag}: duplicate coordinate {} in dimension {:?} of dense row \
                         {row} (entity {ent:?}) — a duplicate would expand to duplicate \
                         index tuples",
                        c.describe(),
                        fields[d + 1].name()
                    );
                }
            }
            dim_lists.push(coords);
        }

        // The flat payload; nulls are forbidden (a null cell would be absence,
        // which dense form cannot express — §6.4). A NaN cell, by contrast, is a
        // real stored value the core canonicalizes (§5.3.1): dense stays a
        // complete grid, so a NaN keeps the entity on the array tier.
        if value_list.is_null(row) {
            bail!("E6: {tag}: null value list in dense row {row} (entity {ent:?})");
        }
        let vals_arr = value_list.value(row);
        let vals = vals_arr.as_any().downcast_ref::<Float64Array>().unwrap();
        let mut payload: Vec<f64> = Vec::with_capacity(vals.len());
        for k in 0..vals.len() {
            if vals.is_null(k) {
                bail!(
                    "E6: {tag}: null payload cell {k} in dense row {row} (entity {ent:?}) — \
                     a null cell has no meaning in dense form; use the long form"
                );
            }
            payload.push(vals.value(k));
        }

        // Every expanded cell (one per payload value; the expansion checks
        // the shape) copies the entity name and its labels: charge that
        // before the expansion allocates it (a long name times a long payload).
        let labels: u64 = dim_lists
            .iter()
            .map(|l| {
                l.iter()
                    .map(|c| match c {
                        Coord::Label(s) => s.len() as u64,
                        _ => 0,
                    })
                    .max()
                    .unwrap_or(0)
            })
            .sum();
        let per_cell = ent.len() as u64 + labels + 8 * (rank as u64 + 1) + 24;
        budget.charge(
            tag,
            "the dense expansion",
            per_cell.saturating_mul(payload.len() as u64),
        )?;
        // Row-major expansion via the core helper (§6.3) — the same law as
        // reconstruct, by construction.
        let expanded = expand_dense_row(&dim_lists, &payload).map_err(|e| {
            anyhow!("E8: {tag}: dense row {row} (entity {ent:?}): {e} (values are row-major: the last dimension varies fastest)")
        })?;
        for (coords, v) in expanded {
            out_entity.push(ent.clone());
            for (d, c) in coords.into_iter().enumerate() {
                out_dims[d].push(c);
            }
            out_values.push(v);
        }
    }

    // Assemble the logical-long batch: entity, dims (µs timestamps with tz
    // preserved / Int64 / Utf8 with the outer field's metadata, incl. the
    // label domain), Float64 value.
    let mut long_fields: Vec<Field> = Vec::with_capacity(ncols);
    let mut long_cols: Vec<ArrayRef> = Vec::with_capacity(ncols);
    long_fields.push(Field::new(fields[0].name(), DataType::Utf8, false));
    long_cols.push(Arc::new(StringArray::from(out_entity)) as ArrayRef);
    for (d, kind) in dim_kinds.iter().enumerate() {
        let name = fields[d + 1].name();
        let (dt, col): (DataType, ArrayRef) = match kind {
            DimKind::Ts { tz, .. } => {
                let vals: Vec<i64> = out_dims[d]
                    .iter()
                    .map(|c| match c {
                        Coord::Ts(v) => *v,
                        _ => unreachable!(),
                    })
                    .collect();
                let mut arr = TimestampMicrosecondArray::from(vals);
                if let Some(tz) = tz {
                    arr = arr.with_timezone(Arc::clone(tz));
                }
                (
                    DataType::Timestamp(TimeUnit::Microsecond, tz.clone()),
                    Arc::new(arr) as ArrayRef,
                )
            }
            DimKind::Int => {
                let vals: Vec<i64> = out_dims[d]
                    .iter()
                    .map(|c| match c {
                        Coord::Int(v) => *v,
                        _ => unreachable!(),
                    })
                    .collect();
                (
                    DataType::Int64,
                    Arc::new(Int64Array::from(vals)) as ArrayRef,
                )
            }
            DimKind::Label => {
                let vals: Vec<String> = out_dims[d]
                    .iter()
                    .map(|c| match c {
                        Coord::Label(s) => s.clone(),
                        _ => unreachable!(),
                    })
                    .collect();
                (
                    DataType::Utf8,
                    Arc::new(StringArray::from(vals)) as ArrayRef,
                )
            }
        };
        long_fields
            .push(Field::new(name, dt, false).with_metadata(fields[d + 1].metadata().clone()));
        long_cols.push(col);
    }
    long_fields.push(Field::new(
        fields[ncols - 1].name(),
        DataType::Float64,
        false,
    ));
    long_cols.push(Arc::new(Float64Array::from(out_values)) as ArrayRef);

    RecordBatch::try_new(Arc::new(Schema::new(long_fields)), long_cols)
        .map_err(|e| anyhow!("E6: {tag}: assembling expanded batch: {e}"))
}

/// Extract one dense dim list into typed coordinates, applying the µs upcast
/// factor and rejecting null slots.
fn extract_coords(
    tag: &str,
    dim_name: &str,
    kind: &DimKind,
    arr: &ArrayRef,
    row: usize,
    ent: &str,
) -> Result<Vec<Coord>> {
    let n = arr.len();
    let mut out = Vec::with_capacity(n);
    for k in 0..n {
        if arr.is_null(k) {
            bail!(
                "E6: {tag}: null coordinate {k} in {dim_name:?} dim list of dense row {row} \
                 (entity {ent:?})"
            );
        }
        let coord = match kind {
            DimKind::Ts { factor, .. } => {
                let raw = match *factor {
                    1_000_000 => arr
                        .as_any()
                        .downcast_ref::<TimestampSecondArray>()
                        .unwrap()
                        .value(k),
                    1_000 => arr
                        .as_any()
                        .downcast_ref::<TimestampMillisecondArray>()
                        .unwrap()
                        .value(k),
                    _ => arr
                        .as_any()
                        .downcast_ref::<TimestampMicrosecondArray>()
                        .unwrap()
                        .value(k),
                };
                // Checked upcast (critique F10): an overflowing ×factor would
                // wrap in release and store a garbage instant silently; a value
                // outside the store's range would be written but unreadable.
                let up = raw
                    .checked_mul(*factor)
                    .filter(|u| timestamp_in_range(*u))
                    .ok_or_else(|| {
                        anyhow!(
                            "E6: {tag}: timestamp coordinate {raw} (upcast ×{factor} to µs) in \
                             {dim_name:?} dim list of dense row {row} (entity {ent:?}) overflows \
                             the supported timestamp range; supported timestamps run from \
                             290309 BC to 294247 AD"
                        )
                    })?;
                Coord::Ts(up)
            }
            DimKind::Int => Coord::Int(arr.as_any().downcast_ref::<Int64Array>().unwrap().value(k)),
            DimKind::Label => Coord::Label(
                arr.as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(k)
                    .to_string(),
            ),
        };
        out.push(coord);
    }
    Ok(out)
}
