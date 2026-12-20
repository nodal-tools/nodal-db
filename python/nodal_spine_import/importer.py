"""The generic Spine-DB -> nodal-db importer.

Mechanics
---------
1. Read the whole source through spinedb_api (``upgrade=False`` PINNED — the
   importer never upgrades its input; the oracle leg owns upgrading).
2. Determine the schema version (profile hook; FAIL if indeterminable — the
   identity stamp is non-optional) and normalize it to a canonical integer
   string ("40.0" -> "40").
3. Synthesize a BOOTSTRAP TEMPLATE carrying the source vocabulary as found —
   value lists, classes (dims, ``active_by_default``), parameter definitions
   with OBSERVED-SHAPE declared type sets (the union of shapes actually
   observed in stored values; value-less definitions typeless), value-list
   bindings, descriptions, and literal scalar defaults — and ``template_apply``
   it onto a fresh nodal DB. Loading vocabulary through the one template
   loader keeps one write path for vocabulary (the core's) and
   stamps ``template_name``/``template_version`` in the same stroke.
4. Write sections through the skin, one commit (group) per section:
   alternatives -> entities -> entity groups (one ``X__X`` membership link
   per Spine ``entity_group`` row of a 0-D class X, which the bootstrap
   template declares ``role: group``; other rows are residue) -> scenarios
   -> activation (ALL classes' rows,
   as found — no class allowlist) -> values (bind-by-
   construction: every batch instantiates the member its observed shape
   declared) -> the final, non-optional identity stamp (an idempotent
   verification no-op, since the bootstrap template already stamped).
5. Emit a LOUD residue report: unconsumed constructs, unflattenable values,
   ambiguous member picks, and the `parameter_type_list` drift table
   ("declared X, observed Y — imported as observed"). Zero silent drops.
   A key repeated within one map level (or a repeated time stamp) keeps its
   LAST entry and is reported as a warning in ``duplicate_keys`` (and
   logged), at every map level. Keys are compared as nodal-db stores them,
   in Unicode NFC (by the core's ``normalize_identifier``), so keys that
   differ only in normalization are a repeated key too. A name with leading or trailing whitespace
   is imported trimmed and reported as a warning in ``trimmed_names`` (and
   logged); every reference to it uses the trimmed name.

The whole import builds into a temporary directory next to the target and
is moved into place only on success: a failed import leaves no database at
the target path, and an existing target is refused, never overwritten.

Allowlist posture: allowlist OFF for migration-range imports — vocabulary imports as
found. The closed-allowlist mode exists for curated non-migration imports
and is out of scope here.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

import pyarrow as pa

log = logging.getLogger("nodal_spine_import")

#: Names are free-text (was #2373 charset [A-Za-z0-9_]+; relaxed for
#: Spine interop). The importer enforces only a hygiene floor,
#: matching the Rust writer's canonical predicate (types.rs::charset_ok):
#: a name must be non-empty, equal to its trimmed form (no leading/trailing
#: whitespace), and free of ASCII control characters (bytes < 0x20 or 0x7f).
_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")


def _name_key(name: str) -> str:
    """The core's name identity of ``name``: its NFC form
    (``nodal_db.normalize_identifier``) folded by ``nodal_db.fold_name``,
    the core's own fold (an exact copy of DuckDB's ``lower()``). Never
    ``str.lower``/``str.casefold``: Python's case tables follow the
    interpreter's Unicode version and apply the final-sigma rule, so they
    disagree with the core on rare letters (``tests/test_name_fold_ban.py``
    keeps them out of this package)."""
    import nodal_db

    return nodal_db.fold_name(nodal_db.normalize_identifier(name))


#: The whitespace the Rust writer's ``str::trim`` removes (Unicode
#: White_Space). Python's ``str.strip()`` differs: it also strips
#: U+001C..U+001F, which Rust keeps, so the set is spelled out.
_WHITESPACE = (
    "\t\n\x0b\x0c\r \x85\xa0 "
    + "".join(chr(c) for c in range(0x2000, 0x200B))
    + "    　"
)


def _trim(name):
    """``name`` without leading/trailing whitespace (as the Rust writer's
    ``str::trim``); non-strings pass through."""
    return name.strip(_WHITESPACE) if isinstance(name, str) else name


def _name_ok(name: str) -> bool:
    return bool(name) and name == _trim(name) and _CONTROL_RE.search(name) is None

#: The spinedb_api open contract, pinned by test: never create, never upgrade.
OPEN_KWARGS = {"create": False, "upgrade": False}


class ImportError_(Exception):
    """A loud importer failure (bad version, illegal name, hostile value)."""


def normalize_version(raw) -> str:
    """Normalize a source version to the canonical integer string
    ("40.0" -> "40")."""
    if raw is None:
        raise ImportError_(
            "cannot determine the source database's schema version — the "
            "identity stamp is non-optional; refusing to import unstamped"
        )
    s = str(raw).strip()
    try:
        f = float(s)
    except ValueError:
        raise ImportError_(f"source schema version {raw!r} is not numeric")
    if f != int(f):
        raise ImportError_(f"source schema version {raw!r} is not an integer")
    return str(int(f))


# ---------------------------------------------------------------------------
# Value flattening (flat tables, label kinds, Spine Array -> integer-position
# axis)
# ---------------------------------------------------------------------------


@dataclass
class _LeafGroup:
    kinds: tuple  # index kinds, () for scalar
    index_names: tuple  # raw Spine index names (may be empty strings)
    leaf_kind: str  # float | string | bool | date_time
    rows: list  # [(idx..., leaf)]


def _leaf(value):
    """Classify one leaf value -> (kind, converted) or None (unrepresentable).

    Numeric leaves normalize to float (Spine's own scalar number type is
    float)."""
    import spinedb_api

    if value is None:
        return None
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, (int, float)):
        return ("float", float(value))
    if isinstance(value, str):
        return ("string", value)
    if isinstance(value, spinedb_api.DateTime):
        return ("date_time", value.value)
    return None


def _index_of(idx):
    """One Spine map index -> (kind, converted)."""
    import spinedb_api

    if isinstance(idx, spinedb_api.DateTime):
        return ("datetime", idx.value)
    if isinstance(idx, bool):
        return ("label", str(idx))
    if isinstance(idx, (int, float)):
        return ("label", str(idx))
    return ("label", str(idx))


@dataclass
class DuplicateKey:
    """One map level of a source value that repeats a key.

    Spine stores a map as two parallel lists, so a key can appear more than
    once; nodal-db maps one value per index. The importer keeps the LAST
    entry for the key (what a Python ``dict`` built from the map keeps) and
    records the conflict here. A repeated key in a nested map keeps the last
    entry's whole sub-map; the earlier sub-maps are not merged into it."""

    entity_class: str
    entity: str
    parameter: str
    alternative: str
    #: the keys of the enclosing map levels, outermost first (``()`` = the
    #: top level of the value)
    path: tuple
    #: the repeated key, as the importer converts it (a string label or a
    #: ``datetime``)
    key: object
    #: every entry with this key: ``(position, value description)``, where
    #: ``position`` is the entry's 0-based position in that map's source
    #: order
    entries: list
    #: the position of the entry that was imported (the last one)
    kept: int
    #: when the entries spell the key differently (string keys that differ
    #: only in Unicode normalization, which nodal-db compares in NFC):
    #: each entry's spelling as written, in ``entries`` order; else empty
    spellings: list = field(default_factory=list)

    def describe(self) -> str:
        level = (
            "at the top level of the value"
            if not self.path
            else "in the map at key path (" + ", ".join(_show_key(k) for k in self.path) + ")"
        )
        if self.spellings:
            entries = "; ".join(
                f"entry {pos}: key {_show_key(s)} ({_code_points(s)}), {desc}"
                for (pos, desc), s in zip(self.entries, self.spellings))
            spelled = (" (spelled differently: the spellings differ only in "
                       "Unicode normalization, and nodal-db compares keys in NFC)")
        else:
            entries = "; ".join(f"entry {pos}: {desc}" for pos, desc in self.entries)
            spelled = ""
        return (
            f"class {self.entity_class!r}, entity {self.entity!r}, parameter "
            f"{self.parameter!r}, alternative {self.alternative!r}: key "
            f"{_show_key(self.key)} appears {len(self.entries)} times {level}"
            f"{spelled} ({entries}); kept the last, entry {self.kept}. A map holds "
            "one value per key: fix the source so the key appears once."
        )


@dataclass
class TrimmedName:
    """A source name with leading or trailing whitespace.

    nodal-db names are trimmed, so the importer imports the name without the
    whitespace, and every reference to it (class dimensions, entity
    elements, scenario alternatives, activation rows, values, list bindings)
    uses the trimmed name."""

    #: ``entity_class``, ``parameter_definition``, ``entity``,
    #: ``alternative``, ``scenario`` or ``value_list``
    kind: str
    #: the (trimmed) class of a parameter or entity name, else ``None``
    scope: str | None
    original: str
    imported_as: str

    def describe(self) -> str:
        where = f" in class {self.scope!r}" if self.scope is not None else ""
        return (
            f"{self.kind} {self.original!r}{where} has leading or trailing "
            f"whitespace; imported as {self.imported_as!r}. Names in nodal-db "
            "are trimmed: fix the source name to stop this warning."
        )


#: The name kinds the importer trims: (kind, source section, the field
#: naming the class the name belongs to, or ``None`` for one namespace).
_NAME_KINDS = (
    ("entity_class", "classes", None),
    ("parameter_definition", "defs", "entity_class_name"),
    ("entity", "entities", "entity_class_name"),
    ("alternative", "alternatives", None),
    ("scenario", "scenarios", None),
    ("value_list", "value_lists", None),
)

#: Source fields that REFER to a name (one name or a tuple of names); they
#: are trimmed in every row that has them, with the same rule, so each
#: lands on the trimmed name it refers to.
_NAME_REFS = (
    "entity_class_name", "parameter_definition_name", "entity_name",
    "alternative_name", "scenario_name", "parameter_value_list_name",
    "dimension_name_list", "element_name_list", "entity_byname",
    "group_name", "member_name",
)


def _trim_names(sections: dict, report) -> dict:
    """Trim the names in the source rows and every reference to them.

    ``sections`` maps a section to its rows (extended item dicts); the
    sections named in :data:`_NAME_KINDS` have their ``name`` trimmed, and
    every section has its :data:`_NAME_REFS` fields trimmed. Records one
    :class:`TrimmedName` per trimmed name in ``report.trimmed_names`` (and
    logs it). Raises :class:`ImportError_` when a name is empty after
    trimming, or when trimming makes names of one kind and scope equal
    (case-insensitively, as nodal-db resolves names). Returns new rows; the
    input rows are left as they are."""
    collisions = []
    for kind, section, scope_field in _NAME_KINDS:
        groups: dict[tuple, list] = {}
        for row in sections[section]:
            original = row["name"]
            if not isinstance(original, str):
                continue
            trimmed = _trim(original)
            scope = _trim(row[scope_field]) if scope_field else None
            where = f" in class {scope!r}" if scope is not None else ""
            if original and not trimmed:
                raise ImportError_(
                    f"{kind} name {original!r}{where} is empty once its "
                    "whitespace is trimmed — refusing to import an empty name"
                )
            groups.setdefault((scope, _name_key(trimmed)), []).append(original)
            if trimmed != original:
                t = TrimmedName(kind, scope, original, trimmed)
                report.trimmed_names.append(t)
                log.warning("trimmed name: %s", t.describe())
        for (scope, _), originals in groups.items():
            if len(originals) > 1 and any(o != _trim(o) for o in originals):
                where = f" in class {scope!r}" if scope is not None else ""
                same = {_trim(o) for o in originals}
                collisions.append(
                    f"{kind} names " + ", ".join(repr(o) for o in originals)
                    + where + " are the same name once trimmed ("
                    + (repr(next(iter(same))) if len(same) == 1
                       else "case-insensitively, as nodal-db resolves names")
                    + ")"
                )
    if collisions:
        raise ImportError_(
            "trimming leading/trailing whitespace would merge distinct source "
            "names: " + "; ".join(collisions) + ". Rename them in the source "
            "so each name is distinct once trimmed."
        )

    def trim_row(row, has_name):
        out = dict(row)
        if has_name:
            out["name"] = _trim(out["name"])
        for f in _NAME_REFS:
            v = out.get(f)
            if isinstance(v, str):
                out[f] = _trim(v)
            elif isinstance(v, (tuple, list)):
                out[f] = type(v)(_trim(x) for x in v)
        return out

    named = {section for _, section, _ in _NAME_KINDS}
    return {
        section: [trim_row(r, section in named) for r in rows]
        for section, rows in sections.items()
    }


def _show_key(key) -> str:
    if hasattr(key, "isoformat"):
        return key.isoformat()
    return repr(key)


def _code_points(s: str) -> str:
    return " ".join(f"U+{ord(c):04X}" for c in s)


def _describe_entry(value, limit: int = 60) -> str:
    """A short, readable description of one map entry's value."""
    import spinedb_api

    if isinstance(value, spinedb_api.Map):
        return f"a map of {len(value.indexes)} entries"
    if isinstance(value, spinedb_api.Array):
        return f"an array of {len(value.values)} values"
    if isinstance(value, spinedb_api.IndexedValue):
        return f"a {type(value).__name__} of {len(value.indexes)} entries"
    if isinstance(value, spinedb_api.DateTime):
        text = repr(value.value.isoformat())
    else:
        text = repr(value)
    return text if len(text) <= limit else text[: limit - 1] + "…"


def null_leaf_counts(parsed) -> tuple[int, int]:
    """``(null leaves, leaves)`` of a parsed Spine value: a map's entries
    (nested maps included) whose value is ``None``, and all its entries. A
    scalar, an array or a time series counts ``(0, 0)``: only a map entry can
    be null (spinedb_api reads a null time-series entry as NaN, a real
    float value, and cannot read an array with a null element)."""
    import spinedb_api

    if not isinstance(parsed, spinedb_api.Map):
        return 0, 0
    nulls = total = 0
    for v in parsed.values:
        if isinstance(v, spinedb_api.Map):
            n, t = null_leaf_counts(v)
            nulls += n
            total += t
        else:
            total += 1
            nulls += v is None
    return nulls, total


def flatten_value(parsed, residue: list, where: str, duplicates=None,
                  normalize_label=None) -> list[_LeafGroup]:
    """Flatten one parsed Spine value into leaf groups (one group per
    distinct (index kinds, leaf kind) signature — ragged maps are legal in
    Spine and land as several groups, i.e. several observed members).

    A key repeated within one map level (or one time stamp repeated in a
    time series) keeps its LAST entry; ``duplicates(path, key, entries,
    kept, spellings)`` is called once per repeated key (see
    :class:`DuplicateKey`). The kept entry takes the key's first position,
    as in a ``dict``. ``normalize_label`` (the core's
    ``nodal_db.normalize_identifier``) is how string keys are compared:
    nodal-db stores labels in NFC, so two keys that differ only in Unicode
    normalization are one key. The importer passes the keys on as written;
    the core normalizes them."""
    import spinedb_api

    groups: dict[tuple, _LeafGroup] = {}

    def identity(k):
        kind, conv = k
        if normalize_label is not None and kind == "label":
            return (kind, normalize_label(conv))
        return k

    def last_wins(keys, items, path):
        """``[(key, item)]`` with one entry per key: the key's first
        position, its last item and that item's spelling of the key.
        ``keys`` are the converted keys."""
        by_key: dict = {}
        for pos, (k, item) in enumerate(zip(keys, items)):
            by_key.setdefault(identity(k), []).append((pos, k, item))
        if len(by_key) == len(keys):
            return list(zip(keys, items))
        out = []
        for entries in by_key.values():
            if len(entries) > 1 and duplicates is not None:
                spelled = [k[1] for _, k, _ in entries]
                duplicates(
                    path,
                    entries[-1][1][1],
                    [(pos, _describe_entry(item)) for pos, _, item in entries],
                    entries[-1][0],
                    spelled if len(set(spelled)) > 1 else [],
                )
            out.append((entries[-1][1], entries[-1][2]))
        return out

    def add(kinds, names, idx_tuple, leaf_value):
        if leaf_value is None:
            # A null map entry is no value at that index (nodal-db stores no
            # null cells): left out, counted by the caller
            # (`null_leaf_counts`), not residue.
            return
        lk = _leaf(leaf_value)
        if lk is None:
            residue.append(f"{where}: unrepresentable leaf {type(leaf_value).__name__} dropped")
            return
        leaf_kind, conv = lk
        key = (tuple(kinds), leaf_kind)
        g = groups.get(key)
        if g is None:
            g = groups[key] = _LeafGroup(tuple(kinds), tuple(names), leaf_kind, [])
        g.rows.append((*idx_tuple, conv))

    def walk(v, kinds, names, idx_tuple):
        if isinstance(v, spinedb_api.Map):
            iname = getattr(v, "index_name", "") or ""
            keys = [_index_of(i) for i in v.indexes]
            for (ik, iconv), leaf in last_wins(keys, list(v.values), idx_tuple):
                walk(leaf, kinds + [ik], names + [iname], idx_tuple + (iconv,))
        elif isinstance(v, spinedb_api.Array):
            iname = getattr(v, "index_name", "") or "i"
            for pos, leaf in enumerate(v.values):
                add(kinds + ["integer"], names + [iname], idx_tuple + (pos,), leaf)
        elif isinstance(v, spinedb_api.TimeSeriesFixedResolution) or isinstance(
            v, spinedb_api.TimeSeriesVariableResolution
        ):
            # numpy datetime64[s] -> python datetime (pyarrow refuses to
            # cast a datetime64[s] scalar straight into timestamp[us]).
            keys = [
                ("datetime", ts.astype("datetime64[us]").item() if hasattr(ts, "astype") else ts)
                for ts in v.indexes
            ]
            for (_, ts), leaf in last_wins(keys, [float(x) for x in v.values], idx_tuple):
                add(kinds + ["datetime"], names + ["time"], idx_tuple + (ts,), leaf)
        elif isinstance(v, spinedb_api.TimePattern):
            residue.append(f"{where}: time_pattern value not imported (time-pattern values are not supported yet)")
        else:
            add(kinds, names, idx_tuple, v)

    walk(parsed, [], [], ())
    return list(groups.values())


# ---------------------------------------------------------------------------
# Report
# ---------------------------------------------------------------------------


@dataclass
class ImportReport:
    source: str = ""
    target: str = ""
    template_name: str = ""
    template_version: str = ""
    counts: dict = field(default_factory=dict)
    #: "declared {..}, observed {..} — imported as observed" rows.
    drift_table: list = field(default_factory=list)
    #: loud residue: unconsumed constructs / unflattenable values / ambiguous
    #: member picks — counted and named, zero silent drops.
    residue: list = field(default_factory=list)
    #: warnings surfaced by the write path (auto-creates here mean an
    #: importer bug — everything is pre-declared).
    write_warnings: list = field(default_factory=list)
    #: ``(channel, commit_id)`` per write call. ``commit_id`` is 0 when the
    #: call changed nothing (every item already in place, every value equal
    #: to the stored one): the core then makes no commit. Nothing reads these
    #: ids back; 0 is not an error.
    commits: list = field(default_factory=list)
    #: source values with a repeated map key (or time stamp), one
    #: :class:`DuplicateKey` per repeated key: the import kept the last
    #: entry; each describes the problem in the source data.
    duplicate_keys: list = field(default_factory=list)
    #: source names with leading or trailing whitespace, one
    #: :class:`TrimmedName` per name: the import used the trimmed name.
    trimmed_names: list = field(default_factory=list)
    #: entity_group links not under their derived name ``group__member``
    #: (another link takes it: Spine names may contain ``__``), one line per
    #: link with the explicit name it was given. The data is kept.
    renamed_links: list = field(default_factory=list)

    def summary(self) -> str:
        lines = [
            f"import {self.source} -> {self.target} "
            f"[{self.template_name} @ {self.template_version}]",
            "counts: " + ", ".join(f"{k}={v}" for k, v in sorted(self.counts.items())),
            f"drift rows: {len(self.drift_table)}",
            f"residue items: {len(self.residue)}",
            f"duplicate keys: {len(self.duplicate_keys)} (last entry kept)",
            f"trimmed names: {len(self.trimmed_names)} (imported without "
            "leading/trailing whitespace)",
            f"renamed links: {len(self.renamed_links)} (entity_group links "
            "whose derived name another link takes)",
        ]
        # Names and map keys the core stored in Unicode NFC (one warning
        # per write and kind; the core's `text_normalized`).
        normalized = [w for w in self.write_warnings
                      if w.get("kind") == "text_normalized"]
        if normalized:
            lines.append(
                f"normalized identifiers: {sum(w['count'] for w in normalized)} "
                "(stored in Unicode NFC)")
        # References the core resolved case-insensitively to an existing
        # object spelled differently (the core's `name_folded`). Spine names
        # are referenced by id and checked for case collisions up front, so
        # an import should never produce one: any is reported loudly.
        folded = _name_folded_groups(self.write_warnings)
        lines.append(
            f"case-folded names: {sum(len(g['names']) for g in folded)} "
            "(names that matched an existing object spelled differently, "
            "each counted once)")
        for g in folded[:50]:
            places = ", ".join(g["places"][:3])
            if len(g["places"]) > 3:
                places += f", and {len(g['places']) - 3} more"
            first = g["names"][0]
            lines.append(
                f"  case-folded {g['object_type']}: {len(g['names'])}, e.g. "
                f"{first['written']!r} is stored as {first['stored']!r} "
                f"(in {len(g['places'])} place(s): {places})")
        for r in self.renamed_links[:50]:
            lines.append(f"  renamed link: {r}")
        for t in self.trimmed_names[:50]:
            lines.append(f"  trimmed name: {t.describe()}")
        for w in normalized[:50]:
            where = f" in {w['name']}" if w["name"] else ""
            lines.append(
                f"  normalized {w['what']}: {w['count']}{where}, e.g. "
                f"{w['written']!r} stored as {w['stored']!r}")
        for d in self.duplicate_keys[:50]:
            lines.append(f"  duplicate key: {d.describe()}")
        for r in self.residue[:50]:
            lines.append(f"  residue: {r}")
        for d in self.drift_table[:50]:
            lines.append(f"  drift: {d}")
        return "\n".join(lines)


def _name_folded_groups(warnings: list) -> list[dict]:
    """The core's ``name_folded`` warnings, one group per object type
    instead of one per write group. Each warning lists its references
    (``spellings``: the written spelling, the stored one and the row id it
    resolved to); a name is counted once per (object type, row id, written
    spelling), however many segments refer to it. The row id keeps two
    objects that share a spelling apart (entities of different classes)."""
    groups: dict[str, dict] = {}
    for w in warnings:
        if w.get("kind") != "name_folded":
            continue
        g = groups.setdefault(w["object_type"], {
            "object_type": w["object_type"], "names": [], "seen": set(),
            "places": [],
        })
        g["places"].append(f"{w['what']} {w['name']}" if w["name"] else w["what"])
        for sp in w["spellings"]:
            key = (sp["id"], sp["written"])
            if key not in g["seen"]:
                g["seen"].add(key)
                g["names"].append(sp)
    return [g for g in groups.values() if g["names"]]


def _wal_of(path: Path) -> Path:
    """DuckDB's write-ahead log next to a database file."""
    return path.with_name(path.name + ".wal")


def _check_name(kind: str, name: str):
    if not _name_ok(name or ""):
        raise ImportError_(
            f"{kind} name {name!r} must be non-empty, trimmed, and free of "
            "control characters — refusing to import silently mangled identity"
        )


_ARROW_IDX = {
    "label": pa.string(),
    "integer": pa.int64(),
    "datetime": pa.timestamp("us"),
}
_ARROW_LEAF = {
    "float": pa.float64(),
    "string": pa.string(),
    "bool": pa.bool_(),
    "date_time": pa.timestamp("us"),
}


# ---------------------------------------------------------------------------
# The importer
# ---------------------------------------------------------------------------


class SpineImporter:
    def __init__(self, spine_path, nodal_path, profile, *, user="spine-import",
                 version: str | None = None):
        self.spine_path = str(spine_path)
        self.nodal_path = str(nodal_path)
        self.profile = profile
        self.user = user
        self.version_override = version
        self.report = ImportReport(source=self.spine_path, target=self.nodal_path)

    # -- source reading ----------------------------------------------------

    def _url(self):
        p = self.spine_path
        if p.startswith("sqlite://"):
            return p
        return "sqlite:///" + p

    def run(self) -> ImportReport:
        """Import the source into a NEW database at ``nodal_path``.

        The import is atomic at the file level: it builds the database in a
        temporary directory next to the target and moves it into place only
        after every write succeeded. A failed import leaves no file at the
        target (the temporary one is removed). An existing target is never
        touched: the import refuses it before reading the source."""
        target = Path(self.nodal_path)
        for p in (target, _wal_of(target)):
            if os.path.lexists(p):
                raise ImportError_(
                    f"{p} already exists; the importer writes a new database and "
                    "never overwrites one: remove it or choose another path"
                )
        workdir = Path(tempfile.mkdtemp(
            prefix=f".{target.name}.import-", dir=target.parent
        ))
        try:
            build = workdir / target.name
            self._import_into(str(build))
            # Every connection is closed by now (per-operation discipline),
            # so DuckDB has checkpointed and normally left no WAL; one that
            # remains belongs with the file and moves first.
            for p in (target, _wal_of(target)):
                if os.path.lexists(p):
                    raise ImportError_(
                        f"{p} appeared while the import ran; the import was not "
                        "moved into place"
                    )
            if os.path.lexists(_wal_of(build)):
                os.replace(_wal_of(build), _wal_of(target))
            os.replace(build, target)
        finally:
            shutil.rmtree(workdir, ignore_errors=True)
        return self.report

    def _import_into(self, nodal_path: str) -> ImportReport:
        """The import proper, into a fresh database at ``nodal_path``."""
        from spinedb_api import DatabaseMapping, from_database

        import nodal_db

        rep = self.report
        prof = self.profile

        with DatabaseMapping(self._url(), **OPEN_KWARGS) as src:
            # ---- version (before anything is written) --------------------
            raw_version = (
                self.version_override
                if self.version_override is not None
                else prof.version_of(src)
            )
            version = normalize_version(raw_version)
            name = prof.template_name
            if not name:
                raise ImportError_("profile declares no template name")
            rep.template_name, rep.template_version = name, version

            # ---- read everything (per-operation read of the source) ------
            def ext(items):
                return [i.extended() for i in items]

            classes = ext(src.find_entity_classes())
            defs = ext(src.find_parameter_definitions())
            value_lists = ext(src.find_parameter_value_lists())
            list_values = ext(src.find_list_values())
            alternatives = ext(src.find_alternatives())
            scenarios = ext(src.find_scenarios())
            scen_alts = ext(src.find_scenario_alternatives())
            entities = ext(src.find_entities())
            ent_alts = ext(src.find_entity_alternatives())
            values = ext(src.find_parameter_values())
            declared_types = ext(src.find_parameter_types())
            entity_groups = ext(src.find_entity_groups())

            # nodal-db names are trimmed: import whitespace-padded names
            # trimmed (a warning per name), and every reference with them.
            trimmed = _trim_names({
                "classes": classes, "defs": defs, "value_lists": value_lists,
                "list_values": list_values, "alternatives": alternatives,
                "scenarios": scenarios, "scen_alts": scen_alts,
                "entities": entities, "ent_alts": ent_alts, "values": values,
                "declared_types": declared_types,
                "entity_groups": entity_groups,
            }, rep)
            classes, defs = trimmed["classes"], trimmed["defs"]
            value_lists, list_values = trimmed["value_lists"], trimmed["list_values"]
            alternatives, scenarios = trimmed["alternatives"], trimmed["scenarios"]
            scen_alts, entities = trimmed["scen_alts"], trimmed["entities"]
            ent_alts, values = trimmed["ent_alts"], trimmed["values"]
            declared_types = trimmed["declared_types"]
            entity_groups = trimmed["entity_groups"]

            # nodal-db name resolution is case-insensitive and compares
            # names in Unicode NFC; Spine's compares bytes. Names that
            # collide either way cannot import faithfully — refuse loudly.
            # The NFC is the core's own (`normalize_identifier`), never
            # `unicodedata` (whose Unicode version is the interpreter's).
            def check_fold(kind, names):
                seen: dict[str, str] = {}
                for n in names:
                    key = _name_key(n)
                    if key in seen and seen[key] != n:
                        first = seen[key]
                        if nodal_db.fold_name(first) == nodal_db.fold_name(n):
                            raise ImportError_(
                                f"case-colliding {kind} names {first!r} / "
                                f"{n!r}: nodal-db resolution is case-insensitive; "
                                "merge or rename in the source first"
                            )
                        raise ImportError_(
                            f"{kind} names {first!r} / {n!r} differ only in Unicode "
                            "normalization (or in it and case): nodal-db compares "
                            "names in NFC, so they would be one name; merge or "
                            "rename in the source first"
                        )
                    seen[key] = n

            check_fold("alternative", [a["name"] for a in alternatives])
            check_fold("scenario", [s["name"] for s in scenarios])
            check_fold("entity_class", [c["name"] for c in classes])
            check_fold("value_list", [v["name"] for v in value_lists])
            by_cls: dict[str, list] = {}
            for d in defs:
                by_cls.setdefault(d["entity_class_name"], []).append(d["name"])
            for cls, names in by_cls.items():
                check_fold(f"parameter ({cls})", names)
            by_cls = {}
            for e in entities:
                by_cls.setdefault(e["entity_class_name"], []).append(e["name"])
            for cls, names in by_cls.items():
                check_fold(f"entity ({cls})", names)

            # unconsumed constructs — counted and named (loud residue)
            for probe, label in (
                ("find_superclass_subclasses", "superclass_subclass row"),
            ):
                try:
                    n = len(list(getattr(src, probe)()))
                except Exception:
                    n = 0
                if n:
                    rep.residue.append(f"{n} {label}(s) present, not imported")

            group_rows = self._group_rows(classes, entity_groups, rep)

            # ---- flatten all values; observe shapes ----------------------
            # (class, param) -> observed member signatures
            observed: dict[tuple, dict] = {}
            # (class, param, alt, kinds, names, leaf) -> rows [(entity, *idx, v)]
            batches: dict[tuple, list] = {}
            null_entries = 0
            # (class, parameter, alternative, entity) of every value that
            # imports as a CLEARED value: a whole-value null, and a map whose
            # every entry is null. In Spine both win their scenario rank and
            # mask the lower-ranked alternatives' values; a cleared value does
            # the same in nodal-db.
            clears: list = []
            for pv in values:
                cls = pv["entity_class_name"]
                par = pv["parameter_definition_name"]
                where = f"{cls}.{par}[{pv['entity_byname']}@{pv['alternative_name']}]"
                try:
                    parsed = from_database(pv["value"], pv["type"])
                except Exception as e:
                    rep.residue.append(f"{where}: unparseable value ({e})")
                    continue
                ent_name = pv.get("entity_name") or "__".join(pv["entity_byname"])
                if parsed is None:
                    clears.append((cls, par, pv["alternative_name"], ent_name))
                    continue
                n_null, n_leaves = null_leaf_counts(parsed)
                if n_leaves and n_null == n_leaves:
                    # every entry null: masks the lower ranks, supplies nothing
                    clears.append((cls, par, pv["alternative_name"], ent_name))
                    log.info("all-null map imported as a cleared value: %s", where)
                    continue
                null_entries += n_null

                def on_duplicate(path, key, entries, kept, spellings, _cls=cls,
                                 _par=par, _ent=ent_name, _alt=pv["alternative_name"]):
                    dup = DuplicateKey(_cls, _ent, _par, _alt, tuple(path), key,
                                       entries, kept, spellings)
                    rep.duplicate_keys.append(dup)
                    log.warning("duplicate key in source value: %s", dup.describe())

                # Keys compare as nodal-db stores them (NFC, by the core's
                # own function); the importer converts nothing itself.
                groups = flatten_value(parsed, rep.residue, where, on_duplicate,
                                       nodal_db.normalize_identifier)
                for g in groups:
                    if not g.rows:
                        continue
                    names, note = prof.dim_names(cls, par, g.kinds, g.index_names, tuple(
                        r[0] for r in g.rows) if len(g.kinds) == 1 and g.kinds[0] == "label" else ())
                    if note:
                        rep.residue.append(f"ambiguous member pick: {note}")
                    sig = (tuple(g.kinds), tuple(names))
                    observed.setdefault((cls, par), {}).setdefault(sig, set()).add(g.leaf_kind)
                    bkey = (cls, par, pv["alternative_name"], sig, g.leaf_kind)
                    batches.setdefault(bkey, []).extend(
                        (ent_name, *row) for row in g.rows
                    )
            if null_entries:
                rep.residue.append(
                    f"{null_entries} null map entr{'y' if null_entries == 1 else 'ies'} "
                    "left out: a null entry is no value at that index (nodal-db stores no "
                    "null cells)")

            # ---- drift table (declared vs observed) ----------------------
            declared_by_def: dict[tuple, set] = {}
            for t in declared_types:
                key = (t["entity_class_name"], t["parameter_definition_name"])
                declared_by_def.setdefault(key, set()).add(
                    (t.get("type") or t.get("value_type"), t.get("rank", 0))
                )
            for key, obs in sorted(observed.items()):
                decl = declared_by_def.get(key)
                obs_desc = sorted(
                    ("scalar:" + "/".join(sorted(leafs)))
                    if not sig[0]
                    else f"indexed[{','.join(sig[0])}]:{'/'.join(sorted(leafs))}"
                    for sig, leafs in obs.items()
                )
                if decl is not None:
                    decl_desc = sorted(f"{t}({r})" for t, r in decl)
                    mismatch = self._drifted(decl, obs)
                    if mismatch:
                        rep.drift_table.append(
                            f"{key[0]}.{key[1]}: declared {decl_desc}, observed "
                            f"{obs_desc} — imported as observed"
                        )
            rep.counts["parameter_type_list rows (drift metadata only)"] = len(declared_types)

            # ---- bootstrap template (vocabulary as found) ----------------
            lists_by_id_members: dict[str, list] = {}
            for lv in sorted(list_values, key=lambda x: x.get("index", x.get("id", 0)) or 0):
                lname = lv["parameter_value_list_name"]
                try:
                    member = from_database(lv["value"], lv["type"])
                except Exception as e:
                    rep.residue.append(f"value_list {lname}: unparseable member ({e})")
                    continue
                lists_by_id_members.setdefault(lname, []).append(member)

            tpl = self._bootstrap_template(
                name, version, classes, defs, value_lists, lists_by_id_members,
                observed, rep, group_classes=set(group_rows),
            )

            db = nodal_db.init(nodal_path)
            with tempfile.NamedTemporaryFile(
                "w", suffix=".yaml", prefix="spine_bootstrap_", delete=False
            ) as f:
                json.dump(tpl, f)  # JSON is valid YAML 1.2
                tpl_path = f.name
            # The import re-states the source's vocabulary: declared items a
            # purge or delete removed are re-created, not refused. (The
            # importer writes new files, where nothing was removed; this
            # matters only when its write stream runs against an existing
            # database.)
            outcome = db.template_apply(tpl_path, user=self.user,
                                        message="spine import: vocabulary (as found)",
                                        recreate_removed=True)
            rep.commits.append(("vocabulary", outcome.get("commit_id")))
            rep.counts["classes"] = len(classes)
            rep.counts["parameter_definitions"] = len(defs)
            rep.counts["value_lists"] = len(value_lists)

            # ---- structural writes: ONE atomic batched commit -----------
            # The four kinds (alternatives, entities, scenarios, activation)
            # were formerly written one-per-own-commit-verb (~1800 connection
            # opens; the dominant bottleneck). They are the same shared
            # appliers the structural channel drives, so accumulating them as
            # StructuralChange dicts and sending them through ONE
            # commit(structural=[…]) produces a logically identical DB
            # (same rows, same resolved state) — only the commit count differs.
            #
            # Ordering inside the vec (items apply sequentially in one txn; a
            # later item sees an earlier item's uncommitted inserts):
            #   1. create_alternative      (referenced by scenarios/activation)
            #   2. create_entity           (in the current sorted-by-ndims
            #                               order, so an N-D entity's element
            #                               entities precede it in the same txn;
            #                               then the entity_group links)
            #   3. set_scenario_alternatives (references alternatives)
            #   4. set_entity_activation     (references entities + alternatives)

            # -- alternatives --
            alt_changes = []
            for a in alternatives:
                _check_name("alternative", a["name"])
                alt_changes.append({
                    "op": "create_alternative",
                    "name": a["name"],
                    "description": a.get("description"),
                })
            rep.counts["alternatives"] = len(alternatives)

            # -- entities (0-D first, then by dimension count) --
            ndims = {c["name"]: len(c.get("dimension_name_list") or ()) for c in classes}
            entity_changes = []
            for e in sorted(entities, key=lambda x: ndims.get(x["entity_class_name"], 0)):
                _check_name("entity", e["name"])
                entity_changes.append({
                    "op": "create_entity",
                    "class": e["entity_class_name"],
                    "name": e["name"],
                    "elements": list(e.get("element_name_list") or ()),
                    # Applies on create only: a re-import keeps an existing
                    # entity's stored description.
                    "description": e.get("description"),
                })
            rep.counts["entities"] = len(entities)

            # -- entity groups: one X__X membership link per row, under the
            # derived name (an explicit one where derived names collide:
            # `_link_names`). No activation rows: the link is on by its class
            # default and off with its group or member (the element rule) —
            # what a Spine reader sees once the scenario filter drops an
            # inactive entity.
            link_names = self._link_names(group_rows, db, rep)
            link_changes = [
                {
                    "op": "create_entity",
                    "class": f"{cls}__{cls}",
                    "name": link_names[(cls, g["group_name"], g["member_name"])],
                    "elements": [g["group_name"], g["member_name"]],
                }
                for cls in sorted(group_rows)
                for g in group_rows[cls]
            ]
            rep.counts["membership_links"] = len(link_changes)

            # -- scenarios --
            order_by_scen: dict[str, list] = {}
            for sa in sorted(scen_alts, key=lambda x: x["rank"]):
                order_by_scen.setdefault(sa["scenario_name"], []).append(
                    sa["alternative_name"]
                )
            scenario_changes = []
            for s in scenarios:
                _check_name("scenario", s["name"])
                # Created first so its description lands (create only, like
                # the entity's); the ranking then resolves to it.
                scenario_changes.append({
                    "op": "create_scenario",
                    "name": s["name"],
                    "description": s.get("description"),
                })
                scenario_changes.append({
                    "op": "set_scenario_alternatives",
                    "scenario": s["name"],
                    "alternatives": order_by_scen.get(s["name"], []),
                })
            rep.counts["scenarios"] = len(scenarios)

            # -- activation: ALL classes' rows, as found --
            activation_changes = []
            for ea in ent_alts:
                ent_name = ea.get("entity_name") or "__".join(ea["entity_byname"])
                activation_changes.append({
                    "op": "set_entity_activation",
                    "class": ea["entity_class_name"],
                    "entity": ent_name,
                    "alternative": ea["alternative_name"],
                    "active": bool(ea["active"]),
                })
            rep.counts["activation_rows"] = len(ent_alts)

            structural = (
                alt_changes + entity_changes + link_changes + scenario_changes
                + activation_changes
            )
            repd = db.commit(
                structural=structural, user=self.user,
                message="spine import: structural (alternatives, entities, "
                        "entity groups, scenarios, activation)",
            )
            rep.commits.append(("structural", repd.get("commit_id")))
            for w in repd.get("warnings", []):
                rep.write_warnings.append(w)

            # ---- values --------------------------------------------------
            # A RAGGED value (one Spine value, several leaf-group shapes on
            # ONE entity) cannot land whole: a later write of the same
            # (class, param, alt, entity) replaces the earlier one. Keep the
            # largest group per entity, residue-report the rest — loudly.
            seen_entity_target: dict[tuple, tuple] = {}
            ordered = sorted(
                batches.items(), key=lambda kv: (-len(kv[1]), kv[0])
            )
            segments = []
            for (cls, par, alt, sig, leaf_kind), rows in ordered:
                kinds, names = sig
                kept = []
                for row in rows:
                    tkey = (cls, par, alt, row[0])
                    if tkey in seen_entity_target:
                        rep.residue.append(
                            f"{cls}.{par}[{row[0]}@{alt}]: ragged multi-shape "
                            f"value — group {kinds}/{leaf_kind} dropped "
                            "(largest group imported)"
                        )
                        continue
                    kept.append(row)
                if not kept:
                    continue
                for row in kept:
                    seen_entity_target[(cls, par, alt, row[0])] = sig
                cols = {"entity": pa.array([r[0] for r in kept], pa.string())}
                domains: dict[int, list] = {}
                for i, (dname, dkind) in enumerate(zip(names, kinds)):
                    cols[dname] = pa.array([r[1 + i] for r in kept], _ARROW_IDX[dkind])
                    if dkind == "label":
                        # ordered domain: first-appearance order (the source
                        # Map's transport order; ordinals are order-only
                        # presentation, excluded from the fingerprint).
                        # Listed in NFC (the core's normalize_identifier):
                        # two spellings of one label in different rows are
                        # one label to the core, which refuses a domain
                        # that lists it twice.
                        seen = dict.fromkeys(
                            nodal_db.normalize_identifier(r[1 + i]) for r in kept)
                        domains[i + 1] = list(seen)
                cols["value"] = pa.array(
                    [r[-1] for r in kept], _ARROW_LEAF[leaf_kind]
                )
                seg = {
                    "class": cls, "parameter": par, "alternative": alt,
                    "batch": pa.record_batch(cols),
                }
                if domains:
                    seg["domains"] = domains
                segments.append(seg)
            # commit refuses duplicate targets within one call —
            # partition same-target segments into sequential waves (distinct
            # entities per wave by construction above, so nothing clobbers).
            waves: list[list] = []
            wave_targets: list[set] = []
            for seg in segments:
                target = (_name_key(seg["class"]), _name_key(seg["parameter"]),
                          _name_key(seg["alternative"]))
                placed = False
                for wave, targets in zip(waves, wave_targets):
                    if target not in targets and len(wave) < 300:
                        wave.append(seg)
                        targets.add(target)
                        placed = True
                        break
                if not placed:
                    waves.append([seg])
                    wave_targets.append({target})
            total_written = 0
            total_unchanged = 0
            total_cleared = 0
            # The cleared values ride the first wave (or a commit of their
            # own when there is no value to write): a Spine key has one
            # value, so a clear never names a key a segment writes.
            if clears and not waves:
                waves.append([])
            for i, wave in enumerate(waves):
                wave_clears = clears if i == 0 else []
                repd = db.commit(
                    segments=wave, clears=wave_clears, user=self.user,
                    message=f"spine import: values ({i + 1}/{len(waves)})",
                )
                total_cleared += repd.get("values_cleared", 0)
                # values_written counts changed values only; values equal to
                # the stored ones are values_unchanged (and a wave with no
                # change makes no commit: commit_id 0).
                total_written += repd.get("values_written", 0)
                total_unchanged += repd.get("values_unchanged", 0)
                rep.commits.append(("values", repd.get("commit_id")))
                for w in repd.get("warnings", []):
                    rep.write_warnings.append(w)
            rep.counts["value_batches"] = len(segments)
            rep.counts["values_written"] = total_written
            if clears:
                # Spine null values (and all-null maps), imported as cleared
                # values (part of values_written).
                rep.counts["values_cleared"] = total_cleared
            if total_unchanged:
                rep.counts["values_unchanged"] = total_unchanged

            # ---- metadata (one final commit, the metadata channel) --------
            items = self._metadata_items(src, entities, db)
            if items:
                repm = db.commit(
                    metadata=items, user=self.user, message="spine import: metadata",
                )
                rep.commits.append(("metadata", repm.get("commit_id")))
                for w in repm.get("warnings", []):
                    rep.write_warnings.append(w)

            # ---- the final, non-optional identity stamp ------------------
            # The bootstrap template already stamped this identity; the verb
            # verifies it (an identical stamp is a commit-free no-op, a
            # DIFFERENT stamp would refuse loudly).
            db.stamp_template_identity(name, version, user=self.user)

        return rep

    # -- helpers -----------------------------------------------------------

    def _metadata_items(self, src, entities, db) -> list:
        """The metadata channel items of a Spine source's ``metadata``,
        ``entity_metadata`` and ``parameter_value_metadata`` (A6):

        1. entries the profile names as tool markers become tool database
           properties (``set_property``) and are left out of 2 and 5;
        2. every other entry becomes a pair (``source`` / ``license``
           entries too: Spine's are free text), deduped by (folded key,
           value); a key spelled two ways is stored in its first spelling
           and the merge is residue;
        3. entity links (deduped by edge);
        4. value links, only for values that landed (read back from the
           written file); the rest are residue. Each link belongs to the
           value version this import wrote;
        5. pairs nothing links to are linked to the dataset.
        Spine has no roles; none are created."""
        rep, prof = self.report, self.profile
        try:
            entries = [i.extended() for i in src.find_metadata_items()]
            ent_md = [i.extended() for i in src.find_entity_metadata_items()]
            val_md = [i.extended() for i in src.find_parameter_value_metadata_items()]
        except Exception as e:  # an older spinedb_api: nothing to carry
            rep.residue.append(f"metadata not readable from the source ({e})")
            return []
        if not entries:
            return []
        items: list = []
        routed: dict[tuple, str] = {}
        prop_seen: dict[str, str] = {}
        spelling: dict[str, str] = {}
        pairs: dict[tuple, tuple] = {}
        for m in entries:
            name, value = _trim(m["name"]), m["value"]
            if not name:
                rep.residue.append(f"metadata entry {m['name']!r}: empty name, not imported")
                continue
            key = prof.tool_property(name)
            if key is not None:
                routed[(name, value)] = key
                if key in prop_seen:
                    rep.residue.append(
                        f"metadata entry {name!r} = {value!r}: a second value for the tool "
                        f"property {key!r} (kept {prop_seen[key]!r})")
                    continue
                prop_seen[key] = value
                items.append({"op": "set_property", "key": key, "value": value})
                continue
            fk = _name_key(name)
            stored = spelling.setdefault(fk, name)
            if stored != name:
                rep.residue.append(
                    f"metadata key {name!r} merged into {stored!r} (one key, "
                    "case-insensitively)")
            pk = (fk, value)
            if pk not in pairs:
                pairs[pk] = (stored, value)
                items.append({"op": "create_pair", "name": stored, "value": value})
        linked: set = set()

        def pair_of(name, value):
            name = _trim(name)
            if (name, value) in routed:
                return None
            return pairs.get((_name_key(name), value))

        # Spine addresses an entity by its byname: (name,) for 0-D, the
        # element names for N-D.
        ent_name: dict[tuple, str] = {}
        for e in entities:
            ent_name[(e["entity_class_name"], (e["name"],))] = e["name"]
            flat: list = []
            for b in e.get("element_byname_list") or ():
                flat.extend(b if isinstance(b, (tuple, list)) else (b,))
            if not flat:
                flat = list(e.get("element_name_list") or ())
            if flat:
                ent_name[(e["entity_class_name"], tuple(_trim(x) for x in flat))] = e["name"]
        edges: set = set()
        for em in ent_md:
            p = pair_of(em["metadata_name"], em["metadata_value"])
            cls = _trim(em["entity_class_name"])
            name = ent_name.get((cls, tuple(_trim(x) for x in em["entity_byname"])))
            if p is None or name is None:
                rep.residue.append(
                    f"entity metadata {cls}.{'__'.join(em['entity_byname'])}: "
                    f"{em['metadata_name']!r} not linked")
                continue
            edge = (_name_key(cls), _name_key(name), _name_key(p[0]), p[1])
            if edge in edges:
                continue
            edges.add(edge)
            linked.add((_name_key(p[0]), p[1]))
            items.append({"op": "link", "subject": {"entity": [cls, name]},
                          "target": {"pair": list(p)}})
        if val_md:
            live = {
                (_name_key(r["class"]), _name_key(r["entity"]), _name_key(r["parameter"]),
                 _name_key(r["alternative"]))
                for r in db.query(
                    "SELECT ec.name AS class, e.name AS entity, pd.name AS parameter, "
                    "a.name AS alternative FROM value_keys v "
                    "JOIN entity e ON e.id = v.entity_id AND e.valid_to_commit IS NULL "
                    "JOIN entity_class ec ON ec.id = e.entity_class_id "
                    "AND ec.valid_to_commit IS NULL "
                    "JOIN parameter_definition pd ON pd.id = v.parameter_definition_id "
                    "AND pd.valid_to_commit IS NULL "
                    "JOIN alternative a ON a.id = v.alternative_id "
                    "AND a.valid_to_commit IS NULL"
                ).read_all().to_pylist()
            }
            for vm in val_md:
                p = pair_of(vm["metadata_name"], vm["metadata_value"])
                cls, par, alt = (_trim(vm["entity_class_name"]),
                                 _trim(vm["parameter_definition_name"]),
                                 _trim(vm["alternative_name"]))
                name = ent_name.get((cls, tuple(_trim(x) for x in vm["entity_byname"])))
                where = f"{cls}.{par}[{'__'.join(vm['entity_byname'])}@{alt}]"
                if p is None or name is None:
                    rep.residue.append(f"value metadata {where}: {vm['metadata_name']!r} "
                                       "not linked")
                    continue
                vkey = (_name_key(cls), _name_key(name), _name_key(par), _name_key(alt))
                if vkey not in live:
                    rep.residue.append(f"value metadata {where}: the value was not "
                                       "imported; its metadata link is dropped")
                    continue
                edge = vkey + (_name_key(p[0]), p[1])
                if edge in edges:
                    continue
                edges.add(edge)
                linked.add((_name_key(p[0]), p[1]))
                items.append({
                    "op": "link_value",
                    "value": {"class": cls, "parameter": par, "alternative": alt,
                              "entity": name},
                    "target": {"pair": list(p)},
                })
        for pk, p in pairs.items():
            if pk not in linked:
                items.append({"op": "link", "subject": {"dataset": True},
                              "target": {"pair": list(p)}})
        rep.counts["metadata pairs"] = len(pairs)
        if prop_seen:
            rep.counts["tool properties"] = len(prop_seen)
        return items

    @staticmethod
    def _drifted(decl: set, obs: dict) -> bool:
        """Loose declared-vs-observed comparison for the drift table: a
        declared (type, rank) set covers an observation when every observed
        signature has a declared row of the same rank whose type family
        matches (str->string, float->float, *_map/array -> indexed)."""
        def norm(t, r):
            t = (t or "").lower()  # not a name: a Spine type tag
            if t in ("str", "string"):
                return ("string", 0)
            if t in ("float", "int"):
                return ("float", 0)
            if t == "bool":
                return ("bool", 0)
            if t.endswith("_map") or t in ("map", "array", "time_series", "time_pattern"):
                rank = r or (int(t[0]) if t[:1].isdigit() else 1)
                return ("indexed", rank)
            return (t, r or 0)

        declared_norm = {norm(t, r) for (t, r) in decl}
        for (kinds, _names), leafs in obs.items():
            if kinds:
                if ("indexed", len(kinds)) not in declared_norm:
                    return True
            else:
                for leaf in leafs:
                    if (leaf if leaf != "date_time" else "date_time", 0) not in declared_norm and (
                        leaf, 0
                    ) not in declared_norm:
                        return True
        return False

    @staticmethod
    def _group_rows(classes, entity_groups, rep) -> dict:
        """The Spine ``entity_group`` rows that import, by class: a 0-D class
        X whose ``X__X`` name no source class takes. Rows of any other class
        are loud residue, and nothing of theirs is imported (no class name
        is invented)."""
        import nodal_db

        ndims = {c["name"]: len(c.get("dimension_name_list") or ()) for c in classes}
        taken = {nodal_db.fold_name(c["name"]) for c in classes}
        by_cls: dict[str, list] = {}
        for g in entity_groups:
            by_cls.setdefault(g["entity_class_name"], []).append(g)
        out = {}
        for cls, rows in sorted(by_cls.items()):
            link_cls = f"{cls}__{cls}"
            if ndims.get(cls, 0):
                rep.residue.append(
                    f"entity_group rows of {cls} not imported: {cls} has "
                    f"{ndims[cls]} dimensions; a group class must be 0-D")
            elif nodal_db.fold_name(link_cls) in taken:
                rep.residue.append(
                    f"entity_group rows of {cls} not imported: class name "
                    f"{link_cls} is taken")
            else:
                out[cls] = sorted(rows, key=lambda g: (g["group_name"], g["member_name"]))
        return out

    @staticmethod
    def _link_names(group_rows, db, rep) -> dict:
        """The name of each entity_group link, by ``(class, group, member)``:
        ``None`` (the core derives ``group__member``), or an explicit name
        where the derived one is taken. Spine 0-D names may contain ``__``,
        so (a ∋ b__c) and (a__b ∋ c) both derive ``a__b__c``. A link already
        in the target keeps its name; derived names are then given in
        (group, member) order, each free one first, so no link takes another
        link's natural name; a colliding link gets the first free
        ``<derived>_2``, ``_3``, … (the editor's convention, SPEC §13).
        Every link not under its derived name is listed in
        ``rep.renamed_links`` (a warning: the data is kept)."""
        out: dict = {}
        if not group_rows:
            return out
        link_classes = {f"{cls}__{cls}": cls for cls in group_rows}
        taken: dict[str, dict] = {cls: {} for cls in group_rows}
        have: dict[str, dict] = {cls: {} for cls in group_rows}
        why: dict = {}
        # The target's current X__X entities (empty on a new file; the
        # write stream replayed on an existing one keeps its names).
        in_list = ", ".join("'" + c.replace("'", "''") + "'" for c in sorted(link_classes))
        for r in db.query(
            "SELECT c.name AS class, e.name AS name, g.name AS grp, gm.member_names "
            "FROM entity_current e "
            "JOIN entity_class_current c ON c.id = e.entity_class_id "
            "LEFT JOIN group_member gm ON gm.link_id = e.id "
            "LEFT JOIN entity_current g ON g.id = gm.group_entity_id "
            f"WHERE c.name IN ({in_list})"
        ).read_all().to_pylist():
            cls = link_classes.get(r["class"])
            if cls is None:
                continue
            taken[cls][_name_key(r["name"])] = f"the existing link {r['name']}"
            if r["grp"] is not None and len(r["member_names"] or ()) == 1:
                have[cls][(_name_key(r["grp"]), _name_key(r["member_names"][0]))] = r["name"]
        for cls in sorted(group_rows):
            rows = group_rows[cls]
            pending = []
            for g in rows:
                grp, mem = g["group_name"], g["member_name"]
                derived = f"{grp}__{mem}"
                name = have[cls].get((_name_key(grp), _name_key(mem)))
                if name is not None:
                    out[(cls, grp, mem)] = None if name == derived else name
                    continue
                key = _name_key(derived)
                if key in taken[cls]:
                    pending.append((grp, mem, derived, taken[cls][key]))
                    continue
                taken[cls][key] = f"the link {grp} -> {mem}"
                out[(cls, grp, mem)] = None
            for grp, mem, derived, by in pending:
                n = 2
                while _name_key(f"{derived}_{n}") in taken[cls]:
                    n += 1
                name = f"{derived}_{n}"
                taken[cls][_name_key(name)] = f"the link {grp} -> {mem}"
                out[(cls, grp, mem)] = name
                why[(cls, grp, mem)] = f"its derived name {derived} is taken by {by}"
        for cls in sorted(group_rows):
            for g in group_rows[cls]:
                k = (cls, g["group_name"], g["member_name"])
                if out[k] is not None:
                    rep.renamed_links.append(
                        f"{cls}__{cls}: link {k[1]} -> {k[2]} named {out[k]}: "
                        + why.get(k, "the name it has in the target"))
        return out

    def _bootstrap_template(self, name, version, classes, defs, value_lists,
                            list_members, observed, rep, group_classes=frozenset()):
        """Synthesize the vocabulary-as-found bootstrap template (dict —
        dumped as JSON, which the IR's YAML 1.2 parser reads natively).

        Each class of ``group_classes`` (0-D, with Spine ``entity_group``
        rows) gets ``role: group`` and a membership class ``X__X``
        (``dimensions: [X, X]``) that holds its group -> member links."""
        from spinedb_api import from_database

        for c in classes:
            _check_name("entity_class", c["name"])
        for d in defs:
            _check_name("parameter_definition", d["name"])

        vlists = []
        for vl in value_lists:
            _check_name("value_list", vl["name"])
            members = []
            for m in list_members.get(vl["name"], []):
                if isinstance(m, (str, float, int, bool)):
                    members.append({"value": m})
                else:
                    rep.residue.append(
                        f"value_list {vl['name']}: non-scalar member {m!r} dropped"
                    )
            if not members:
                rep.residue.append(f"value_list {vl['name']}: empty, not imported")
                continue
            vlists.append({"name": vl["name"], "members": members})
        vlist_names = {v["name"] for v in vlists}

        defs_by_class: dict[str, list] = {}
        for d in defs:
            defs_by_class.setdefault(d["entity_class_name"], []).append(d)

        out_classes = []
        ndims = {c["name"]: len(c.get("dimension_name_list") or ()) for c in classes}
        for c in sorted(classes, key=lambda x: (ndims[x["name"]], x["name"])):
            cls_out = {
                "name": c["name"],
                "active_by_default": bool(c.get("active_by_default", True)),
            }
            if c.get("description"):
                cls_out["description"] = c["description"]
            if c["name"] in group_classes:
                cls_out["role"] = "group"
            dim_list = list(c.get("dimension_name_list") or ())
            if dim_list:
                cls_out["dimensions"] = dim_list
            params = []
            for d in sorted(defs_by_class.get(c["name"], []), key=lambda x: x["name"]):
                p = {"name": d["name"]}
                if d.get("description"):
                    p["description"] = d["description"]
                obs = observed.get((c["name"], d["name"]), {})
                types = []
                for (kinds, names), leafs in sorted(obs.items()):
                    if not kinds:
                        for leaf in sorted(leafs):
                            types.append({"kind": leaf})
                    else:
                        types.append({
                            "kind": "indexed",
                            "dims": [
                                {"name": n, "kind": k} for n, k in zip(names, kinds)
                            ],
                        })
                lname = d.get("parameter_value_list_name")
                if lname and lname in vlist_names:
                    p["value_list"] = lname
                if types:
                    p["types"] = types
                # literal scalar default, as found; anything else -> drift
                try:
                    dv = from_database(d.get("default_value"), d.get("default_type"))
                except Exception:
                    dv = None
                    rep.residue.append(
                        f"{c['name']}.{d['name']}: unparseable default dropped"
                    )
                if dv is not None:
                    members_here = list_members.get(p.get("value_list"), None)
                    if members_here is not None and dv not in members_here:
                        rep.residue.append(
                            f"{c['name']}.{d['name']}: default {dv!r} is not a "
                            f"member of bound list {p['value_list']!r} — not "
                            "carried (drift)"
                        )
                        lit = None
                    else:
                        lit = self._default_literal(dv, types, p.get("value_list"))
                    if lit is not None:
                        p["default"] = lit
                    else:
                        rep.residue.append(
                            f"{c['name']}.{d['name']}: non-literal default "
                            f"{type(dv).__name__} not carried (drift; head "
                            "reconcile owns the end-state default)"
                        )
                params.append(p)
            if params:
                cls_out["parameters"] = params
            out_classes.append(cls_out)
        for g in sorted(group_classes):
            out_classes.append({
                "name": f"{g}__{g}",
                "description": f"Spine entity_group of {g}",
                "dimensions": [g, g],
                "role": "membership",
            })

        return {
            "template": {
                "name": name,
                "version": version,
                "description": "spine import bootstrap (vocabulary as found)",
                "role": getattr(self.profile, "role", "input"),
            },
            "value_lists": vlists,
            "classes": out_classes,
        }

    @staticmethod
    def _default_literal(dv, types, value_list):
        """A default literal, only when it is a scalar the declared set can
        carry (string default with a string/list-bound member, numeric with a
        float member, bool with bool; typeless definitions accept any scalar
        literal)."""
        scalar_kinds = {t["kind"] for t in types if t["kind"] != "indexed"}
        # A value-less definition imports TYPELESS, and the loader
        # (correctly) refuses a default on a typeless parameter — the default
        # goes to the drift report instead; the head reconcile owns the
        # end-state default. A list binding carries an inferred member, so a
        # list-bound default stays representable.
        typeless = not types
        if typeless and value_list is None:
            return None
        if isinstance(dv, bool):
            ok = typeless or "bool" in scalar_kinds
            return {"kind": "bool", "value": dv} if ok else None
        if isinstance(dv, (int, float)):
            ok = typeless or "float" in scalar_kinds
            return {"kind": "float", "value": float(dv)} if ok else None
        if isinstance(dv, str):
            ok = typeless or "string" in scalar_kinds or value_list is not None
            return {"kind": "string", "value": dv} if ok else None
        return None
