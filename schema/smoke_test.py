#!/usr/bin/env python3
"""Smoke test for the nodal_db DDL sketch.

Builds the schema into a scratch file, populates a small demo model
(including the two worked examples from value_model_plan.md Part 2), and
exercises: the tier function, axis dedup, scenario resolution, activation
(element rule over membership links, requires propagation),
scenario-contents/diff, history on both mechanisms
(from/to close-out + array `_hist` pre-image), as-of-commit reads, and the
audit views. A hostile-data regression section then replays every finding
of specs/ddl_critique.md (F1-F10 + minors): corruption is planted raw, the
right constraint or audit is asserted to fire, cleanup follows, and the
suite ends by re-asserting every audit clean.
Prints PASS/FAIL per check; exit code 1 on any FAIL.

Usage: python smoke_test.py [workdir]  (default: a temp directory)

The writes below follow the normative write protocol of value_model_plan.md
Part 5 by hand — they are what the client library will own.
"""
import datetime
import json
import pathlib
import re
import sys
import tempfile

import duckdb

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import build as schema_build

H = 3_600_000_000  # one hour in microseconds

RESULTS = []


def check(name, ok, detail=""):
    RESULTS.append(ok)
    print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  [{detail}]" if detail and not ok else ""))


def unique_index_order(con, name):
    """A unique index's key columns, in order, as duckdb_indexes() renders
    them (e.g. '[ca, cp, ce]'); None when there is no such index."""
    r = con.execute("SELECT expressions FROM duckdb_indexes()"
                    " WHERE is_unique AND index_name = ?", [name]).fetchone()
    return r[0] if r else None


def payload_scans(plan):
    """Scan types of every TABLE_SCAN of value_array that projects a payload
    column, from an EXPLAIN (ANALYZE, FORMAT json) plan."""
    out = []

    def walk(node):
        info = node.get("extra_info") or {}
        if node.get("type") == "TABLE_SCAN":
            proj = info.get("Projections", [])
            proj = proj.split("\n") if isinstance(proj, str) else proj
            table = str(info.get("Table", ""))
            if table.split(".")[-1] == "value_array" and (
                    "values" in proj or "values_int" in proj):
                out.append(info.get("Type"))
        for ch in node.get("children", []):
            walk(ch)

    for root in (plan.get("operator", [plan]) if isinstance(plan, dict) else plan):
        walk(root)
    return out


def table_scan_types(plan, table):
    """Scan types of every TABLE_SCAN of `table` in an EXPLAIN (ANALYZE,
    FORMAT json) plan."""
    out = []

    def walk(node):
        info = node.get("extra_info") or {}
        if node.get("type") == "TABLE_SCAN" and \
                str(info.get("Table", "")).split(".")[-1] == table:
            out.append(info.get("Type"))
        for ch in node.get("children", []):
            walk(ch)

    for root in (plan.get("operator", [plan]) if isinstance(plan, dict) else plan):
        walk(root)
    return out


def nextval(con, seq):
    return con.execute(f"SELECT nextval('{seq}')").fetchone()[0]


def new_commit(con, message):
    return con.execute(
        "INSERT INTO commit (user, message) VALUES ('smoke_test', ?) RETURNING id",
        [message]).fetchone()[0]


# --- axis creation with content-verified dedup (VMP Part 4: hash is an
# accelerator, content is the truth; the canonical byte-level encoding spec
# is a separate deliverable — this uses a demo-grade canonical string).
def _axis_lookup(con, kind, key):
    h = con.execute("SELECT hash(?)", [key]).fetchone()[0]
    ids = [r[0] for r in con.execute(
        "SELECT id FROM axis WHERE content_hash = ? AND kind = ?", [h, kind]).fetchall()]
    return h, ids


def axis_datetime_parametric(con, start, step_micros, n, step_months=0):
    key = f"datetime|parametric|{start}|{step_months}|{step_micros}|{n}||"
    h, ids = _axis_lookup(con, "datetime", key)
    for aid in ids:  # content verification
        row = con.execute(
            "SELECT p_start_ts, p_step_months, p_step_micros, length FROM axis WHERE id = ?",
            [aid]).fetchone()
        if row == (start, step_months, step_micros, n):
            return aid
    aid = nextval(con, "seq_axis")
    con.execute(
        "INSERT INTO axis (id, kind, length, content_hash, p_start_ts, p_step_months, p_step_micros)"
        " VALUES (?, 'datetime', ?, ?, ?, ?, ?)",
        [aid, n, h, start, step_months, step_micros])
    return aid


def axis_integer_parametric(con, start, step, n):
    key = f"integer|parametric|{start}|{step}|{n}||"
    h, ids = _axis_lookup(con, "integer", key)
    for aid in ids:
        row = con.execute(
            "SELECT p_start_int, p_step_int, length FROM axis WHERE id = ?", [aid]).fetchone()
        if row == (start, step, n):
            return aid
    aid = nextval(con, "seq_axis")
    con.execute(
        "INSERT INTO axis (id, kind, length, content_hash, p_start_int, p_step_int)"
        " VALUES (?, 'integer', ?, ?, ?, ?)", [aid, n, h, start, step])
    return aid


def axis_label(con, labels):
    """labels: ordered list of names; ordinal = 1-based caller order."""
    key = "label|" + "|".join(labels) + "||"
    h, ids = _axis_lookup(con, "label", key)
    for aid in ids:
        got = [r[0] for r in con.execute(
            "SELECT label FROM axis_label WHERE axis_id = ? ORDER BY pos", [aid]).fetchall()]
        if got == list(labels):
            return aid
    aid = nextval(con, "seq_axis")
    con.execute("INSERT INTO axis (id, kind, length, content_hash) VALUES (?, 'label', ?, ?)",
                [aid, len(labels), h])
    for pos, lab in enumerate(labels):
        con.execute(
            "INSERT INTO axis_label (id, axis_id, pos, label, ordinal) VALUES (?, ?, ?, ?, ?)",
            [nextval(con, "seq_axis_label"), aid, pos, lab, pos + 1])
    return aid


def axis_period(con, periods):
    """periods: list of (start_ts, end_ts, years_presented)."""
    key = "period|" + "|".join(f"{s}~{e}~{y}" for s, e, y in periods) + "||"
    h, ids = _axis_lookup(con, "period", key)
    for aid in ids:
        got = con.execute(
            "SELECT start_ts, end_ts, years_presented FROM axis_period WHERE axis_id = ? ORDER BY pos",
            [aid]).fetchall()
        if got == [tuple(p) for p in periods]:
            return aid
    aid = nextval(con, "seq_axis")
    con.execute("INSERT INTO axis (id, kind, length, content_hash) VALUES (?, 'period', ?, ?)",
                [aid, len(periods), h])
    for pos, (s, e, y) in enumerate(periods):
        con.execute(
            "INSERT INTO axis_period (axis_id, pos, start_ts, end_ts, years_presented)"
            " VALUES (?, ?, ?, ?, ?)", [aid, pos, s, e, y])
    return aid


def axis_float_parametric(con, start, step, n):   # regular real-valued grid
    key = f"float|parametric|{start}|{step}|{n}||"
    h, ids = _axis_lookup(con, "float", key)
    for aid in ids:                      # content verification (dedup)
        row = con.execute(
            "SELECT p_start_dbl, p_step_dbl, length FROM axis WHERE id = ?", [aid]).fetchone()
        if row == (start, step, n):
            return aid
    aid = nextval(con, "seq_axis")
    con.execute(
        "INSERT INTO axis (id, kind, length, content_hash, p_start_dbl, p_step_dbl)"
        " VALUES (?, 'float', ?, ?, ?, ?)", [aid, n, h, start, step])
    return aid


def axis_float(con, coords):             # irregular, materialized
    key = "float|" + "|".join(str(c) for c in coords) + "||"
    h, ids = _axis_lookup(con, "float", key)
    for aid in ids:
        got = [r[0] for r in con.execute(
            "SELECT coord FROM axis_float WHERE axis_id = ? ORDER BY pos", [aid]).fetchall()]
        if got == list(coords):
            return aid
    aid = nextval(con, "seq_axis")
    con.execute("INSERT INTO axis (id, kind, length, content_hash) VALUES (?, 'float', ?, ?)",
                [aid, len(coords), h])
    for pos, c in enumerate(coords):
        con.execute("INSERT INTO axis_float (axis_id, pos, coord) VALUES (?, ?, ?)", [aid, pos, c])
    return aid


# --- write protocol (VMP Part 5): close-out + insert on from/to tiers;
# SQL-side pre-image copy on the array tier. Caller opens the transaction.
def write_scalar(con, c, e, p, a, kind, col, value):
    cur = con.execute(
        "SELECT version FROM value_scalar WHERE entity_id=? AND parameter_definition_id=?"
        " AND alternative_id=? AND valid_to_commit IS NULL", [e, p, a]).fetchone()
    ver = 1
    if cur:
        ver = cur[0] + 1
        con.execute(
            "UPDATE value_scalar SET valid_to_commit=? WHERE entity_id=? AND"
            " parameter_definition_id=? AND alternative_id=? AND valid_to_commit IS NULL",
            [c, e, p, a])
    con.execute(
        f"INSERT INTO value_scalar (entity_id, parameter_definition_id, alternative_id,"
        f" valid_from_commit, version, value_kind, {col}) VALUES (?, ?, ?, ?, ?, ?, ?)",
        [e, p, a, c, ver, kind, value])


def write_array(con, c, e, p, a, axes, values, int_kind=False):
    axes = (axes + [None] * 4)[:4]
    # route payload: exactly one of values/values_int populated (XOR CHECK);
    # v_min/v_max are DOUBLE for both kinds (int cast is exact at demo scale)
    fvals = None if int_kind else values
    ivals = values if int_kind else None
    vmin, vmax = float(min(values)), float(max(values))
    # narrow resolve: triple -> (array_id, version), never touching the payload;
    # every statement that touches the list columns is then keyed by array_id
    cur = con.execute(
        "SELECT array_id, version FROM value_array WHERE entity_id=?"
        " AND parameter_definition_id=? AND alternative_id=?", [e, p, a]).fetchone()
    if cur:
        aid, ver = cur
        # SQL-side pre-image copy — never client-buffered (VMP Part 5)
        con.execute(
            "INSERT INTO value_array_hist SELECT *, ?, TRUE FROM value_array"
            " WHERE array_id=?", [c, aid])
        # set BOTH payload columns so the inactive one is NULLed on a kind switch
        # (critique F4 — else the live XOR CHECK rejects the UPDATE); the
        # array_id itself is never updated
        con.execute(
            "UPDATE value_array SET valid_from_commit=?, version=?, axis1_id=?, axis2_id=?,"
            " axis3_id=?, axis4_id=?, values=?, values_int=?, v_min=?, v_max=?"
            " WHERE array_id=?",
            [c, ver + 1, *axes, fvals, ivals, vmin, vmax, aid])
    else:
        # array_id omitted: the column DEFAULT is the only minter
        con.execute(
            "INSERT INTO value_array (entity_id, parameter_definition_id, alternative_id,"
            " valid_from_commit, version, axis1_id, axis2_id, axis3_id, axis4_id, values,"
            " values_int, v_min, v_max) VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?)",
            [e, p, a, c, *axes, fvals, ivals, vmin, vmax])


def write_long_cell(con, c, e, p, a, axes, poss, kind, col, value, accels=None):
    axes = (axes + [None] * 4)[:4]
    poss = (poss + [0] * 4)[:4]
    acc = {f"i{i}_{k}": None for i in (1, 2, 3, 4) for k in ("dt", "num")}
    acc.update(accels or {})
    con.execute(
        f"INSERT INTO value_long (entity_id, parameter_definition_id, alternative_id,"
        f" valid_from_commit, version, axis1_id, axis2_id, axis3_id, axis4_id,"
        f" i1_pos, i2_pos, i3_pos, i4_pos, i1_dt, i1_num, i2_dt, i2_num, i3_dt, i3_num,"
        f" i4_dt, i4_num, value_kind, {col})"
        " VALUES (?,?,?,?,1,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        [e, p, a, c, *axes, *poss,
         acc["i1_dt"], acc["i1_num"], acc["i2_dt"], acc["i2_num"],
         acc["i3_dt"], acc["i3_num"], acc["i4_dt"], acc["i4_num"], kind, value])


def activation_checks(workdir):
    """Entity activation and the inactive filter of resolved_value_rows, on a
    scratch database of its own: the spinedb_api scenario-filter matrix
    (inactive_filter_PLAN §1.1; scenario S ranks `lo` 1, `hi` 2; `out` is
    in no scenario; one value in `lo` for every entity), plus nodal-db's own
    propagation (requires links only), membership links (N-D entities over a
    group, by the element rule) and the element rule's edges.
    """
    db = workdir / "smoke_activation.duckdb"
    schema_build.build(str(db), force=True)
    con = duckdb.connect(str(db))
    c = new_commit(con, "activation matrix")

    def q(sql, params=None):
        return con.execute(sql, params or []).fetchall()

    def cls(name, abd, dims=()):
        cid = nextval(con, "seq_entity_class")
        con.execute("INSERT INTO entity_class (id, name, active_by_default, valid_from_commit)"
                    " VALUES (?, ?, ?, ?)", [cid, name, abd, c])
        for pos, d in enumerate(dims, start=1):
            con.execute("INSERT INTO entity_class_dimension (entity_class_id, position,"
                        " dimension_class_id, valid_from_commit) VALUES (?, ?, ?, ?)",
                        [cid, pos, d, c])
        pid = nextval(con, "seq_parameter_definition")
        con.execute("INSERT INTO parameter_definition (id, entity_class_id, name,"
                    " valid_from_commit) VALUES (?, ?, 'p', ?)", [pid, cid, c])
        return cid, pid

    ents = {}

    def ent(name, cp, elements=()):
        eid = nextval(con, "seq_entity")
        con.execute("INSERT INTO entity (id, entity_class_id, name, valid_from_commit)"
                    " VALUES (?, ?, ?, ?)", [eid, cp[0], name, c])
        for pos, el in enumerate(elements, start=1):
            con.execute("INSERT INTO entity_element (entity_id, position, element_entity_id,"
                        " valid_from_commit) VALUES (?, ?, ?, ?)", [eid, pos, ents[el], c])
        ents[name] = eid
        write_scalar(con, c, eid, cp[1], alt["lo"], "float", "v_float", float(eid))
        return eid

    alt = {}
    for a in ("lo", "hi", "out"):
        alt[a] = nextval(con, "seq_alternative")
        con.execute("INSERT INTO alternative (id, name, valid_from_commit) VALUES (?, ?, ?)",
                    [alt[a], a, c])
    sid = nextval(con, "seq_scenario")
    con.execute("INSERT INTO scenario (id, name, valid_from_commit) VALUES (?, 'S', ?)", [sid, c])
    for a, rank in (("lo", 1), ("hi", 2)):
        con.execute("INSERT INTO scenario_alternative (scenario_id, alternative_id, rank,"
                    " valid_from_commit) VALUES (?, ?, ?, ?)", [sid, alt[a], rank, c])

    u = cls("u", True)
    # u holds the groups (role 'group'); n stays plain
    con.execute("UPDATE entity_class SET role = 'group' WHERE id = ?", [u[0]])
    n = cls("n", False)
    un = cls("u__n", True, (u[0], n[0]))
    uu = cls("u__u", True, (u[0], u[0]))
    nn = cls("nn", False, (n[0], n[0]))
    unu = cls("un__u", True, (un[0], u[0]))
    for name in ("uA_inact_hi", "uB_act_hi_inact_lo", "uC_norow", "uD_inact_outonly",
                 "uE_inact_lo_only", "uX", "uG_group", "uM_member", "uM2_own_active",
                 "uP_coarse", "uF_fine"):
        ent(name, u)
    for name in ("nA_norow", "nB_act_hi", "nC_act_outonly", "nD_act_lo_inact_hi"):
        ent(name, n)
    ent("uX__nB", un, ("uX", "nB_act_hi"))
    ent("uX__nA", un, ("uX", "nA_norow"))           # default-inactive element
    ent("uA__nB", un, ("uA_inact_hi", "nB_act_hi"))  # own-inactive element
    ent("uX__uC", uu, ("uX", "uC_norow"))
    ent("uX__uA", uu, ("uX", "uA_inact_hi"))         # own row active, element inactive
    ent("uX__uE", uu, ("uX", "uE_inact_lo_only"))
    ent("uX__uM", uu, ("uX", "uM_member"))           # element inactive by propagation
    ent("nB__nB", nn, ("nB_act_hi", "nB_act_hi"))    # class default-inactive itself
    ent("uX__nA__uX", unu, ("uX__nA", "uX"))         # nested: inner element inactive
    ent("uX__nB__uX", unu, ("uX__nB", "uX"))

    def act(name, a, on):
        con.execute("INSERT INTO entity_alternative (entity_id, alternative_id, active,"
                    " valid_from_commit) VALUES (?, ?, ?, ?)", [ents[name], alt[a], on, c])
    act("uA_inact_hi", "hi", False); act("uA_inact_hi", "lo", True)
    act("uB_act_hi_inact_lo", "hi", True); act("uB_act_hi_inact_lo", "lo", False)
    act("uD_inact_outonly", "out", False)
    act("uE_inact_lo_only", "lo", False)
    act("uG_group", "hi", False)
    act("uM2_own_active", "lo", True)
    act("uP_coarse", "hi", False)
    act("nB_act_hi", "hi", True)
    act("nC_act_outonly", "out", True)
    act("nD_act_lo_inact_hi", "lo", True); act("nD_act_lo_inact_hi", "hi", False)
    act("uX__uA", "hi", True)
    act("uX__nA", "hi", True)
    act("uX__nA__uX", "hi", True)
    # membership links: N-D entities whose element 1 is the group; they
    # follow the element rule (uG off => its links off, also over an own
    # active row) and never switch the members off
    ug = cls("u__member", True, (u[0], u[0]))
    con.execute("UPDATE entity_class SET role = 'membership' WHERE id = ?", [ug[0]])
    for m in ("uM_member", "uM2_own_active"):
        ent("uG__" + m, ug, ("uG_group", m))
    act("uG__uM_member", "hi", True)
    # an element-inactive entity is not a seed: uC_norow requires uX__uA
    # (2-D, so never a group); the link itself is exempt from the element
    # rule
    uur = cls("u_requires_uu", True, (u[0], uu[0]))
    con.execute("UPDATE entity_class SET role = 'requires' WHERE id = ?", [uur[0]])
    ent("uC_uXuA", uur, ("uC_norow", "uX__uA"))
    # requires: class u__u is NOT a link class; add one (uF requires uP)
    ref = cls("u_requires_u", True, (u[0], u[0]))
    ent("uF__uP", ref, ("uF_fine", "uP_coarse"))
    con.execute("UPDATE entity_class SET role = 'requires' WHERE id = ?", [ref[0]])

    want = {  # entity -> (active, active_source) in S
        "uA_inact_hi": (False, "own"), "uB_act_hi_inact_lo": (True, "own"),
        "uC_norow": (True, "default"), "uD_inact_outonly": (True, "default"),
        "uE_inact_lo_only": (False, "own"), "uX": (True, "default"),
        "uG_group": (False, "own"), "uM_member": (True, "default"),
        "uM2_own_active": (True, "own"), "uP_coarse": (False, "own"),
        "uF_fine": (False, "propagated"),
        "nA_norow": (False, "default"), "nB_act_hi": (True, "own"),
        "nC_act_outonly": (False, "default"), "nD_act_lo_inact_hi": (False, "own"),
        "uX__nB": (True, "default"), "uX__nA": (False, "element"),
        "uA__nB": (False, "element"), "uX__uC": (True, "default"),
        "uX__uA": (False, "element"), "uX__uE": (False, "element"),
        "uX__uM": (True, "default"), "nB__nB": (False, "default"),
        "uX__nA__uX": (False, "element"), "uX__nB__uX": (True, "default"),
        "uF__uP": (True, "default"), "uC_uXuA": (True, "default"),
        "uG__uM_member": (False, "element"), "uG__uM2_own_active": (False, "element"),
    }
    names = {v: k for k, v in ents.items()}
    got = {names[e]: (a, s) for e, a, s in q(
        "SELECT entity_id, active, active_source FROM entity_activation_resolved"
        " WHERE scenario_id = ?", [sid])}
    check("activation: own / default / propagated / element per the spinedb_api matrix"
          " (+ requires propagation, links exempt from the element rule,"
          " membership links by the element rule)",
          got == want, str({k: (got.get(k), v) for k, v in want.items() if got.get(k) != v}))
    inact = {names[e]: s for e, s in q(
        "SELECT entity_id, active_source FROM entity_inactive_in(?)", [sid])}
    check("activation: entity_inactive_in(scenario) == the inactive rows of"
          " entity_activation_resolved (one rule)",
          inact == {k: s for k, (a, s) in want.items() if not a}, str(inact))
    check("activation: an element-inactive entity is not a propagation seed"
          " (uC_norow, refined from element-inactive uX__uA, stays active)",
          got.get("uC_norow") == (True, "default"))
    check("activation: a group's deactivation does not propagate to its members"
          " (uG off: links uG__* inactive by 'element', also over an own active row;"
          " members uM / uM2 stay active)",
          got.get("uG__uM_member") == (False, "element")
          and got.get("uG__uM2_own_active") == (False, "element")
          and got.get("uM_member") == (True, "default")
          and got.get("uM2_own_active") == (True, "own"))

    rows = q("SELECT entity, active FROM resolved_value_rows('s')")  # case-insensitive
    check("resolved_value_rows: only the scenario's active entities, `active` TRUE",
          sorted(e for e, _ in rows) == sorted(k for k, (a, _) in want.items() if a)
          and all(a for _, a in rows), str(rows))
    rows_all = dict(q("SELECT entity, active FROM resolved_value_rows('S',"
                      " include_inactive := TRUE)"))
    check("resolved_value_rows(include_inactive := TRUE): every entity, `active` per entity",
          rows_all == {k: a for k, (a, _) in want.items()}, str(rows_all))
    check("resolved_value_rows: an unknown scenario yields no row, also with include_inactive",
          q("SELECT count(*) FROM resolved_value_rows('nope', include_inactive := TRUE)")
          == [(0,)])
    # a cleared winner on an inactive entity: absent either way
    write_scalar(con, c, ents["uA_inact_hi"], u[1], alt["hi"], "cleared", "v_float", None)
    check("resolved_value_rows: a cleared winner is left out also with include_inactive",
          q("SELECT count(*) FROM resolved_value_rows('S', include_inactive := TRUE)"
            " WHERE entity = 'uA_inact_hi'") == [(0,)])
    n_ids = q("SELECT count(*) FROM scenario_value_resolved WHERE scenario_id = ?", [sid])[0][0]
    check("scenario_value_resolved keeps every entity's winner (no activation filter)",
          n_ids == len(want), str(n_ids))
    # scenario_contents: a model gets no inactive entity (membership links
    # included); include_inactive lists everything (the editor's view)
    def contents(opt):
        return sorted(q("SELECT entity, entity_class, active, active_source"
                        f" FROM scenario_contents('S'{opt}) WHERE entity IN ('uG_group',"
                        " 'uM_member', 'uM2_own_active', 'uC_norow', 'uX__uA',"
                        " 'uG__uM_member', 'uG__uM2_own_active')"))
    check("scenario_contents: (entity, entity_class, active, active_source)",
          [r[0] for r in q("DESCRIBE SELECT * FROM scenario_contents('S')")]
          == ["entity", "entity_class", "active", "active_source"])
    check("scenario_contents: inactive entities and links left out by default"
          " (members of the off group uG stay listed; its links do not)",
          contents("") == [("uC_norow", "u", True, "default"),
                           ("uM2_own_active", "u", True, "own"),
                           ("uM_member", "u", True, "default")],
          str(contents("")))
    check("scenario_contents(include_inactive := TRUE): every entity and link",
          contents(", include_inactive := TRUE") == sorted(
              [("uC_norow", "u", True, "default"), ("uG_group", "u", False, "own"),
               ("uG__uM2_own_active", "u__member", False, "element"),
               ("uG__uM_member", "u__member", False, "element"),
               ("uM2_own_active", "u", True, "own"), ("uM_member", "u", True, "default"),
               ("uX__uA", "u__u", False, "element")]),
          str(contents(", include_inactive := TRUE")))
    # nested groups: links gA__gB_off, gB_off__mM, gA__gC_on, gC_on__mN
    # (gB_off off by its own row, mM active by its own row). No flattening,
    # no propagation: only the links over gB_off are off (element rule).
    for name in ("gA", "gB_off", "mM", "gC_on", "mN"):
        ent(name, u)
    for g, m in (("gA", "gB_off"), ("gB_off", "mM"), ("gA", "gC_on"), ("gC_on", "mN")):
        ent(f"{g}__{m}", ug, (g, m))
    act("gB_off", "hi", False)
    act("mM", "lo", True)
    nest = ("'gA', 'gB_off', 'mM', 'gC_on', 'mN', 'gA__gB_off', 'gB_off__mM',"
            " 'gA__gC_on', 'gC_on__mN'")

    def nested(opt):
        return sorted(q("SELECT entity, active FROM scenario_contents('S'"
                        f"{opt}) WHERE entity IN ({nest})"))
    check("scenario_contents: nested membership links follow the element rule only"
          " (links over the off gB_off left out; mM and the gC_on links stay)",
          nested("") == sorted([("gA", True), ("gC_on", True), ("mM", True), ("mN", True),
                                ("gA__gC_on", True), ("gC_on__mN", True)]),
          str(nested("")))
    check("scenario_contents(include_inactive := TRUE): one row per entity, no flattening",
          nested(", include_inactive := TRUE") == sorted(
              [("gA", True), ("gB_off", False), ("gC_on", True), ("mM", True),
               ("mN", True), ("gA__gB_off", False), ("gB_off__mM", False),
               ("gA__gC_on", True), ("gC_on__mN", True)]),
          str(nested(", include_inactive := TRUE")))
    # a closed-out group is not listed; its member is listed once either way
    gx = ent("gX_closed", u)
    c_close = new_commit(con, "close gX")
    con.execute("UPDATE entity SET valid_to_commit = ? WHERE id = ?", [c_close, gx])
    n_incl = q("SELECT count(*) FROM scenario_contents('S', include_inactive := TRUE)"
               " WHERE entity IN ('mN', 'gX_closed')")[0][0]
    n_def = q("SELECT count(*) FROM scenario_contents('S')"
              " WHERE entity IN ('mN', 'gX_closed')")[0][0]
    check("scenario_contents: a closed-out group is not listed, its member once",
          (n_incl, n_def) == (1, 1),
          f"{n_incl}, {n_def}")
    # group cycles over the membership links whose members are groups: none
    # in the nesting above; a link gC_on -> gA closes gA > gC_on > gA
    # (rolled back: the later checks count this fixture's entities)
    cyc = "SELECT e.name FROM audit_group_cycle a JOIN entity e ON e.id = a.entity_id ORDER BY 1"
    check("audit_group_cycle: nested membership links without a cycle report nothing",
          q(cyc) == [], str(q(cyc)))
    con.execute("BEGIN")
    ent("gC_on__gA", ug, ("gC_on", "gA"))
    got = [r[0] for r in q(cyc)]
    con.execute("ROLLBACK")
    check("audit_group_cycle: a 2-cycle gA > gC_on > gA reports both groups",
          got == ["gA", "gC_on"], str(got))
    # a second scenario without `hi`: uA active again, so its lo value is back
    s2 = nextval(con, "seq_scenario")
    con.execute("INSERT INTO scenario (id, name, valid_from_commit) VALUES (?, 'S2', ?)", [s2, c])
    con.execute("INSERT INTO scenario_alternative (scenario_id, alternative_id, rank,"
                " valid_from_commit) VALUES (?, ?, 1, ?)", [s2, alt["lo"], c])
    check("resolved_value_rows: activation is per scenario (uA_inact_hi active in S2)",
          q("SELECT count(*) FROM resolved_value_rows('S2') WHERE entity = 'uA_inact_hi'")
          == [(1,)])
    # resolved_value_rows called correlated through the caller's `scenario s`
    # (its aliases are prefixed, so `s.name` is the caller's)
    per = sum(q(f"SELECT count(*) FROM resolved_value_rows('{n}')")[0][0] for n in ("S", "S2"))
    lat = q("SELECT count(*) FROM scenario s,"
            " LATERAL (SELECT * FROM resolved_value_rows(s.name))")[0][0]
    check("resolved_value_rows(s.name) correlated through `scenario s` is not rebound",
          lat == per and per > 0, f"{lat} vs {per}")
    # entity_activation_in(name): the view's rows of that scenario, its columns
    # in the view's order; case-insensitive; unknown name -> no rows; a
    # correlated call through the caller's `scenario s` is not rebound
    for nm, sc in (("s", sid), ("S2", s2)):
        d = q("SELECT count(*) FROM ((SELECT * FROM entity_activation_in(?) EXCEPT ALL"
              " SELECT * FROM entity_activation_resolved WHERE scenario_id = ?) UNION ALL"
              " (SELECT * FROM entity_activation_resolved WHERE scenario_id = ? EXCEPT ALL"
              " SELECT * FROM entity_activation_in(?)))", [nm, sc, sc, nm])[0][0]
        check(f"entity_activation_in({nm!r}) == entity_activation_resolved of that scenario",
              d == 0 and q("SELECT count(*) FROM entity_activation_in(?)", [nm])[0][0] > 0,
              str(d))
    cols_in = [r[0] for r in q("DESCRIBE SELECT * FROM entity_activation_in('S')")]
    cols_v = [r[0] for r in q("DESCRIBE SELECT * FROM entity_activation_resolved")]
    check("entity_activation_in: the view's columns in the view's order",
          cols_in == cols_v, f"{cols_in} {cols_v}")
    check("entity_activation_in: an unknown scenario yields no rows",
          q("SELECT count(*) FROM entity_activation_in('nope')") == [(0,)])
    lat = q("SELECT count(*) FROM scenario s,"
            " LATERAL (SELECT * FROM entity_activation_in(s.name))")[0][0]
    tot = q("SELECT count(*) FROM entity_activation_resolved")[0][0]
    check("entity_activation_in(s.name) correlated through `scenario s` is not rebound",
          lat == tot, f"{lat} vs {tot}")
    # macro hygiene: a caller's correlated `s.id` must not rebind to an alias
    # inside the activation macros (they are inlined)
    n_all = q("SELECT count(*) FROM entity_inactive_in(NULL)")[0][0]
    for sql in ("SELECT count(*) FROM scenario s, LATERAL (SELECT * FROM entity_inactive_in(s.id))",
                "SELECT count(*) FROM scenario s,"
                " LATERAL (SELECT * FROM entity_activation_own_in(s.id))",
                "SELECT count(*) FROM scenario s,"
                " LATERAL (SELECT * FROM entity_activation_resolved_in(s.id))",
                "SELECT count(*) FROM scenario s, LATERAL (SELECT * FROM requires_edge_in(s.id))",
                "SELECT count(*) FROM scenario s,"
                " LATERAL (SELECT * FROM excludes_violation_in(s.id))"):
        want = {"entity_inactive_in": n_all,
                "requires_edge_in": q("SELECT count(*) FROM requires_edge_in(NULL)")[0][0],
                "excludes_violation_in": q("SELECT count(*) FROM audit_excludes_violation")[0][0],
                "entity_activation_own_in": q("SELECT count(*) FROM entity_activation_own")[0][0],
                "entity_activation_resolved_in":
                    q("SELECT count(*) FROM entity_activation_resolved")[0][0]}
        name = next(k for k in want if k in sql)
        got_n = q(sql)[0][0]
        check(f"activation macros: {name}(s.id) correlated through `scenario s`"
              " is not rebound", got_n == want[name], f"{got_n} vs {want[name]}")
    # the per-scenario fast path equals the view, per scenario and for NULL
    for sc in (sid, s2):
        d = q("SELECT count(*) FROM ((SELECT * FROM entity_activation_resolved_in(?) EXCEPT ALL"
              " SELECT * FROM entity_activation_resolved WHERE scenario_id = ?) UNION ALL"
              " (SELECT * FROM entity_activation_resolved WHERE scenario_id = ? EXCEPT ALL"
              " SELECT * FROM entity_activation_resolved_in(?)))", [sc, sc, sc, sc])[0][0]
        check(f"activation: entity_activation_resolved_in({sc}) == the view's rows", d == 0, str(d))
    # the required-value audit counts an N-D entity with an inactive element as
    # inactive (uX__uA: own row active, element uA off in S)
    rq = nextval(con, "seq_parameter_definition")
    con.execute("INSERT INTO parameter_definition (id, entity_class_id, name, required,"
                " valid_from_commit) VALUES (?, ?, 'need', TRUE, ?)", [rq, uu[0], c])
    flagged = sorted(names[e] for (e,) in q(
        "SELECT entity_id FROM audit_missing_required_value WHERE scenario_id = ?"
        " AND parameter = 'need'", [sid]))
    check("audit_missing_required_value: only the scenario's active N-D entities"
          " (an inactive element exempts uX__uA, uX__uE; uX__uM's member stays active)",
          flagged == ["uX__uC", "uX__uM"], str(flagged))
    con.execute("UPDATE parameter_definition SET valid_to_commit = ? WHERE id = ?",
                [new_commit(con, "drop need"), rq])
    # scenario_diff (per-scenario activation) == the rev-8 formula over the view
    old_diff = """
      SELECT ec.name, e.name, aa.active, ab.active
      FROM entity_activation_resolved aa
      JOIN entity_activation_resolved ab ON aa.entity_id = ab.entity_id
      JOIN entity e ON e.id = aa.entity_id AND e.valid_to_commit IS NULL
      JOIN entity_class ec ON ec.id = e.entity_class_id AND ec.valid_to_commit IS NULL
      WHERE aa.scenario_id = ? AND ab.scenario_id = ? AND aa.active <> ab.active"""
    for a_name, a_id, b_name, b_id in (("S", sid, "S2", s2), ("S2", s2, "S", sid)):
        new = sorted(q("SELECT * FROM"
                       f" scenario_diff('{a_name}', '{b_name}')"))
        ref = sorted(q(old_diff, [a_id, b_id]))
        check(f"scenario_diff({a_name}, {b_name}) == the view-based formula"
              " (entity_class, entity, active_a, active_b)",
              new == ref and len(new) > 0, f"{new} vs {ref}")
    check("scenario_diff: membership links show as activation changes (uG__* off in S)",
          ("u__member", "uG__uM_member", False, True) in
          q("SELECT * FROM scenario_diff('S', 'S2')"))
    con.close()


def horizon_and_binding_checks(workdir):
    """History-free extract support, on scratch databases of their own (so
    the main flow's single erasure marker and final sweep stay as they are):

    1. audit_history_tiling is horizon-aware PER KEY. A key whose lowest
       surviving version started at or before the newest horizon tiles from
       that version; a key created after the horizon must still start at 1,
       and a gap is still caught.
    2. Tripwire for a DuckDB binding behaviour: a table macro called through
       an ATTACHed catalog (`src.some_asof(c)`) binds its body's unqualified
       names in the CALLER's default catalog, so on two nodal-db files it
       silently reads the wrong database. Views bind to their own catalog;
       `USE src` makes macros resolve correctly. Rule: never call a nodal-db
       table macro through an attached catalog. If an engine upgrade changes
       this behaviour, these checks fail and the rule needs re-deciding.
    """
    db = workdir / "smoke_horizon.duckdb"
    schema_build.build(str(db), force=True)
    con = duckdb.connect(str(db))

    def tiling(key=None):
        sql = "SELECT entity_id, problem FROM audit_history_tiling"
        rows = con.execute(sql).fetchall()
        return [r for r in rows if key is None or r[0] == key]

    def scalar_row(e, ver, c_from, c_to=None):
        con.execute(
            "INSERT INTO value_scalar (entity_id, parameter_definition_id, alternative_id,"
            " valid_from_commit, valid_to_commit, version, value_kind, v_float)"
            " VALUES (?, 1, 1, ?, ?, ?, 'float', 1.0)", [e, c_from, c_to, ver])

    # The state an extract leaves: keys whose older versions were dropped,
    # copied with their version counters verbatim (no renumbering).
    con.execute("BEGIN")
    c_a = new_commit(con, "source history (kept in the log)")
    c_h = new_commit(con, "the horizon commit H")
    scalar_row(101, 3, c_a)         # key 101: v1, v2 dropped; v3 current
    scalar_row(102, 7, c_h)         # key 102: v1..v6 dropped; v7 current
    scalar_row(103, 1, c_h)         # key 103: never superseded
    con.execute("COMMIT")
    hits = tiling()
    check("horizon tiling: without a horizon marker the truncated keys are"
          " flagged (the shipped rule)", {r[0] for r in hits} == {101, 102}, str(hits))

    con.execute("BEGIN")
    c_e = new_commit(con, "extract commit E")
    con.execute("INSERT INTO erasure_marker (kind, horizon_commit, at_commit,"
                " continuation_db, rows_removed) VALUES ('horizon', ?, ?, 'src-uuid', 8)",
                [c_h, c_e])
    con.execute("COMMIT")
    hits = tiling()
    check("horizon tiling: the extract state is clean with the horizon marker",
          hits == [], str(hits))

    # Legitimate edits after E: supersede an extracted key twice, and create
    # a new key with two versions.
    con.execute("BEGIN")
    c1 = new_commit(con, "edit after E")
    write_scalar(con, c1, 101, 1, 1, "float", "v_float", 2.0)
    write_scalar(con, c1, 104, 1, 1, "float", "v_float", 1.0)
    con.execute("COMMIT")
    con.execute("BEGIN")
    c2 = new_commit(con, "edit after E")
    write_scalar(con, c2, 101, 1, 1, "float", "v_float", 3.0)
    write_scalar(con, c2, 104, 1, 1, "float", "v_float", 2.0)
    con.execute("COMMIT")
    hits = tiling()
    check("horizon tiling: legitimate supersedes and a new key after E stay clean",
          hits == [], str(hits))

    # Hostile: a key created after E that is missing v1.
    con.execute("BEGIN")
    c3 = new_commit(con, "hostile")
    scalar_row(105, 2, c3)
    con.execute("COMMIT")
    hits = tiling(105)
    check("horizon tiling: a key created after E that is missing v1 fires",
          hits == [(105, "current version > 1 with no superseded rows")], str(hits))
    con.execute("DELETE FROM value_scalar WHERE entity_id = 105")

    # Hostile: a middle version of an extracted key deleted after E (v4 of
    # key 101, which now holds v3, v4 dead and v5 current).
    con.execute("DELETE FROM value_scalar WHERE entity_id = 101 AND version = 4")
    hits = tiling(101)
    check("horizon tiling: a gap after E in an extracted key fires",
          hits == [(101, "current version <> superseded max + 1")], str(hits))

    # Hostile: the extracted key's lowest surviving version deleted. Its new
    # lowest version started after the horizon, so tiling falls back to base 1.
    con.execute("DELETE FROM value_scalar WHERE entity_id = 102")
    con.execute("BEGIN")
    c4 = new_commit(con, "edit after E")
    scalar_row(102, 7, c_h, c4)
    scalar_row(102, 8, c4)
    con.execute("COMMIT")
    clean = tiling(102)
    con.execute("DELETE FROM value_scalar WHERE entity_id = 102 AND version = 7")
    hits = tiling(102)
    check("horizon tiling: deleting an extracted key's horizon-era version fires",
          clean == [] and hits == [(102, "current version > 1 with no superseded rows")],
          f"{clean} / {hits}")
    con.close()

    # ---- the attached-catalog macro binding tripwire
    a_path = workdir / "smoke_bind_a.duckdb"
    b_path = workdir / "smoke_bind_b.duckdb"
    schema_build.build(str(a_path), force=True)
    schema_build.build(str(b_path), force=True)
    a = duckdb.connect(str(a_path))
    a.execute("BEGIN")
    ca = new_commit(a, "three alternatives")
    for name in ("x", "y", "z"):
        a.execute("INSERT INTO alternative (id, name, valid_from_commit)"
                  " VALUES (nextval('seq_alternative'), ?, ?)", [name, ca])
    # rendered values on a parametric and a stored axis (the views below use
    # the axis_param_* scalar macros and the axis_position_stored_in_use table
    # macro, axis_position_cost_PLAN)
    a.execute(f"""
        INSERT INTO entity_class (name, valid_from_commit) VALUES ('k', {ca});
        INSERT INTO entity (entity_class_id, name, valid_from_commit)
          SELECT id, 'e', {ca} FROM entity_class WHERE name = 'k';
        INSERT INTO parameter_definition (entity_class_id, name, valid_from_commit)
          SELECT id, 'p', {ca} FROM entity_class WHERE name = 'k';
        INSERT INTO axis (id, kind, length, content_hash, p_start_ts, p_step_months, p_step_micros)
          VALUES (901, 'datetime', 3, 901, TIMESTAMP '2025-01-31', 1, 0);
        INSERT INTO axis (id, kind, length, content_hash) VALUES (902, 'datetime', 2, 902);
        INSERT INTO axis_datetime VALUES (902, 0, TIMESTAMP '2020-01-01'), (902, 1, TIMESTAMP '2021-06-01');
        INSERT INTO value_long (entity_id, parameter_definition_id, alternative_id, valid_from_commit,
                                version, axis1_id, axis2_id, i1_pos, i2_pos, value_kind, v_float)
          SELECT e.id, pd.id, 1, {ca}, 1, 901, 902, x, y, 'float', x * 10 + y
          FROM entity e, parameter_definition pd, range(3) t(x), range(2) u(y)
          WHERE e.name = 'e' AND pd.name = 'p';""")
    a.execute("COMMIT")
    want_rows = a.execute("SELECT idx1_ts, idx2_ts, v_float FROM value_rows ORDER BY ALL").fetchall()
    want_ap = a.execute("SELECT * FROM axis_position ORDER BY ALL").fetchall()
    a.close()
    b = duckdb.connect(str(b_path))
    b.execute(f"ATTACH '{a_path}' AS src (READ_ONLY)")
    # same-named macros in the caller's catalog that would render wrongly if
    # the attached views bound them (b is a scratch file). Not covered: TEMP
    # objects of the caller shadow every name an attached view uses (a temp
    # table `axis` too), as before this change.
    b.execute("""
        CREATE OR REPLACE MACRO main.axis_param_ts(a, b, c, d) AS TIMESTAMP '1900-01-01';
        CREATE OR REPLACE MACRO main.axis_position_stored_in_use(pd_id) AS TABLE
          SELECT * FROM axis_position_stored WHERE false;""")
    got_rows = b.execute("SELECT idx1_ts, idx2_ts, v_float FROM src.value_rows ORDER BY ALL").fetchall()
    got_ap = b.execute("SELECT * FROM src.axis_position ORDER BY ALL").fetchall()
    check("macro binding: views using scalar and table macros, read through an attached"
          " catalog from a connection with same-named macros, use their own catalog's",
          got_rows == want_rows and len(want_rows) == 6 and got_ap == want_ap
          and any(r[0].month == 2 and r[0].day == 28 for r in want_rows)
          and all(r[1] is not None for r in want_rows),
          f"{got_rows} vs {want_rows}")
    n_view = b.execute("SELECT count(*) FROM src.alternative_current").fetchone()[0]
    n_macro = b.execute(f"SELECT count(*) FROM src.alternative_asof({ca})").fetchone()[0]
    n_qual = b.execute(f"SELECT count(*) FROM src.main.alternative_asof({ca})").fetchone()[0]
    b.execute("USE src")
    n_use = b.execute(f"SELECT count(*) FROM alternative_asof({ca})").fetchone()[0]
    b.close()
    check("macro binding: a view reached through an attached catalog reads that"
          " catalog", n_view == 3, f"n={n_view}")
    check("macro binding tripwire: src.some_asof(c) silently binds to the CALLER's"
          " catalog (0 rows, no error) — never call a table macro through an"
          " attached catalog", n_macro == 0 and n_qual == 0, f"{n_macro}/{n_qual}")
    check("macro binding: under USE src the same macro reads the source",
          n_use == 3, f"n={n_use}")


def main():
    workdir = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else pathlib.Path(tempfile.mkdtemp())
    db = workdir / "smoke.duckdb"
    schema_build.build(str(db), force=True)
    con = duckdb.connect(str(db))
    ts = datetime.datetime

    # ---- storage format: build.py must create DuckDB's native 2.0 format.
    # A 1.5-format file (a stale duckdb 1.x venv, or a compatibility setting)
    # logs the whole list column to the WAL on every value_array write.
    tag = con.execute(
        "SELECT tags['storage_version'] FROM duckdb_databases()"
        " WHERE database_name = current_database()").fetchone()[0]
    check("storage format: built file is native DuckDB 2.0 (v2.0.0+)",
          tag == "v2.0.0+", str(tag))

    # key order is a size decision (see the one_current_long order check)
    order = unique_index_order(con, "one_current_def_long")
    check("index key order: one_current_def_long is (c4, c3, c2, cs, cp, c1)",
          order == "[c4, c3, c2, cs, cp, c1]", str(order))

    # ---- plain (non-unique) indexes: access paths, not integrity. DuckDB 2.0
    # scans through an index only for a lone filter on a single-key index
    # (name_index_and_unused_indexes_PLAN.md §1), so every plain index must be
    # a deliberate, guarded choice: a new one needs an edit here.
    plain = {r[0] for r in con.execute(
        "SELECT index_name FROM duckdb_indexes() WHERE NOT is_unique").fetchall()}
    check("index census: plain indexes are exactly axis_hash, ix_entity_lname,"
          " ix_run_result_alt",
          plain == {"axis_hash", "ix_entity_lname", "ix_run_result_alt"},
          str(sorted(plain)))

    # ---- one-current unique-index key ORDER: a size decision, not
    # semantics (uniqueness is order-independent). Constant-within-a-value
    # columns lead and the highest-fan-out column trails; the old order cost
    # ~5x the bytes per current row. Tripwire against an accidental revert;
    # the size itself is guarded by crates/nodal-db-core/tests/long_index_size.rs.
    order = unique_index_order(con, "one_current_long")
    check("index key order: one_current_long is (c4, c3, c2, ca, cp, ce, c1)",
          order == "[c4, c3, c2, ca, cp, ce, c1]", str(order))
    # metadata links: targets and roles are few, values and objects many, so
    # the entity / object id trails (size guarded by long_index_size.rs)
    order = unique_index_order(con, "uq_value_metadata_link")
    check("index key order: uq_value_metadata_link is (cur_tk, cur_t, cur_r, cur_a, cur_p, cur_e)",
          order == "[cur_tk, cur_t, cur_r, cur_a, cur_p, cur_e]", str(order))
    order = unique_index_order(con, "uq_object_metadata_link")
    check("index key order: uq_object_metadata_link is (cur_ot, cur_tk, cur_r, cur_t, cur_o)",
          order == "[cur_ot, cur_tk, cur_r, cur_t, cur_o]", str(order))

    # ---- ix_entity_lname is used only behind the OFFSET 0 fence. A realistic
    # fixture (2 classes, a closed-out row) so statistics cannot drop the
    # class/current filters; the unfenced form is the negative control. The
    # Rust guard (tests/entity_name_index_scan.rs) checks the production SQL.
    lpath = workdir / "smoke_lname.duckdb"
    schema_build.build(str(lpath), force=True)
    lc = duckdb.connect(str(lpath))
    lc.execute("""INSERT INTO commit ("user", message) VALUES ('smoke', 'a'), ('smoke', 'b')""")
    c_a, c_b = [r[0] for r in lc.execute(
        "SELECT id FROM commit ORDER BY id DESC LIMIT 2").fetchall()][::-1]
    lc.execute("INSERT INTO entity_class (name, valid_from_commit) VALUES ('ca', ?), ('cb', ?)",
               [c_a, c_a])
    k1, k2 = [r[0] for r in lc.execute(
        "SELECT id FROM entity_class WHERE name IN ('ca', 'cb') ORDER BY name").fetchall()]
    lc.execute("INSERT INTO entity (entity_class_id, name, valid_from_commit)"
               " SELECT CASE WHEN i % 2 = 0 THEN ? ELSE ? END, 'E' || i, ? FROM range(200) t(i)",
               [k1, k2, c_a])
    lc.execute("UPDATE entity SET valid_to_commit = ? WHERE name = 'E10'", [c_b])
    fenced = ("SELECT id FROM (SELECT id, entity_class_id, valid_to_commit FROM entity"
              " WHERE lower(name) = lower(?) OFFSET 0)"
              " WHERE entity_class_id = ? AND valid_to_commit IS NULL")
    unfenced = ("SELECT id FROM entity WHERE lower(name) = lower(?)"
                " AND entity_class_id = ? AND valid_to_commit IS NULL")
    f_scans = table_scan_types(json.loads(lc.execute(
        f"EXPLAIN (ANALYZE, FORMAT json) {fenced}", ["e42", k1]).fetchall()[0][1]), "entity")
    u_scans = table_scan_types(json.loads(lc.execute(
        f"EXPLAIN (ANALYZE, FORMAT json) {unfenced}", ["e42", k1]).fetchall()[0][1]), "entity")
    lc.close()
    check("ix_entity_lname: fenced name lookup is an Index Scan, unfenced is not"
          " (2 classes, closed-out row)",
          f_scans == ["Index Scan"] and bool(u_scans) and "Index Scan" not in u_scans,
          f"fenced={f_scans} unfenced={u_scans}")

    # ---- DB-identity UUID (schema_interop.md §9): minted once at init by
    # 900_bootstrap.sql. Captured BEFORE any writes; asserted well-formed here,
    # distinct per init, and (at suite end) unchanged across the whole flow.
    ident_sql = ("SELECT value FROM database_property WHERE lower(key) = 'db_identity'"
                 " AND valid_to_commit IS NULL")
    dbid = con.execute(ident_sql).fetchone()[0]
    check("db_identity: minted at init with RFC-4122 shape",
          bool(re.fullmatch(
              r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}",
              dbid or "")), str(dbid))
    twin_path = workdir / "smoke_identity_twin.duckdb"
    schema_build.build(str(twin_path), force=True)
    twin = duckdb.connect(str(twin_path))
    twin_id = twin.execute(ident_sql).fetchone()[0]
    twin.close()
    check("db_identity: a second init mints a different identity",
          twin_id is not None and twin_id != dbid, f"{dbid} vs {twin_id}")

    # ---- demo model, one commit (VMP Part 5: one transaction incl. commit row)
    con.execute("BEGIN")
    c2 = new_commit(con, "demo model")

    def insert(table, cols, vals):
        q = ", ".join("?" * len(vals))
        con.execute(f"INSERT INTO {table} ({cols}) VALUES ({q})", vals)
        return vals[0]

    def new_class(name, **kw):
        cid = nextval(con, "seq_entity_class")
        insert("entity_class",
               "id, name, required, valid_from_commit",
               [cid, name, kw.get("required", False), c2])
        return cid

    node = new_class("node")
    unit = new_class("unit")
    commodity = new_class("commodity")
    node_group = new_class("node_group")
    link = new_class("link")

    # class-set {node, unit}, and a 2-D class with a class-set-typed dimension
    nou = nextval(con, "seq_class_set")
    insert("class_set", "id, name, valid_from_commit", [nou, "node_or_unit", c2])
    insert("class_set_member", "class_set_id, member_class_id, valid_from_commit", [nou, node, c2])
    insert("class_set_member", "class_set_id, member_class_id, valid_from_commit", [nou, unit, c2])
    insert("entity_class_dimension",
           "entity_class_id, position, dimension_class_id, valid_from_commit", [link, 1, node, c2])
    con.execute("INSERT INTO entity_class_dimension (entity_class_id, position,"
                " dimension_class_set_id, valid_from_commit) VALUES (?, ?, ?, ?)",
                [link, 2, nou, c2])

    def new_entity(cls, name):
        eid = nextval(con, "seq_entity")
        insert("entity", "id, entity_class_id, name, valid_from_commit", [eid, cls, name, c2])
        return eid

    node_a = new_entity(node, "node_a")
    node_b = new_entity(node, "node_b")
    node_c = new_entity(node, "node_c")
    unit_1 = new_entity(unit, "unit_1")
    coal = new_entity(commodity, "coal")
    gas = new_entity(commodity, "gas")
    west = new_entity(node_group, "west")
    link_1 = new_entity(link, "link_1")
    insert("entity_element", "entity_id, position, element_entity_id, valid_from_commit",
           [link_1, 1, node_a, c2])
    insert("entity_element", "entity_id, position, element_entity_id, valid_from_commit",
           [link_1, 2, unit_1, c2])  # set-typed dimension holds a unit

    # units registry + one per-entity override (Decision 9)
    mw = nextval(con, "seq_units_of_measure")
    insert("units_of_measure", "id, name, valid_from_commit", [mw, "MW", c2])
    tonne = nextval(con, "seq_units_of_measure")
    insert("units_of_measure", "id, name, valid_from_commit", [tonne, "tonne", c2])

    def new_pd(cls, name, unit_id=None, required=False):
        pid = nextval(con, "seq_parameter_definition")
        insert("parameter_definition",
               "id, entity_class_id, name, unit_id, required, valid_from_commit",
               [pid, cls, name, unit_id, required, c2])
        return pid

    demand = new_pd(node, "demand", unit_id=mw, required=True)
    inflow = new_pd(node, "inflow_forecast")
    ladder = new_pd(commodity, "price_ladder")
    insert("entity_parameter_unit",
           "entity_id, parameter_definition_id, unit_id, valid_from_commit",
           [node_b, demand, tonne, c2])

    def new_type(pd, kind, rank, dims=(), expected=None):
        tid = nextval(con, "seq_parameter_type")
        insert("parameter_type",
               "id, parameter_definition_id, value_kind, rank, expected_tier, valid_from_commit",
               [tid, pd, kind, rank, expected, c2])
        for pos, (dname, dkind) in enumerate(dims, start=1):
            insert("parameter_type_dimension",
                   "parameter_type_id, position, dimension_name, kind, valid_from_commit",
                   [tid, pos, dname, dkind, c2])
        return tid

    new_type(demand, "float", 0)
    new_type(inflow, "indexed", 3,
             [("forecast", "label"), ("forecast_time", "datetime"),
              ("realization_time", "datetime")], expected="array")
    new_type(ladder, "indexed", 3,
             [("field", "label"), ("period", "period"), ("tier", "integer")], expected="array")

    # D3: a fresh DB no longer bootstraps a `Base` alternative — the smoke
    # seeds it itself (mirroring the `high` insert below), same as any client.
    base = nextval(con, "seq_alternative")
    insert("alternative", "id, name, valid_from_commit", [base, "Base", c2])
    high = nextval(con, "seq_alternative")
    insert("alternative", "id, name, valid_from_commit", [high, "high", c2])
    s0 = nextval(con, "seq_scenario")
    insert("scenario", "id, name, valid_from_commit", [s0, "s0", c2])
    s1 = nextval(con, "seq_scenario")
    insert("scenario", "id, name, valid_from_commit", [s1, "s1", c2])
    for sc, alt, rank in [(s0, base, 1), (s1, base, 1), (s1, high, 2)]:
        insert("scenario_alternative", "scenario_id, alternative_id, rank, valid_from_commit",
               [sc, alt, rank, c2])

    # membership links (N-D entities over the group west) with an
    # alternative-scoped exclusion (the link's own row) + deactivation of
    # west; node_a requires west (opt-in "group off => member off")
    con.execute("UPDATE entity_class SET role = 'group' WHERE id = ?", [node_group])
    roles = con.execute("SELECT role, count(*) FROM entity_class_current"
                        " GROUP BY role ORDER BY role").fetchall()
    check("class roles: the column defaults to 'plain'; node_group is the group class",
          dict(roles).get("group") == 1 and dict(roles).get("plain", 0) > 0, str(roles))

    def new_link(cls, name, a, b):
        eid = new_entity(cls, name)
        for pos, el in ((1, a), (2, b)):
            insert("entity_element", "entity_id, position, element_entity_id, valid_from_commit",
                   [eid, pos, el, c2])
        return eid

    west_member = new_class("node_group__node")
    node_req_group = new_class("node_requires_node_group")
    for cls_, d1, d2 in ((west_member, node_group, node), (node_req_group, node, node_group)):
        for pos, d in ((1, d1), (2, d2)):
            insert("entity_class_dimension",
                   "entity_class_id, position, dimension_class_id, valid_from_commit",
                   [cls_, pos, d, c2])
    con.execute("UPDATE entity_class SET role = 'requires' WHERE id = ?", [node_req_group])
    con.execute("UPDATE entity_class SET role = 'membership' WHERE id = ?", [west_member])
    west_a = new_link(west_member, "west__node_a", west, node_a)
    west_b = new_link(west_member, "west__node_b", west, node_b)
    new_link(node_req_group, "node_a__west", node_a, west)
    insert("entity_alternative", "entity_id, alternative_id, active, valid_from_commit",
           [west_b, high, False, c2])
    insert("entity_alternative", "entity_id, alternative_id, active, valid_from_commit",
           [west, high, False, c2])


    # scalars
    write_scalar(con, c2, node_a, demand, base, "float", "v_float", 10.0)
    write_scalar(con, c2, node_a, demand, high, "float", "v_float", 20.0)
    write_scalar(con, c2, node_b, demand, base, "float", "v_float", 5.0)

    # worked example 1 (VMP Part 2): named-forecast stochastics, rank 3,
    # two entities sharing one grid (axis dedup)
    ax_f = axis_label(con, ["f_central", "f_wet", "f_dry"])
    ax_ft = axis_datetime_parametric(con, ts(2030, 1, 1), 6 * H, 4)
    ax_rt = axis_datetime_parametric(con, ts(2030, 1, 1), H, 48)
    inflow_vals = [f * 10000 + t * 100 + r
                   for f in range(3) for t in range(4) for r in range(48)]
    write_array(con, c2, node_a, inflow, base, [ax_f, ax_ft, ax_rt],
                [float(v) for v in inflow_vals])
    ax_ft2 = axis_datetime_parametric(con, ts(2030, 1, 1), 6 * H, 4)  # dedup hit
    write_array(con, c2, node_b, inflow, base, [ax_f, ax_ft2, ax_rt],
                [float(v + 1) for v in inflow_vals])

    # worked example 2 (VMP Part 2): commodity price ladder, rank 3.
    # coal is a full rectangle -> Tier A; gas is ragged -> Tier L (the tier
    # function is content-determined, VMP Part 3).
    ax_field = axis_label(con, ["price", "max_volume"])
    ax_p = axis_period(con, [(ts(2030, 1, 1), ts(2035, 1, 1), 5.0),
                             (ts(2035, 1, 1), ts(2040, 1, 1), 5.0)])
    ax_tier = axis_integer_parametric(con, 1, 1, 5)
    coal_vals = [float((f + 1) * 100 + (p + 1) * 10 + (t + 1))
                 for f in range(2) for p in range(2) for t in range(5)]
    write_array(con, c2, coal, ladder, base, [ax_field, ax_p, ax_tier], coal_vals)
    p_starts = [ts(2030, 1, 1), ts(2035, 1, 1)]
    for f in range(2):
        for p, ntiers in [(0, 5), (1, 3)]:  # p2035 has only 3 tiers -> ragged
            for t in range(ntiers):
                write_long_cell(con, c2, gas, ladder, base,
                                [ax_field, ax_p, ax_tier], [f, p, t], "float", "v_float",
                                float((f + 1) * 1000 + (p + 1) * 10 + (t + 1)),
                                accels={"i2_dt": p_starts[p], "i3_num": 1 + t})

    # authored display mode (Decision 12): greys one class under 'creator'
    creator = nextval(con, "seq_display_mode")
    insert("display_mode", "id, name, valid_from_commit", [creator, "creator", c2])
    insert("entity_class_display_mode",
           "display_mode_id, entity_class_id, display_status, display_order,"
           " font_color, background_color, outline_color, shape, size, badge, valid_from_commit",
           [creator, unit, "greyed_out", 7, "FF0000", "00FF00", "#0000ff", "hidden", "large", "off",
            c2])

    # --- fitness round 2 additions -------------------------------------------
    # semantic seams (T1.2): a QUDT quantity-kind on MW, a codelist member IRI
    con.execute("UPDATE units_of_measure SET quantity_kind_link = ? WHERE id = ?",
                ["http://qudt.org/vocab/quantitykind/Power", mw])
    carrier = nextval(con, "seq_parameter_value_list")
    insert("parameter_value_list", "id, name, valid_from_commit", [carrier, "carrier", c2])
    elec = nextval(con, "seq_list_value")
    con.execute("INSERT INTO list_value (id, parameter_value_list_id, ordinal, value_kind,"
                " v_str, semantic_link, valid_from_commit) VALUES (?, ?, 1, 'string', ?, ?, ?)",
                [elec, carrier, "electricity",
                 "http://openenergy-platform.org/ontology/oeo/OEO_00000139", c2])

    # provenance (Decision 13): a tool entity produced an output alternative
    tool_cls = new_class("tool")
    ce_tool = new_entity(tool_cls, "capacity_expansion")
    ce_out = nextval(con, "seq_alternative")
    insert("alternative", "id, name, valid_from_commit", [ce_out, "ce_out", c2])
    run_id = nextval(con, "seq_run")
    insert("run", "id, tool_entity_id, result_alternative_id, input_commit_id,"
           " produced_at_commit_id, solver, status",
           [run_id, ce_tool, ce_out, c2, c2, "highs", "optimal"])

    # requires links (link_roles_PLAN; multifidelity §7.2 option c): a
    # component requires its plant; deactivating the plant must propagate to
    # the component.
    plant_cls = new_class("power_plant")
    comp_cls = new_class("component")
    plant_1 = new_entity(plant_cls, "plant_1")
    gen_1 = new_entity(comp_cls, "gen_1")
    requires_cls = new_class("component_requires_plant")
    con.execute("INSERT INTO entity_class_dimension (entity_class_id, position,"
                " dimension_class_id, valid_from_commit) VALUES (?, 1, ?, ?), (?, 2, ?, ?)",
                [requires_cls, comp_cls, c2, requires_cls, plant_cls, c2])
    # a link class is one whose role says so (never a name rule)
    con.execute("UPDATE entity_class SET role = 'requires' WHERE id = ?", [requires_cls])
    # a class merely NAMED like a role is not one
    decoy_cls = new_class("requires_decoy")
    con.execute("INSERT INTO entity_class_dimension (entity_class_id, position,"
                " dimension_class_id, valid_from_commit) VALUES (?, 1, ?, ?), (?, 2, ?, ?)",
                [decoy_cls, plant_cls, c2, decoy_cls, comp_cls, c2])
    gen_2 = new_entity(comp_cls, "gen_2")
    d_link = new_entity(decoy_cls, "plant_1__gen_2")
    insert("entity_element", "entity_id, position, element_entity_id, valid_from_commit",
           [d_link, 1, plant_1, c2])
    insert("entity_element", "entity_id, position, element_entity_id, valid_from_commit",
           [d_link, 2, gen_2, c2])
    r_link = new_entity(requires_cls, "gen_1__plant_1")
    insert("entity_element", "entity_id, position, element_entity_id, valid_from_commit",
           [r_link, 1, gen_1, c2])
    insert("entity_element", "entity_id, position, element_entity_id, valid_from_commit",
           [r_link, 2, plant_1, c2])
    insert("entity_alternative", "entity_id, alternative_id, active, valid_from_commit",
           [plant_1, high, False, c2])  # plant off in `high` (=> s1)

    # semantic_annotation (T1.4): crosswalk objects to external ontology terms
    for otype, oid, rel, iri, vocab in [
        ("entity_class", node, "closeMatch", "cim:ConnectivityNode", "CIM16"),
        ("unit", mw, "qudt:hasQuantityKind", "http://qudt.org/vocab/quantitykind/Power", "QUDT"),
        ("list_value", elec, "exactMatch",
         "http://openenergy-platform.org/ontology/oeo/OEO_00000139", "OEO")]:
        sa = nextval(con, "seq_semantic_annotation")
        con.execute("INSERT INTO semantic_annotation (id, object_type, object_id, relation,"
                    " term_iri, vocabulary, valid_from_commit) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    [sa, otype, oid, rel, iri, vocab, c2])
    con.execute("COMMIT")

    # ---- checks -----------------------------------------------------------
    one = lambda q, *a: con.execute(q, list(a)).fetchone()
    allrows = lambda q, *a: con.execute(q, list(a)).fetchall()

    # one-current unique index rejects a second current row
    try:
        con.execute("BEGIN")
        con.execute(
            "INSERT INTO value_scalar (entity_id, parameter_definition_id, alternative_id,"
            " valid_from_commit, version, value_kind, v_float) VALUES (?, ?, ?, ?, 9, 'float', 1.0)",
            [node_a, demand, base, c2])
        con.execute("ROLLBACK")
        check("one-current index rejects duplicate current row", False)
    except duckdb.ConstraintException:
        con.execute("ROLLBACK")
        check("one-current index rejects duplicate current row", True)
    # key order is a size decision (see the one_current_long order check)
    order = unique_index_order(con, "one_current_scalar")
    check("index key order: one_current_scalar is (ca, cp, ce)",
          order == "[ca, cp, ce]", str(order))

    # one_current_long enforces the same tuple set in any column order: a
    # second current cell with the same (e, p, a, i1..i4) is rejected; a cell
    # differing only in i3_pos, and a closed row beside the current one, are
    # accepted. Uses gas's ragged ladder cell (f=0, p=0, t=0), current at c2.
    long_cell = ("INSERT INTO value_long (entity_id, parameter_definition_id, alternative_id,"
                 " valid_from_commit, valid_to_commit, version, axis1_id, axis2_id, axis3_id,"
                 " i1_pos, i2_pos, i3_pos, value_kind, v_float)"
                 " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, ?, 'float', 1.0)")
    long_axes = [ax_field, ax_p, ax_tier]
    try:
        con.execute("BEGIN")
        con.execute(long_cell, [gas, ladder, base, c2, None, 9, *long_axes, 0])
        con.execute("ROLLBACK")
        check("one_current_long rejects a duplicate current cell", False)
    except duckdb.ConstraintException as e:
        con.execute("ROLLBACK")
        # a uniqueness violation, not a CHECK / FK / NOT NULL one. DuckDB
        # words it two ways ('Duplicate key "…" violates unique constraint'
        # against committed rows, 'PRIMARY KEY or UNIQUE constraint
        # violation: duplicate key "…"' against the same transaction's own
        # rows; 2.0.0), so match either.
        check("one_current_long rejects a duplicate current cell",
              re.search(r"duplicate key|unique constraint", str(e), re.I) is not None,
              str(e))
    try:
        con.execute("BEGIN")
        # i3_pos 7: no current gas cell (f=0, p=0) has it
        con.execute(long_cell, [gas, ladder, base, c2, None, 1, *long_axes, 7])
        # a closed version of the current cell (f=0, p=0, t=0), closed by a
        # commit minted inside this rolled-back transaction
        c_close = new_commit(con, "smoke: closed long row")
        con.execute(long_cell, [gas, ladder, base, c2, c_close, 9, *long_axes, 0])
        ok = True
    except duckdb.ConstraintException as e:
        ok = False
        detail = str(e)
    con.execute("ROLLBACK")
    check("one_current_long accepts a cell differing only in i3_pos and a closed"
          " row beside the current one", ok, "" if ok else detail)

    check("axis dedup: shared grid resolves to one axis object", ax_ft == ax_ft2,
          f"{ax_ft} vs {ax_ft2}")
    n_axes = one("SELECT count(*) FROM axis")[0]
    check("no duplicate axes minted (6 distinct axes)", n_axes == 6, f"n={n_axes}")

    tiers = dict(allrows("SELECT entity_id, tier FROM value_keys WHERE parameter_definition_id = ?",
                         ladder))
    check("tier function: rectangular ladder (coal) -> array tier", tiers.get(coal) == "array")
    check("tier function: ragged ladder (gas) -> long tier", tiers.get(gas) == "long")

    rows = allrows("SELECT entity, tier, v_float FROM read_parameter('commodity', 'price_ladder')")
    check("canonical read unifies tiers (straddling fix): 20 + 16 rows",
          len(rows) == 36 and {r[1] for r in rows} == {"array", "long"}, f"n={len(rows)}")
    cell = one("SELECT v_float FROM read_parameter('commodity', 'price_ladder')"
               " WHERE entity = 'coal' AND idx1_text = 'price'"
               " AND idx2_ts = TIMESTAMP '2030-01-01' AND idx3_num = 3")
    check("array cell decode (row-major, axis-rendered): coal/price/p2030/tier3 = 113",
          cell is not None and cell[0] == 113.0, str(cell))
    cell = one("SELECT v_float FROM read_parameter('node', 'inflow_forecast')"
               " WHERE entity = 'node_a' AND idx1_text = 'f_wet'"
               " AND idx2_ts = TIMESTAMP '2030-01-01 12:00' AND idx3_ts = TIMESTAMP '2030-01-01 05:00'")
    check("rank-3 stochastics cell: node_a/f_wet/12:00/05:00 = 10205",
          cell is not None and cell[0] == 10205.0, str(cell))
    n = one("SELECT count(*) FROM read_parameter('node', 'inflow_forecast')")[0]
    check("rank-3 stochastics: 2 entities x 576 cells", n == 1152, f"n={n}")

    # node_a is inactive in s1 (it requires `west`, off in `high`, propagated):
    # resolved_value_rows leaves its values out unless include_inactive.
    r = {(e, s): v for e, s, v in allrows(
        "SELECT entity, alternative, v_float FROM resolved_value_rows('s1',"
        " include_inactive := TRUE) WHERE parameter = 'demand'")}
    check("scenario resolution s1: high (rank 2) wins for node_a",
          r.get(("node_a", "high")) == 20.0 and ("node_a", "Base") not in r, str(r))
    r_def = {(e, s): v for e, s, v in allrows(
        "SELECT entity, alternative, v_float FROM resolved_value_rows('s1')"
        " WHERE parameter = 'demand'")}
    check("scenario resolution s1: inactive node_a's demand is left out by default",
          r_def == {("node_b", "Base"): 5.0}, str(r_def))
    check("scenario resolution s1: Base survives where high is silent (node_b)",
          r.get(("node_b", "Base")) == 5.0, str(r))
    r0 = one("SELECT v_float FROM resolved_value_rows('s0')"
             " WHERE parameter = 'demand' AND entity = 'node_a'")
    check("scenario resolution s0: Base only", r0[0] == 10.0, str(r0))
    conf = allrows("SELECT entity_id, n_candidates FROM scenario_value_conflict WHERE scenario_id = ?", s1)
    check("pre-collapse conflict view exposes node_a demand under 2 alternatives",
          len(conf) == 2 and all(c[1] == 2 and c[0] == node_a for c in conf), str(conf))

    act = {e: (a, src) for e, a, src in allrows(
        "SELECT entity_id, active, active_source FROM entity_activation_resolved"
        " WHERE scenario_id = ?", s1)}
    check("activation: own row deactivates west in s1", act[west] == (False, "own"))
    check("activation: membership link over the off west is inactive by 'element';"
          " the excluded one by its own row (own is reported first)",
          act[west_a] == (False, "element") and act[west_b] == (False, "own"), str(act))
    check("activation: requires propagates west's deactivation to node_a",
          act[node_a] == (False, "propagated"))
    check("activation: no propagation from a group to its members (node_b stays on"
          " class default)", act[node_b] == (True, "default"))
    act0 = {e: a for e, a in allrows(
        "SELECT entity_id, active FROM entity_activation_resolved WHERE scenario_id = ?", s0)}
    check("activation: everything active in s0", all(act0.values()))

    sc = allrows("SELECT entity, entity_class, active, active_source FROM scenario_contents('s1',"
                 " include_inactive := TRUE) WHERE entity IN ('node_a', 'west__node_a')"
                 " ORDER BY entity")
    check("scenario_contents(include_inactive): node_a and its membership link, inactive",
          sc == [("node_a", "node", False, "propagated"),
                 ("west__node_a", "node_group__node", False, "element")], str(sc))
    sc = allrows("SELECT entity FROM scenario_contents('s1') WHERE entity = 'node_a'")
    check("scenario_contents: inactive node_a is left out by default", sc == [], str(sc))
    diff = {(k, e): (aa, ab) for k, e, aa, ab in allrows(
        "SELECT * FROM scenario_diff('s1', 's0')")}
    check("scenario_diff: activation deltas keyed by (entity_class, entity)"
          " (west, node_a, both membership links)",
          all(diff.get(k) == (False, True) for k in (
              ("node_group", "west"), ("node", "node_a"),
              ("node_group__node", "west__node_a"), ("node_group__node", "west__node_b")))
          and ("node", "node_b") not in diff, str(diff))
    gm = allrows("SELECT g.name, l.name, gm.member_ids, gm.member_names FROM group_member gm"
                 " JOIN entity g ON g.id = gm.group_entity_id AND g.valid_to_commit IS NULL"
                 " JOIN entity l ON l.id = gm.link_id AND l.valid_to_commit IS NULL"
                 " WHERE gm.class_id = ? ORDER BY l.name", west_member)
    check("group_member: one row per membership link, the group and the member tuple"
          " (no activation: the excluded west__node_b is listed)",
          gm == [("west", "west__node_a", [node_a], ["node_a"]),
                 ("west", "west__node_b", [node_b], ["node_b"])], str(gm))
    check("group_member: requires links are no membership",
          one("SELECT count(*) FROM group_member WHERE class_id = ?", node_req_group) == (0,))

    # ---- relevance rules (relevance_rule): node_group__node (2) within
    # node_requires_node_group (1), i.e. a member must require something.
    # node_a has the requires link node_a__west, node_b none.
    order = unique_index_order(con, "one_current_relevance_rule")
    check("index key order: one_current_relevance_rule is (cur_k, cur_p, cur_t, cur_q)",
          order == "[cur_k, cur_p, cur_t, cur_q]", str(order))
    insert("relevance_rule",
           "entity_class_id, positions, target_class_id, target_positions, valid_from_commit",
           [west_member, "2", node_req_group, "1", c2])
    try:
        con.execute("INSERT INTO relevance_rule (entity_class_id, positions, target_class_id,"
                    " target_positions, valid_from_commit) VALUES (?, '2', ?, '1', ?)",
                    [west_member, node_req_group, c2])
        dup_refused = False
    except duckdb.ConstraintException:
        dup_refused = True
    check("relevance_rule: one current row per (class, positions, target, target positions)",
          dup_refused)
    cr = allrows("SELECT class, positions, target_class, target_positions FROM class_relevance")
    check("class_relevance: one row per current source, positions as lists",
          cr == [("node_group__node", [2], "node_requires_node_group", [1])], str(cr))
    rv = allrows("SELECT a.entity_id, a.positions, a.element_ids"
                 " FROM audit_relevance_violation a ORDER BY 1")
    check("audit_relevance_violation: the member without support (west__node_b: node_b"
          " requires nothing), not the supported one",
          rv == [(west_b, [2], [node_b])], str(rv))
    check("relevance_rule_current mirrors the current row",
          one("SELECT count(*) FROM relevance_rule_current") == (1,))
    # Off again: the audit sweeps below expect a clean file.
    con.execute("DELETE FROM relevance_rule")

    # ---- graph layout (entity_layout) and entity_details --------------------
    order = unique_index_order(con, "one_current_entity_layout")
    check("index key order: one_current_entity_layout is (cur_e)", order == "[cur_e]", str(order))
    insert("entity_layout", "entity_id, graph_x, graph_y, valid_from_commit", [node_a, 1.5, -2.0, c2])
    try:
        con.execute("INSERT INTO entity_layout (entity_id, graph_x, graph_y, valid_from_commit)"
                    " VALUES (?, 0, 0, ?)", [node_a, c2])
        dup_refused = False
    except duckdb.ConstraintException:
        dup_refused = True
    check("entity_layout: one current row per entity", dup_refused)
    try:
        con.execute("INSERT INTO entity_layout (entity_id, graph_x, graph_y, valid_from_commit)"
                    " VALUES (?, NULL, 0, ?)", [node_b, c2])
        null_refused = False
    except duckdb.ConstraintException:
        null_refused = True
    check("entity_layout: a position has both coordinates (NOT NULL)", null_refused)
    det = allrows("SELECT class, entity, lat, lon, alt, shape, graph_x, graph_y"
                  " FROM entity_details WHERE entity IN ('node_a', 'node_b') ORDER BY entity")
    check("entity_details: one row per current entity, layout joined, missing data NULL",
          det == [("node", "node_a", None, None, None, None, 1.5, -2.0),
                  ("node", "node_b", None, None, None, None, None, None)], str(det))
    n_det = one("SELECT count(*) FROM entity_details")[0]
    n_ent = one("SELECT count(*) FROM entity WHERE valid_to_commit IS NULL")[0]
    check("entity_details: every current entity exactly once", n_det == n_ent,
          f"{n_det} vs {n_ent}")
    check("entity_layout_current mirrors the current row",
          one("SELECT graph_x, graph_y FROM entity_layout_current WHERE entity_id = ?",
              node_a) == (1.5, -2.0))
    insert("entity_layout", "entity_id, graph_x, graph_y, valid_from_commit", [99999, 0.0, 0.0, c2])
    check("entity_layout pointing at a missing entity fires audit_dangling_ref",
          one("SELECT count(*) FROM audit_dangling_ref WHERE src_table = 'entity_layout'"
              " AND ref_table = 'entity' AND ref_id = 99999") == (1,))
    con.execute("DELETE FROM entity_layout")

    # ---- arc direction (direction_rule) ------------------------------------
    order = unique_index_order(con, "one_current_direction_rule")
    check("index key order: one_current_direction_rule is (cur_c, cur_k, cur_v)",
          order == "[cur_c, cur_k, cur_v]", str(order))
    insert("direction_rule", "entity_class_id, value_kind, value_text, direction,"
           " parameter_definition_id, valid_from_commit", [west_member, "default", "", "both", None, c2])
    insert("direction_rule", "entity_class_id, value_kind, value_text, direction,"
           " parameter_definition_id, valid_from_commit", [west_member, "string", "one_way", "forward", None, c2])
    try:
        con.execute("INSERT INTO direction_rule (entity_class_id, value_kind, value_text, direction,"
                    " valid_from_commit) VALUES (?, 'default', '', 'none', ?)", [west_member, c2])
        dup_refused = False
    except duckdb.ConstraintException:
        dup_refused = True
    check("direction_rule: one current row per (class, kind, value)", dup_refused)
    for col, bad in [("value_kind", "float"), ("direction", "sideways")]:
        vals = {"value_kind": "int", "direction": "none"}
        vals[col] = bad
        try:
            con.execute("INSERT INTO direction_rule (entity_class_id, value_kind, value_text,"
                        " direction, valid_from_commit) VALUES (?, ?, '7', ?, ?)",
                        [west_member, vals["value_kind"], vals["direction"], c2])
            refused = False
        except duckdb.ConstraintException:
            refused = True
        check(f"direction_rule: CHECK refuses {col} {bad!r}", refused)
    try:
        con.execute("INSERT INTO direction_rule (entity_class_id, value_kind, value_text,"
                    " direction, parameter_dimension, valid_from_commit)"
                    " VALUES (?, 'int', '8', 'none', 0, ?)", [west_member, c2])
        refused = False
    except duckdb.ConstraintException:
        refused = True
    check("direction_rule: CHECK refuses parameter_dimension 0 (dimensions count from 1)", refused)
    check("direction_rule_current mirrors the current rows",
          one("SELECT count(*) FROM direction_rule_current") == (2,))
    cd = allrows("SELECT class_id, class, parameter, value_kind, value_text, direction,"
                 " parameter_dimension FROM class_direction ORDER BY value_kind")
    check("class_direction: one row per current rule row, class named, fixed rule's"
          " parameter and dimension NULL",
          cd == [(west_member, "node_group__node", None, "default", "", "both", None),
                 (west_member, "node_group__node", None, "string", "one_way", "forward", None)],
          str(cd))
    insert("direction_rule", "entity_class_id, value_kind, value_text, direction,"
           " parameter_definition_id, valid_from_commit", [99999, "default", "", "both", 99998, c2])
    dr = allrows("SELECT ref_table, ref_id FROM audit_dangling_ref"
                 " WHERE src_table = 'direction_rule' ORDER BY 1")
    check("direction_rule pointing at a missing class and parameter fires audit_dangling_ref",
          dr == [("entity_class", 99999), ("parameter_definition", 99998)], str(dr))
    con.execute("DELETE FROM direction_rule")

    # ---- update commit: history on both mechanisms ------------------------
    con.execute("BEGIN")
    c3 = new_commit(con, "revise demand and coal ladder")
    write_scalar(con, c3, node_a, demand, base, "float", "v_float", 12.0)
    write_array(con, c3, coal, ladder, base, [ax_field, ax_p, ax_tier],
                [v * 1.1 for v in coal_vals])
    con.execute("COMMIT")

    dead = one("SELECT version, valid_to_commit, v_float FROM value_scalar"
               " WHERE entity_id = ? AND alternative_id = ? AND parameter_definition_id = ?"
               " AND valid_to_commit IS NOT NULL", node_a, base, demand)
    cur = one("SELECT version, v_float FROM value_scalar WHERE entity_id = ? AND"
              " alternative_id = ? AND parameter_definition_id = ? AND valid_to_commit IS NULL",
              node_a, base, demand)
    check("from/to close-out: superseded scalar row stamped (v1, closed at c3)",
          dead == (1, c3, 10.0) and cur == (2, 12.0), f"{dead} / {cur}")
    hist = one("SELECT version, valid_to_commit, values[1] FROM value_array_hist"
               " WHERE entity_id = ?", coal)
    cur = one("SELECT version, values[1] FROM value_array WHERE entity_id = ?", coal)
    check("array _hist pre-image: v1 payload kept, current v2 replaced",
          hist == (1, c3, 111.0) and cur[0] == 2 and abs(cur[1] - 122.1) < 1e-9,
          f"{hist} / {cur}")

    asof = one("SELECT v_float FROM value_scalar_asof(?) WHERE entity_id = ?"
               " AND parameter_definition_id = ? AND alternative_id = ?", c2, node_a, demand, base)
    check("as-of-commit read: scalar at c2 = 10.0", asof == (10.0,), str(asof))
    asof = one("SELECT values[1], version FROM value_array_asof(?) WHERE entity_id = ?", c2, coal)
    check("as-of-commit read: coal array at c2 is the pre-image", asof == (111.0, 1), str(asof))
    now = one("SELECT v_float FROM resolved_value_rows('s0') WHERE entity = 'node_a'"
              " AND parameter = 'demand'")
    check("resolution reads current state after update", now == (12.0,), str(now))

    tl = allrows("SELECT tier, version, valid_to_commit FROM value_timeline"
                 " WHERE entity_id = ? ORDER BY version", coal)
    check("value_timeline: one logical timeline across current + hist",
          tl == [("array", 1, c3), ("array", 2, None)], str(tl))
    # The long leg is value-level change spans (a cell diff at c3 closes and
    # re-opens one gas cell; the others stay open from c2): two spans, one
    # coherent current value.
    tl = allrows("SELECT version, valid_from_commit, valid_to_commit FROM value_timeline"
                 " WHERE tier = 'long' AND entity_id = ?", gas)
    check("value_timeline: a whole long value written once is one span",
          tl == [(1, c2, None)], str(tl))
    con.execute("BEGIN")
    con.execute("UPDATE value_long SET valid_to_commit = ? WHERE entity_id = ?"
                " AND i1_pos = 0 AND i2_pos = 0 AND i3_pos = 0", [c3, gas])
    write_long_cell(con, c3, gas, ladder, base, [ax_field, ax_p, ax_tier], [0, 0, 0],
                    "float", "v_float", 999.0, accels={"i2_dt": p_starts[0], "i3_num": 1})
    con.execute("UPDATE value_long SET version = 2 WHERE entity_id = ? AND valid_from_commit = ?",
                [gas, c3])
    tl = allrows("SELECT version, valid_from_commit, valid_to_commit, content_retained"
                 " FROM value_timeline WHERE tier = 'long' AND entity_id = ? ORDER BY version", gas)
    n_coh = one("SELECT count(*) FROM audit_long_value_coherence")[0]
    n_til = one("SELECT count(*) FROM audit_history_tiling")[0]
    # A history horizon (an extract's marker at its commit E) clips the long
    # leg: no span starts before E, the cells valid there make one span.
    e = new_commit(con, "horizon")
    con.execute("INSERT INTO erasure_marker (kind, horizon_commit, at_commit, rows_removed)"
                " VALUES ('horizon', ?, ?, 0)", [c3, e])
    tl_h = allrows("SELECT version, valid_from_commit, valid_to_commit, content_retained"
                   " FROM value_timeline WHERE tier = 'long' AND entity_id = ? ORDER BY version",
                   gas)
    con.execute("ROLLBACK")
    check("value_timeline: a one-cell diff of a long value is one new value-level span",
          tl == [(1, c2, c3, True), (2, c3, None, True)] and n_coh == 0 and n_til == 0,
          f"{tl} coherence={n_coh} tiling={n_til}")
    check("value_timeline: a history horizon clips the long spans at its commit",
          tl_h == [(1, e, None, True)], str(tl_h))

    # ---- array_id: the physical row handle on value_array -------------------
    cons = allrows("SELECT constraint_type, constraint_column_names FROM duckdb_constraints()"
                   " WHERE table_name = 'value_array'"
                   " AND constraint_type IN ('PRIMARY KEY', 'UNIQUE')")
    check("array_id: single-column PRIMARY KEY + UNIQUE key triple on value_array",
          sorted(cons) == [("PRIMARY KEY", ["array_id"]),
                           ("UNIQUE", ["entity_id", "parameter_definition_id", "alternative_id"])],
          str(cons))
    inc = one("SELECT increment_by FROM duckdb_sequences() WHERE sequence_name = 'seq_value_array'")
    odd = one("SELECT count(*) FILTER (WHERE array_id % 2 = 0), count(*) FROM"
              " (SELECT array_id FROM value_array UNION ALL SELECT array_id FROM value_array_hist)")
    check("array_id: seq_value_array steps by 2 and every minted id is odd",
          inc == (2,) and odd[0] == 0 and odd[1] > 0, f"{inc} / {odd}")
    ids = one("SELECT (SELECT array_id FROM value_array WHERE entity_id = ?),"
              " (SELECT array_id FROM value_array_hist WHERE entity_id = ?)", coal, coal)
    check("array_id: stable across an in-place replace (hist pre-image carries the live id)",
          ids[0] is not None and ids[0] == ids[1], str(ids))
    hist_desc = [(r[0], r[1]) for r in allrows("DESCRIBE value_array_hist")]
    live_desc = [(r[0], r[1]) for r in allrows("DESCRIBE value_array")]
    hist_cols = [n for n, _ in hist_desc]
    live_cols = [n for n, _ in live_desc]
    # The live columns, then the two history columns: `content_hash`
    # (UBIGINT, the payload hash) is the last live column, so the pre-image
    # copy `SELECT *, c, TRUE` lines it up with the hist twin's.
    check("array_id: first column of value_array and value_array_hist (SELECT * parity;"
          " content_hash UBIGINT last live column)",
          hist_cols[0] == live_cols[0] == "array_id"
          and hist_desc[:len(live_desc)] == live_desc
          and live_desc[-1] == ("content_hash", "UBIGINT")
          and hist_cols[len(live_cols):] == ["valid_to_commit", "content_retained"],
          f"{live_desc} / {hist_desc}")

    # ---- audits -----------------------------------------------------------
    for view in ["audit_dangling_ref", "audit_history_tiling", "audit_array_integrity",
                 "audit_type_conformance", "audit_index_accelerator", "audit_axis_integrity",
                 "audit_array_payload_xor", "audit_cross_tier_duplicate",
                 "audit_class_set_entity_name_dup", "audit_entity_tuple_dup",
                 "audit_element_class_mismatch",
                 "audit_value_class_mismatch", "audit_value_list_membership",
                 "audit_scenario_empty", "audit_required_class_empty",
                 "audit_requires_cycle", "audit_excludes_violation", "audit_requires_violation",
                 "audit_group_cycle", "audit_relevance_violation",
                 "audit_dangling_semantic_ref",
                 "audit_array_id_coherence", "audit_long_value_coherence"]:
        n = one(f"SELECT count(*) FROM {view}")[0]
        check(f"{view} clean", n == 0, f"n={n}")

    ti = allrows("SELECT entity_id, actual_tier, expected_tier FROM audit_tier_intent")
    check("audit_tier_intent surfaces gas raggedness (long vs expected array)",
          ti == [(gas, "long", "array")], str(ti))
    missing = {(s, e) for s, e in allrows(
        "SELECT scenario, entity FROM audit_missing_required_value")}
    check("completeness: node_c missing required demand in both scenarios",
          missing == {("s0", "node_c"), ("s1", "node_c")}, str(missing))
    eff = dict(allrows(
        "SELECT e.name, u.name FROM parameter_effective_unit p"
        " JOIN entity_current e ON e.id = p.entity_id"
        " JOIN units_of_measure_current u ON u.id = p.unit_id"
        " WHERE p.parameter_definition_id = ?", demand))
    check("effective unit: override (node_b -> tonne) else default (MW)",
          eff == {"node_a": "MW", "node_b": "tonne", "node_c": "MW"}, str(eff))
    ver = one("SELECT version FROM dataset_version")[0]
    check("dataset_version cookie = last commit id", ver == c3, f"{ver} vs {c3}")

    # ---- display mode (Decision 12): round-trip, uniqueness, FK intent
    disp = {ec: tuple(rest) for ec, *rest in allrows(
        "SELECT entity_class_id, display_status, display_order, font_color, background_color,"
        " outline_color, shape, size, badge FROM entity_class_display('creator')")}
    check("display mode: greyed class returns status/order/colours/shape/size/badge under creator",
          disp.get(unit) == ("greyed_out", 7, "FF0000", "00FF00", "#0000ff", "hidden", "large",
                             "off"),
          str(disp.get(unit)))
    check("display mode: class with no ecdm row defaults to visible + own display_order",
          disp.get(node) == ("visible", None, None, None, None, None, None, None),
          str(disp.get(node)))
    cols = [r[0] for r in allrows("DESCRIBE SELECT * FROM entity_class_display('creator')")]
    check("entity_class_display: outline_color column 8, shape 9, size 10, badge 11, 1-7 unchanged",
          cols == ["display_mode", "entity_class_id", "entity_class", "display_status",
                   "display_order", "font_color", "background_color", "outline_color", "shape",
                   "size", "badge"],
          str(cols))
    con.execute("BEGIN")
    try:
        con.execute("UPDATE entity_class_display_mode SET shape = 'any word', size = 'any word'"
                    " WHERE display_mode_id = ? AND entity_class_id = ?", [creator, unit])
        shape_free, shape_err = True, ""
    except duckdb.Error as e:
        shape_free, shape_err = False, str(e)
    con.execute("ROLLBACK")
    check("entity_class_display_mode.shape and size have no CHECK (the writer checks them)",
          shape_free, shape_err)
    con.execute("BEGIN")
    try:
        con.execute("UPDATE entity_class_display_mode SET badge = 'any word'"
                    " WHERE display_mode_id = ? AND entity_class_id = ?", [creator, unit])
        badge_free, badge_err = True, ""
    except duckdb.Error as e:
        badge_free, badge_err = False, str(e)
    con.execute("ROLLBACK")
    tcols = [r[0] for r in allrows("SELECT column_name FROM duckdb_columns()"
                                   " WHERE table_name = 'entity_class_display_mode'"
                                   " ORDER BY column_index")]
    check("entity_class_display_mode.badge: nullable, after size, no CHECK (the writer checks it)",
          badge_free and tcols[tcols.index("size") + 1] == "badge",
          badge_err or str(tcols))
    try:
        con.execute("BEGIN")
        con.execute(
            "INSERT INTO entity_class_display_mode (display_mode_id, entity_class_id,"
            " display_status, valid_from_commit, version) VALUES (?, ?, 'hidden', ?, 9)",
            [creator, unit, c2])
        con.execute("ROLLBACK")
        check("one_current_ecdm rejects duplicate current (mode, class) row", False)
    except duckdb.ConstraintException:
        con.execute("ROLLBACK")
        check("one_current_ecdm rejects duplicate current (mode, class) row", True)
    con.execute("BEGIN")
    con.execute("INSERT INTO entity_class_display_mode (display_mode_id, entity_class_id,"
                " display_status, valid_from_commit) VALUES (?, 99999, 'visible', ?)", [creator, c3])
    con.execute("COMMIT")
    n = one("SELECT count(*) FROM audit_dangling_ref WHERE src_table = 'entity_class_display_mode'"
            " AND ref_table = 'entity_class' AND ref_id = 99999")[0]
    check("display mode: ecdm pointing at missing entity_class fires audit_dangling_ref",
          n == 1, f"n={n}")
    con.execute("DELETE FROM entity_class_display_mode WHERE entity_class_id = 99999")

    # ---- fitness round 2 additions: round-trip + FK-intent -----------------
    # semantic seams (T1.2)
    qk = one("SELECT quantity_kind_link FROM units_of_measure WHERE id = ?", mw)[0]
    check("semantic seam: MW unit carries a QUDT quantity-kind IRI",
          qk == "http://qudt.org/vocab/quantitykind/Power", str(qk))
    sl = one("SELECT semantic_link FROM list_value WHERE id = ?", elec)[0]
    check("semantic seam: list_value member carries a concept IRI",
          sl is not None and "OEO" in sl, str(sl))

    # provenance run (Decision 13)
    rr = one("SELECT solver, status, input_commit_id FROM run WHERE id = ?", run_id)
    check("run: provenance row round-trips (solver/status/input commit)",
          rr == ("highs", "optimal", c2), str(rr))
    bad_run = nextval(con, "seq_run")
    con.execute("INSERT INTO run (id, tool_entity_id, result_alternative_id, input_commit_id)"
                " VALUES (?, 99999, ?, ?)", [bad_run, ce_out, c2])
    n = one("SELECT count(*) FROM audit_dangling_ref WHERE src_table = 'run'"
            " AND ref_table = 'entity' AND ref_id = 99999")[0]
    check("run: tool_entity_id at a missing entity fires audit_dangling_ref", n == 1, f"n={n}")
    con.execute("DELETE FROM run WHERE id = ?", [bad_run])

    # requires propagation: plant off in `high` => s1
    ra1 = {e: (a, src) for e, a, src in allrows(
        "SELECT entity_id, active, active_source FROM entity_activation_resolved"
        " WHERE scenario_id = ?", s1)}
    check("requires: the plant deactivated by its own row in s1",
          ra1.get(plant_1) == (False, "own"), str(ra1.get(plant_1)))
    check("requires: deactivation propagates required->requiring (gen_1 inactive in s1)",
          ra1.get(gen_1) == (False, "propagated"), str(ra1.get(gen_1)))
    check("requires: a plain class named 'requires_…' does not propagate (gen_2)",
          ra1.get(gen_2) == (True, "default"), str(ra1.get(gen_2)))
    ra0 = {e: a for e, a in allrows(
        "SELECT entity_id, active FROM entity_activation_resolved WHERE scenario_id = ?", s0)}
    check("requires: gen_1 stays active where the plant is active (s0)",
          ra0.get(gen_1) is True, str(ra0.get(gen_1)))

    # semantic_annotation (T1.4)
    n = one("SELECT count(*) FROM semantic_annotation_current WHERE object_type = 'unit'"
            " AND object_id = ? AND relation = 'qudt:hasQuantityKind'", mw)[0]
    check("semantic_annotation: unit->QUDT crosswalk round-trips", n == 1, f"n={n}")
    sa_bad = nextval(con, "seq_semantic_annotation")
    con.execute("INSERT INTO semantic_annotation (id, object_type, object_id, term_iri,"
                " valid_from_commit) VALUES (?, 'entity_class', 99999, 'x:bad', ?)", [sa_bad, c2])
    n = one("SELECT count(*) FROM audit_dangling_semantic_ref WHERE object_type = 'entity_class'"
            " AND object_id = 99999")[0]
    check("semantic_annotation: annotation at a missing object fires audit_dangling_semantic_ref",
          n == 1, f"n={n}")
    con.execute("DELETE FROM semantic_annotation WHERE id = ?", [sa_bad])

    # =======================================================================
    # Hostile-data regression checks: every DDL-critique finding (F1..F10 +
    # minors) gets a check that would have caught it. Corruption is planted
    # raw (bypassing the write protocol on purpose), asserted to fire the
    # right audit/constraint, then cleaned up; the suite ends by re-asserting
    # every audit clean.
    # =======================================================================

    def expect_constraint(name, sql, params=None):
        try:
            con.execute("BEGIN")
            con.execute(sql, params or [])
            con.execute("ROLLBACK")
            check(name, False, "accepted")
        except duckdb.ConstraintException:
            con.execute("ROLLBACK")
            check(name, True)

    coal_aid = one("SELECT array_id FROM value_array WHERE entity_id = ?", coal)[0]

    # run temporal coherence: produced_at (c2) before input (c3) is rejected
    expect_constraint(
        "run: produced_at before input commit is rejected (temporal coherence)",
        "INSERT INTO run (id, tool_entity_id, result_alternative_id, input_commit_id,"
        " produced_at_commit_id) VALUES (900001, ?, ?, ?, ?)", [ce_tool, ce_out, c3, c2])

    # ---- F7: alternative id 0 is never an alternative id (CHECK id > 0)
    expect_constraint(
        "F7: alternative id=0 rejected (id > 0 guard)",
        "INSERT INTO alternative (id, name, valid_from_commit) VALUES (0, 'zero', ?)", [c3])

    # ---- F2: reversed validity spans rejected at entry, on value and narrow tables
    expect_constraint(
        "F2: reversed span rejected on value_scalar (to <= from)",
        "INSERT INTO value_scalar (entity_id, parameter_definition_id, alternative_id,"
        " valid_from_commit, valid_to_commit, version, value_kind, v_float)"
        " VALUES (?, ?, ?, ?, ?, 1, 'float', 1.0)", [node_c, demand, base, c3, c2])
    expect_constraint(
        "F2: reversed span rejected on entity (narrow table)",
        "INSERT INTO entity (id, entity_class_id, name, valid_from_commit, valid_to_commit)"
        " VALUES (nextval('seq_entity'), ?, 'revspan', ?, ?)", [node, c3, c2])
    expect_constraint(
        "F2: zero-length span rejected on value_array_hist",
        "INSERT INTO value_array_hist (array_id, entity_id, parameter_definition_id,"
        " alternative_id, valid_from_commit, version, axis1_id, values, valid_to_commit)"
        " VALUES (?, ?, ?, ?, ?, 1, ?, [1.0], ?)",
        [coal_aid, node_c, demand, base, c2, ax_f, c2])
    # array_id (surrogate key): the UNIQUE key triple rejects a second live row,
    # and `_hist` refuses a row without the live handle
    expect_constraint(
        "array_id: UNIQUE key triple rejects a duplicate live value_array row",
        "INSERT INTO value_array (entity_id, parameter_definition_id, alternative_id,"
        " valid_from_commit, version, axis1_id, values) SELECT entity_id,"
        " parameter_definition_id, alternative_id, valid_from_commit, version, axis1_id,"
        " values FROM value_array WHERE array_id = ?", [coal_aid])
    expect_constraint(
        "array_id: value_array_hist.array_id is NOT NULL",
        "INSERT INTO value_array_hist (entity_id, parameter_definition_id, alternative_id,"
        " valid_from_commit, version, axis1_id, values, valid_to_commit)"
        " VALUES (?, ?, ?, ?, 1, ?, [1.0], ?)", [node_c, demand, base, c2, ax_f, c3])
    # audit_array_id_coherence fires when one id maps to two triples
    con.execute("BEGIN")
    con.execute(
        "INSERT INTO value_array_hist (array_id, entity_id, parameter_definition_id,"
        " alternative_id, valid_from_commit, version, axis1_id, values, valid_to_commit)"
        " VALUES (?, ?, ?, ?, ?, 1, ?, [1.0], ?)",
        [coal_aid, node_c, demand, base, c2, ax_f, c3])
    bad = allrows("SELECT array_id, n_triples FROM audit_array_id_coherence")
    con.execute("ROLLBACK")
    check("array_id: audit_array_id_coherence flags an id mapped to two triples",
          bad == [(coal_aid, 2)], str(bad))
    # audit_long_value_coherence fires when one current long value's cells
    # carry two (axes, kind, binding) sets (a cell diff gone wrong)
    con.execute("BEGIN")
    con.execute("UPDATE value_long SET parameter_type_id = 424242 WHERE rowid ="
                " (SELECT min(rowid) FROM value_long WHERE entity_id = ?"
                "  AND valid_to_commit IS NULL)", [gas])
    bad = allrows("SELECT entity_id, n_variants FROM audit_long_value_coherence")
    con.execute("ROLLBACK")
    check("audit_long_value_coherence flags a long value with two bindings",
          bad == [(gas, 2)], str(bad))

    # ---- F2: overlapping dead spans with clean version tiling -> audit fires
    con.execute("BEGIN")
    con.execute(
        "INSERT INTO value_scalar (entity_id, parameter_definition_id, alternative_id,"
        " valid_from_commit, valid_to_commit, version, value_kind, v_float)"
        " VALUES (?, ?, ?, ?, ?, 1, 'float', 1.0)", [node_c, demand, base, 1, c3])
    con.execute(
        "INSERT INTO value_scalar (entity_id, parameter_definition_id, alternative_id,"
        " valid_from_commit, valid_to_commit, version, value_kind, v_float)"
        " VALUES (?, ?, ?, ?, ?, 2, 'float', 2.0)", [node_c, demand, base, c2, c3])
    con.execute("COMMIT")
    probs = {p for (p,) in allrows(
        "SELECT problem FROM audit_history_tiling WHERE entity_id = ?", node_c)}
    check("F2: overlapping spans (clean version tiling) flagged by audit_history_tiling",
          "validity spans overlap within key" in probs, str(probs))
    n = one("SELECT count(*) FROM value_scalar_asof(?) WHERE entity_id = ?", c2, node_c)[0]
    check("F2: overlap still poisons as-of (2 rows for one key) until repaired", n == 2, f"n={n}")
    con.execute("DELETE FROM value_scalar WHERE entity_id = ?", [node_c])

    # ---- F1: half-deleted alternative no longer swallows values in resolution
    con.execute("BEGIN")
    ch = new_commit(con, "hostile: close out ONLY the alternative row for high")
    con.execute("UPDATE alternative SET valid_to_commit = ? WHERE id = ? AND valid_to_commit IS NULL",
                [ch, high])
    con.execute("COMMIT")
    r = allrows("SELECT alternative, v_float FROM resolved_value_rows('s1')"
                " WHERE entity = 'node_a' AND parameter = 'demand'")
    check("F1: phantom winner self-heals — Base value resurfaces in s1",
          r == [("Base", 12.0)], str(r))
    n = one("SELECT count(*) FROM scenario_value_resolved WHERE alternative_id = ?", high)[0]
    check("F1: closed-out alternative drops out of candidacy", n == 0, f"n={n}")
    n = one("SELECT count(*) FROM audit_dangling_ref WHERE ref_table = 'alternative'"
            " AND ref_id = ?", high)[0]
    check("F1: leftovers of the half-delete surface in audit_dangling_ref", n > 0, f"n={n}")
    act = one("SELECT active, active_source FROM entity_activation_resolved act"
              " JOIN scenario s ON s.id = act.scenario_id AND s.name = 's1'"
              " WHERE act.entity_id = ?", node_a)
    check("F1: activation resolution also ignores the closed alternative (node_a active again)",
          act == (True, "default"), str(act))
    con.execute("BEGIN")
    con.execute("INSERT INTO alternative (id, name, valid_from_commit, version)"
                " VALUES (?, 'high', ?, 2)", [high, ch])
    con.execute("COMMIT")

    # ---- F8: scenario_diff against a misspelled scenario is empty, not a mass removal
    n = one("SELECT count(*) FROM scenario_diff('s0', 'nope')")[0]
    check("F8: scenario_diff vs nonexistent name -> empty (matches scenario_contents)",
          n == 0, f"n={n}")
    n = one("SELECT count(*) FROM scenario_diff('s1', 's0')")[0]
    check("F8: scenario_diff between real scenarios still reports", n > 0, f"n={n}")

    # ---- F5/D4: a single-valued property cannot fork: a second current row
    # of a key (any spelling) is a unique-index violation
    expect_constraint(
        "F5: second current schema_version property row rejected (uq_database_property)",
        "INSERT INTO database_property (key, value, owner, valid_from_commit)"
        " VALUES ('Schema_Version', 'CONFLICTING', 'core', ?)", [c3])
    expect_constraint(
        "db_identity: a second current identity row rejected (uq_database_property)",
        "INSERT INTO database_property (key, value, owner, valid_from_commit)"
        " VALUES ('DB_IDENTITY', 'second', 'core', ?)", [c3])
    expect_constraint(
        "D4: second current audit_rules property row rejected (uq_database_property)",
        "INSERT INTO database_property (key, value, owner, valid_from_commit)"
        " VALUES ('audit_rules', '{}', 'core', ?), ('audit_rules', '{\"a\": 1}', 'core', ?)",
        [c3, c3])
    check("F10: bootstrap schema_version matches build.py constant",
          one("SELECT value FROM database_property_current WHERE lower(key) = 'schema_version'")[0]
          == schema_build.SCHEMA_VERSION)
    boot = allrows("SELECT key, owner, valid_from_commit FROM database_property"
                   " WHERE valid_from_commit = (SELECT min(id) FROM commit)"
                   " ORDER BY key")
    check("bootstrap: exactly the two core properties at the bootstrap commit",
          [(k, o) for k, o, _ in boot] == [("db_identity", "core"), ("schema_version", "core")]
          and len({c for _, _, c in boot}) == 1, str(boot))
    check("bootstrap: a fresh file seeds no roles, pairs, sources, licenses or links",
          one("SELECT (SELECT count(*) FROM metadata_role) + (SELECT count(*) FROM metadata_pair)"
              " + (SELECT count(*) FROM source) + (SELECT count(*) FROM license)"
              " + (SELECT count(*) FROM object_metadata_link)"
              " + (SELECT count(*) FROM value_metadata_link)")[0] == 0)

    # ---- database_property ownership is CHECKed against the key namespace
    expect_constraint(
        "property: a core key stored as owner 'user' rejected",
        "INSERT INTO database_property (key, value, owner, valid_from_commit)"
        " VALUES ('template_name', 'x', 'user', ?)", [c3])
    expect_constraint(
        "property: a user key stored as owner 'core' rejected",
        "INSERT INTO database_property (key, value, owner, valid_from_commit)"
        " VALUES ('title', 'x', 'core', ?)", [c3])
    expect_constraint(
        "property: a '<tool>:<name>' key stored as owner 'user' rejected",
        "INSERT INTO database_property (key, value, owner, valid_from_commit)"
        " VALUES ('flextool:frozen', 'x', 'user', ?)", [c3])
    expect_constraint(
        "property: a leading-colon key stored as owner 'tool' rejected",
        "INSERT INTO database_property (key, value, owner, valid_from_commit)"
        " VALUES (':x', 'x', 'tool', ?)", [c3])
    expect_constraint(
        "property: an unknown owner tag rejected",
        "INSERT INTO database_property (key, value, owner, valid_from_commit)"
        " VALUES ('title', 'x', 'admin', ?)", [c3])
    expect_constraint(
        "property: a key in the reserved 'nodal:' namespace stored as owner 'tool' rejected",
        "INSERT INTO database_property (key, value, owner, valid_from_commit)"
        " VALUES ('Nodal:future', 'x', 'tool', ?)", [c3])
    con.execute("BEGIN")
    con.execute("INSERT INTO database_property (key, value, owner, valid_from_commit)"
                " VALUES ('title', 'T', 'user', ?), ('flextool:frozen', '1', 'tool', ?),"
                " ('nodal:future', '1', 'core', ?)", [c3, c3, c3])
    con.execute("ROLLBACK")
    check("property: user, tool and 'nodal:' core keys with matching owners accepted", True)

    # ---- metadata link CHECKs and keys
    expect_constraint(
        "object link: a 'dataset' subject must have object_id 0",
        "INSERT INTO object_metadata_link (object_type, object_id, target_kind, target_id,"
        " valid_from_commit) VALUES ('dataset', 5, 'pair', 1, ?)", [c3])
    expect_constraint(
        "object link: a non-dataset subject may not use object_id 0",
        "INSERT INTO object_metadata_link (object_type, object_id, target_kind, target_id,"
        " valid_from_commit) VALUES ('entity', 0, 'pair', 1, ?)", [c3])
    expect_constraint(
        "object link: a source linking to itself rejected",
        "INSERT INTO object_metadata_link (object_type, object_id, target_kind, target_id,"
        " valid_from_commit) VALUES ('source', 7, 'source', 7, ?)", [c3])
    expect_constraint(
        "object link: an unknown object type rejected",
        "INSERT INTO object_metadata_link (object_type, object_id, target_kind, target_id,"
        " valid_from_commit) VALUES ('axis', 1, 'pair', 1, ?)", [c3])
    con.execute("BEGIN")
    con.execute("INSERT INTO object_metadata_link (object_type, object_id, target_kind, target_id,"
                " valid_from_commit) VALUES ('commit', 1, 'pair', 1, ?), ('list_value', 1, 'pair', 1, ?),"
                " ('class_set', 1, 'pair', 1, ?), ('display_mode', 1, 'pair', 1, ?)", [c3] * 4)
    con.execute("ROLLBACK")
    check("object link: the reserved object types commit, list_value, class_set and"
          " display_mode are accepted by the DDL", True)
    expect_constraint(
        "value link: a license target rejected (values reach licenses through sources)",
        "INSERT INTO value_metadata_link (entity_id, parameter_definition_id, alternative_id,"
        " target_kind, target_id, valid_from_commit) VALUES (1, 1, 1, 'license', 1, ?)", [c3])
    expect_constraint(
        "object link: the same edge with no role twice rejected (NULL role is one key)",
        "INSERT INTO object_metadata_link (object_type, object_id, target_kind, target_id,"
        " valid_from_commit) VALUES ('entity', 3, 'pair', 1, ?), ('entity', 3, 'pair', 1, ?)",
        [c3, c3])
    expect_constraint(
        "value link: the same edge and role twice rejected",
        "INSERT INTO value_metadata_link (entity_id, parameter_definition_id, alternative_id,"
        " target_kind, target_id, role_id, valid_from_commit)"
        " VALUES (1, 1, 1, 'source', 1, 2, ?), (1, 1, 1, 'source', 1, 2, ?)", [c3, c3])
    con.execute("BEGIN")
    con.execute("INSERT INTO value_metadata_link (entity_id, parameter_definition_id, alternative_id,"
                " target_kind, target_id, role_id, valid_from_commit)"
                " VALUES (1, 1, 1, 'source', 1, NULL, ?), (1, 1, 1, 'source', 1, 2, ?),"
                " (1, 1, 1, 'pair', 1, NULL, ?)", [c3, c3, c3])
    con.execute("ROLLBACK")
    check("value link: one target under two roles (and no role), and one id as two kinds, accepted",
          True)
    expect_constraint(
        "pool: two current pairs differing only in key case rejected",
        "INSERT INTO metadata_pair (name, value, valid_from_commit)"
        " VALUES ('Source', 'x', ?), ('source', 'x', ?)", [c3, c3])
    expect_constraint(
        "source: two current sources differing only in case rejected",
        "INSERT INTO source (name, valid_from_commit) VALUES ('IEA', ?), ('iea', ?)", [c3, c3])

    # ---- F6: element arity — missing / undeclared / zero-element entities
    con.execute("BEGIN")
    l_bad = nextval(con, "seq_entity")
    insert("entity", "id, entity_class_id, name, valid_from_commit", [l_bad, link, "l_bad", c3])
    insert("entity_element", "entity_id, position, element_entity_id, valid_from_commit",
           [l_bad, 1, node_a, c3])
    insert("entity_element", "entity_id, position, element_entity_id, valid_from_commit",
           [l_bad, 7, node_b, c3])   # undeclared position; declared pos 2 missing
    l_empty = nextval(con, "seq_entity")
    insert("entity", "id, entity_class_id, name, valid_from_commit", [l_empty, link, "l_empty", c3])
    con.execute("COMMIT")
    arity = {(e, p, prob) for e, p, prob in allrows(
        "SELECT entity_id, position, problem FROM audit_element_arity")}
    check("F6: audit_element_arity reports missing pos 2 and undeclared pos 7",
          (l_bad, 2, "missing element at declared position") in arity
          and (l_bad, 7, "element at undeclared position") in arity, str(arity))
    check("F6: zero-element entity of a 2-D class reported",
          {(l_empty, 1, "missing element at declared position"),
           (l_empty, 2, "missing element at declared position")} <= arity, str(arity))
    mm = allrows("SELECT entity_id, position FROM audit_element_class_mismatch"
                 " WHERE undeclared_position")
    check("F6: class-mismatch audit no longer blind to undeclared positions",
          mm == [(l_bad, 7)], str(mm))
    con.execute("DELETE FROM entity_element WHERE entity_id = ?", [l_bad])
    con.execute("DELETE FROM entity WHERE id IN (?, ?)", [l_bad, l_empty])

    # ---- element-tuple uniqueness: a second live holder of link_1's tuple
    # (the writer refuses it; direct SQL can plant it) fires the audit.
    con.execute("BEGIN")
    l_dup = nextval(con, "seq_entity")
    insert("entity", "id, entity_class_id, name, valid_from_commit", [l_dup, link, "l_dup", c3])
    insert("entity_element", "entity_id, position, element_entity_id, valid_from_commit",
           [l_dup, 1, node_a, c3])
    insert("entity_element", "entity_id, position, element_entity_id, valid_from_commit",
           [l_dup, 2, unit_1, c3])
    con.execute("COMMIT")
    dup = allrows("SELECT class, element_names, n, entity_ids, entity_names"
                  " FROM audit_entity_tuple_dup")
    check("audit_entity_tuple_dup lists a duplicated tuple with every holder",
          dup == [("link", ["node_a", "unit_1"], 2, [link_1, l_dup], ["link_1", "l_dup"])],
          str(dup))
    con.execute("DELETE FROM entity_element WHERE entity_id = ?", [l_dup])
    con.execute("DELETE FROM entity WHERE id = ?", [l_dup])

    # ---- F3: axis-content corruption fires the new axis audits
    con.execute("BEGIN")
    ax_short = nextval(con, "seq_axis")
    con.execute("INSERT INTO axis (id, kind, length, content_hash) VALUES (?, 'label', 3, 42)",
                [ax_short])
    con.execute("INSERT INTO axis_label (id, axis_id, pos, label, ordinal)"
                " VALUES (nextval('seq_axis_label'), ?, 0, 'only_one', 1)", [ax_short])
    ax_rev = nextval(con, "seq_axis")
    con.execute("INSERT INTO axis (id, kind, length, content_hash) VALUES (?, 'datetime', 2, 43)",
                [ax_rev])
    con.execute("INSERT INTO axis_datetime VALUES (?, 0, TIMESTAMP '2030-06-01')", [ax_rev])
    con.execute("INSERT INTO axis_datetime VALUES (?, 1, TIMESTAMP '2030-01-01')", [ax_rev])
    ax_nostep = nextval(con, "seq_axis")
    con.execute("INSERT INTO axis (id, kind, length, content_hash, p_start_ts)"
                " VALUES (?, 'datetime', 4, 44, TIMESTAMP '2030-01-01')", [ax_nostep])
    con.execute(
        "INSERT INTO value_long (entity_id, parameter_definition_id, alternative_id,"
        " valid_from_commit, version, axis1_id, i1_pos, value_kind, v_float)"
        " VALUES (?, ?, ?, ?, 1, ?, 2, 'float', 5.0)", [node_c, demand, base, c3, ax_short])
    con.execute(
        "INSERT INTO value_long (entity_id, parameter_definition_id, alternative_id,"
        " valid_from_commit, version, axis1_id, i1_pos, value_kind, v_float)"
        " VALUES (?, ?, ?, ?, 1, ?, 99, 'float', 6.0)", [node_b, inflow, high, c3, ax_rev])
    con.execute("COMMIT")
    probs = {p for (p,) in allrows("SELECT problem FROM audit_axis_integrity")}
    check("F3: short child table fires audit_axis_integrity",
          any("do not tile" in p for p in probs), str(probs))
    check("F3: non-monotonic datetime axis fires audit_axis_integrity",
          "sortable axis children not strictly increasing" in probs, str(probs))
    check("F3/M7: parametric datetime with NULL steps fires audit_axis_integrity",
          "parametric datetime axis missing step field(s)" in probs, str(probs))
    pr = allrows("SELECT axis_id, pos, length FROM audit_position_range")
    check("F3: i1_pos >= axis.length fires audit_position_range",
          pr == [(ax_rev, 99, 2)], str(pr))
    acc = {(a, p) for a, p in allrows(
        "SELECT axis_id, pos FROM audit_index_accelerator")}
    check("F3: unrenderable positions fire audit_index_accelerator (LEFT JOIN fix)",
          {(ax_short, 2), (ax_rev, 99)} <= acc, str(acc))
    con.execute("DELETE FROM value_long WHERE axis1_id IN (?, ?)", [ax_short, ax_rev])
    con.execute("DELETE FROM axis_label WHERE axis_id = ?", [ax_short])
    con.execute("DELETE FROM axis_datetime WHERE axis_id = ?", [ax_rev])
    con.execute("DELETE FROM axis WHERE id IN (?, ?, ?)", [ax_short, ax_rev, ax_nostep])

    # ---- F9: indexed date_time and duration values round-trip via the long tier
    con.execute("BEGIN")
    c5 = new_commit(con, "F9: maintenance windows (indexed date_time/duration)")
    window = new_pd(node, "window_start")
    outage = new_pd(node, "outage_duration")
    con.execute(
        "INSERT INTO value_long (entity_id, parameter_definition_id, alternative_id,"
        " valid_from_commit, version, axis1_id, i1_pos, value_kind, v_datetime)"
        " VALUES (?, ?, ?, ?, 1, ?, 0, 'date_time', TIMESTAMP '2030-06-01 08:00')",
        [node_a, window, base, c5, ax_f])
    con.execute(
        "INSERT INTO value_long (entity_id, parameter_definition_id, alternative_id,"
        " valid_from_commit, version, axis1_id, i1_pos, value_kind, v_dur_months, v_dur_micros)"
        " VALUES (?, ?, ?, ?, 1, ?, 0, 'duration', 0, ?)", [node_a, outage, base, c5, ax_f, 36 * H])
    con.execute("COMMIT")
    r = one("SELECT idx1_text, v_datetime FROM read_parameter('node', 'window_start')")
    check("F9: long-tier date_time value reads back with its index",
          r == ("f_central", ts(2030, 6, 1, 8)), str(r))
    r = one("SELECT v_dur_months, v_dur_micros FROM read_parameter('node', 'outage_duration')")
    check("F9: long-tier duration value reads back", r == (0, 36 * H), str(r))
    n = one("SELECT count(*) FROM audit_type_conformance")[0]
    check("F9: extended type-conformance audit accepts the new kinds", n == 0, f"n={n}")

    # ---- float coordinate axis + values_int (float_axis_crs_int_plan §9) -----
    con.execute("BEGIN")
    cfa = new_commit(con, "float axis + values_int additions")
    # Canonical rank>=1 declarations are value_kind='indexed' (030_parameters:
    # "scalar kinds or 'indexed'" — the writer's convention; the payload
    # measure kind lives on the value rows, not on the declaration).
    level_par = new_pd(node, "level_profile")   # rank-1 float array (values payload)
    new_type(level_par, "indexed", 1, [("level", "float")], expected="array")
    band_par = new_pd(node, "band_response")
    new_type(band_par, "indexed", 1, [("band", "float")], expected="array")
    landuse = new_pd(node, "land_use")          # rank-1 int array (values_int payload)
    new_type(landuse, "indexed", 1, [("level", "float")], expected="array")

    # (1) parametric float grid (vertical levels 0..50) shared by two entities
    ax_lvl = axis_float_parametric(con, 0.0, 10.0, 6)
    write_array(con, cfa, node_a, level_par, base, [ax_lvl], [1.0, 2.0, 3.0, 4.0, 5.0, 6.0])
    write_array(con, cfa, node_b, level_par, base, [ax_lvl], [6.0, 5.0, 4.0, 3.0, 2.0, 1.0])
    # (2) irregular materialized float axis (spectral bands, µm)
    ax_band = axis_float(con, [0.40, 0.55, 0.70, 2.10])
    write_array(con, cfa, node_a, band_par, base, [ax_band], [0.9, 0.8, 0.7, 0.2])
    # (3) dense int array (land-use classes) on the 6-level grid
    write_array(con, cfa, node_a, landuse, base, [ax_lvl], [11, 22, 33, 22, 11, 44], int_kind=True)
    con.execute("COMMIT")

    ax_lvl2 = axis_float_parametric(con, 0.0, 10.0, 6)   # dedup hit
    check("float axis: parametric grid dedups to one axis object", ax_lvl == ax_lvl2,
          f"{ax_lvl} vs {ax_lvl2}")
    nfloat = one("SELECT count(*) FROM axis WHERE kind = 'float'"
                 " AND p_start_dbl = 0.0 AND p_step_dbl = 10.0 AND length = 6")[0]
    check("float axis: one parametric float axis minted for the shared grid", nfloat == 1, f"n={nfloat}")
    lvl0 = one("SELECT idx1_coord, v_float FROM read_parameter('node', 'level_profile')"
               " WHERE entity = 'node_a' AND idx1_coord = 0.0")
    lvl5 = one("SELECT v_float FROM read_parameter('node', 'level_profile')"
               " WHERE entity = 'node_a' AND idx1_coord = 50.0")
    check("float axis: parametric coord = p_start_dbl + p_step_dbl*pos renders (0.0->1.0, 50.0->6.0)",
          lvl0 == (0.0, 1.0) and lvl5 == (6.0,), f"{lvl0} / {lvl5}")

    coords = [r[0] for r in allrows(
        "SELECT idx1_coord FROM read_parameter('node', 'band_response')"
        " WHERE entity = 'node_a' ORDER BY idx1_ordinal")]
    check("float axis: irregular axis_float coords round-trip (read_parameter/value_rows idx1_coord)",
          coords == [0.40, 0.55, 0.70, 2.10], str(coords))

    lu = allrows("SELECT value_kind, v_int, v_float FROM read_parameter('node', 'land_use')"
                 " WHERE entity = 'node_a' ORDER BY idx1_coord")
    check("values_int: dense int array reads back (value_kind='int', v_int cells, v_float NULL)",
          [r[0] for r in lu] == ['int'] * 6
          and [r[1] for r in lu] == [11, 22, 33, 22, 11, 44]
          and all(r[2] is None for r in lu), str(lu))
    lut = one("SELECT tier FROM value_keys WHERE entity_id = ? AND parameter_definition_id = ?",
              node_a, landuse)
    check("values_int: int array lands in the array tier", lut == ('array',), str(lut))
    di = one("SELECT values_int FROM read_parameter_dense('node', 'land_use')")
    check("values_int: read_parameter_dense returns the int payload",
          di == ([11, 22, 33, 22, 11, 44],), str(di))

    # array_id index guard (pure-SQL form): a point read through
    # read_parameter_dense fetches the payload by array_id with an ART index
    # scan, not a full payload scan. Plain EXPLAIN always prints a sequential
    # scan (the choice is made at run time); only EXPLAIN ANALYZE shows it.
    plan = json.loads(con.execute(
        "EXPLAIN (ANALYZE, FORMAT json) SELECT values FROM"
        " read_parameter_dense('node', 'level_profile') WHERE entity_id = ?",
        [node_a]).fetchall()[0][1])
    scans = payload_scans(plan)
    check("array_id: read_parameter_dense point read uses an index scan on the payload",
          bool(scans) and all(t == "Index Scan" for t in scans), str(scans))
    for view in ["audit_axis_integrity", "audit_array_integrity", "audit_index_accelerator",
                 "audit_type_conformance", "audit_array_payload_xor",
                 "audit_array_id_coherence"]:
        n = one(f"SELECT count(*) FROM {view}")[0]
        check(f"float/int additions: {view} clean", n == 0, f"n={n}")

    # ---- D2(a) declared allowed-type SETS: set-aware audits -------------------
    # (template_ir_plan §3.3 / VMP Part 7 as amended 2026-09-18: parameter_type
    # is multi-row — a declared allowed-type set; the writer enforces
    # exactly-one-member instantiation at entry, and these views must judge a
    # value against the SET, not against an arbitrary single row.)
    con.execute("BEGIN")
    cd2 = new_commit(con, "D2(a): multi-type declaration + one value per member check")
    mixed = new_pd(node, "mixed_profile")     # declared SET: two 'indexed' members,
    # distinguishable by their dimension tuples, with different expected tiers.
    new_type(mixed, "indexed", 1, [("level", "float")], expected="array")
    new_type(mixed, "indexed", 1, [("t", "datetime")], expected="long")
    write_array(con, cd2, node_b, mixed, base, [ax_lvl], [7, 8, 9, 7, 8, 9], int_kind=True)
    con.execute("COMMIT")
    n = one("SELECT count(*) FROM audit_type_conformance WHERE parameter_definition_id = ?",
            mixed)[0]
    check("D2(a): array payload licensed by an 'indexed' member is clean", n == 0, f"n={n}")
    ti = allrows("SELECT actual_tier FROM audit_tier_intent WHERE parameter_definition_id = ?",
                 mixed)
    check("D2(a): actual tier matching ONE member's expected_tier is clean"
          " (no row-multiplication over the set)", ti == [], str(ti))
    # negative control (the pre-D2(a) whitewash false negative, closed): an
    # array payload on a definition whose declared set licenses NO array at
    # all (a scalar-only 'int' member) must fire the array branch.
    con.execute("BEGIN")
    cneg = new_commit(con, "D2(a): negative control, array payload on a scalar-only set")
    fonly = new_pd(node, "scalar_only")
    new_type(fonly, "int", 0)
    write_array(con, cneg, node_b, fonly, base, [ax_lvl], [1, 2, 3, 4, 5, 6], int_kind=True)
    con.execute("COMMIT")
    rows = allrows("SELECT src_table, value_kind FROM audit_type_conformance"
                   " WHERE parameter_definition_id = ?", fonly)
    check("D2(a): array payload on a set licensing no array fires audit_type_conformance",
          rows == [("value_array", "int")], str(rows))
    con.execute("DELETE FROM value_array WHERE parameter_definition_id = ?", [fonly])
    # defaults leg (critique m5): a definition-scoped default violating the
    # definition's own value list is now visible; fixing it clears the audit.
    fuel = new_pd(commodity, "fuel_carrier")
    con.execute("UPDATE parameter_definition SET parameter_value_list_id = ?"
                " WHERE id = ?", [carrier, fuel])
    con.execute("BEGIN")
    cdef = new_commit(con, "D2(a): default off the value list")
    con.execute("INSERT INTO definition_value_scalar (parameter_definition_id, slot,"
                " valid_from_commit, version, value_kind, v_str)"
                " VALUES (?, 'default_value', ?, 1, 'string', 'hydrogen')", [fuel, cdef])
    con.execute("COMMIT")
    rows = allrows("SELECT src_table, parameter_definition_id"
                   " FROM audit_value_list_membership")
    check("D2(a)/m5: a default violating its value list fires the defaults leg",
          rows == [("definition_value_scalar:default_value", fuel)], str(rows))
    con.execute("UPDATE definition_value_scalar SET v_str = 'electricity'"
                " WHERE parameter_definition_id = ?", [fuel])
    n = one("SELECT count(*) FROM audit_value_list_membership")[0]
    check("D2(a)/m5: a default on the list is clean", n == 0, f"n={n}")

    # ---- D11 (2026-09-18): persisted member binding (parameter_type_id) ------
    # Column exists on all seven payload tables (the probe fails loudly if any
    # is missing); every smoke-written row is unbound (NULL — the smoke writes
    # by hand, below the entry check; the Rust writer always binds).
    nonnull = one(
        "SELECT count(*) FROM ("
        " SELECT parameter_type_id FROM value_scalar"
        " UNION ALL SELECT parameter_type_id FROM value_long"
        " UNION ALL SELECT parameter_type_id FROM value_array"
        " UNION ALL SELECT parameter_type_id FROM value_array_hist"
        " UNION ALL SELECT parameter_type_id FROM definition_value_scalar"
        " UNION ALL SELECT parameter_type_id FROM definition_value_long"
        " UNION ALL SELECT parameter_type_id FROM definition_value_array)"
        " WHERE parameter_type_id IS NOT NULL")[0]
    check("D11: parameter_type_id exists on all seven payload tables"
          " (all NULL before any bound write)", nonnull == 0, f"n={nonnull}")
    n = one("SELECT count(*) FROM audit_dangling_ref WHERE ref_table = 'parameter_type'"
            " AND src_table LIKE 'value%'")[0]
    check("D11: NULL bindings are silent in the referential audit", n == 0, f"n={n}")
    # A binding to ANOTHER definition's member is damage and fires; rebinding
    # to the row's own definition's member clears it.
    wrong_pt = one("SELECT id FROM parameter_type WHERE parameter_definition_id = ?", inflow)[0]
    con.execute("UPDATE value_scalar SET parameter_type_id = ?"
                " WHERE parameter_definition_id = ? AND valid_to_commit IS NULL",
                [wrong_pt, demand])
    n = one("SELECT count(*) FROM audit_dangling_ref WHERE ref_table = 'parameter_type'"
            " AND src_table = 'value_scalar'")[0]
    check("D11: a cross-definition binding fires the referential audit", n >= 1, f"n={n}")
    own_pt = one("SELECT id FROM parameter_type WHERE parameter_definition_id = ?", demand)[0]
    con.execute("UPDATE value_scalar SET parameter_type_id = ?"
                " WHERE parameter_definition_id = ? AND valid_to_commit IS NULL",
                [own_pt, demand])
    n = one("SELECT count(*) FROM audit_dangling_ref WHERE ref_table = 'parameter_type'")[0]
    check("D11: a same-definition binding is clean", n == 0, f"n={n}")

    # ---- float axis / values_int hostile checks (float_axis_crs_int_plan §6) --
    # non-monotonic float axis fires the monotonicity audit
    con.execute("BEGIN")
    ax_fbad = nextval(con, "seq_axis")
    con.execute("INSERT INTO axis (id, kind, length, content_hash) VALUES (?, 'float', 2, 46)", [ax_fbad])
    con.execute("INSERT INTO axis_float (axis_id, pos, coord) VALUES (?, 0, 0.70), (?, 1, 0.40)",
                [ax_fbad, ax_fbad])
    con.execute("COMMIT")
    probs = {p for (p,) in allrows("SELECT problem FROM audit_axis_integrity WHERE axis_id = ?", ax_fbad)}
    check("float hostile: non-monotonic axis_float fires audit_axis_integrity",
          "sortable axis children not strictly increasing" in probs, str(probs))
    con.execute("DELETE FROM axis_float WHERE axis_id = ?", [ax_fbad])
    con.execute("DELETE FROM axis WHERE id = ?", [ax_fbad])

    # NaN coord rejected by the entry CHECK — critique F1 REGRESSION: `coord = coord`
    # would have ADMITTED NaN in DuckDB (NaN = NaN is TRUE); NOT isnan() must reject.
    ax_fnan = nextval(con, "seq_axis")
    con.execute("INSERT INTO axis (id, kind, length, content_hash) VALUES (?, 'float', 1, 47)", [ax_fnan])
    expect_constraint(
        "float hostile/F1: NaN coord REJECTED by axis_float CHECK (NOT isnan)",
        "INSERT INTO axis_float (axis_id, pos, coord) VALUES (?, 0, 'nan'::DOUBLE)", [ax_fnan])
    con.execute("DELETE FROM axis WHERE id = ?", [ax_fnan])
    # NaN parametric field on axis rejected by the axis CHECK too
    expect_constraint(
        "float hostile/F1: NaN p_step_dbl REJECTED by axis CHECK (NOT isnan)",
        "INSERT INTO axis (id, kind, length, content_hash, p_start_dbl, p_step_dbl)"
        " VALUES (nextval('seq_axis'), 'float', 4, 50, 0.0, 'nan'::DOUBLE)")

    # both / neither payload rejected by the value_array XOR CHECK
    expect_constraint(
        "values_int hostile: both payloads populated rejected by XOR CHECK",
        "INSERT INTO value_array (entity_id, parameter_definition_id, alternative_id,"
        " valid_from_commit, version, axis1_id, values, values_int)"
        " VALUES (?, ?, ?, ?, 1, ?, [1.0], [1])", [node_c, demand, base, c3, ax_f])
    expect_constraint(
        "values_int hostile: neither payload populated rejected by XOR CHECK",
        "INSERT INTO value_array (entity_id, parameter_definition_id, alternative_id,"
        " valid_from_commit, version, axis1_id, values, values_int)"
        " VALUES (?, ?, ?, ?, 1, ?, NULL, NULL)", [node_c, demand, base, c3, ax_f])

    # parametric float with missing / zero p_step_dbl fires the completeness audit
    con.execute("BEGIN")
    ax_fns = nextval(con, "seq_axis")   # p_step_dbl NULL
    con.execute("INSERT INTO axis (id, kind, length, content_hash, p_start_dbl)"
                " VALUES (?, 'float', 4, 48, 0.0)", [ax_fns])
    ax_fzs = nextval(con, "seq_axis")   # zero step (breaks strict-increasing)
    con.execute("INSERT INTO axis (id, kind, length, content_hash, p_start_dbl, p_step_dbl)"
                " VALUES (?, 'float', 4, 49, 0.0, 0.0)", [ax_fzs])
    con.execute("COMMIT")
    probs = {p for (p,) in allrows("SELECT problem FROM audit_axis_integrity"
                                   " WHERE axis_id IN (?, ?)", ax_fns, ax_fzs)}
    check("float hostile: parametric float with missing/zero p_step_dbl fires audit",
          probs == {"parametric float axis missing/invalid p_step_dbl"}, str(probs))
    con.execute("DELETE FROM axis WHERE id IN (?, ?)", [ax_fns, ax_fzs])

    # ---- F10 gap: time_pattern axis round-trip through the long tier
    con.execute("BEGIN")
    c6 = new_commit(con, "F10: time-pattern indexed parameter")
    ax_tp = nextval(con, "seq_axis")
    con.execute("INSERT INTO axis (id, kind, length, content_hash)"
                " VALUES (?, 'time_pattern', 3, 45)", [ax_tp])
    # (term, clause) per position: terms of a clause intersect, clauses union
    # (position 2 is Spine's M1-4;WD1-5,M9-10).
    for pos, ordv, terms in [(0, 1, [("M", 1, 6, 0), ("h", 1, 24, 1)]),
                             (1, 2, [("M", 7, 12, 0)]),
                             (2, 3, [("M", 1, 4, 0), ("WD", 1, 5, 0), ("M", 9, 10, 1)])]:
        for tno, (u, a, b, cl) in enumerate(terms, start=1):
            con.execute("INSERT INTO axis_time_pattern (axis_id, pos, ordinal, term_no, clause_no,"
                        " unit, range_start, range_end) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                        [ax_tp, pos, ordv, tno, cl, u, a, b])
    fee = new_pd(node, "seasonal_fee")
    for pos, v in [(0, 10.0), (1, 20.0), (2, 30.0)]:
        write_long_cell(con, c6, node_a, fee, base, [ax_tp], [pos], "float", "v_float", v)
    con.execute("COMMIT")
    r = dict(allrows("SELECT idx1_text, v_float FROM read_parameter('node', 'seasonal_fee')"))
    check("F10: time-pattern cells render clauses with ',' and their terms with ';'",
          r == {"M1-6,h1-24": 10.0, "M7-12": 20.0, "M1-4;WD1-5,M9-10": 30.0}, str(r))
    expect_constraint(
        "F10: out-of-range pattern term h17-26 rejected (#1569)",
        "INSERT INTO axis_time_pattern (axis_id, pos, ordinal, term_no, clause_no, unit,"
        " range_start, range_end) VALUES (?, 1, 2, 2, 0, 'h', 17, 26)", [ax_tp])
    expect_constraint(
        "F10: unknown pattern unit 'q' rejected",
        "INSERT INTO axis_time_pattern (axis_id, pos, ordinal, term_no, clause_no, unit,"
        " range_start, range_end) VALUES (?, 1, 2, 2, 0, 'q', 1, 2)", [ax_tp])
    expect_constraint(
        "F10: negative clause number rejected",
        "INSERT INTO axis_time_pattern (axis_id, pos, ordinal, term_no, clause_no, unit,"
        " range_start, range_end) VALUES (?, 1, 2, 2, -1, 'h', 1, 2)", [ax_tp])

    # ---- F10 gap: default-value fallback in completeness
    before = one("SELECT count(*) FROM audit_missing_required_value WHERE entity = 'node_c'")[0]
    con.execute("BEGIN")
    con.execute(
        "INSERT INTO definition_value_scalar (parameter_definition_id, slot,"
        " valid_from_commit, version, value_kind, v_float)"
        " VALUES (?, 'default_value', ?, 1, 'float', 0.0)", [demand, c6])
    con.execute("COMMIT")
    after = one("SELECT count(*) FROM audit_missing_required_value WHERE entity = 'node_c'")[0]
    check("F10: writing a default_value clears missing-required (fallback honored)",
          before == 2 and after == 0, f"{before} -> {after}")
    con.execute("DELETE FROM definition_value_scalar WHERE parameter_definition_id = ?", [demand])

    # ---- F10 gap: long-tier close-out (crossing the 7-column one-current index)
    con.execute("BEGIN")
    c7 = new_commit(con, "F10: revise one gas ladder cell")
    con.execute(
        "UPDATE value_long SET valid_to_commit = ? WHERE entity_id = ? AND"
        " parameter_definition_id = ? AND alternative_id = ? AND i1_pos = 0 AND i2_pos = 0"
        " AND i3_pos = 0 AND valid_to_commit IS NULL", [c7, gas, ladder, base])
    write_long_cell(con, c7, gas, ladder, base, [ax_field, ax_p, ax_tier], [0, 0, 0],
                    "float", "v_float", 9999.0,
                    accels={"i2_dt": p_starts[0], "i3_num": 1})
    con.execute("UPDATE value_long SET version = 2 WHERE entity_id = ? AND i1_pos = 0"
                " AND i2_pos = 0 AND i3_pos = 0 AND valid_to_commit IS NULL"
                " AND parameter_definition_id = ?", [gas, ladder])
    con.execute("COMMIT")
    cur = one("SELECT v_float FROM read_parameter('commodity', 'price_ladder')"
              " WHERE entity = 'gas' AND idx1_text = 'price' AND idx3_num = 1"
              " AND idx2_ts = TIMESTAMP '2030-01-01'")
    old = one("SELECT v_float FROM value_long_asof(?) WHERE entity_id = ? AND i1_pos = 0"
              " AND i2_pos = 0 AND i3_pos = 0", c6, gas)
    check("F10: long-tier cell close-out — new current reads, as-of returns pre-image",
          cur == (9999.0,) and old == (1011.0,), f"{cur} / {old}")
    n = one("SELECT count(*) FROM audit_history_tiling")[0]
    check("F10: long-tier update leaves version tiling clean", n == 0, f"n={n}")

    # ---- F10 gap: value delete (close-out with no successor) + as-of
    con.execute("BEGIN")
    c8 = new_commit(con, "F10: delete node_b demand")
    con.execute("UPDATE value_scalar SET valid_to_commit = ? WHERE entity_id = ?"
                " AND parameter_definition_id = ? AND valid_to_commit IS NULL", [c8, node_b, demand])
    con.execute("COMMIT")
    now_n = one("SELECT count(*) FROM value_scalar_current WHERE entity_id = ?", node_b)[0]
    past = one("SELECT v_float FROM value_scalar_asof(?) WHERE entity_id = ?"
               " AND parameter_definition_id = ?", c7, node_b, demand)
    tiling = one("SELECT count(*) FROM audit_history_tiling")[0]
    check("F10: delete = close-out; as-of still sees the value; tiling stays clean",
          now_n == 0 and past == (5.0,) and tiling == 0, f"{now_n} / {past} / {tiling}")
    con.execute("BEGIN")
    write_scalar(con, c8, node_b, demand, base, "float", "v_float", 5.0)
    con.execute("UPDATE value_scalar SET version = 2 WHERE entity_id = ?"
                " AND parameter_definition_id = ? AND valid_to_commit IS NULL", [node_b, demand])
    con.execute("COMMIT")

    # ---- F10 gap: rank-4 long value renders all four indices
    con.execute("BEGIN")
    c9 = new_commit(con, "F10: rank-4 value")
    quad = new_pd(node, "quad_par")
    write_long_cell(con, c9, node_a, quad, base,
                    [ax_f, ax_p, ax_tier, ax_ft], [1, 1, 2, 3], "float", "v_float", 4444.0,
                    accels={"i2_dt": p_starts[1], "i3_num": 3,
                            "i4_dt": ts(2030, 1, 1, 18)})
    con.execute("COMMIT")
    r = one("SELECT idx1_text, idx2_ts, idx3_num, idx4_ts, v_float"
            " FROM read_parameter('node', 'quad_par')")
    check("F10: rank-4 cell renders all four axis indices",
          r == ("f_wet", ts(2035, 1, 1), 3, ts(2030, 1, 1, 18), 4444.0), str(r))

    # ---- F10 gap: as-of on a narrow table (entity rename)
    con.execute("BEGIN")
    c10 = new_commit(con, "F10: rename node_a")
    con.execute("UPDATE entity SET valid_to_commit = ? WHERE id = ? AND valid_to_commit IS NULL",
                [c10, node_a])
    con.execute("INSERT INTO entity (id, entity_class_id, name, valid_from_commit, version)"
                " VALUES (?, ?, 'node_a_renamed', ?, 2)", [node_a, node, c10])
    con.execute("COMMIT")
    was = one("SELECT name FROM entity_asof(?) WHERE id = ?", c9, node_a)
    is_now = one("SELECT name FROM entity_current WHERE id = ?", node_a)
    check("F10/M4: narrow-table as-of — rename keeps id, as-of returns old name",
          was == ("node_a",) and is_now == ("node_a_renamed",), f"{was} / {is_now}")
    con.execute("BEGIN")
    c11 = new_commit(con, "F10: revert rename")
    con.execute("UPDATE entity SET valid_to_commit = ? WHERE id = ? AND valid_to_commit IS NULL",
                [c11, node_a])
    con.execute("INSERT INTO entity (id, entity_class_id, name, valid_from_commit, version)"
                " VALUES (?, ?, 'node_a', ?, 3)", [node_a, node, c11])
    con.execute("COMMIT")

    # ---- F10 gap: case-collision rejections (Decision 11 surfaces)
    expect_constraint("F10: case collision rejected — entity 'NODE_A' vs 'node_a'",
                      "INSERT INTO entity (id, entity_class_id, name, valid_from_commit)"
                      " VALUES (nextval('seq_entity'), ?, 'NODE_A', ?)", [node, c3])
    expect_constraint("F10: case collision rejected — class 'Node' vs 'node'",
                      "INSERT INTO entity_class (id, name, valid_from_commit)"
                      " VALUES (nextval('seq_entity_class'), 'Node', ?)", [c3])
    expect_constraint("F10: case collision rejected — alternative 'BASE' vs 'Base'",
                      "INSERT INTO alternative (id, name, valid_from_commit)"
                      " VALUES (nextval('seq_alternative'), 'BASE', ?)", [c3])

    # ---- #2373 relaxed: free-text names (hyphen/space) insert and round-trip.
    # The charset CHECK is gone; the DB now accepts any non-null name. The
    # hygiene floor (non-empty/trimmed/no-control-chars) lives in the writer,
    # not the DB — so only positive DB acceptance is asserted here.
    con.execute("BEGIN")
    hc = new_commit(con, "#2373: free-text names")
    hcls = nextval(con, "seq_entity_class")
    con.execute("INSERT INTO entity_class (id, name, valid_from_commit)"
                " VALUES (?, '5week-invest', ?)", [hcls, hc])
    hent = nextval(con, "seq_entity")
    con.execute("INSERT INTO entity (id, entity_class_id, name, valid_from_commit)"
                " VALUES (?, ?, 'gen-1 (wind)', ?)", [hent, hcls, hc])
    con.execute("COMMIT")
    check("#2373 relaxed: hyphenated/spaced class + entity names insert and round-trip",
          one("SELECT name FROM entity_class WHERE id = ?", hcls) == ("5week-invest",)
          and one("SELECT name FROM entity WHERE id = ?", hent) == ("gen-1 (wind)",))

    # ---- class roles: the CHECK (autocommit: a refused statement is alone)
    try:
        con.execute("UPDATE entity_class SET role = 'grouping' WHERE id = ?", [node_group])
        bad = False
    except duckdb.ConstraintException:
        bad = True
    check("class roles: the CHECK refuses a role outside plain/group/requires/excludes/"
          "membership/membership_param", bad)
    con.execute("UPDATE entity_class SET role = 'membership_param' WHERE id = ?", [west_member])
    con.execute("UPDATE entity_class SET role = 'membership' WHERE id = ?", [west_member])
    check("class roles: the CHECK accepts membership and membership_param",
          one("SELECT role FROM entity_class WHERE id = ?", west_member) == ("membership",))

    # ---- M1: value_metadata_link dangling entity / dangling triple
    con.execute("BEGIN")
    meta_id = one("INSERT INTO metadata_pair (name, value, valid_from_commit)"
                  " VALUES ('m1_note', 'x', ?) RETURNING id", c3)[0]
    con.execute("INSERT INTO value_metadata_link (entity_id, parameter_definition_id,"
                " alternative_id, target_kind, target_id, valid_from_commit)"
                " VALUES (99999, ?, ?, 'pair', ?, ?)", [demand, base, meta_id, c3])
    con.execute("COMMIT")
    refs = {r for (r,) in allrows("SELECT ref_table FROM audit_dangling_ref"
                                  " WHERE src_table = 'value_metadata_link'")}
    check("M1: value-metadata link with dead entity fires entity AND triple branches",
          refs == {"entity", "value_keys (triple)"}, str(refs))
    con.execute("DELETE FROM value_metadata_link WHERE entity_id = 99999")
    # an object link whose subject, target and role are gone fires all three
    con.execute("INSERT INTO object_metadata_link (object_type, object_id, target_kind,"
                " target_id, role_id, valid_from_commit)"
                " VALUES ('scenario', 99999, 'source', 99998, 99997, ?)", [c3])
    refs = {r for (r,) in allrows("SELECT ref_table FROM audit_dangling_ref"
                                  " WHERE src_table = 'object_metadata_link'")}
    check("M1: object link with dead subject, target and role fires all three legs",
          refs == {"scenario", "source", "metadata_role"}, str(refs))
    con.execute("DELETE FROM object_metadata_link WHERE object_id = 99999")
    con.execute("DELETE FROM metadata_pair WHERE name = 'm1_note'")

    # ---- M3: an empty scenario does not flood the missing-required audit
    con.execute("BEGIN")
    s_void = nextval(con, "seq_scenario")
    insert("scenario", "id, name, valid_from_commit", [s_void, "void", c3])
    con.execute("COMMIT")
    flagged = one("SELECT count(*) FROM audit_scenario_empty WHERE scenario = 'void'")[0]
    noise = one("SELECT count(*) FROM audit_missing_required_value WHERE scenario = 'void'")[0]
    check("M3: empty scenario -> audit_scenario_empty only, no missing-value noise",
          flagged == 1 and noise == 0, f"flag={flagged} noise={noise}")
    con.execute("DELETE FROM scenario WHERE id = ?", [s_void])

    # ---- M12: hostile scenario-name strings pass safely through the macros
    for weird in ["we'ird%", 'a"b\\c']:
        n = con.execute("SELECT count(*) FROM scenario_contents(?)", [weird]).fetchone()[0]
        check(f"M12: scenario_contents({weird!r}) -> empty, no error", n == 0, f"n={n}")

    # =======================================================================
    # Point reads (fast_point_reads_PLAN §7.2/§7.4): read_values / read_value
    # / value_rows_for are a second copy of value_rows' rendering, so they
    # must return exactly the rows of the filtered read_parameter /
    # value_rows, with the same columns and types, over EVERY current value
    # of this database (all three tiers, every scalar kind incl. durations,
    # ranks 1-4, period / time-pattern / float / label / datetime / integer
    # axes, the straddling parameter). The index-scan and dict-bug guards
    # are in crates/nodal-db-core/tests/point_read_index_scan.rs.
    # =======================================================================
    def described(sql):
        return [(r[0], r[1]) for r in allrows(f"DESCRIBE {sql}")]

    def multiset_diff(got, want):
        return one(f"WITH g AS MATERIALIZED ({got}), w AS MATERIALIZED ({want})"
                   " SELECT (SELECT count(*) FROM (FROM g EXCEPT ALL FROM w)),"
                   " (SELECT count(*) FROM (FROM w EXCEPT ALL FROM g)),"
                   " (SELECT count(*) FROM g)")

    check("point reads: read_values / read_value project read_parameter's columns and types",
          described("SELECT * FROM read_values('node', 'inflow_forecast', ['node_a'])")
          == described("SELECT * FROM read_parameter('node', 'inflow_forecast')")
          == described("SELECT * FROM read_value('node', 'inflow_forecast', 'node_a')"))
    check("point reads: value_rows_for projects value_rows' columns and types",
          described("SELECT * FROM value_rows_for(1, [1], [1])")
          == described("SELECT * FROM value_rows"))

    params = allrows(
        "SELECT DISTINCT ec.name, pd.name, pd.id FROM value_cells vc"
        " JOIN parameter_definition pd ON pd.id = vc.parameter_definition_id"
        " AND pd.valid_to_commit IS NULL"
        " JOIN entity_class ec ON ec.id = pd.entity_class_id AND ec.valid_to_commit IS NULL"
        " ORDER BY 1, 2")
    bad_rv, bad_vr, bad_pt, n_rows, n_points = {}, {}, {}, 0, 0
    for cls, par, pd_id in params:
        names = [r[0] for r in allrows(
            "SELECT DISTINCT e.name FROM value_cells vc JOIN entity e ON e.id = vc.entity_id"
            " AND e.valid_to_commit IS NULL WHERE vc.parameter_definition_id = ?"
            " ORDER BY 1", pd_id)]
        upper = "[" + ", ".join("'" + n.upper().replace("'", "''") + "'" for n in names) + "]"
        d = multiset_diff(f"SELECT * FROM read_values('{cls.upper()}', '{par}', {upper})",
                          f"SELECT * FROM read_parameter('{cls}', '{par}')")
        n_rows += d[2]
        if d[:2] != (0, 0) or d[2] == 0:
            bad_rv[f"{cls}.{par}"] = d
        d = multiset_diff(
            f"SELECT * FROM value_rows_for({pd_id}, (SELECT list(id) FROM entity),"
            " (SELECT list(id) FROM alternative))",
            f"SELECT * FROM value_rows WHERE parameter_definition_id = {pd_id}")
        if d[:2] != (0, 0):
            bad_vr[f"{cls}.{par}"] = d
        for name in names:
            q = name.replace("'", "''")
            for alt in [r[0] for r in allrows(
                    "SELECT DISTINCT alternative FROM read_parameter(?, ?) WHERE entity = ?",
                    cls, par, name)]:
                a = alt.replace("'", "''")
                d = multiset_diff(
                    f"SELECT * FROM read_value('{cls}', '{par}', '{q}', '{a.upper()}')",
                    f"SELECT * FROM read_parameter('{cls}', '{par}')"
                    f" WHERE entity = '{q}' AND alternative = '{a}'")
                n_points += 1
                if d[:2] != (0, 0) or d[2] == 0:
                    bad_pt[f"{cls}.{par}/{name}/{alt}"] = d
    check(f"point reads: read_values == read_parameter over all {len(params)} parameters"
          f" with values ({n_rows} rows, case-folded names, alternatives omitted)",
          not bad_rv and len(params) >= 10, str(bad_rv))
    check("point reads: value_rows_for == value_rows for every parameter (all ids)",
          not bad_vr, str(bad_vr))
    check(f"point reads: read_value == read_parameter filtered, for each of the"
          f" {n_points} current values", not bad_pt and n_points >= 15, str(bad_pt))

    # Period end bounds (read_surface_contract_PLAN A-D3): read_parameter /
    # read_value(s) append idx1_end_ts..idx4_end_ts, resolved_value_rows
    # appends the ordinal, coordinate and end columns; both equal value_rows'.
    end_cols = ("idx1_end_ts, idx2_end_ts, idx3_end_ts, idx4_end_ts, idx1_ts, idx2_ts,"
                " v_float, v_int, v_str")
    bad_end, n_end = {}, 0
    for cls, par, pd_id in params:
        d = multiset_diff(
            f"SELECT {end_cols} FROM read_parameter('{cls}', '{par}')",
            f"SELECT {end_cols} FROM value_rows vr"
            " JOIN entity e ON e.id = vr.entity_id AND e.valid_to_commit IS NULL"
            " JOIN alternative al ON al.id = vr.alternative_id AND al.valid_to_commit IS NULL"
            f" WHERE vr.parameter_definition_id = {pd_id}")
        if d[:2] != (0, 0):
            bad_end[f"{cls}.{par}"] = d
        n_end += one(f"SELECT count(*) FROM read_parameter('{cls}', '{par}')"
                     " WHERE idx1_end_ts IS NOT NULL OR idx2_end_ts IS NOT NULL")[0]
    check(f"read surface: read_parameter's appended idxN_end_ts == value_rows' ({n_end}"
          " rows with a period end)", not bad_end and n_end > 0, str(bad_end))
    rp_cols = [c for c, _ in described("SELECT * FROM read_parameter('node', 'inflow_forecast')")]
    rv_cols = [c for c, _ in described("SELECT * FROM resolved_value_rows('x')")]
    check("read surface: the end bounds (and resolved_value_rows' ordinal/coord/end columns)"
          " are appended after the value columns",
          rp_cols[24:] == ["v_float", "v_int", "v_bool", "v_str", "v_datetime", "v_dur_months",
                           "v_dur_micros", "idx1_end_ts", "idx2_end_ts", "idx3_end_ts",
                           "idx4_end_ts"]
          and rv_cols[-13:-1] == [f"idx{i}_{k}" for k in ("ordinal", "coord", "end_ts")
                                  for i in range(1, 5)]
          and rv_cols[-1] == "active"
          and rv_cols[:27][-1] == "v_dur_micros", f"{rp_cols} {rv_cols}")
    resolved_ok = one("""
        WITH r AS (SELECT * FROM resolved_value_rows(
                     (SELECT name FROM scenario WHERE valid_to_commit IS NULL ORDER BY id LIMIT 1)))
        SELECT count(*), count(*) FILTER (WHERE tier <> 'scalar' AND idx1_ordinal IS NULL)
        FROM r""")
    check(f"read surface: resolved_value_rows carries idx1_ordinal for every indexed row"
          f" ({resolved_ok[0]} rows)", resolved_ok[0] > 0 and resolved_ok[1] == 0, str(resolved_ok))

    # =======================================================================
    # Axis rendering (axis_position_cost_PLAN; engine_rules §7): read paths
    # compute parametric coordinates with the axis_param_* scalar macros and
    # join stored positions only for the axes in use. The full drift guard
    # (bit-level, against the frozen pre-change text) is
    # crates/nodal-db-core/tests/axis_render_equality.rs; the shape guards are
    # tests/axis_render_scaling.rs.
    # =======================================================================
    have = {r[0]: r[1] for r in allrows(
        "SELECT DISTINCT function_name, function_type FROM duckdb_functions() WHERE NOT internal"
        " AND function_name IN ('axis_param_ts', 'axis_param_num', 'axis_param_coord',"
        " 'axis_position_stored_in_use')")}
    views = {r[0] for r in allrows(
        "SELECT view_name FROM duckdb_views() WHERE NOT internal"
        " AND view_name IN ('axis_parametric', 'axis_position_stored', 'axis_position')")}
    check("axis rendering: the scalar macros, the in-use table macro and the helper views exist",
          have == {"axis_param_ts": "macro", "axis_param_num": "macro",
                   "axis_param_coord": "macro", "axis_position_stored_in_use": "table_macro"}
          and len(views) == 3, f"{have} {views}")
    # The step_months = 0 fast path of axis_param_ts drops only `+ to_months(0)`:
    # bit-identical to the general expression over random starts (years 1 to
    # ~9000), steps (+-5e11 us, incl. sub-second and negative) and positions.
    d = one("""
        WITH r AS (
          SELECT TIMESTAMP '0001-01-01' + to_microseconds((hash(i, 1) % 280000000000000000)::BIGINT) AS st,
                 ((hash(i, 2) % 1000000000001)::BIGINT - 500000000000) // (1 + (hash(i, 3) % 1000)::BIGINT) AS mu,
                 (hash(i, 4) % 20000)::INTEGER AS pos
          FROM range(200000) t(i))
        SELECT count(*) FILTER (WHERE axis_param_ts(st, 0, mu, pos)
                                IS DISTINCT FROM st + to_months(0 * pos) + to_microseconds(mu * pos)),
               count(*) FILTER (WHERE axis_param_ts(st, 0, mu, pos)
                                IS DISTINCT FROM st + to_months(0) + to_microseconds(mu * pos)),
               count(*)
        FROM r
        WHERE st + to_microseconds(mu * pos) BETWEEN TIMESTAMP '0001-01-01' AND TIMESTAMP '9999-12-31'""")
    check("axis rendering: the step_months = 0 fast path is bit-identical to the general"
          f" expression ({d[2]} random (start, micros step, pos))", d[0] == 0 and d[1] == 0
          and d[2] > 100000, str(d))
    # The in-use set: unused axes contribute no stored positions.
    # An unused stored axis is added in a rolled-back transaction, so the
    # filter has something to drop. (The NULL axis ids of lower ranks are
    # dropped from the NOT IN list: one NULL there makes the predicate NULL
    # for every row, and the check vacuous.)
    con.execute("BEGIN")
    con.execute("""INSERT INTO axis (id, kind, length, content_hash) VALUES (990001, 'datetime', 2, 990001);
                   INSERT INTO axis_datetime VALUES (990001, 0, TIMESTAMP '1990-01-01'),
                                                    (990001, 1, TIMESTAMP '1991-01-01')""")
    n_unused = one("""SELECT count(*) FROM axis_position_stored_in_use(NULL)
                      WHERE axis_id NOT IN (SELECT a FROM (
                          SELECT axis1_id AS a FROM value_long WHERE valid_to_commit IS NULL
                          UNION SELECT axis2_id FROM value_long WHERE valid_to_commit IS NULL
                          UNION SELECT axis3_id FROM value_long WHERE valid_to_commit IS NULL
                          UNION SELECT axis4_id FROM value_long WHERE valid_to_commit IS NULL
                          UNION SELECT axis1_id FROM value_array UNION SELECT axis2_id FROM value_array
                          UNION SELECT axis3_id FROM value_array UNION SELECT axis4_id FROM value_array)
                        WHERE a IS NOT NULL)""")[0]
    n_stored = one("SELECT count(*) FROM axis_position_stored")[0]
    n_in_use = one("SELECT count(*) FROM axis_position_stored_in_use(NULL)")[0]
    con.execute("ROLLBACK")
    check("axis rendering: axis_position_stored_in_use(NULL) holds only axes current values use",
          n_unused == 0 and 0 < n_in_use < n_stored,
          f"unused={n_unused} in_use={n_in_use} stored={n_stored}")

    # =======================================================================
    # Erasure marker + the as-of guard (erasure_compaction_plan §1, decisions
    # D-E1/D-E3 2026-09-19). The marker CHECK trio is exercised, then a marker
    # is planted raw and the FULL consumer-shape sweep of acceptance 3 runs
    # over all 32 as-of macros (31 one-argument `*_asof(c)` macros and the
    # point form value_array_asof_for): the guard must fire under a bare SELECT *,
    # count(*), a pruned projection, AND a join — and must stay silent without
    # a marker and at/after the marker commit. This sweep is the PERMANENT
    # engine-upgrade tripwire (the guard's soundness rests on optimizer
    # behavior: filter expressions are not prunable, projection-riding guards
    # are — see 110_views_history.sql); never remove it.
    # =======================================================================

    # CHECK trio: exactly one scope column, matching the kind tag.
    expect_constraint(
        "erasure_marker: kind='alternative' without alternative_id rejected",
        "INSERT INTO erasure_marker (kind, at_commit, rows_removed)"
        " VALUES ('alternative', ?, 0)", [c3])
    expect_constraint(
        "erasure_marker: alternative_id on a kind='horizon' marker rejected",
        "INSERT INTO erasure_marker (kind, alternative_id, horizon_commit, at_commit, rows_removed)"
        " VALUES ('horizon', ?, ?, ?, 0)", [base, c3, c3])
    expect_constraint(
        "erasure_marker: kind='entity' without entity_id rejected",
        "INSERT INTO erasure_marker (kind, at_commit, rows_removed)"
        " VALUES ('entity', ?, 0)", [c3])
    # The kind tag is extensible by DDL edit only (widen the IN-list when a
    # grain ships) — an unknown string is unrepresentable, never silently inert.
    expect_constraint(
        "erasure_marker: unknown kind tag rejected (extensible by DDL edit only)",
        "INSERT INTO erasure_marker (kind, at_commit, rows_removed)"
        " VALUES ('poison', ?, 0)", [c3])

    asof_macros = [
        "database_property_asof", "metadata_pair_asof", "source_asof", "license_asof",
        "source_license_asof", "metadata_role_asof", "object_metadata_link_asof",
        "value_metadata_link_asof", "entity_class_asof", "class_set_asof", "class_set_member_asof",
        "entity_class_dimension_asof", "relevance_rule_asof", "entity_asof", "entity_location_asof", "entity_layout_asof",
        "entity_element_asof", "alternative_asof", "scenario_asof",
        "scenario_alternative_asof", "entity_alternative_asof",
        "units_of_measure_asof", "parameter_value_list_asof", "list_value_asof",
        "parameter_definition_asof", "entity_parameter_unit_asof",
        "parameter_type_asof", "parameter_type_dimension_asof", "display_mode_asof",
        "entity_class_display_mode_asof", "direction_rule_asof", "semantic_annotation_asof",
        "value_scalar_asof", "value_long_asof", "value_array_asof",
        "definition_value_scalar_asof", "definition_value_long_asof",
        "definition_value_array_asof"]
    # Each macro's call at commit c. The point form takes one value's key
    # after c (fast_point_reads_PLAN §5.3): a current array of the `base`
    # alternative, so its content survives the planted marker below and only
    # the guard can make it raise.
    pt_key = one("SELECT parameter_definition_id, entity_id, alternative_id"
                 " FROM value_array WHERE alternative_id = ? ORDER BY array_id LIMIT 1",
                 base)
    asof_calls = {m: (lambda c, m=m: f"{m}({c})") for m in asof_macros}
    asof_calls["value_array_asof_for"] = (
        lambda c: "value_array_asof_for({}, {}, {}, {})".format(c, *pt_key))
    # The named value-link read joins the guarded mirrors (no column parity:
    # it is a named read, its commit column is linked_at_commit).
    asof_calls["value_metadata_asof_named"] = lambda c: f"value_metadata_asof_named({c})"

    def guard_shapes(m, c):
        # The B1 consumer shapes: bare, aggregate (projection fully pruned),
        # column-pruned constant projection, join into another relation
        # (every macro exposes valid_from_commit).
        call = asof_calls[m](c)
        col = "linked_at_commit" if m == "value_metadata_asof_named" else "valid_from_commit"
        return [
            f"SELECT * FROM {call}",
            f"SELECT count(*) FROM {call}",
            f"SELECT 1 FROM {call}",
            f'SELECT count(*) FROM {call} t JOIN "commit" cm'
            f" ON cm.id = t.{col}"]

    def guard_sweep(c):
        """Per macro: 'error' if all shapes fail loudly on the guard,
        'silent' if all succeed, else the offending shape."""
        out = {}
        for m in asof_calls:
            verdicts = set()
            for shape in guard_shapes(m, c):
                try:
                    con.execute(shape).fetchall()
                    verdicts.add("silent")
                except duckdb.Error as e:
                    verdicts.add("error" if "unreliable" in str(e) else f"BAD:{e}")
            out[m] = verdicts.pop() if len(verdicts) == 1 else f"mixed:{verdicts}"
        return out

    # The hardcoded sweep list must equal the live catalog's census of table
    # macros with `_asof` anywhere in the name (`*_asof` and the point form
    # value_array_asof_for) — a new as-of macro that skips the guard sweep (or
    # a renamed one that silently drops out of it) fails HERE, not never.
    # `value_timeline` / `history_untrusted_span` are views, not macros, and
    # do not match; there are no other exclusions.
    census = sorted(r[0] for r in allrows(
        "SELECT DISTINCT function_name FROM duckdb_functions()"
        " WHERE NOT internal AND function_type = 'table_macro'"
        " AND contains(function_name, '_asof')"))
    check("erasure guard: sweep list == catalog census of as-of table macros"
          " (38, no stragglers)",
          census == sorted(asof_calls), str(set(census) ^ set(asof_calls)))

    # Column parity: every *_asof macro projects every real (non-generated)
    # column of its base table, in table order. value_array_asof mirrors the
    # `_hist` layout (live columns plus the two history columns), so its base
    # is value_array_hist. The one exception: the stable point form
    # value_array_asof_for leaves out the storage accelerator content_hash.
    def real_cols(table):
        return [r[0] for r in allrows(
            "SELECT column_name FROM information_schema.columns"
            " WHERE table_name = ? AND is_generated = 'NEVER' ORDER BY ordinal_position",
            table)]

    drift = {}
    for m in asof_calls:
        if m == "value_metadata_asof_named":
            continue
        base_table = ("value_array_hist" if m in ("value_array_asof", "value_array_asof_for")
                      else m[:-len("_asof")])
        cols = [r[0] for r in allrows(f"DESCRIBE SELECT * FROM {asof_calls[m](1)}")]
        want_cols = real_cols(base_table)
        if m == "value_array_asof_for":
            want_cols = [c for c in want_cols if c != "content_hash"]
        if cols != want_cols:
            drift[m] = cols
    check("as-of macros: each projects every real column of its base table, in order",
          not drift, str(drift))

    c_latest = one('SELECT max(id) FROM "commit"')[0]

    # The point form equals value_array_asof(c) filtered to the key, for
    # every key that ever had an array and every commit (replaced values,
    # deletes and the pre-image history of this database).
    keys = allrows("SELECT DISTINCT parameter_definition_id, entity_id, alternative_id FROM"
                   " (SELECT parameter_definition_id, entity_id, alternative_id FROM value_array"
                   "  UNION ALL SELECT parameter_definition_id, entity_id, alternative_id"
                   "  FROM value_array_hist)")
    # asof_for's columns: the mirror's minus content_hash (by name, in order).
    for_cols = ", ".join(r[0] for r in allrows(
        "DESCRIBE SELECT * FROM value_array_asof_for(0, -1, -1, -1)"))
    bad_asof, hits = {}, 0
    for pd_k, e_k, a_k in keys:
        for c in range(0, c_latest + 2):
            got = (f"SELECT * FROM value_array_asof_for({c}, {pd_k}, {e_k}, {a_k})")
            want = (f"SELECT {for_cols} FROM value_array_asof({c})"
                    f" WHERE parameter_definition_id = {pd_k}"
                    f" AND entity_id = {e_k} AND alternative_id = {a_k}")
            d = multiset_diff(got, want)
            hits += d[2] > 0
            if d[:2] != (0, 0):
                bad_asof[(c, pd_k, e_k, a_k)] = d
    n_hist = one("SELECT count(*) FROM value_array_hist")[0]
    check(f"as-of point: value_array_asof_for == value_array_asof(c) for each of {len(keys)}"
          f" array keys at every commit ({hits} non-empty reads, {n_hist} hist rows)",
          not bad_asof and hits > len(keys) and n_hist > 0, str(bad_asof))

    sweep = guard_sweep(c_latest)
    check("erasure guard: all 32 as-of macros silent in every shape on a"
          " marker-free database",
          all(v == "silent" for v in sweep.values()),
          str({m: v for m, v in sweep.items() if v != "silent"}))

    # Plant an erasure marker raw (the marker is append-only by convention —
    # this is the smoke suite's usual plant-assert-clean pattern; the Rust
    # suite exercises the real erase primitive end-to-end).
    con.execute("BEGIN")
    c_erase = new_commit(con, "hostile: planted erasure marker")
    con.execute("INSERT INTO erasure_marker (kind, alternative_id, at_commit,"
                " rows_removed, bytes_estimate, note)"
                " VALUES ('alternative', ?, ?, 0, 0, 'smoke plant')", [high, c_erase])
    con.execute("COMMIT")

    sweep = guard_sweep(c_erase - 1)
    for m in asof_calls:
        check(f"erasure guard: {m} fails loudly before the marker in ALL"
              f" consumer shapes", sweep[m] == "error", str(sweep[m]))
    sweep = guard_sweep(c_erase)
    check("erasure guard: all 32 macros exact and silent AT the marker commit",
          all(v == "silent" for v in sweep.values()),
          str({m: v for m, v in sweep.items() if v != "silent"}))

    ae = allrows("SELECT kind, scope_name, scope_unresolved, at_commit,"
                 " last_unreliable_asof FROM audit_erasure")
    check("audit_erasure: marker inventory resolves scope to the retained"
          " identity and reports the unreliable as-of range",
          ae == [("alternative", "high", False, c_erase, c_erase - 1)], str(ae))

    # The marker is deliberately KEPT (not cleaned up like the hostile plants):
    # the final all-audits sweep below must hold on a database in the erased
    # state — markers are permanent by contract, so "clean" must mean clean
    # WITH a marker present. (The marker-free direction was asserted by the
    # control sweep above, before the plant.)

    # ---- everything green again after the hostile section's cleanups
    final_sweep = ["audit_dangling_ref", "audit_history_tiling", "audit_array_integrity",
                 "audit_type_conformance", "audit_index_accelerator",
                 "audit_cross_tier_duplicate",
                 "audit_class_set_entity_name_dup", "audit_entity_tuple_dup",
                 "audit_element_class_mismatch",
                 "audit_element_arity", "audit_value_class_mismatch",
                 "audit_value_list_membership", "audit_scenario_empty",
                 "audit_required_class_empty", "audit_axis_integrity",
                 "audit_array_payload_xor", "audit_position_range",
                 "audit_value_link_version",
                 "audit_requires_cycle", "audit_excludes_violation", "audit_requires_violation",
                 "audit_group_cycle", "audit_relevance_violation",
                 "audit_dangling_semantic_ref",
                 "audit_array_id_coherence", "audit_long_value_coherence"]
    for view in final_sweep:
        n = one(f"SELECT count(*) FROM {view}")[0]
        check(f"final: {view} clean after hostile section", n == 0, f"n={n}")

    # Every audit_* view in the catalog must be in the final sweep (or be a
    # report view) — the next audit cannot silently miss the sweeps.
    # report views: never "clean" by row count (asserted elsewhere by content)
    report_views = {"audit_health", "audit_erasure", "audit_tier_intent",
                    "audit_entity_alternative_redundant", "audit_missing_required_value",
                    "audit_license_non_spdx"}
    catalog = {r[0] for r in allrows(
        "SELECT view_name FROM duckdb_views() WHERE NOT internal"
        " AND view_name LIKE 'audit\\_%' ESCAPE '\\'")}
    missing = sorted(catalog - set(final_sweep) - report_views)
    check("final: every audit_* view is in the final sweep or a known report view",
          not missing, str(missing))

    # ---- the erasure marker survived to the end WITH every audit clean above,
    # and the guard is still armed (permanent-marker contract).
    n_mark = one("SELECT count(*) FROM erasure_marker")[0]
    try:
        con.execute(f"SELECT count(*) FROM value_scalar_asof({c_erase - 1})").fetchall()
        armed = False
    except duckdb.Error as e:
        armed = "unreliable" in str(e)
    check("erasure guard: marker retained through the final audit sweep and"
          " still refusing pre-marker as-of", n_mark == 1 and armed,
          f"markers={n_mark} armed={armed}")

    # ---- DB-identity: stable for the lifetime of the database — still the one
    # current row minted at init, byte-identical after the whole smoke flow.
    rows = allrows(ident_sql)
    check("db_identity: single current row, unchanged across the whole suite",
          rows == [(dbid,)], str(rows))

    # ---- the read-surface version marker (130_read_surface.sql) is the
    # build's, parsed by the same code the docs generator uses.
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "scripts" / "docs"))
    import gen_schema
    major, revision = gen_schema.build_surface_version()
    got = one("SELECT contract_major, revision, length(ddl_hash) FROM nodal_read_surface()")
    check("read surface: nodal_read_surface() == 130_read_surface.sql's version",
          got == (major, revision, 16), str(got))

    con.close()

    contract_gate_checks(gen_schema)
    horizon_and_binding_checks(workdir)
    activation_checks(workdir)

    n_fail = RESULTS.count(False)
    print(f"\n{len(RESULTS)} checks, {n_fail} failures")
    sys.exit(1 if n_fail else 0)


def contract_gate_checks(gen_schema):
    """The read-surface contract gate (scripts/docs/gen_schema.py
    contract_gate) on synthetic listings: a renamed stable column, a removed
    stable object, a changed parameter list and a removed mirror need a
    contract_major bump; a changed mirror needs a SCHEMA_VERSION bump;
    appended columns, new objects and advisory changes pass."""
    text = gen_schema.CONTRACT_TSV.read_text(encoding="utf-8")
    major, sv, objs = gen_schema.parse_contract(text)
    check("contract gate: the committed listing parses (header and objects)",
          major is not None and sv == schema_build.SCHEMA_VERSION and len(objs) > 100,
          f"{major} {sv} {len(objs)}")

    def mutate(fn):
        new = {k: (c, kd, list(p), list(cols)) for k, (c, kd, p, cols) in objs.items()}
        fn(new)
        return new

    def renamed(new):
        c, k, p, cols = new["read_parameter"]
        cols[0] = ("entity_name", cols[0][1])

    def retyped(new):
        c, k, p, cols = new["value_rows"]
        cols[5] = (cols[5][0], "BIGINT")

    def appended(new):
        new["read_parameter"][3].append(("parameter_type_id", "BIGINT"))
        new["brand_new_view"] = ("stable", "view", [], [("x", "INTEGER")])
        new["audit_health"][3].pop()

    def mirror_changed(new):
        new["entity_current"][3].append(("extra", "INTEGER"))

    def removed(new):
        del new["read_values"]

    def mirror_removed(new):
        del new["entity_asof"]

    def mirror_retagged(new):
        new["entity_current"] = ("internal", *new["entity_current"][1:])

    def reparam(new):
        new["scenario_diff"] = (*new["scenario_diff"][:2], ["a"], new["scenario_diff"][3])

    # the base tables behind the listing's mirrors (every versioned table)
    base_tables = {gen_schema.mirror_base(n) for n, (c, *_r) in objs.items()
                   if c == "mirror"} - {None}

    def gate(new, m=major, tables=base_tables):
        return gen_schema.contract_gate(text, new, m, tables)
    for name, fn in (("renaming a stable column", renamed), ("retyping a stable column", retyped),
                     ("removing a stable object", removed),
                     ("changing a stable parameter list", reparam)):
        problems = gate(mutate(fn))
        check(f"contract gate: {name} without a major bump fails",
              any("contract_major" in p for p in problems), str(problems))
        problems = gate(mutate(fn), major + 1)
        check(f"contract gate: {name} with a major bump passes", not problems, str(problems))
    def param_appended(new):
        c, k, p, cols = new["read_parameter"]
        new["read_parameter"] = (c, k, p + ["extra_flag"], cols)
    problems = gen_schema.contract_gate(text, mutate(param_appended), major, base_tables,
                                        {"read_parameter": {"extra_flag"}})
    check("contract gate: a defaulted parameter appended to a stable macro passes",
          not problems, str(problems))
    problems = gen_schema.contract_gate(text, mutate(param_appended), major, base_tables, {})
    check("contract gate: an appended parameter without a default needs a major bump",
          any("contract_major" in p for p in problems), str(problems))
    def default_flipped(new):
        c, k, p, cols = new["read_parameter"]
        new["read_parameter"] = (c, k, [x.replace("drop_cleared:=FALSE", "drop_cleared:=TRUE")
                                        for x in p], cols)

    def default_removed(new):
        c, k, p, cols = new["read_value"]
        new["read_value"] = (c, k, [x.split(":=")[0] for x in p], cols)
    check("contract gate: the listing records defaults (name:=default)",
          "drop_cleared:=FALSE" in objs["read_parameter"][2]
          and "alternative_name:=NULL" in objs["read_value"][2],
          str(objs["read_parameter"][2]))
    for label, fn in (("changing", default_flipped), ("removing", default_removed)):
        problems = gate(mutate(fn))
        check(f"contract gate: {label} a parameter default needs a major bump",
              any("contract_major" in p for p in problems), str(problems))
    check("contract gate: the DDL's defaulted parameters are found",
          "drop_cleared" in gen_schema.defaulted_params().get("read_parameter", set())
          and "alternative_name" in gen_schema.defaulted_params().get("read_value", set()),
          str(gen_schema.defaulted_params().get("read_parameter")))
    problems = gate(mutate(appended))
    check("contract gate: appended columns, a new object and an advisory change pass",
          not problems, str(problems))
    problems = gate(mutate(mirror_removed), tables=base_tables - {"entity"})
    check("contract gate: a mirror removed with its table without a SCHEMA_VERSION bump fails",
          any("SCHEMA_VERSION" in p for p in problems)
          and not any("contract_major" in p for p in problems), str(problems))
    problems = gate(mutate(mirror_removed))
    check("contract gate: a mirror removed while its table remains needs a major bump",
          any("contract_major" in p for p in problems), str(problems))
    problems = gate(mutate(mirror_retagged))
    check("contract gate: a mirror retagged internal while its table remains needs a major bump",
          any("contract_major" in p for p in problems), str(problems))
    check("contract gate: a mirror name without _current/_asof gets no lenient treatment",
          gen_schema.mirror_base("entity") is None
          and gen_schema.classify_change(
              {"entity": ("mirror", "view", [], [])}, {}, base_tables)[0] != [],
          "")
    problems = gate(mutate(mirror_changed))
    check("contract gate: a changed mirror without a SCHEMA_VERSION bump fails",
          any("SCHEMA_VERSION" in p for p in problems), str(problems))
    check("contract gate: the unchanged listing passes", not gate(objs), str(gate(objs)))


if __name__ == "__main__":
    main()
