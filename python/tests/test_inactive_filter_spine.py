"""resolved_value_rows against spinedb_api's scenario filter (the oracle):
per scenario, the (class, entity, parameter) keys of the winners must be the
same — values of entities inactive in the scenario left out, including N-D
entities with an inactive element (inactive_filter_PLAN §1.1; owner decisions
2026-12-04).

1. A synthetic Spine database with every activation case of the filter
   (own rows by rank, rows outside the scenario, class defaults, N-D
   elements inactive by own row or default, the element rule over an own
   active row, nested N-D), imported with the generic importer.
2. FlexTool's own test database (``tests/fixtures/tests.json``, 90
   scenarios), when a FlexTool checkout is available: ``FLEXTOOL_ENGINE``
   or a sibling ``flextool-test`` / ``flextool-engine`` next to this repo.
   Skipped cleanly otherwise.

The synthetic source has no Spine groups (``entity_group``). The generic
importer maps them to ``X__X`` membership links, which are ordinary N-D
entities for activation (on by their class default, off with their group or
member); a group never switches its members off. Run as the other suites:
``.venv/bin/python -m pytest python/tests``.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

pytest.importorskip("spinedb_api")
pytest.importorskip("nodal_db")

from nodal_spine_import import Profile, SpineImporter  # noqa: E402


class _Profile(Profile):
    template_name = "inactive-filter-test"


def _url(path):
    return "sqlite:///" + str(path)


def _spine_keys(spine, scenario):
    """Keys of the spinedb_api scenario filter's winners (mapped API, as
    FlexTool reads), null winners left out (they import as cleared values,
    which resolved_value_rows omits)."""
    import spinedb_api as api
    from spinedb_api import DatabaseMapping

    with DatabaseMapping(_url(spine), upgrade=False) as db:
        api.filters.scenario_filter.scenario_filter_from_dict(
            db, api.filters.scenario_filter.scenario_filter_config(scenario))
        return {
            (pv["entity_class_name"], "__".join(pv["entity_byname"]),
             pv["parameter_definition_name"])
            for pv in db.find_parameter_values()
            if pv["type"] is not None and pv["value"] is not None
        }


def _nodal_keys(db, scenario, include_inactive=False):
    sql = ("SELECT DISTINCT entity_class, entity, parameter, active "
           f"FROM resolved_value_rows('{scenario}', include_inactive := {include_inactive})")
    return {(r["entity_class"], r["entity"], r["parameter"]): r["active"]
            for r in db.query(sql).read_all().to_pylist()}


def _compare_all(spine, out):
    import nodal_db

    db = nodal_db.open(str(out))
    scenarios = [r["name"] for r in db.query(
        "SELECT name FROM scenario WHERE valid_to_commit IS NULL ORDER BY name"
    ).read_all().to_pylist()]
    assert scenarios
    bad = {}
    for sc in scenarios:
        want = _spine_keys(spine, sc)
        got = _nodal_keys(db, sc)
        assert all(got.values()), sc  # default: only active rows
        if set(got) != want:
            bad[sc] = {"extra": sorted(set(got) - want)[:5],
                       "missing": sorted(want - set(got))[:5]}
    return db, scenarios, bad


def _matrix_spine(path):
    from spinedb_api import DatabaseMapping, to_database

    with DatabaseMapping(_url(path), create=True) as db:
        for a in ("lo", "hi", "out"):
            db.add_update_item("alternative", name=a)
        db.add_update_item("entity_class", name="u", active_by_default=True)
        db.add_update_item("entity_class", name="n", active_by_default=False)
        db.add_update_item("entity_class", name="u__n", dimension_name_list=("u", "n"))
        db.add_update_item("entity_class", name="u__u", dimension_name_list=("u", "u"))
        db.add_update_item("entity_class", name="nn", dimension_name_list=("n", "n"),
                           active_by_default=False)
        db.add_update_item("entity_class", name="un__u", dimension_name_list=("u__n", "u"))
        for c in ("u", "n", "u__n", "u__u", "nn", "un__u"):
            db.add_update_item("parameter_definition", entity_class_name=c, name="p")
        for e in ("uA", "uB", "uC", "uD", "uE", "uX"):
            db.add_update_item("entity", entity_class_name="u", entity_byname=(e,))
        for e in ("nA", "nB", "nC", "nD"):
            db.add_update_item("entity", entity_class_name="n", entity_byname=(e,))
        for c, els in (("u__n", ("uX", "nB")), ("u__n", ("uX", "nA")), ("u__n", ("uA", "nB")),
                       ("u__u", ("uX", "uC")), ("u__u", ("uX", "uA")), ("u__u", ("uX", "uE")),
                       ("nn", ("nB", "nB")), ("un__u", ("uX__nA", "uX")),
                       ("un__u", ("uX__nB", "uX"))):
            db.add_update_item("entity", entity_class_name=c, element_name_list=els)

        def act(c, byname, alt, on):
            db.add_update_item("entity_alternative", entity_class_name=c, entity_byname=byname,
                               alternative_name=alt, active=on)
        act("u", ("uA",), "hi", False)                                  # inactive by rank
        act("u", ("uA",), "lo", True)
        act("u", ("uB",), "hi", True)                                   # active by rank
        act("u", ("uB",), "lo", False)
        act("u", ("uD",), "out", False)                                 # outside: default
        act("u", ("uE",), "lo", False)
        act("n", ("nB",), "hi", True)
        act("n", ("nC",), "out", True)                                  # outside: default off
        act("n", ("nD",), "lo", True)
        act("n", ("nD",), "hi", False)
        act("u__u", ("uX", "uA"), "hi", True)    # own active, element inactive
        act("u__n", ("uX", "nA"), "hi", True)    # own active, element default-inactive
        act("un__u", ("uX", "nA", "uX"), "hi", True)  # nested
        v, t = to_database(1.0)
        for item in db.get_items("entity"):
            for alt in ("lo", "out"):
                db.add_update_item("parameter_value", entity_class_name=item["entity_class_name"],
                                   entity_byname=item["entity_byname"],
                                   parameter_definition_name="p", alternative_name=alt,
                                   value=v, type=t)
        for name, alts in (("S", ("lo", "hi")), ("S_lo", ("lo",)), ("S_rev", ("hi", "lo")),
                           ("S_out", ("out",))):
            db.add_update_item("scenario", name=name)
            for rank, a in enumerate(alts, start=1):
                db.add_update_item("scenario_alternative", scenario_name=name,
                                   alternative_name=a, rank=rank)
        db.commit_session("activation matrix")
    return path


def test_activation_matrix_matches_the_spine_scenario_filter(tmp_path):
    spine = _matrix_spine(tmp_path / "matrix.sqlite")
    rep = SpineImporter(str(spine), str(tmp_path / "matrix.duckdb"), _Profile(),
                        user="t", version="1").run()
    assert rep.counts["activation_rows"] > 0
    db, scenarios, bad = _compare_all(spine, tmp_path / "matrix.duckdb")
    assert scenarios == ["S", "S_lo", "S_out", "S_rev"]
    assert not bad, bad
    # the matrix exercises the rules: in S both own-inactive and element-
    # inactive entities are left out, and include_inactive brings them back
    s_default = _nodal_keys(db, "S")
    s_all = _nodal_keys(db, "S", include_inactive=True)
    off = {k[1] for k, active in s_all.items() if not active}
    assert {"uA", "uE", "nA", "nC", "nD", "uX__nA", "uA__nB", "uX__uA", "uX__uE",
            "nB__nB", "uX__nA__uX"} == off, off
    assert set(s_default) == {k for k, active in s_all.items() if active}


def _flextool_root():
    env = os.environ.get("FLEXTOOL_ENGINE")
    cands = [Path(env)] if env else []
    # siblings of the repository: of every ancestor of this file, so a
    # linked worktree (.claude/worktrees/X inside the main checkout) finds
    # them next to the main checkout too
    for parent in Path(__file__).resolve().parents[2:]:
        cands += [parent.parent / "flextool-test", parent.parent / "flextool-engine"]
    for c in cands:
        if (c / "tests" / "fixtures" / "tests.json").is_file() and (
                c / "flextool" / "update_flextool" / "fixture_schema.py").is_file():
            return c
    return None


def test_flextool_tests_fixture_matches_the_spine_scenario_filter(tmp_path, monkeypatch):
    root = _flextool_root()
    if root is None:
        pytest.skip("no FlexTool checkout (set FLEXTOOL_ENGINE)")
    monkeypatch.syspath_prepend(str(root))
    try:
        from flextool.update_flextool.fixture_schema import unpack_value
    except Exception as e:  # pragma: no cover - environment dependent
        pytest.skip(f"FlexTool not importable: {e}")
    from spinedb_api import DatabaseMapping, import_data

    spine = tmp_path / "tests.sqlite"
    data = json.loads((root / "tests" / "fixtures" / "tests.json").read_text(encoding="utf-8"))
    with DatabaseMapping(_url(spine), create=True) as db:
        _n, errors = import_data(db, unparse_value=unpack_value, **data)
        assert not errors, errors[:5]
        db.commit_session("fixture")
    SpineImporter(str(spine), str(tmp_path / "tests.duckdb"), _Profile(), user="t",
                  version="84").run()
    _db, scenarios, bad = _compare_all(spine, tmp_path / "tests.duckdb")
    assert len(scenarios) > 50
    assert not bad, bad
