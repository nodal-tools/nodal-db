"""The reading functions in Python, and every example of the page
``docs/read_a_model.md``. What the functions answer is tested in the core
(``crates/nodal-db-core/tests/model_read.rs``).
"""

import inspect
import pathlib
import re

import pytest

import nodal_db

pl = pytest.importorskip("polars", reason="the [test] extra is not installed")

PAGE = pathlib.Path(__file__).parents[3] / "docs" / "read_a_model.md"


def run_page(monkeypatch, tmp_path):
    """Run the examples in order, as a reader of the page would."""
    monkeypatch.chdir(tmp_path)
    examples = re.findall(r"^```python\n(.*?)^```", PAGE.read_text("utf-8"), re.MULTILINE | re.DOTALL)
    names = {}
    for number, example in enumerate(examples, 1):
        exec(compile(example, f"{PAGE.name}, example {number}", "exec"), names)
    assert len(examples) >= 7
    return names


def test_the_examples_of_the_page(monkeypatch, tmp_path, capsys):
    names = run_page(monkeypatch, tmp_path)
    out = capsys.readouterr().out
    assert "no scenario latter" in out
    assert "plant__site" in out
    assert len(names["located"]) == 1


def test_tables_and_types(monkeypatch, tmp_path):
    db = run_page(monkeypatch, tmp_path)["db"]
    with db.reader() as r:
        s = r.structure()
        assert isinstance(s, nodal_db.Structure)
        assert repr(s).startswith("Structure(classes: 3 rows, class_sets: 0 rows, ")
        for name in (
            "classes class_sets parameters types value_lists list_members alternatives "
            "scenarios metadata"
        ).split():
            assert isinstance(getattr(s, name), nodal_db.ArrowTable), name
        assert pl.DataFrame(s.class_sets).schema["class_ids"] == pl.List(pl.Int64)
        assert pl.DataFrame(s.parameters).schema["v_datetime"] == pl.Datetime("us")
        activity = pl.DataFrame(r.activity())
        assert activity["active"].to_list() == [False]
        keys = pl.DataFrame(r.value_keys())
        assert keys["wins"].to_list() == [None] * 3
        assert keys.schema["wins"] == pl.Boolean
        assert keys.schema["rank"] == pl.Int32
        assert len(r.value_keys(classes=("site",))) == 0
        assert len(r.entities(classes=[])) == 0
    for method in (nodal_db.Reader.entities, nodal_db.Reader.value_keys):
        assert str(inspect.signature(method)) == "(self, /, scenario=None, classes=None)"


def test_errors_carry_the_facts(monkeypatch, tmp_path):
    db = run_page(monkeypatch, tmp_path)["db"]
    with db.reader() as r:
        for call in (r.entities, r.value_keys):
            with pytest.raises(nodal_db.UnknownName, match='no scenario "upp"') as e:
                call("upp")
            assert (e.value.kind, e.value.name) == ("scenario", "upp")
            assert isinstance(e.value, nodal_db.ApiError)
            with pytest.raises(nodal_db.UnknownName) as e:
                call(classes=["plant", "Plänt"])
            assert (e.value.kind, e.value.name) == ("class", "Plänt")
            for wrong in ("plant", 3, ["plant", 3]):
                with pytest.raises(nodal_db.ApiError, match="list of class names"):
                    call(classes=wrong)

    duckdb = pytest.importorskip("duckdb", reason="the [test] extra is not installed")
    with duckdb.connect(db.path) as con:
        con.execute("DELETE FROM entity WHERE name = 'coal'")
    with db.reader() as r:
        with pytest.raises(nodal_db.Inconsistent, match="capacity") as e:
            r.value_keys()
        keys = pl.DataFrame(r.query("SELECT id FROM parameter_definition"))["id"]
    assert isinstance(e.value, nodal_db.InternalError)
    assert e.value.what == "missing_owner"
    assert e.value.names == ["#1 / capacity / Base"]
    assert e.value.keys == [(keys[0], 1, 1)]
