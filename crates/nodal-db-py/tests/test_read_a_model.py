"""The reading functions in Python, without ``pyarrow`` too, and every example
of the page ``docs/read_a_model.md``. What the functions answer is tested in the core
(``crates/nodal-db-core/tests/model_read.rs``).
"""

import inspect
import pathlib
import re
import subprocess
import sys
import threading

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
    assert len(examples) >= 9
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
        assert keys["wins"].to_list() == [None] * 4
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
    assert e.value.problems == [{
        "kind": "value", "name": "#1 / capacity / Base", "class_name": "plant", "class_set": None,
        "parameter": "capacity", "entity": None, "alternative": "Base", "scenario": None,
        "position": None, "missing": {"entity": 1}, "key": (keys[0], 1, 1), "reason": None,
        "form": None, "value_kind": None,
    }]


def test_a_missing_class_says_of_what(monkeypatch, tmp_path):
    db = run_page(monkeypatch, tmp_path)["db"]
    duckdb = pytest.importorskip("duckdb", reason="the [test] extra is not installed")
    with duckdb.connect(db.path) as con:
        (site,) = con.execute("SELECT id FROM entity_class WHERE name = 'site'").fetchone()
        con.execute("DELETE FROM entity_class WHERE name = 'site'")
    with db.reader() as r, pytest.raises(nodal_db.Inconsistent) as e:
        r.structure()
    (problem,) = e.value.problems
    assert (e.value.what, e.value.keys) == ("missing_class", [])
    assert (problem["kind"], problem["class_name"], problem["position"], problem["missing"]) == (
        "dimension", "plant__site", 2, {"class": site})


def parts_of(r, keys, part_size=150_000):
    return [pl.DataFrame(table) for part in r.values(keys, part_size)
            for table in (part.scalars, part.series, part.entries, part.axes)]


def test_values_in_parts(monkeypatch, tmp_path):
    pa = pytest.importorskip("pyarrow", reason="the [test] extra is not installed")
    db = run_page(monkeypatch, tmp_path)["db"]
    with db.reader() as r:
        keys = r.value_keys()
        values = r.values(keys)
        assert isinstance(values, nodal_db.Values)
        assert iter(values) is values
        first = next(values)
        assert isinstance(first, nodal_db.ValuePart)
        assert repr(first) == (
            "ValuePart(scalars: 3 rows, series: 0 rows, entries: 0 rows, axes: 0 rows)"
        )
        r.structure()  # another call between two parts
        second = next(values)
        assert (len(second.series), len(second.axes), len(second.scalars)) == (1, 1, 0)
        with pytest.raises(StopIteration):
            next(values)
        assert len(list(r.values(keys, part_size=1))) == 4

        # Any Arrow table of keys: an ArrowTable, polars, pyarrow; small whole
        # numbers; other columns; no rows.
        whole = parts_of(r, keys)
        frame = pl.DataFrame(keys)
        small = frame.select(pl.col("^.*_id$").cast(pl.UInt16))
        batch = pl.DataFrame(keys).to_arrow().combine_chunks().to_batches()[0]
        for same in (frame, small, frame.reverse(), pl.concat([frame, frame]), frame.to_arrow(),
                     batch):
            for a, b in zip(parts_of(r, same), whole, strict=True):
                assert a.equals(b)
        assert parts_of(r, frame.clear()) == []
        assert parts_of(r, pa.table({k: pa.nulls(0) for k in small.columns})) == []

        for wrong, error, text in [
            (frame.drop("entity_id"), nodal_db.ApiError, 'no column "entity_id"'),
            (frame.with_columns(entity_id=pl.lit("x")), nodal_db.ApiError, "not whole numbers"),
            (small.with_columns(entity_id=pl.lit(None, pl.Int64)), nodal_db.ApiError, "is null"),
            ([1, 2, 3], TypeError, "expected an Arrow table"),
        ]:
            with pytest.raises(error, match=text):
                r.values(wrong)
        with pytest.raises(nodal_db.ApiError, match="part_size"):
            r.values(keys, part_size=0)
        with pytest.raises(nodal_db.UnknownName) as e:
            r.values(frame.with_columns(alternative_id=77))
        assert (e.value.kind, e.value.name) == ("key", "plant.coal / capacity / #77")
        left = r.values(keys)
        next(left)
    with pytest.raises(nodal_db.ApiError, match="closed"):
        next(left)
    signature = inspect.signature(nodal_db.Reader.values)
    assert str(signature) == "(self, /, keys, part_size=150000)"


def test_an_interrupt_between_parts(monkeypatch, tmp_path):
    db = run_page(monkeypatch, tmp_path)["db"]
    with db.reader() as r:
        values = r.values(r.value_keys(), part_size=1)
        next(values)
        stop = threading.Thread(target=r.interrupt)
        stop.start()
        stop.join()
        for _ in range(2):
            with pytest.raises(nodal_db.Interrupted):
                next(values)


def test_a_broken_value_is_named(monkeypatch, tmp_path):
    db = run_page(monkeypatch, tmp_path)["db"]
    duckdb = pytest.importorskip("duckdb", reason="the [test] extra is not installed")
    with duckdb.connect(db.path) as con:
        con.execute('UPDATE value_array SET "values" = "values"[:2]')
    with db.reader() as r:
        keys = pl.DataFrame(r.value_keys())
        with pytest.raises(nodal_db.Inconsistent, match="profile") as e:
            list(r.values(keys))
        assert e.value.what == "broken_value"
        assert e.value.names == ["plant.wind / profile / Base"]
        (problem,) = e.value.problems
        assert (problem["reason"], problem["form"]) == ("length", "series")
        bad = pl.DataFrame(e.value.keys, orient="row", schema=keys.columns[:3])
        rest = keys.join(bad, on=bad.columns, how="anti")
        assert sum(len(part.scalars) for part in r.values(rest)) == 3


WITHOUT_PYARROW = """
import sys
sys.modules["pyarrow"] = None  # every `import pyarrow` fails now
import nodal_db
names = {}
for example in sys.stdin.read().split("# next"):
    exec(example, names)
db, pl = names["db"], names["pl"]
print(db.read_surface_status()["status"], db.head_commit() > 0)
for call in (lambda: db.query("SELECT 1"), lambda: db.read_parameter("plant", "capacity", "Base"),
             lambda: db.read_values("plant", "capacity", ["coal"]), db.parameter_defaults):
    try:
        call()
    except ImportError as e:
        print(e)
try:
    db.write_parameter("plant", "capacity", "Base", [1], user="me")
except TypeError as e:
    print(e)
"""


def test_everything_but_four_methods_works_without_pyarrow(tmp_path):
    examples = re.findall(r"^```python\n(.*?)^```", PAGE.read_text("utf-8"), re.MULTILINE | re.DOTALL)
    done = subprocess.run([sys.executable, "-X", "utf8", "-c", WITHOUT_PYARROW],
                          input="# next".join(examples), cwd=tmp_path, capture_output=True,
                          text=True, encoding="utf-8", check=False)
    assert done.returncode == 0, done.stderr
    *_, status, query, parameter, values, defaults, wrong = done.stdout.strip().splitlines()
    assert status == "current True"
    for line, method in [(query, "query"), (parameter, "read_parameter"),
                         (values, "read_values"), (defaults, "parameter_defaults")]:
        assert line.startswith(f"Database.{method} returns a pyarrow object")
        assert "pip install 'nodal-db[pyarrow]'" in line
    assert wrong.startswith("expected an Arrow table")


def test_polars_tables_are_written_as_they_are(tmp_path):
    """Texts in every layout that Arrow has for them, in names, keys and values."""
    pa = pytest.importorskip("pyarrow", reason="the [test] extra is not installed")
    db = nodal_db.init(str(tmp_path / "m.duckdb"), default_alternative="Base")
    texts = {"entity": ["a", "a", "b"], "key": ["y", "x", "a longer text than twelve"],
             "value": ["1", "päivä", "another longer text"]}
    order = {"user": "me", "domains": {1: ["x", "y", texts["key"][2]]}}
    for name, layout in [("plain", pa.string()), ("large", pa.large_string()),
                         ("view", pa.string_view())]:
        table = pa.table({k: pa.array(v, layout) for k, v in texts.items()})
        db.write_parameter("unit", name, "Base", table, **order)
    db.write_parameter("unit", "polars", "Base", pl.DataFrame(texts), **order)
    db.write_parameter("unit", "batch", "Base", table.to_batches()[0], **order)
    with db.reader() as r:
        parts = list(r.values(r.value_keys()))
        entries = pl.concat([pl.DataFrame(p.entries) for p in parts])
        axes = pl.concat([pl.DataFrame(p.axes) for p in parts])
    found = [g["v_str"].to_list() for _, g in entries.group_by("parameter_id", maintain_order=True)]
    assert found == [["päivä", "1", "another longer text"]] * 5
    assert set(axes["texts"].explode()) == set(texts["key"])
