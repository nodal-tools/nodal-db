"""The stub file ``nodal_db.pyi`` against the built module: the same names, the
same parameters with the same defaults, the same bases and, for an error that
is easily raised, the same attributes."""

import ast
import importlib.resources
import inspect
from pathlib import Path

import nodal_db
import pytest

STUB = Path(__file__).parents[1] / "nodal_db.pyi"
TREE = ast.parse(STUB.read_text(encoding="utf-8"))
PUBLIC = {node.name: node for node in TREE.body
          if isinstance(node, ast.ClassDef) and not node.name.startswith("_")}
# What Python gives every class, or what needs no stub.
IMPLIED = {"__new__", "__doc__", "__module__", "__repr__"}


def stub_names(body):
    for node in body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            yield node.name
        elif isinstance(node, ast.AnnAssign):
            yield node.target.id


def stub_parameters(node):
    """(name, kind, default) of each parameter."""
    a = node.args
    first = [*a.posonlyargs, *a.args]
    defaults = [None] * (len(first) - len(a.defaults)) + a.defaults
    out = [(p.arg, "either", d) for p, d in zip(first, defaults, strict=True)]
    out += [(p.arg, "keyword", d) for p, d in zip(a.kwonlyargs, a.kw_defaults, strict=True)]
    if a.kwarg:
        out.append((a.kwarg.arg, "rest", None))
    return [(n, k, "-" if d is None else ast.literal_eval(d)) for n, k, d in out]


def built_parameters(function):
    P = inspect.Parameter
    kinds = {P.POSITIONAL_ONLY: "either", P.POSITIONAL_OR_KEYWORD: "either",
             P.KEYWORD_ONLY: "keyword", P.VAR_KEYWORD: "rest"}
    return [(p.name, kinds[p.kind], "-" if p.default is P.empty else p.default)
            for p in inspect.signature(function).parameters.values()]


def same_signature(node, function):
    stub, built = stub_parameters(node), built_parameters(function)
    assert [p[:2] for p in stub] == [p[:2] for p in built], node.name
    for (name, _, in_stub), (_, _, in_module) in zip(stub, built, strict=True):
        # The module shows `...` for a default that is no plain literal.
        assert in_stub == in_module or (in_module is ... and in_stub != "-"), (node.name, name)


def test_the_stub_has_the_names_of_the_module():
    public = {n for n in stub_names(TREE.body) if not n.startswith("_")}
    assert public | {"__version__", "__build_commit__"} == set(nodal_db.__all__)


def test_functions():
    for node in TREE.body:
        if isinstance(node, ast.FunctionDef):
            same_signature(node, getattr(nodal_db, node.name))


@pytest.mark.parametrize("name", PUBLIC)
def test_class(name):
    node, built = PUBLIC[name], getattr(nodal_db, name)
    bases = [b.id for b in node.bases] or ["object"]
    assert bases == [b.__name__ for b in built.__bases__]
    if issubclass(built, BaseException):
        return
    members = {n for n in vars(built) if n not in IMPLIED}
    assert set(stub_names(node.body)) == members
    for member in node.body:
        value = vars(built)[member.name]
        if member.decorator_list:
            assert inspect.isgetsetdescriptor(value), member.name
        elif member.name not in {"__len__", "__iter__", "__next__"}:
            same_signature(member, value)


def test_attributes_of_an_error(tmp_path):
    path = tmp_path / "x.duckdb"
    path.write_bytes(b"")
    with pytest.raises(nodal_db.NotNodalDb) as e:
        nodal_db.open(path).reader()
    assert set(vars(e.value)) == set(stub_names(PUBLIC["NotNodalDb"].body))


def test_the_package_brings_its_types():
    files = importlib.resources.files(nodal_db)
    assert (files / "py.typed").is_file()
    assert (files / "__init__.pyi").read_text(encoding="utf-8") == STUB.read_text(
        encoding="utf-8")
