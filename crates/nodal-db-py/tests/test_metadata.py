"""The metadata channel through the skin: `metadata=` op dicts, the
`value_metadata=` shorthand on `commit` and `write_parameter`, the
report's `metadata` / `value_links`, the typed `ValueMetadataUnstated`, and
the property reads. Marshaling only: the rules are the core's."""

import pyarrow as pa
import pytest

import nodal_db


@pytest.fixture
def db(tmp_path):
    return nodal_db.init(str(tmp_path / "m.duckdb"), default_alternative="Base")


def batch(entities, values):
    return pa.record_batch(
        {"entity": pa.array(entities, pa.string()), "value": pa.array(values, pa.float64())}
    )


VALUE_A = {"class": "node", "parameter": "p", "alternative": "Base", "entity": "a"}


def one(db, sql):
    return db.query(sql).read_all().to_pylist()[0]


def annotated(db):
    db.write_parameter("node", "p", "Base", batch(["a", "b"], [1.0, 2.0]), user="t")
    rep = db.commit(
        metadata=[
            {"op": "put_source", "source": "IEA",
             "fields": {"title": "World Energy Outlook", "issued": "2024-10-16"}},
            {"op": "put_license", "license": "CC-BY-4.0", "fields": {"spdx": True}},
            {"op": "set_source_licenses", "source": "IEA", "licenses": ["CC-BY-4.0"]},
            {"op": "put_role", "role": "primary_source"},
            {"op": "link", "subject": {"dataset": True}, "target": {"source": "IEA"},
             "role": "primary_source"},
            {"op": "link_value", "value": VALUE_A, "target": {"source": "IEA"}},
            {"op": "create_pair", "name": "keyword", "value": "grid"},
            {"op": "link", "subject": {"entity": ["node", "a"]},
             "target": {"pair": ["keyword", "grid"]}},
            {"op": "set_property", "key": "title", "value": "Nordic grid"},
        ],
        user="t",
    )
    return rep


def test_ops_and_report(db):
    rep = annotated(db)
    assert rep["commit_id"] > 0
    effects = [m["effect"] for m in rep["metadata"]]
    assert effects == ["created", "created", "updated"] + ["created"] * 6
    assert rep["metadata"][0]["kind"] == "source"
    assert rep["value_links"]["set"] == 1
    assert one(db, "SELECT target_name FROM value_metadata_named")["target_name"] == "IEA"
    assert one(db, "SELECT license FROM value_licenses")["license"] == "CC-BY-4.0"
    assert db.database_property("TITLE") == "Nordic grid"
    owners = {p["key"]: p["owner"] for p in db.database_properties()}
    assert owners["title"] == "user" and owners["schema_version"] == "core"
    # A repeat of the same items changes nothing: no commit.
    again = db.commit(
        metadata=[{"op": "put_source", "source": "IEA",
                   "fields": {"title": "World Energy Outlook", "issued": "2024-10-16"}}],
        user="t",
    )
    assert again["commit_id"] == 0
    assert again["metadata"][0]["effect"] == "no_op"
    assert [m["item_index"] for m in rep["metadata"]] == list(range(9))
    assert "index" not in rep["metadata"][0]


def test_effect_tags_are_one_vocabulary(db):
    """Structural and metadata outcomes spell every effect the same way
    (the documented set), "no_op" included."""
    documented = {"created", "renamed", "updated", "no_op", "cleared", "deleted",
                  "restricted", "dropped_by_delete"}
    rep = db.commit(
        structural=[{"op": "create_alternative", "name": "alt"},
                    {"op": "create_alternative", "name": "alt"}],
        metadata=[{"op": "put_role", "role": "r"}],
        user="t",
    )
    again = db.commit(metadata=[{"op": "put_role", "role": "r"}], user="t")
    s = [o["effect"] for o in rep["structural"]]
    m = [o["effect"] for o in rep["metadata"] + again["metadata"]]
    assert s == ["created", "no_op"] and m == ["created", "no_op"]
    assert set(s) | set(m) <= documented


def test_unstated_rewrite_is_a_typed_error_and_the_shorthand_states_it(db):
    annotated(db)
    with pytest.raises(nodal_db.ValueMetadataUnstated) as ei:
        db.write_parameter("node", "p", "Base", batch(["a"], [5.0]), user="t")
    assert ei.value.count == 1
    assert ei.value.sample == ["node.a / p / Base"]
    assert isinstance(ei.value, nodal_db.ApiError)
    rep = db.write_parameter("node", "p", "Base", batch(["a"], [5.0]), user="t",
                             value_metadata="keep")
    assert rep["value_links"]["kept"] == 1
    rep = db.commit(
        segments=[{"class": "node", "parameter": "p", "alternative": "Base",
                   "batch": batch(["a"], [6.0])}],
        value_metadata={"set": [{"source": "IEA"}, {"pair": ["keyword", "grid"]}]},
        user="t",
    )
    assert rep["value_links"]["kept"] == 1 and rep["value_links"]["set"] == 1
    rep = db.commit(
        segments=[{"class": "node", "parameter": "p", "alternative": "Base",
                   "batch": batch(["a"], [7.0])}],
        metadata=[{"op": "value_metadata", "scope": VALUE_A, "action": "clear"}],
        user="t",
    )
    assert rep["value_links"]["cleared"] == 2


def test_deletes_and_refusals(db):
    annotated(db)
    rep = db.commit(metadata=[{"op": "delete_source", "source": "IEA"}], user="t")
    out = rep["metadata"][0]
    assert out["effect"] == "restricted" and out["blockers"]
    rep = db.commit(
        metadata=[{"op": "delete_source", "source": "IEA", "cascade": True}], user="t")
    assert rep["metadata"][0]["effect"] == "deleted"
    assert rep["metadata"][0]["links_closed"] >= 2
    with pytest.raises(nodal_db.ApiError, match="PutRole"):
        db.commit(
            metadata=[{"op": "link", "subject": {"dataset": True},
                       "target": {"pair": ["keyword", "grid"]}, "role": "nope"}],
            user="t")
    with pytest.raises(nodal_db.ApiError, match="unknown op"):
        db.commit(metadata=[{"op": "frobnicate"}], user="t")
    with pytest.raises(nodal_db.ApiError, match="core-owned"):
        db.commit(metadata=[{"op": "set_property", "key": "schema_version",
                                     "value": "x"}], user="t")
    # The `nodal:` namespace is reserved for future core keys.
    with pytest.raises(nodal_db.ApiError, match="core-owned"):
        db.commit(metadata=[{"op": "set_property", "key": "Nodal:anything",
                                     "value": "x"}], user="t")


def role(db, cls):
    return one(db, f"SELECT role FROM entity_class_current WHERE name = '{cls}'")["role"]


def test_created_by_and_link_roles(db):
    created_by = db.database_property("created_by")
    assert created_by.startswith("nodal-db-core " + nodal_db.__version__), created_by
    commit = nodal_db.__build_commit__
    if commit is None:
        assert created_by.endswith("(dev)"), created_by
    else:
        assert created_by.endswith(f"(git {commit})"), created_by
    db.ensure_class("plant", user="t")
    db.ensure_class("gen", user="t")
    db.ensure_class("gen_plant", ["gen", "plant"], user="t")
    db.set_class_role("gen_plant", "requires", user="t")
    assert role(db, "gen_plant") == "requires"
    with pytest.raises(nodal_db.ApiError, match="role requires needs 2"):
        db.set_class_role("plant", "requires", user="t")
    with pytest.raises(nodal_db.ApiError, match="role excludes needs 2"):
        db.set_class_role("plant", "excludes", user="t")
    with pytest.raises(ValueError, match="plain"):
        db.set_class_role("plant", "refinement", user="t")
    db.set_class_role("gen_plant", "plain", user="t")
    assert role(db, "gen_plant") == "plain"
    assert db.database_property("refinement_classes") is None


def test_membership_roles(db):
    db.ensure_class("node", user="t")
    db.commit_structural([
        {"op": "create_class", "name": "region", "role": "group"},
        {"op": "create_class", "name": "region__node", "dims": ["region", "node"],
         "role": "membership"},
        {"op": "create_entity", "class": "region", "name": "r1"},
        {"op": "create_entity", "class": "node", "name": "n1"},
        {"op": "create_entity", "class": "region__node", "elements": ["r1", "n1"]},
    ], user="t")
    assert role(db, "region__node") == "membership"
    rows = db.query("SELECT member_names FROM group_member").read_all().to_pylist()
    assert rows == [{"member_names": ["n1"]}]
    with pytest.raises(nodal_db.ApiError, match="cannot have parameter definitions"):
        db.ensure_parameter("region__node", "share", user="t")
    with pytest.raises(nodal_db.ApiError, match="dimension 1 of membership class"):
        db.set_class_role("region", "plain", user="t")
    db.set_class_role("region__node", "membership_param", user="t")
    db.ensure_parameter("region__node", "share", user="t")
    with pytest.raises(nodal_db.ApiError, match="1 parameter definition"):
        db.set_class_role("region__node", "membership", user="t")
    with pytest.raises(ValueError, match="membership_param"):
        db.set_class_role("region__node", "member", user="t")


def test_relevance_rules(db):
    db.commit_structural([
        {"op": "create_class", "name": "unit"},
        {"op": "create_class", "name": "node"},
        {"op": "create_class", "name": "flowGroup", "role": "group"},
        {"op": "create_class", "name": "unit__inputNode", "dims": ["unit", "node"]},
        {"op": "create_class", "name": "flowGroup__unit__node",
         "dims": ["flowGroup", "unit", "node"], "role": "membership"},
        {"op": "create_entity", "class": "unit", "name": "u1"},
        {"op": "create_entity", "class": "unit", "name": "u9"},
        {"op": "create_entity", "class": "node", "name": "n1"},
        {"op": "create_entity", "class": "flowGroup", "name": "fg"},
        {"op": "create_entity", "class": "unit__inputNode", "elements": ["u1", "n1"]},
    ], user="t")
    db.set_relevance_rule("flowGroup__unit__node", [2, 3],
                          [{"class": "unit__inputNode", "positions": [1, 2]}], user="t")
    rows = db.query("SELECT positions, target_class FROM class_relevance").read_all().to_pylist()
    assert rows == [{"positions": [2, 3], "target_class": "unit__inputNode"}]
    r = db.commit_structural([{"op": "create_entity", "class": "flowGroup__unit__node",
                               "elements": ["fg", "u1", "n1"]}], user="t")
    assert r["commit_id"] > 0
    with pytest.raises(nodal_db.RelevanceViolation) as e:
        db.commit_structural([{"op": "create_entity", "class": "flowGroup__unit__node",
                               "elements": ["fg", "u9", "n1"]}], user="t")
    assert isinstance(e.value, nodal_db.ApiError)
    v = e.value.violations
    assert v == [{"class": "flowGroup__unit__node", "entity": "fg__u9__n1",
                  "positions": [2, 3], "elements": ["u9", "n1"],
                  "within": [("unit__inputNode", [1, 2])], "cause": "created"}]
    with pytest.raises(nodal_db.RelevanceViolation) as e:
        db.commit(object_deletes=[{"kind": "entity", "class": "unit__inputNode",
                                   "name": "u1__n1", "cascade": True}], user="t")
    v = e.value.violations[0]
    assert (v["cause"], v["support_class"], v["support_entity"]) == (
        "support_closed", "unit__inputNode", "u1__n1")
    with pytest.raises(nodal_db.ApiError, match="allow_on_template"):
        db.commit(purges=[{"scope": "values", "nope": 1}], user="t")
    # delete_dependents is a save option (O4), not a request key.
    with pytest.raises(nodal_db.ApiError, match="save option"):
        db.commit(object_deletes=[{"kind": "entity", "class": "unit__inputNode",
                                   "name": "u1__n1", "cascade": True,
                                   "delete_dependents": True}], user="t")
    with pytest.raises(nodal_db.ApiError, match="save option"):
        db.purge([{"scope": "entities", "class": "unit__inputNode",
                   "delete_dependents": True}], user="t")
    # The structural op; tuples are accepted as sources; an empty within drops.
    r = db.commit_structural([{"op": "set_relevance_rule", "class": "flowGroup__unit__node",
                               "positions": [3, 2], "within": [("unit__inputNode", [2, 1])]}],
                             user="t")
    assert r["structural"][0]["kind"] == "relevance_rule"
    assert r["structural"][0]["effect"] == "no_op"
    with pytest.raises(nodal_db.ApiError, match="can never equal"):
        db.set_relevance_rule("flowGroup__unit__node", [2, 3],
                              [("unit__inputNode", [2, 1])], user="t")
    db.set_relevance_rule("flowGroup__unit__node", [2, 3], [], user="t")
    assert db.query("SELECT count(*) AS n FROM class_relevance").read_all().to_pylist() == [
        {"n": 0}]
    # delete_dependents: the rule back, then the arc goes with its member.
    db.set_relevance_rule("flowGroup__unit__node", [2, 3],
                          [("unit__inputNode", [1, 2])], user="t")
    # The purge preview names the rules whose support it closes (not run).
    pv = db.preview_purge([{"scope": "entities", "class": "unit__inputNode"},
                           {"scope": "entities", "class": "flowGroup__unit__node"}])
    assert [p["relevance_rules"] for p in pv] == [["flowGroup__unit__node"], []]
    r = db.commit(object_deletes=[{"kind": "entity", "class": "unit__inputNode",
                                   "name": "u1__n1", "cascade": True}],
                  delete_dependents=True, user="t")
    dd = r["deleted_dependents"]
    assert [(d["class"], d["entity"], d["support_entity"]) for d in dd] == [
        ("flowGroup__unit__node", "fg__u1__n1", "u1__n1")]
    r = db.purge([{"scope": "entities", "class": "unit__inputNode"}],
                 delete_dependents=True, user="t")
    assert r["deleted_dependents"] == []


def test_requires_and_excludes_links(db):
    # g1 requires p1 (requires link); g1 excludes p2 (excludes link)
    db.ensure_class("plant", user="t")
    db.ensure_class("gen", user="t")
    db.ensure_class("gen_plant", ["gen", "plant"], user="t")
    db.ensure_class("gen_not_plant", ["gen", "plant"], user="t")
    db.set_class_role("gen_plant", "requires", user="t")
    db.set_class_role("gen_not_plant", "excludes", user="t")
    for p in ["p1", "p2"]:
        db.ensure_entity("plant", p, user="t")
    db.ensure_entity("gen", "g1", user="t")
    db.ensure_entity("gen_plant", None, ["g1", "p1"], user="t")
    db.ensure_entity("gen_not_plant", None, ["g1", "p2"], user="t")
    db.ensure_alternative("off", user="t")
    db.set_scenario_alternatives("on", ["Base"], user="t")
    db.set_scenario_alternatives("off", ["Base", "off"], user="t")
    db.set_entity_activation("plant", "p1", "off", False, user="t")
    assert one(db, "SELECT count(*) AS n FROM requires_edge")["n"] == 1

    def act(scenario, entity):
        return one(
            db,
            "SELECT a.active, a.active_source FROM entity_activation_in('%s') a "
            "JOIN entity e ON e.id = a.entity_id WHERE e.name = '%s'" % (scenario, entity),
        )

    # p1 off => g1 off; the link stays active (exempt from the element rule)
    assert act("off", "g1") == {"active": False, "active_source": "propagated"}
    assert act("off", "g1__p1") == {"active": True, "active_source": "default"}
    # g1 and p2 are both active in `on` only
    v = db.query(
        "SELECT s.name AS scenario FROM audit_excludes_violation x "
        "JOIN scenario s ON s.id = x.scenario_id"
    ).read_all().to_pylist()
    assert v == [{"scenario": "on"}]
    # a scenario can switch the requires link off by its own row
    db.set_entity_activation("gen_plant", "g1__p1", "off", False, user="t")
    assert act("off", "g1") == {"active": True, "active_source": "default"}


def test_group_role_and_membership_links(db):
    db.ensure_class("node", user="t")
    db.ensure_class("region", user="t")
    db.ensure_class("pair", ["node", "node"], user="t")
    with pytest.raises(nodal_db.ApiError, match="role group needs 0"):
        db.set_class_role("pair", "group", user="t")
    db.set_class_role("region", "group", user="t")
    assert role(db, "region") == "group"
    # A member is an N-D entity over the group; the set_membership op is gone.
    with pytest.raises(nodal_db.ApiError, match="unknown structural op"):
        db.commit_structural([{"op": "set_membership", "group": ("region", "r1"),
                               "member": ("node", "n1"), "included": True}], user="t")
    report = db.commit_structural([
        {"op": "create_class", "name": "region__node", "dims": ["region", "node"]},
        {"op": "create_entity", "class": "node", "name": "n1"},
        {"op": "create_entity", "class": "region", "name": "r1"},
        {"op": "create_entity", "class": "region__node", "elements": ["r1", "n1"]},
    ], user="t")
    assert report["commit_id"] > 0
    # Switched off, the group drops its link (element rule), not its member.
    db.ensure_alternative("off", user="t")
    db.set_scenario_alternatives("s", ["off"], user="t")
    db.set_entity_activation("region", "r1", "off", False, user="t")
    rows = db.query(
        "SELECT entity, active, active_source FROM scenario_contents('s', "
        "include_inactive := TRUE) ORDER BY entity"
    ).read_all().to_pylist()
    assert rows == [
        {"entity": "n1", "active": True, "active_source": "default"},
        {"entity": "r1", "active": False, "active_source": "own"},
        {"entity": "r1__n1", "active": False, "active_source": "element"},
    ]
    # Leaving the group role needs no flag.
    db.set_class_role("region", "plain", user="t")
    assert role(db, "region") == "plain"


def test_misspelled_keys_are_refused(db):
    annotated(db)
    bad = [
        {"op": "put_source", "source": "IEA", "feilds": {"title": "x"}},
        {"op": "put_source", "source": "IEA", "fields": {"titel": "x"}},
        {"op": "put_license", "license": "CC-BY-4.0", "fields": {"sdpx": True}},
        {"op": "link", "subject": {"dataset": True}, "target": {"source": "IEA"},
         "rol": "primary_source"},
        {"op": "link", "subject": {"dataset": True, "class": "node"},
         "target": {"source": "IEA"}},
        {"op": "link_value", "value": dict(VALUE_A, entty="a"), "target": {"source": "IEA"}},
        {"op": "value_metadata", "scope": "save",
         "action": {"set": [{"source": "IEA", "rol": "x"}]}},
        {"op": "set_property", "key": "title"},
        {"op": "link", "subject": {"dataset": True},
         "target": {"source": "IEA", "pair": ["keyword", "grid"]}},
        {"op": "value_metadata", "scope": "save",
         "action": {"set": [{"source": "IEA"}], "keep": True}},
    ]
    for item in bad:
        with pytest.raises(nodal_db.ApiError):
            db.commit(metadata=[item], user="t")
    assert db.database_property("title") == "Nordic grid"
    rep = db.commit(metadata=[{"op": "set_property", "key": "title", "value": None}],
                            user="t")
    assert rep["metadata"][0]["effect"] == "cleared"
