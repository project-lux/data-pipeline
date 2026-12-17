"""Entity judgments applied as a record is mapped (docs/artifacts.md,
"Entity judgments", item 8b): `process/utils/entity_judgments.py` and
`Mapper.apply_judgments` in `post_mapping`. A replaced id is renamed in
references and equivalents and its own record dropped; a null removes the
links; a class retypes the record (RETYPE) and the references. Replaces the
reference manager's, the Getty fetcher's and the reidentifier's redirects
and `apply_type_overrides`. On the W00 installation, no database."""

import json
import logging
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.artifacts import cache as artifact_cache
from lux_pipeline.artifacts.stores import entity_judgments
from lux_pipeline.artifacts.stores.entity_judgments import apply, record_ids, retype
from webui_fixtures import make_configs, make_installation

AAT = "http://vocab.getty.edu/aat/"
ULAN = "http://vocab.getty.edu/ulan/"
OLD, NEW = AAT + "300281837", AAT + "300140808"
SOURCES = ("ycba", "aat", "ulan")


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.setattr(artifact_cache, "_warned", set())
    monkeypatch.setattr(entity_judgments, "_stores", {})


def ref(uri, typ="Type", label="x"):
    return {"id": uri, "type": typ, "_label": label}


# --- apply: references and equivalents ---------------------------------------------------------


def a_record():
    return {"id": "https://ycba/obj/1", "type": "HumanMadeObject", "_label": "a thing",
            "classified_as": [ref(OLD), ref(AAT + "300000002")],
            "produced_by": {"type": "Production", "carried_out_by": [ref(ULAN + "1", "Person", "P")]},
            "equivalent": [ref(AAT + "300000009", "HumanMadeObject")],
            "subject_of": [{"type": "LinguisticObject", "access_point": [ref(OLD, "DigitalObject")]}]}


def test_record_ids_are_its_own_its_equivalents_and_its_references():
    assert record_ids(a_record()) == {"https://ycba/obj/1", OLD, AAT + "300000002", ULAN + "1",
                                      AAT + "300000009"}


def test_references_are_renamed_unlinked_and_retyped():
    rec = a_record()
    counts = apply(rec, {OLD: {"id": NEW}, ULAN + "1": {"id": None},
                         AAT + "300000002": {"type": "Language", "replaces": "Type"}})
    assert rec["classified_as"] == [ref(NEW), ref(AAT + "300000002") | {"type": "Language"}]
    # a null keeps the reference's label and class
    assert rec["produced_by"]["carried_out_by"] == [{"type": "Person", "_label": "P"}]
    # an access point is a document, not the entity: untouched
    assert rec["subject_of"][0]["access_point"][0]["id"] == OLD
    assert counts == {"replaced": 1, "unlinked": 1, "retyped": 1, "record_class": None}


def test_replaces_limits_the_class_to_nodes_of_that_class():
    rec = {"id": "r", "type": "Person", "classified_as": [ref(OLD, "Group")]}
    apply(rec, {OLD: {"type": "Language", "replaces": "Type"}})
    assert rec["classified_as"][0]["type"] == "Group"
    apply(rec, {OLD: {"type": "Type"}})
    assert rec["classified_as"][0]["type"] == "Type"


def test_equivalents_are_renamed_removed_and_not_repeated():
    rec = {"id": "r", "type": "Type", "equivalent": [ref(OLD), ref(NEW), ref(AAT + "1"), ref(AAT + "2")]}
    apply(rec, {OLD: {"id": NEW}, AAT + "1": {"id": None}, AAT + "2": {"id": "r"}})
    # OLD became NEW, already there; 1 judged nothing; 2 replaced by the record itself
    assert rec["equivalent"] == [ref(NEW)]


def test_a_record_replaced_or_judged_nothing_is_dropped():
    assert apply({"id": OLD, "type": "Type"}, {OLD: {"id": NEW}}) is None
    assert apply({"id": OLD, "type": "Type"}, {OLD: {"id": None}}) is None


def test_nothing_judged_changes_nothing():
    rec = a_record()
    assert apply(rec, {})["record_class"] is None and rec == a_record()


# --- RETYPE --------------------------------------------------------------------------------------


def a_place():
    return {"id": "https://lc/egypt", "type": "Place", "_label": "Egyptian (culture)",
            "identified_by": [{"type": "Name", "content": "Egyptian"}],
            "part_of": [ref(AAT + "parent-concept", "Place"), ref(AAT + "africa", "Place")],
            "defined_by": "POLYGON((0 0))",
            "equivalent": [ref(AAT + "eq", "Place")]}


def test_a_place_that_is_a_concept():
    rec = a_place()
    counts = apply(rec, {"https://lc/egypt": {"type": "Type"},
                         AAT + "parent-concept": {"type": "Type", "replaces": "Place"}})
    assert rec["type"] == "Type" and counts["record_class"] == ("Place", "Type")
    # a parent judged a concept too moves to broader (and is retyped); the
    # place it was in does not
    assert rec["broader"] == [ref(AAT + "parent-concept", "Type")]
    assert "part_of" not in rec
    # what a Type does not have goes; what it has stays
    assert "defined_by" not in rec and rec["identified_by"][0]["content"] == "Egyptian"
    assert rec["equivalent"] == [ref(AAT + "eq", "Type")]


def test_a_class_by_an_equivalent():
    rec = {"id": "https://ycba/concept/1", "type": "Type",
           "equivalent": [ref(AAT + "fast"), ref(AAT + "french")]}
    apply(rec, {AAT + "french": {"type": "Language", "replaces": "Type"}})
    assert rec["type"] == "Language"
    assert [e["type"] for e in rec["equivalent"]] == ["Language", "Language"]


def test_an_equivalents_class_for_another_class_does_not_retype():
    rec = {"id": "r", "type": "Place", "equivalent": [ref(AAT + "french", "Place")]}
    apply(rec, {AAT + "french": {"type": "Language", "replaces": "Type"}})
    assert rec["type"] == "Place"


def test_retype_keeps_a_parent_the_new_class_names_the_same_way():
    rec = {"id": "g", "type": "Group", "member_of": [ref("x", "Group")]}
    retype(rec, "Person", {})
    assert rec["member_of"] == [ref("x", "Group")]


# --- through the mappers -------------------------------------------------------------------------


def judged(name, rows):
    return {"name": name, "type": "artifact", "generatorClass": "artifact_fixtures.Judged",
            "files": [f"{name}.json"], "judgments": rows}


STORE = {"name": "entity_judgments", "type": "artifact",
         "generatorClass": "lux_pipeline.artifacts.stores.entity_judgments.EntityJudgments",
         "files": ["entity_judgments.lmdb"], "artifacts": ["m"]}


def built(tmp_path, rows, store=True):
    root = make_installation(tmp_path, sources=SOURCES)
    (root / "config_cache" / "m.json").write_text(json.dumps(judged("m", rows)))
    if store:
        (root / "config_cache" / "entity_judgments.json").write_text(json.dumps(STORE))
        cache = make_configs(root, sources=SOURCES).artifacts_cache
        cache.make("m")
        cache.make("entity_judgments")
    cfgs = make_configs(root, instantiate=True, sources=SOURCES)
    cfgs.results["merged"]["reconciler"] = SimpleNamespace(reconcile=lambda recid, kind: [])
    return cfgs


def test_an_internal_record_is_stored_with_the_replacement(tmp_path):
    cfgs = built(tmp_path, [[OLD, {"id": NEW}]])
    src = cfgs.internal["ycba"]
    rec = {"identifier": "obj/1", "data": {"id": src["namespace"] + "obj/1", "type": "HumanMadeObject",
                                           "classified_as": [ref("https://vocab.getty.edu/page/aat/300281837")]}}
    stored = src["acquirer"].do_post_map(rec, "HumanMadeObject", True)
    assert stored["data"]["classified_as"][0]["id"] == NEW
    assert src["recordcache"]["obj/1"]["data"]["classified_as"][0]["id"] == NEW


def test_a_replaced_record_is_not_stored(tmp_path):
    cfgs = built(tmp_path, [[OLD, {"id": NEW}]])
    src = cfgs.external["aat"]
    rec = {"identifier": "300281837", "data": {"id": OLD, "type": "Type", "_label": "old"}}
    assert src["acquirer"].do_post_map(rec, "Type", True) is None
    assert src["recordcache"]["300281837##quaType"] is None


def test_a_retyped_external_record_is_keyed_by_its_new_class(tmp_path):
    egypt = AAT + "300000001"
    cfgs = built(tmp_path, [[egypt, {"type": "Type", "replaces": "Place"}]])
    src = cfgs.external["aat"]
    rec = {"identifier": "300000001", "data": {"id": egypt, "type": "Place", "_label": "Egyptian",
                                               "part_of": [ref(AAT + "300000002", "Place")]}}
    stored = src["acquirer"].do_post_map(rec, "Place", True)
    assert stored["identifier"] == "300000001##quaType"
    assert stored["data"]["type"] == "Type" and "part_of" not in stored["data"]
    assert src["recordcache"]["300000001##quaPlace"] is None


def test_without_a_store_nothing_changes_and_it_says_so_once(tmp_path, caplog):
    cfgs = built(tmp_path, [[OLD, {"id": NEW}]], store=False)
    src = cfgs.internal["ycba"]
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        for n in (1, 2):
            rec = {"identifier": f"obj/{n}", "data": {"id": src["namespace"] + f"obj/{n}",
                                                      "type": "HumanMadeObject",
                                                      "classified_as": [ref(OLD)]}}
            assert src["acquirer"].do_post_map(rec, "HumanMadeObject", False)[
                "data"]["classified_as"][0]["id"] == OLD
    assert caplog.text.count("no entity_judgments artifact in the configuration") == 1


def test_the_build_record_names_the_versions_it_read(tmp_path):
    from lux_pipeline.cli.build import artifact_versions
    cfgs = built(tmp_path, [[OLD, {"id": NEW}]])
    versions = artifact_versions(cfgs)
    assert set(versions) == {"m", "entity_judgments"}
    entry = cfgs.artifacts_cache.entry("entity_judgments")
    content = versions["entity_judgments"].pop("content")
    assert versions["entity_judgments"] == {"generated_at": entry["generated_at"],
                                            "md5": [entry["files"][0]["md5"]]}
    assert "content" not in versions["m"]        # only the stores applied as records are mapped
    # compiled again from the same member: a new file, the same entries
    cfgs.artifacts_cache.make("entity_judgments")
    again = artifact_versions(cfgs)["entity_judgments"]
    assert again["content"] == content
    # with another judgment: other entries
    cfgs2 = built(tmp_path / "other", [[OLD, {"id": None}]])
    assert artifact_versions(cfgs2)["entity_judgments"]["content"] != content
