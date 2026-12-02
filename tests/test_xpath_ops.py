"""The record fixes' operations (`process/utils/xpath_ops.py`): DELETE and
UPDATE as they have been, and APPEND, which until 2026-12 only logged "not
yet implemented".

APPEND's path ends in a property name; the rest of it selects the nodes to
append to, the record itself when the property is the only step
(docs/artifacts.md, "Record edits")."""

import copy
import logging
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process.utils.xpath_ops import process_operation, split_last_step, unlink

PRIMARY = "http://vocab.getty.edu/aat/300404670"
WD = {"id": "http://www.wikidata.org/entity/Q1", "type": "Person", "_label": "Q1"}


def a_record():
    return {
        "id": "http://example.org/p/1",
        "type": "Person",
        "_label": "Somebody",
        "identified_by": [
            {"type": "Name", "content": "Somebody",
             "classified_as": [{"id": PRIMARY, "type": "Type"}]},
            {"type": "Name", "content": "Sb."},
        ],
        "born": {"type": "Birth", "timespan": {"type": "TimeSpan", "begin_of_the_begin": "1900-01-01"}},
    }


# --- DELETE and UPDATE, as before ---------------------------------------------


def test_delete_a_single_value():
    rec = process_operation(a_record(), "/born/timespan", "DELETE")
    assert rec["born"] == {"type": "Birth"}


def test_delete_one_member_of_a_list_by_predicate():
    rec = process_operation(a_record(), "/identified_by[content='Sb.']", "DELETE")
    assert [n["content"] for n in rec["identified_by"]] == ["Somebody"]


def test_deleting_the_last_member_removes_the_property():
    rec = a_record()
    rec["equivalent"] = [WD]
    rec = process_operation(rec, "/equivalent[id='http://www.wikidata.org/entity/Q1']", "DELETE")
    assert "equivalent" not in rec


def test_update_through_a_predicate():
    rec = process_operation(a_record(), f"/identified_by[classified_as/id='{PRIMARY}']/content",
                            "UPDATE", "Somebody Else")
    assert rec["identified_by"][0]["content"] == "Somebody Else"
    assert rec["identified_by"][1]["content"] == "Sb."


# --- APPEND -------------------------------------------------------------------


def test_append_to_the_record_creates_the_list():
    rec = process_operation(a_record(), "/equivalent", "APPEND", WD)
    assert rec["equivalent"] == [WD]


def test_append_to_an_existing_list():
    rec = a_record()
    other = {"id": "http://viaf.org/viaf/1", "type": "Person"}
    rec["equivalent"] = [other]
    rec = process_operation(rec, "/equivalent", "APPEND", WD)
    assert rec["equivalent"] == [other, WD]


def test_an_equal_value_is_not_added_twice():
    rec = process_operation(a_record(), "/equivalent", "APPEND", WD)
    rec = process_operation(rec, "/equivalent", "APPEND", copy.deepcopy(WD))
    assert rec["equivalent"] == [WD]


def test_append_to_the_nodes_a_predicate_selects():
    part = {"type": "Name", "content": "Some", "classified_as": [{"id": "http://given", "type": "Type"}]}
    rec = process_operation(a_record(), f"/identified_by[classified_as/id='{PRIMARY}']/part",
                            "APPEND", part)
    assert rec["identified_by"][0]["part"] == [part]
    assert "part" not in rec["identified_by"][1]


def test_each_node_gets_its_own_copy():
    note = {"type": "LinguisticObject", "content": "n"}
    rec = process_operation(a_record(), "/identified_by/referred_to_by", "APPEND", note)
    a, b = (n["referred_to_by"][0] for n in rec["identified_by"])
    assert a == b == note and a is not b and a is not note


def test_append_into_a_single_valued_node():
    ref = {"id": "http://example.org/place/1", "type": "Place"}
    rec = process_operation(a_record(), "/born/took_place_at", "APPEND", ref)
    assert rec["born"]["took_place_at"] == [ref]


def test_a_path_matching_nothing_changes_nothing():
    rec = process_operation(a_record(), "/identified_by[content='Nobody']/part", "APPEND", {"x": 1})
    assert rec == a_record()


@pytest.mark.parametrize("path,arg,message", [
    ("/born", {"type": "Birth"}, "holds a single value"),
    ("/_label/part", {"x": 1}, "selects a value, not a node"),
    ("/equivalent[1]", WD, "must end in a property name"),
    ("//equivalent", WD, "must end in a property name"),
    ("/equivalent", None, "has no argument"),
])
def test_append_refuses(path, arg, message, caplog):
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        rec = process_operation(a_record(), path, "APPEND", arg)
    assert rec == a_record()
    assert message in caplog.text


@pytest.mark.parametrize("path,split", [
    ("/equivalent", ("", "equivalent")),
    (f"/identified_by[classified_as/id='{PRIMARY}']/part",
     (f"/identified_by[classified_as/id='{PRIMARY}']", "part")),
    ('/x[y="a/b"]/z', ('/x[y="a/b"]', "z")),
    ("/a/b[1]", None),
    ("//x", None),
    ("equivalent", None),
])
def test_split_last_step(path, split):
    assert split_last_step(path) == split


# --- UNLINK ------------------------------------------------------------------------------------

P1, P2 = "http://vocab.getty.edu/aat/1", "http://vocab.getty.edu/aat/2"


def a_place():
    return {"id": "r", "type": "Place",
            "part_of": [{"id": P1, "type": "Place"}, {"id": P2, "type": "Place"}],
            "identified_by": [{"type": "Name", "content": "x",
                               "language": {"id": P1, "type": "Language"}}]}


def test_unlink_removes_the_references_to_the_target():
    rec = a_place()
    assert unlink(rec, "/part_of", P1) == 1
    assert rec["part_of"] == [{"id": P2, "type": "Place"}]
    # a single value, under a selected node; an empty list goes
    assert unlink(rec, "/identified_by[content='x']/language", P1) == 1
    assert "language" not in rec["identified_by"][0]
    assert unlink(rec, "/part_of", P2) == 1 and "part_of" not in rec
    assert unlink(rec, "/part_of", P2) == 0


def test_unlink_through_the_yuid_the_target_has_for_the_references_class():
    yuid = "https://lux.collections.yale.edu/data/place/" + "a" * 36
    rec = {"id": "r", "type": "Place", "part_of": [{"id": yuid, "type": "Place"},
                                                   {"id": yuid[:-1] + "b", "type": "Place"}]}
    asked = []

    def resolve(uri, typ):
        asked.append((uri, typ))
        return yuid if (uri, typ) == (P1, "Place") else None

    assert process_operation(rec, "/part_of", "UNLINK", P1, resolve) is rec
    assert rec["part_of"] == [{"id": yuid[:-1] + "b", "type": "Place"}]
    assert asked == [(P1, "Place")]  # once per class


def test_unlink_needs_a_property_and_a_uri(caplog):
    rec = a_place()
    assert unlink(rec, "/part_of[1]", P1) == 0 and unlink(rec, "/part_of", None) == 0
    assert len(rec["part_of"]) == 2
