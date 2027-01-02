"""PleiadesMapper.transform (sources/pleiades/mapper.py): a place as the
pleiades datacache holds it (an entry of the places dump's @graph) in,
the Linked Art Place out. Place types are not mapped yet."""

import logging
from types import SimpleNamespace

import pytest

from lux_pipeline.sources.pleiades.mapper import PleiadesMapper

PLACE = {"id": "579885", "uri": "https://pleiades.stoa.org/places/579885", "title": "Athenae",
         "names": [{"attested": "Ἀθῆναι", "romanized": "Athenae", "language": "grc"}]}


@pytest.fixture
def pleiades():
    cfgs = SimpleNamespace(globals={}, internal={}, external={}, results={"merged": {}})
    return PleiadesMapper({"all_configs": cfgs, "namespace": "https://pleiades.stoa.org/places/",
                           "name": "pleiades"})


def record(data):
    return {"identifier": data.get("id", "abbey"), "data": data}


def test_a_place_maps_as_a_place(pleiades):
    rec = pleiades.transform(record(PLACE), "Place")["data"]
    assert rec["type"] == "Place" and rec["id"] == PLACE["uri"]
    assert "Athenae" in [n["content"] for n in rec["identified_by"]]


def test_a_place_with_no_rectype_maps_as_with_place(pleiades):
    assert pleiades.transform(record(PLACE), None) == pleiades.transform(record(PLACE), "Place")


def test_a_type_is_no_record_and_an_event(pleiades, caplog):
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        assert pleiades.transform(record({"@type": "Concept"}), "Type") is None
        assert pleiades.transform(record({"@type": "Concept"}), None) is None
    events = [r for r in caplog.records if r.name == "lux_pipeline.maps"]
    assert [e.lux_event["failure"] for e in events] == ["pleiades_types_unmapped"] * 2
