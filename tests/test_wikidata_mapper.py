"""WdMapper.transform (sources/wikidata/mapper.py) over rows as the
datacache holds them (WdFetcher.post_process's shape): one row in, the
record out. No network and no Postgres: no reference is looked up."""

import copy
import logging
from types import SimpleNamespace

import pytest

from lux_pipeline.sources.wikidata.mapper import WdMapper

PERIOD = "http://vocab.getty.edu/aat/300081446"


@pytest.fixture
def wd():
    cfgs = SimpleNamespace(globals={}, internal={}, external={}, results={"merged": {}})
    return WdMapper({"all_configs": cfgs, "namespace": "http://www.wikidata.org/entity/",
                     "name": "wikidata", "acquirer": None})


def row(label="Edo period", **claims):
    return {"id": "Q9", "prefLabel": {"en": label}, "altLabel": {}, "description": {}, **claims}


def transform(wd, data, rectype, **kw):
    return wd.transform({"identifier": data["id"], "data": data}, rectype, **kw)["data"]


def classes(rec):
    return [c["id"] for c in rec.get("classified_as", [])]


# --- BUG4: a Period is classified as one --------------------------------------

def test_a_period_is_classified_as_a_period_and_its_row_is_not_changed(wd):
    data = row()
    before = copy.deepcopy(data)
    rec = transform(wd, data, "Period")
    assert classes(rec) == [PERIOD]
    assert data == before


def test_a_periods_classification_invents_no_timespan(wd):
    """process_period_record's date-from-the-name branch is the units'
    rule; Wikidata's dates are P580 and P582, so a Period named like a date
    is classified and nothing more."""
    rec = transform(wd, row("19th century"), "Period")
    assert classes(rec) == [PERIOD]
    assert "timespan" not in rec


def test_a_period_mapped_as_a_reference_is_not_classified(wd):
    rec = transform(wd, row(), "Period", reference=True)
    assert "classified_as" not in rec


def test_an_event_is_not_classified_as_a_period(wd):
    assert PERIOD not in classes(transform(wd, row(), "Event"))


# --- BUG10: one representation per image --------------------------------------

@pytest.mark.parametrize("rectype", ["Event", "Period", "Activity"])
def test_each_image_is_one_representation(wd, rectype):
    rec = transform(wd, row(P18=["Foo.jpg"]), rectype)
    assert len(rec["representation"]) == 1


# --- BUG39: transform does not change its row ----------------------------------

def test_a_place_transformed_twice_is_the_same_and_its_row_is_unchanged(wd):
    data = row("Somewhere", P361=["Q1"], P131=["Q2"])
    first = transform(wd, data, "Place")
    second = transform(wd, data, "Place")
    assert first == second
    assert data["P361"] == ["Q1"] and data["P131"] == ["Q2"]


# --- BUG40: a class with no process_ method ------------------------------------

def test_a_class_with_no_handler_is_an_event_and_no_record(wd, caplog):
    # Every class in ok_record_types has a process_ method: Acquisition is a
    # Linked Art class that has none.
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        out = wd.transform({"identifier": "Q9", "data": row()}, "Acquisition")
    assert out is None
    [rec] = [r for r in caplog.records if r.name == "lux_pipeline.maps"]
    assert rec.lux_event["failure"] == "no_class_handler"
    assert rec.lux_event["rectype"] == "Acquisition"


# --- BUG41: one rule for q123 --------------------------------------------------

@pytest.fixture
def fetcher():
    from lux_pipeline.sources.wikidata.fetcher import WdFetcher
    return WdFetcher({"name": "wikidata", "fetch": "https://www.wikidata.org/wiki/Special:EntityData/{identifier}.json",
                      "all_configs": SimpleNamespace(allow_network=False)})


@pytest.mark.parametrize("ident, valid, uri_id, fixed", [
    ("q42", True, "Q42", "Q42"),     # accepted, as Q42, everywhere
    ("Q42", True, "Q42", "Q42"),
    ("P31", False, None, "P31"),
    ("Qx", False, None, "Qx"),
    ("qx", False, None, "qx"),
])
def test_an_id_has_one_answer_in_the_fetcher_and_the_mapper(fetcher, wd, ident, valid, uri_id, fixed):
    assert fetcher.validate_identifier(ident) is valid
    uri = fetcher.make_fetch_uri(ident)
    assert (uri is None) if uri_id is None else uri.endswith(f"/{uri_id}.json")
    assert wd.fix_identifier(ident) == fixed


def test_a_lower_case_id_is_fetched_and_kept_as_the_item(fetcher, monkeypatch):
    from lux_pipeline.process.base.fetcher import Fetcher
    asked = []
    monkeypatch.setattr(Fetcher, "fetch", lambda self, ident: asked.append(ident) or
                        {"data": {}, "source": self.name, "identifier": ident})
    assert fetcher.fetch("q42")["identifier"] == "Q42"
    assert asked == ["Q42"]


# --- BUG42: one vote per property in guess_type -------------------------------

def test_each_place_property_is_one_vote(wd):
    # no usable P31; area and a GeoNames id (Place: 2 votes, was 4) against
    # birth, death and sex (Person: 3)
    data = row(label="Someone", P2046=["12"], P1566=["3"], P569=["1900"], P570=["1950"], P21=["Q6581097"])
    assert wd.guess_type(data).__name__ == "Person"
