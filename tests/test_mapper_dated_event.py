"""Mapper.dated_event: the birth, death, formation and dissolution that the
LC, DNB, BnF and VIAF mappers each built from a date in their own copy of
the same eight lines."""

from types import SimpleNamespace

import pytest
from cromulent import model

from lux_pipeline.process.base.mapper import Mapper
from lux_pipeline.sources.bnf.mapper import BnfXmlMapper


def make(cls=Mapper):
    cfgs = SimpleNamespace(globals={}, results={"merged": {}})
    return cls({"all_configs": cfgs, "namespace": "http://example.org/", "name": "x"})


@pytest.fixture(scope="module")
def mapper():
    return make()


def person():
    return model.Person(ident="http://example.org/p1")


def test_an_event_with_its_timespan_and_display_name(mapper):
    top = person()
    birth = mapper.dated_event(top, "born", model.Birth, "1850")
    assert isinstance(birth, model.Birth)
    assert top.born is birth
    ts = birth.timespan
    assert ts.begin_of_the_begin.startswith("1850-01-01")
    assert ts.end_of_the_end.startswith("1850-12-31")
    assert [n.content for n in ts.identified_by] == ["1850"]


def test_no_display_name_when_not_wanted(mapper):
    top = model.Group(ident="http://example.org/g1")
    formed = mapper.dated_event(top, "formed_by", model.Formation, "1901", display=False)
    assert top.formed_by is formed
    assert not hasattr(formed.timespan, "identified_by")


@pytest.mark.parametrize("text", ["", "no date here", None, ["1850"]])
def test_no_date_leaves_the_record_alone(mapper, text):
    top = person()
    assert mapper.dated_event(top, "born", model.Birth, text) is None
    assert not hasattr(top, "born")


def test_require_end_refuses_a_date_without_one(mapper, monkeypatch):
    import lux_pipeline.process.base.mapper as base

    monkeypatch.setattr(base, "make_datetime", lambda text: ("1850-01-01T00:00:00", None))
    top = person()
    assert mapper.dated_event(top, "died", model.Death, "1850", require_end=True) is None
    assert not hasattr(top, "died")
    assert mapper.dated_event(top, "died", model.Death, "1850") is top.died


@pytest.mark.parametrize("event,prop,cls", [
    ("Birth", "born", model.Birth),
    ("Death", "died", model.Death),
    ("Formation", "formed_by", model.Formation),
    ("Dissolution", "dissolved_by", model.Dissolution),
])
def test_bnf_make_timespan_names_the_event(event, prop, cls):
    bnf = make(BnfXmlMapper)
    top = model.Group(ident="http://example.org/g1") if prop.endswith("_by") else person()
    bnf.make_timespan("1850", top, event=event)
    made = getattr(top, prop)
    assert isinstance(made, cls)
    assert [n.content for n in made.timespan.identified_by] == ["1850"]


def test_bnf_make_timespan_ignores_another_event():
    bnf = make(BnfXmlMapper)
    top = person()
    bnf.make_timespan("1850", top, event="")
    assert not hasattr(top, "born")


def test_time_span_alone(mapper):
    ts = mapper.time_span("1850", display=False)
    assert ts.begin_of_the_begin.startswith("1850-01-01")
    assert not hasattr(ts, "identified_by")
    assert mapper.time_span("no date here") is None


# Wikidata's dates are claim values with a precision

def wikidata():
    from lux_pipeline.sources.wikidata.mapper import WdMapper

    cfgs = SimpleNamespace(globals={}, internal={}, external={}, results={"merged": {}})
    return WdMapper({"all_configs": cfgs, "namespace": "http://www.wikidata.org/entity/", "name": "wikidata"})


def test_wikidata_time_span_reads_a_claim_value():
    wd = wikidata()
    ts = wd.time_span([{"time": "+1850-03-00T00:00:00Z", "precision": 10}])
    assert ts.begin_of_the_begin.startswith("1850-03-01")
    assert ts.end_of_the_end.startswith("1850-03-31")
    assert [n.content for n in ts.identified_by] == ["1850-03-01"]


def test_wikidata_precision_below_a_year_is_no_date():
    wd = wikidata()
    top = person()
    century = {"time": "+1800-00-00T00:00:00Z", "precision": 7}
    assert wd.time_span(century) is None
    assert wd.dated_event(top, "born", model.Birth, century) is None
    assert not hasattr(top, "born")


def test_wikidata_dated_event():
    wd = wikidata()
    top = person()
    death = wd.dated_event(top, "died", model.Death, "+1901-05-17T00:00:00Z")
    assert top.died is death
    assert death.timespan.begin_of_the_begin.startswith("1901-05-17")
