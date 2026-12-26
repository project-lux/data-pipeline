"""BneMapper.transform (sources/bne/mapper.py) over records as BNE's
``.jsonld`` gives them (an ``@graph`` of one node): one record in, the
Linked Art record out."""

import logging
from types import SimpleNamespace

import pytest

from lux_pipeline.sources.bne.mapper import BneMapper

RES = "https://datos.bne.es/resource/"
DEF = "https://datos.bne.es/def/"
S = "http://viaf.org/viaf/1"
C = "http://id.loc.gov/authorities/names/n1"
A = "http://www.wikidata.org/entity/Q1"
P = "https://isni.org/isni/0000000000000001"


@pytest.fixture
def bne():
    cfgs = SimpleNamespace(globals={}, internal={}, external={}, results={"merged": {}})
    return BneMapper({"all_configs": cfgs, "namespace": RES, "name": "bne"})


def transform(bne, node, rectype=""):
    out = bne.transform({"identifier": node["@id"].rsplit("/", 1)[-1], "data": {"@graph": [node]}}, rectype)
    return out and out["data"]


def equivalents(rec):
    return [e["id"] for e in rec.get("equivalent", [])]


def concept(**kw):
    return {"@id": f"{RES}XX1", "@type": "http://www.w3.org/2004/02/skos/core#Concept",
            "prefLabel": {"@value": "Arte", "@language": "es"}, **kw}


def place(**kw):
    return {"@id": f"{RES}XX2", "inScheme": f"{DEF}geograficos",
            "prefLabel": {"@value": "Madrid", "@language": "es"}, **kw}


def group(**kw):
    return {"@id": f"{RES}XX3", "@type": f"{DEF}C1006",
            "prefLabel": {"@value": "Biblioteca Nacional", "@language": "es"}, **kw}


def person(**kw):
    return {"@id": f"{RES}XX4", "@type": f"{DEF}C1005", "P5001": "Cervantes, Miguel de", **kw}


# --- BUG6: sameAs only ---------------------------------------------------------

@pytest.mark.parametrize("make", [concept, place, group])
def test_close_matches_are_not_equivalents(bne, make):
    rec = transform(bne, make(sameAs=S, closeMatch=[C]))
    assert equivalents(rec) == [S]


def test_a_persons_see_also_and_p5024_are_not_equivalents(bne):
    rec = transform(bne, person(sameAs=[S], seeAlso=A, P5024=P))
    assert equivalents(rec) == [S]


# --- BUG16: a Group is mapped ---------------------------------------------------

def test_a_group_has_its_name_and_equivalent(bne):
    rec = transform(bne, group(sameAs=S))
    assert rec["type"] == "Group"
    assert [n["content"] for n in rec["identified_by"]] == ["Biblioteca Nacional"]
    assert equivalents(rec) == [S]


# --- BUG17: places on the Birth and Death ---------------------------------------

def test_birth_and_death_places_are_on_the_birth_and_death(bne):
    rec = transform(bne, person(P5010="1900", P50119="Madrid", P5011="1980", P50118="Roma"))
    born, died = rec["born"], rec["died"]
    assert born["took_place_at"][0]["_label"] == "Madrid"
    assert died["took_place_at"][0]["_label"] == "Roma"
    assert "took_place_at" not in born["timespan"] and "took_place_at" not in died["timespan"]
    assert [n["content"] for n in born["timespan"]["identified_by"]] == ["1900"]
    assert [n["content"] for n in died["timespan"]["identified_by"]] == ["1980"]
    assert born["timespan"]["begin_of_the_begin"].startswith("1900-01-01")


def test_a_two_part_birth_date_gives_two_display_names_of_one_date_each(bne):
    rec = transform(bne, person(P5010=["1900", "1980"]))
    assert [n["content"] for n in rec["born"]["timespan"]["identified_by"]] == ["1900"]
    assert [n["content"] for n in rec["died"]["timespan"]["identified_by"]] == ["1980"]
    assert rec["died"]["timespan"]["begin_of_the_begin"].startswith("1980-01-01")


def test_a_person_without_dates_has_no_birth_or_death(bne):
    rec = transform(bne, person(P50119="Madrid"))
    assert "born" not in rec and "died" not in rec


# --- BUG7: a record with no @graph ----------------------------------------------

def test_a_record_with_no_graph_is_an_event_and_no_record(bne, caplog):
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        out = bne.transform({"identifier": "XX5", "data": {"idBNE": "XX5"}}, "")
    assert out is None
    [ev] = [r for r in caplog.records if r.name == "lux_pipeline.maps"]
    assert ev.lux_event["failure"] == "no_graph"
