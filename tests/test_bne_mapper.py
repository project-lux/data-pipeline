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
