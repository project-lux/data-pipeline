"""LcnafMapper.process_rwo's death place: an unlabelled deathPlace is no
death place. It took the birth place's label (the variable was shared),
so the person died where they were born; with no birthPlace before it,
UnboundLocalError dropped the record."""

from types import SimpleNamespace

from cromulent import model

from lux_pipeline.sources.lc.mapper import LcnafMapper


def mapper():
    cfgs = SimpleNamespace(globals={}, results={"merged": {}})
    m = LcnafMapper({"all_configs": cfgs, "namespace": "http://id.loc.gov/authorities/names/",
                     "name": "lcnaf"})
    m.asked = []

    def reconcile(txt, rectype=""):
        m.asked.append(txt)
        return f"http://id.loc.gov/rwo/agents/{txt.lower()}"
    m.build_recs_and_reconcile = reconcile
    m.get_reference = lambda ident: model.Place(ident=f"http://id.loc.gov/authorities/names/{ident}",
                                                label=ident)
    return m


def places(rwo):
    m = mapper()
    top = model.Person(ident="http://id.loc.gov/authorities/names/n1")
    m.process_rwo(rwo, top)
    data = model.factory.toJSON(top)
    born = data.get("born", {}).get("took_place_at", [])
    died = data.get("died", {}).get("took_place_at", [])
    return [p["id"].rsplit("/", 1)[1] for p in born], [p["id"].rsplit("/", 1)[1] for p in died], m.asked


def test_an_unlabelled_death_place_is_not_the_birth_place():
    rwo = {"madsrdf:birthPlace": {"@id": "_:b0", "rdfs:label": "Paris"},
           "madsrdf:deathPlace": {"@id": "_:b1"}}
    assert places(rwo) == (["paris"], [], ["Paris"])


def test_an_unlabelled_death_place_alone_maps():
    assert places({"madsrdf:deathPlace": {"@id": "_:b1"}}) == ([], [], [])


def test_a_labelled_death_place_is_as_before():
    rwo = {"madsrdf:birthPlace": {"@id": "_:b0", "rdfs:label": "Paris"},
           "madsrdf:deathPlace": {"@id": "_:b1", "madsrdf:authoritativeLabel": "Rome"}}
    assert places(rwo) == (["paris"], ["rome"], ["Paris", "Rome"])


def test_places_given_as_text_are_reconciled():
    # a string node has no @id: the id was unbound
    rwo = {"madsrdf:birthPlace": "Paris", "madsrdf:deathPlace": "Rome"}
    assert places(rwo) == (["paris"], ["rome"], ["Paris", "Rome"])
