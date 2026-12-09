"""The Wikidata and VIAF reconcilers check what they find against the id
the record already has.

The test for "the record has one already" (`truth`) sat as an ``elif`` of
the index lookup, under a namespace test no Wikidata (VIAF) URI passes, so
it never ran: a record with a Wikidata id was given whatever other id its
equivalents pointed at, a second Wikidata item on one record.
"""

import pytest

from lux_pipeline.sources.oclc.reconciler import ViafReconciler
from lux_pipeline.sources.wikidata.base import NAMESPACE_PREFIXES
from lux_pipeline.sources.wikidata.reconciler import WdReconciler

WD = "http://www.wikidata.org/entity/"
VIAF = "http://viaf.org/viaf/"
LCNAF = "http://id.loc.gov/authorities/names/"
ULAN = "http://vocab.getty.edu/ulan/"
GND = "https://d-nb.info/gnd/"


def reconciler(cls, namespace, ext_hash, index):
    r = object.__new__(cls)
    r.config = {"name": "x"}
    r.namespace = namespace
    r.ext_hash = ext_hash
    r.id_index = index
    r.name_index = None
    r.debug = False
    return r


def wd(index):
    return reconciler(WdReconciler, WD, dict(NAMESPACE_PREFIXES), index)


def viaf(index):
    ext = {"http://id.loc.gov/authorities/names/": "lcnaf",
           "http://vocab.getty.edu/ulan/": "ulan", "https://d-nb.info/gnd/": "dnb",
           "http://www.wikidata.org/entity/": "wikidata"}
    return reconciler(ViafReconciler, VIAF, ext, index)


def record(*uris):
    return {"data": {"id": "https://lux.example/p", "type": "Person",
                     "equivalent": [{"id": u} for u in uris]}}


def key(r, uri):
    for ns, prefix in r.ext_hash.items():
        if uri.startswith(ns):
            return uri.replace(ns, f"{prefix}:")


@pytest.mark.parametrize("make,own", [(wd, WD), (viaf, VIAF)])
def test_without_an_id_of_its_own_the_record_gets_the_one_found(make, own):
    r = make({})
    r.id_index[key(r, LCNAF + "n1")] = "X1"
    assert r.reconcile(record(LCNAF + "n1")) == own + "X1"


@pytest.mark.parametrize("make,own", [(wd, WD), (viaf, VIAF)])
def test_the_same_id_as_the_record_has_is_recommended(make, own):
    r = make({})
    r.id_index[key(r, LCNAF + "n1")] = "X1"
    assert r.reconcile(record(own + "X1", LCNAF + "n1")) == own + "X1"


@pytest.mark.parametrize("make,own", [(wd, WD), (viaf, VIAF)])
def test_a_different_id_from_the_records_is_not_recommended(make, own, caplog):
    r = make({})
    r.id_index[key(r, LCNAF + "n1")] = "X2"
    assert r.reconcile(record(own + "X1", LCNAF + "n1")) is None
    assert "Record suggests X1 and reconciler suggests X2" in caplog.text


@pytest.mark.parametrize("make,own", [(wd, WD), (viaf, VIAF)])
def test_several_found_with_the_records_among_them_recommends_none(make, own):
    r = make({})
    for uri, found in [(LCNAF + "n1", "X1"), (ULAN + "5", "X2"), (GND + "7", "X2")]:
        r.id_index[key(r, uri)] = found
    rec = record(own + "X1", LCNAF + "n1", ULAN + "5", GND + "7")
    assert r.reconcile(rec) is None
    # without the record's own id, the 2:1 majority wins as before
    assert r.reconcile(record(LCNAF + "n1", ULAN + "5", GND + "7")) == own + "X2"
