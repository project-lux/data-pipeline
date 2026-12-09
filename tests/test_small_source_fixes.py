"""Small source fixes found in the comments sweep (2026-12-08).

* FAST: the "skip deleted" `continue` was inside the loop over 682 fields,
  so deleted records were stored.
* mapper_utils.time_rectype: "dissoved_by", so a Group's dissolution
  timespan was never normalised by validate_timespans.
* SNAC: events were set as `birth`, `death`, ... (the lower-cased event
  name), not `born`, `died`, ...; and transform could not be called as
  the acquirer calls it (no `reference`; no class for a given type).
* GBIF: an undefined `rec` (NameError whenever descriptions came back).
* GeoNames: a throttling answer set `allow_network`, which the base
  Fetcher never reads; it reads `enabled`.
* DNB: one occupation (a dict, not a list) was iterated as its keys.
"""

import io
import zipfile
from types import SimpleNamespace

import pytest
from cromulent import model

from lux_pipeline.process.base.fetcher import Fetcher
from lux_pipeline.process.utils.mapper_utils import validate_timespans
from lux_pipeline.sources.dnb.mapper import DnbMapper
from lux_pipeline.sources.fast.loader import FastLoader
from lux_pipeline.sources.gbif.fetcher import GBIFFetcher
from lux_pipeline.sources.geonames.fetcher import GnFetcher
from lux_pipeline.sources.snac.mapper import SNACMapper


def mapper_config(name):
    cfgs = SimpleNamespace(globals={}, results={"merged": {}})
    return {"all_configs": cfgs, "namespace": f"http://example.org/{name}/", "name": name}


# --- FAST ---------------------------------------------------------------------------------

MARC = """<collection xmlns="http://www.loc.gov/MARC21/slim">
<record><controlfield tag="001">fst00000001</controlfield></record>
<record><controlfield tag="001">fst00000002</controlfield>
  <datafield tag="682"><subfield code="a">note</subfield></datafield>
  <datafield tag="682"><subfield code="i">This heading has been deleted</subfield></datafield>
</record>
<record><controlfield tag="001">fst00000003</controlfield>
  <datafield tag="682"><subfield code="i">replaced</subfield></datafield>
</record>
</collection>"""


class Cache(dict):
    def commit(self):
        pass


def test_fast_skips_deleted_records(tmp_path):
    path = tmp_path / "fast.zip"
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("FASTTopical.marcxml", MARC)
    loader = object.__new__(FastLoader)
    loader.in_path, loader.out_cache = str(path), Cache()
    loader.load()
    assert set(loader.out_cache) == {"1", "3"}


# --- validate_timespans -------------------------------------------------------------------

def test_a_groups_dissolution_timespan_is_normalised():
    rec = {"type": "Group",
           "formed_by": {"type": "Formation", "timespan": {"end_of_the_end": "1850"}},
           "dissolved_by": {"type": "Dissolution", "timespan": {"end_of_the_end": "1900"}}}
    validate_timespans(rec)
    assert rec["formed_by"]["timespan"]["end_of_the_end"] == "1850-12-31T23:59:59"
    assert rec["dissolved_by"]["timespan"]["end_of_the_end"] == "1900-12-31T23:59:59"


# --- SNAC ---------------------------------------------------------------------------------

@pytest.mark.parametrize("event,cls,prop", [
    ("Birth", model.Person, "born"), ("Death", model.Person, "died"),
    ("Formation", model.Group, "formed_by"), ("Dissolution", model.Group, "dissolved_by"),
])
def test_snac_events_go_on_the_linked_art_properties(event, cls, prop):
    m = SNACMapper(mapper_config("snac"))
    top = cls(ident="http://example.org/snac/1")
    m.create_event(event, "1850-01-01T00:00:00", "1850-12-31T23:59:59", "1850", top)
    data = model.factory.toJSON(top)
    assert data[prop]["timespan"]["begin_of_the_begin"] == "1850-01-01T00:00:00"
    assert event.lower() not in data


def test_snac_transform_takes_what_the_acquirer_passes():
    m = SNACMapper(mapper_config("snac"))
    record = {"identifier": "1", "data": {"ark": "http://n2t.net/ark:/99166/w6x", "entityType":
                                          {"term": "person"}, "nameEntries": []}}
    out = m.transform(record, "Group", reference=False)
    assert out["data"]["type"] == "Group"
    assert m.transform(record, "")["data"]["type"] == "Person"


# --- GBIF ---------------------------------------------------------------------------------

def test_gbif_adds_descriptions_and_profiles(monkeypatch):
    answers = {
        "212": {"data": {"key": 212}},
        "212/descriptions": {"data": {"results": [{"description": "A bird."},
                                                  {"description": "Figs. 1-3"}]}},
        "212/speciesProfiles": {"data": {"results": [{"habitat": "x"}]}},
    }
    monkeypatch.setattr(Fetcher, "fetch", lambda self, ident: answers.get(ident))
    f = object.__new__(GBIFFetcher)
    rec = f.fetch("212")
    assert rec["data"]["description"] == [{"description": "A bird."}]
    assert rec["data"]["altids"] == [{"habitat": "x"}]
    assert f.fetch("404") is None


# --- GeoNames -----------------------------------------------------------------------------

def test_geonames_throttling_stops_fetching():
    f = object.__new__(GnFetcher)
    f.enabled = True
    assert f.post_process({"value": "<rdf/>"}, "1") == {"value": "<rdf/>"}
    assert f.enabled is True
    assert f.post_process({"value": "Please throttle your requests"}, "1") is None
    assert f.enabled is False


# --- DNB ----------------------------------------------------------------------------------

def test_dnb_one_occupation_as_a_dict():
    m = object.__new__(DnbMapper)
    m.male, m.female = "male", "female"
    top = model.Person(ident="https://d-nb.info/gnd/1")
    occ = {"@id": "https://d-nb.info/gnd/4185053-1", "preferredName": "Maler"}
    m.handle_person({"professionOrOccupation": occ}, top)
    ids = [c["id"] for c in model.factory.toJSON(top)["classified_as"]]
    assert "https://d-nb.info/gnd/4185053-1" in ids
