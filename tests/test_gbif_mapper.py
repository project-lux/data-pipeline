"""GbifMapper.transform and GBIFFetcher (sources/gbif/): a taxon as GBIF's
species API gives it (with the descriptions and species profiles the
fetcher adds) in, the Linked Art Type out. No network: the session is a
stub."""

from types import SimpleNamespace

import pytest

from lux_pipeline.sources.gbif.mapper import GbifMapper

NS = "https://www.gbif.org/species/"
SPECIES = "http://www.wikidata.org/entity/Q7432"


@pytest.fixture
def gbif():
    cfgs = SimpleNamespace(globals={}, internal={}, external={}, results={"merged": {}})
    return GbifMapper({"all_configs": cfgs, "namespace": NS, "name": "gbif"})


def taxon(**kw):
    core = {"key": 5219404, "rank": "SPECIES", "canonicalName": "Panthera leo",
            "vernacularName": "lion", "parentKey": 2435194}
    core.update(kw)
    return {k: v for k, v in core.items() if v is not None}


def transform(gbif, data):
    out = gbif.transform({"identifier": str(data.get("key", 1)), "data": data})
    return out and out["data"]


# --- BUG34: no rank, no name ----------------------------------------------------

def test_a_full_taxon_as_before(gbif):
    rec = transform(gbif, taxon())
    assert rec["_label"] == "Panthera leo"
    assert [n["content"] for n in rec["identified_by"]] == ["Panthera leo", "lion"]
    assert [c["id"] for c in rec["classified_as"]] == [SPECIES]
    assert rec["broader"] == [{"id": f"{NS}2435194", "type": "Type"}]


def test_a_taxon_with_no_rank_maps_with_no_rank_classification(gbif):
    rec = transform(gbif, taxon(rank=None))
    assert rec["_label"] == "Panthera leo"
    assert "classified_as" not in rec


def test_a_taxon_with_no_name_is_no_record(gbif):
    assert transform(gbif, taxon(canonicalName=None, vernacularName=None)) is None


# --- BUG35: the fetcher's two extra calls, and the mapper's blocks for them -----

API = "https://api.gbif.org/v1/species/"
DESCRIPTIONS = {"offset": 0, "limit": 20, "endOfRecords": True, "results": [
    {"key": 1, "taxonKey": 5219404, "type": "description", "language": "eng",
     "description": "Descriptive notes. Head-body 172 - 250 cm.", "source": "Handbook of the Mammals"},
    {"key": 2, "taxonKey": 5219404, "type": "description", "language": "fra",
     "description": "Le lion est un grand félin."},
    {"key": 3, "taxonKey": 5219404, "type": "description", "language": "eng",
     "description": "Figs. 1-3: skulls"},
]}
PROFILES = {"offset": 0, "limit": 20, "endOfRecords": True, "results": [
    {"taxonKey": 5219404, "source": "The Paleobiology Database", "sourceTaxonKey": 137373083},
    {"taxonKey": 5219404, "source": "Some Checklist", "sourceTaxonKey": 99},
]}


class Response:
    def __init__(self, status, js=None):
        import json
        self.status_code = status
        self.text = json.dumps(js) if js is not None else ""
        self.headers = {"content-type": "application/json"}


class Session:
    """GBIF's API as three answers; anything else is a 404."""

    def __init__(self, answers):
        self.answers, self.asked = answers, []

    def get(self, url, **kw):
        self.asked.append(url)
        return Response(200, self.answers[url]) if url in self.answers else Response(404)


def fetcher(answers):
    from lux_pipeline.sources.gbif.fetcher import GBIFFetcher
    f = GBIFFetcher({"name": "gbif", "fetch": API + "{identifier}",
                     "all_configs": SimpleNamespace(allow_network=True)})
    f.session = Session(answers)
    return f


ALL = {f"{API}5219404": taxon(), f"{API}5219404/descriptions": DESCRIPTIONS,
       f"{API}5219404/speciesProfiles": PROFILES}


def test_the_fetcher_asks_three_times_and_adds_descriptions_and_alternate_ids():
    f = fetcher(ALL)
    rec = f.fetch("5219404")
    assert f.session.asked == [f"{API}5219404", f"{API}5219404/descriptions",
                               f"{API}5219404/speciesProfiles"]
    assert rec["identifier"] == "5219404" and rec["data"]["canonicalName"] == "Panthera leo"
    assert [d["key"] for d in rec["data"]["description"]] == [1, 2]       # no "Figs"
    assert [a["sourceTaxonKey"] for a in rec["data"]["altids"]] == [137373083, 99]


def test_a_taxon_without_descriptions_or_profiles_is_its_core():
    f = fetcher({f"{API}5219404": taxon()})
    assert f.fetch("5219404")["data"] == taxon()


def test_no_core_is_no_record_and_no_more_requests():
    f = fetcher({})
    assert f.fetch("5219404") is None
    assert f.session.asked == [f"{API}5219404"]


def test_the_fetched_record_maps_with_descriptions_and_alternate_ids(gbif):
    rec = transform(gbif, fetcher(ALL).fetch("5219404")["data"])
    descs = rec["referred_to_by"]
    assert [d["content"] for d in descs] == ["Descriptive notes. Head-body 172 - 250 cm.",
                                             "Le lion est un grand félin."]
    assert all(d["classified_as"][0]["_label"] == "Description" for d in descs)
    assert [l["_label"] for l in descs[0]["language"]] == ["English"]
    assert [l["_label"] for l in descs[1]["language"]] == ["French"]
    assert descs[0]["assigned_by"][0]["referred_to_by"][0]["content"] == "Handbook of the Mammals"
    ids = [i for i in rec["identified_by"] if i["type"] == "Identifier"]
    assert [i["content"] for i in ids] == ["137373083", "99"]
    assert ids[0]["classified_as"] == [{"id": "http://www.wikidata.org/entity/Q17073815", "type": "Type"}]
    assert ids[1]["assigned_by"][0]["referred_to_by"][0]["content"] == "Some Checklist"
    # the names are as before
    assert [n["content"] for n in rec["identified_by"] if n["type"] == "Name"] == ["Panthera leo", "lion"]


# --- review fixes: no language, failed extra calls, empty sources, duplicates ---

def described(*descs):
    return taxon(description=[dict(d, description=d.get("description", "Text.")) for d in descs])


@pytest.mark.parametrize("lang", [{"language": ""}, {"language": None}, {}],
                         ids=["empty", "null", "absent"])
def test_a_description_with_no_language_has_no_language(gbif, lang):
    # process_langs has an entry for "" (Serbo-Croatian's notation): GBIF
    # gives "" for most descriptions, which must not become Serbo-Croatian
    assert "" in gbif.process_langs
    rec = transform(gbif, described(lang))
    assert "language" not in rec["referred_to_by"][0]


def test_an_unknown_three_letter_language_has_no_language(gbif):
    rec = transform(gbif, described({"language": "zzz"}))
    assert "language" not in rec["referred_to_by"][0]


def test_a_description_with_an_empty_source_has_no_attribution(gbif):
    rec = transform(gbif, described({"language": "eng", "source": ""}, {"source": None}))
    assert all("assigned_by" not in d for d in rec["referred_to_by"])


def test_the_same_alternate_id_twice_is_one_identifier(gbif):
    prof = {"source": "The Paleobiology Database", "sourceTaxonKey": 137373083}
    rec = transform(gbif, taxon(altids=[prof, dict(prof), {"source": "", "sourceTaxonKey": 5}]))
    ids = [i for i in rec["identified_by"] if i["type"] == "Identifier"]
    assert [i["content"] for i in ids] == ["137373083", "5"]
    assert "assigned_by" not in ids[1] and "classified_as" not in ids[1]


class Raising(Session):
    """As Session, but the listed URLs raise (a timeout, a refused connection)."""

    def __init__(self, answers, raising):
        super().__init__(answers)
        self.raising = raising

    def get(self, url, **kw):
        if url in self.raising:
            self.asked.append(url)
            raise OSError("timed out")
        return super().get(url, **kw)


def extra_events(caplog):
    return [r.lux_event for r in caplog.records
            if getattr(r, "lux_event", {}).get("failure") == "gbif_extra"]


def test_a_failed_extra_call_keeps_the_taxon_and_is_an_event(caplog):
    f = fetcher({f"{API}5219404": taxon(), f"{API}5219404/speciesProfiles": PROFILES})
    f.session = Raising(f.session.answers, {f"{API}5219404/descriptions"})
    with caplog.at_level("WARNING", logger="lux_pipeline"):
        rec = f.fetch("5219404")
    assert rec["data"]["canonicalName"] == "Panthera leo"
    assert "description" not in rec["data"] and len(rec["data"]["altids"]) == 2
    assert [(e["taxon"], e["call"]) for e in extra_events(caplog)] == [("5219404", "descriptions")]


def test_a_404_on_both_extra_calls_is_two_events(caplog):
    f = fetcher({f"{API}5219404": taxon()})
    with caplog.at_level("WARNING", logger="lux_pipeline"):
        assert f.fetch("5219404")["data"] == taxon()
    assert sorted(e["call"] for e in extra_events(caplog)) == ["descriptions", "speciesProfiles"]


def test_an_empty_page_is_no_event(caplog):
    empty = {"offset": 0, "limit": 20, "endOfRecords": True, "results": []}
    f = fetcher({f"{API}5219404": taxon(), f"{API}5219404/descriptions": empty,
                 f"{API}5219404/speciesProfiles": empty})
    with caplog.at_level("WARNING", logger="lux_pipeline"):
        assert f.fetch("5219404")["data"] == taxon()
    assert extra_events(caplog) == []
