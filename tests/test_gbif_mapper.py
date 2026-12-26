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
