"""RorMapper: a ROR record's ISNI and Wikidata ids are equivalents with full
URIs, which `Mapper.fix_links` keeps; whatever the case of the type."""

from types import SimpleNamespace

import pytest

from lux_pipeline.sources.ror.mapper import RorMapper

KEPT = ("http://www.wikidata.org/entity/", "http://isni.org/isni/", "https://ror.org/")


def canonicalize(uri):
    """As `Config.canonicalize` with wikidata and ror configured and
    ``isni.org/isni`` in other_external_matches: a URI nothing matches is None."""
    return uri if uri.startswith(KEPT) else None


@pytest.fixture
def ror():
    cfgs = SimpleNamespace(globals={}, results={"merged": {}}, canonicalize=canonicalize)
    return RorMapper({"all_configs": cfgs, "namespace": "https://ror.org/", "name": "ror"})


def record(isni="isni", wikidata="wikidata"):
    return {"identifier": "03v76x132", "source": "ror", "data": {
        "id": "https://ror.org/03v76x132",
        "names": [{"value": "Yale University", "types": ["ror_display", "label"], "lang": "en"}],
        "external_ids": [
            {"type": isni, "all": ["0000 0001 2166 1519"], "preferred": "0000 0001 2166 1519"},
            {"type": wikidata, "all": ["Q49112"], "preferred": "Q49112"},
            {"type": "grid", "all": ["grid.47100.32"], "preferred": "grid.47100.32"},
        ]}}


@pytest.mark.parametrize("isni,wikidata", [("isni", "wikidata"), ("ISNI", "Wikidata")])
def test_isni_and_wikidata_are_equivalents(ror, isni, wikidata):
    rec = ror.fix_links(ror.transform(record(isni, wikidata), None), walk=False)
    assert [e["id"] for e in rec["data"]["equivalent"]] == [
        "http://isni.org/isni/0000000121661519", "http://www.wikidata.org/entity/Q49112"]
    assert {e["type"] for e in rec["data"]["equivalent"]} == {"Group"}


def test_a_record_with_no_external_ids_has_no_equivalent(ror):
    row = record()
    del row["data"]["external_ids"]
    assert "equivalent" not in ror.transform(row, None)["data"]


def test_fix_links_drops_an_equivalent_that_is_not_a_uri(ror):
    # why the old "wdQ49112" / "isni0000 ..." ids never reached a record
    rec = {"data": {"id": "https://ror.org/x", "type": "Group",
                    "equivalent": [{"id": "wdQ49112", "type": "Group"}]}}
    assert ror.fix_links(rec, walk=False)["data"]["equivalent"] == []
