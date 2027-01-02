"""RorMapper: a ROR record's ISNI and Wikidata ids are equivalents with full
URIs, which `Mapper.fix_links` keeps; whatever the case of the type. One id of
each type (the preferred one, or the only one), and only one in the id's
format."""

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


ISNI = "http://isni.org/isni/"
WD = "http://www.wikidata.org/entity/"


def record(isni="isni", wikidata="wikidata", external_ids=None):
    # Yale's entry in the v2 dump (2026-11-19), fundref left out
    if external_ids is None:
        external_ids = [
            {"type": "grid", "all": ["grid.47100.32"], "preferred": "grid.47100.32"},
            {"type": isni, "all": ["0000 0004 1936 8710"], "preferred": None},
            {"type": wikidata, "all": ["Q49112"], "preferred": "Q49112"},
        ]
    return {"identifier": "03v76x132", "source": "ror", "data": {
        "id": "https://ror.org/03v76x132",
        "names": [{"value": "Yale University", "types": ["ror_display", "label"], "lang": "en"}],
        "external_ids": external_ids}}


def equivalents(ror, external_ids):
    data = ror.transform(record(external_ids=external_ids), None)["data"]
    return [e["id"] for e in data.get("equivalent", [])]


@pytest.mark.parametrize("isni,wikidata", [("isni", "wikidata"), ("ISNI", "Wikidata")])
def test_isni_and_wikidata_are_equivalents(ror, isni, wikidata):
    rec = ror.fix_links(ror.transform(record(isni, wikidata), None), walk=False)
    assert [e["id"] for e in rec["data"]["equivalent"]] == [
        f"{ISNI}0000000419368710", f"{WD}Q49112"]
    assert {e["type"] for e in rec["data"]["equivalent"]} == {"Group"}


def test_the_preferred_id_of_several(ror):
    # 05j0w0e76 in the dump
    assert equivalents(ror, [
        {"type": "wikidata", "all": ["Q40358", "Q192864"], "preferred": "Q40358"},
        {"type": "isni", "all": ["0000 0000 9804 9902", "0000 0001 2166 1519"],
         "preferred": "0000 0001 2166 1519"},
    ]) == [f"{WD}Q40358", f"{ISNI}0000000121661519"]


@pytest.mark.parametrize("preferred", [None, ""])
def test_several_ids_and_none_preferred_give_none(ror, preferred):
    assert equivalents(ror, [
        {"type": "wikidata", "all": ["Q40358", "Q192864"], "preferred": preferred},
        {"type": "isni", "all": ["0000 0000 9804 9902", "0000 0001 2166 1519"]},
    ]) == []


@pytest.mark.parametrize("isni", [
    "", " ", "N/A", "0000 0004 1936 871",   # 15 characters
    "0000 0004 1936 87100", "0000 0004 1936 871x", "X000 0004 1936 8710",
    "0000-0004-1936-8710",
])
def test_an_isni_not_16_digits_is_no_equivalent(ror, isni):
    assert equivalents(ror, [{"type": "isni", "all": [isni], "preferred": isni}]) == []


@pytest.mark.parametrize("isni", ["0000 0001 2283 487X", "000000012283487X"])
def test_an_isni_ending_in_x_is_one(ror, isni):
    assert equivalents(ror, [{"type": "isni", "all": [isni], "preferred": None}]) == [
        f"{ISNI}000000012283487X"]


@pytest.mark.parametrize("qid", ["", "Q", "Q0", "Q049112", "49112", "q49112", "Q49112a",
                                 "http://www.wikidata.org/entity/Q49112", 49112])
def test_a_wikidata_id_not_a_q_number_is_no_equivalent(ror, qid):
    assert equivalents(ror, [{"type": "wikidata", "all": [qid], "preferred": qid}]) == []


def test_an_all_that_is_a_string_is_not_read_by_character(ror):
    assert equivalents(ror, [
        {"type": "isni", "all": "0000000419368710", "preferred": None},
        {"type": "wikidata", "all": "Q1", "preferred": None},
    ]) == []


@pytest.mark.parametrize("ext", [
    {"type": None, "all": ["Q1"]}, {"all": ["Q1"]}, "Q1", None,
    {"type": "wikidata"}, {"type": "wikidata", "all": None, "preferred": None},
    {"type": "wikidata", "all": [], "preferred": None},
])
def test_a_malformed_entry_is_skipped(ror, ext):
    assert equivalents(ror, [ext, {"type": "wikidata", "all": ["Q49112"]}]) == [f"{WD}Q49112"]


def test_the_v1_shape_keyed_by_type(ror):
    assert equivalents(ror, {
        "ISNI": {"preferred": None, "all": ["0000 0004 1936 8710"]},
        "Wikidata": {"preferred": None, "all": ["Q49112"]},
        "GRID": {"preferred": "grid.47100.32", "all": "grid.47100.32"},
    }) == [f"{ISNI}0000000419368710", f"{WD}Q49112"]


def test_a_record_with_no_external_ids_has_no_equivalent(ror):
    row = record()
    del row["data"]["external_ids"]
    assert "equivalent" not in ror.transform(row, None)["data"]


def test_fix_links_drops_an_equivalent_that_is_not_a_uri(ror):
    # why the old "wdQ49112" / "isni0000 ..." ids never reached a record
    rec = {"data": {"id": "https://ror.org/x", "type": "Group",
                    "equivalent": [{"id": "wdQ49112", "type": "Group"}]}}
    assert ror.fix_links(rec, walk=False)["data"]["equivalent"] == []
