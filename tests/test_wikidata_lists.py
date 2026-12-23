"""The wikidata source's identifier lists (sources/wikidata/base.py):
`PREF_MAP` (a property's values indexed as ``<prefix>:<value>``), its
inverse `NAMESPACE_PREFIXES` (a record's canonical equivalent URI looked up
by the same key), `EQUIVALENT_URIS` / `property_uri` (the equivalent URI
the mapper writes for a value), and `lux config check`'s
`config_checks.SourceCheck.wikidata_problems`, which keeps each source's
``wikidata_property`` in step with them."""

import pytest

from lux_pipeline.config_checks import SourceCheck
from lux_pipeline.config_store import ConfigRecords
from lux_pipeline.sources.wikidata.base import (EQUIVALENT_URIS, NAMESPACE_PREFIXES, PREF_MAP,
                                                property_uri)
from lux_pipeline.sources.wikidata.mapper import WdMapper


@pytest.mark.parametrize("written,item", [
    ("https://www.wikidata.org/entity/q107444967", "Q107444967"),
    ("http://www.wikidata.org/wiki/q42", "Q42"),
    ("http://www.wikidata.org/entity/Q42", "Q42"),
    # not an item's id: as it was
    ("http://www.wikidata.org/entity/q107444961117.2", "q107444961117.2"),
    ("http://www.wikidata.org/entity/qq7", "qq7"),
])
def test_an_items_id_in_lower_case_is_put_right(tmp_path, written, item):
    from webui_fixtures import make_configs
    cfgs = make_configs(tmp_path)
    cfgs.external["wikidata"] = {
        "name": "wikidata", "type": "external", "namespace": "http://www.wikidata.org/entity/",
        "matches": ["wikidata.org/entity/", "wikidata.org/wiki/"],
        "mapperClass": "lux_pipeline.sources.wikidata.mapper.WdMapper"}
    cfgs.build_match_index()
    assert cfgs.canonicalize(written) == f"http://www.wikidata.org/entity/{item}"


def reconciler_key(uri):
    """WdReconciler.reconcile's lookup key for an equivalent URI."""
    for ns, prefix in NAMESPACE_PREFIXES.items():
        if uri.startswith(ns):
            return uri.replace(ns, f"{prefix}:")
    return None


@pytest.mark.parametrize("prop,value,canonical", [
    # the record's canonical URI (its source's namespace) is looked up by the
    # key Wikidata's value is indexed under
    ("P214", "123", "http://viaf.org/viaf/123"),
    ("P268", "11888092r", "https://data.bnf.fr/ark:/12148/cb11888092r"),
    ("P950", "XX1719671", "https://datos.bne.es/resource/XX1719671"),
    ("P1584", "579885", "https://pleiades.stoa.org/places/579885"),
    ("P1667", "7000084", "http://vocab.getty.edu/tgn/7000084"),
    ("P244", "sh85000001", "http://id.loc.gov/authorities/subjects/sh85000001"),
    ("P244", "n79021164", "http://id.loc.gov/authorities/names/n79021164"),
    ("P227", "118540238", "https://d-nb.info/gnd/118540238"),
])
def test_a_records_uri_is_looked_up_by_the_key_its_wikidata_value_is_indexed_under(
        prop, value, canonical):
    assert reconciler_key(canonical) == f"{PREF_MAP[prop]}:{value}"


def test_the_three_tables_agree():
    """Every prefix the reconciler looks up is one the index is keyed by,
    and every property the mapper makes a URI of is indexed: a key on one
    side only never hits (lcpm / lcmp, NSF's two paths, ringgold with no
    P3500 were, until they were dropped)."""
    assert set(NAMESPACE_PREFIXES.values()) <= set(PREF_MAP.values())
    assert set(EQUIVALENT_URIS) <= set(PREF_MAP)
    for prop, template in EQUIVALENT_URIS.items():
        uri = template.format(ident="X1")
        # canonicalize may change the scheme first (BnF's http -> https)
        forms = {uri, uri.replace("http://", "https://", 1), uri.replace("https://", "http://", 1)}
        assert f"{PREF_MAP[prop]}:X1" in {reconciler_key(u) for u in forms}, prop


def test_every_prefix_has_a_namespace_and_every_uri_form_a_property():
    # (lang, lcc and osm values are no URIs; the rest the reconciler can find)
    unreachable = {p for p, pre in PREF_MAP.items() if pre not in NAMESPACE_PREFIXES.values()}
    assert {PREF_MAP[p] for p in unreachable} <= {"lang", "lcc", "osm", "gadm", "iiif",
                                                    "openalex"}
    assert {"P268", "P950", "P1584"} <= set(PREF_MAP) & set(EQUIVALENT_URIS)


@pytest.mark.parametrize("prop,value,uri", [
    ("P1667", "7000084", "http://vocab.getty.edu/tgn/7000084"),
    ("P268", "11888092r", "http://data.bnf.fr/ark:/12148/cb11888092r"),
    ("P244", "sh85000001", "http://id.loc.gov/authorities/subjects/sh85000001"),
    ("P244", "n79021164", "http://id.loc.gov/authorities/names/n79021164"),
    ("P244", "x1", None),
    ("P6766", "890424287", "https://data.whosonfirst.org/890/424/287/890424287.geojson"),
    ("P6766", "85633", "https://data.whosonfirst.org/856/33/85633.geojson"),
    ("P305", "en", None),
    ("P1667", "", None),
    ("P1667", None, None),
])
def test_property_uri(prop, value, uri):
    assert property_uri(prop, value) == uri


def old_process_equivalents(data):
    """WdMapper.process_equivalents' URIs before property_uri (2026-12-03)."""
    ext_hash = {k: v for k, v in EQUIVALENT_URIS.items() if k not in ("P950", "P1584")}
    sames = []
    for k, v in ext_hash.items():
        if k in data:
            for ki in data[k]:
                sames.append(v.format(ident=ki))
    for x in data.get("P244", []):
        if x[0] == "s":
            sames.append(f"http://id.loc.gov/authorities/subjects/{x}")
        elif x[0] == "n":
            sames.append(f"http://id.loc.gov/authorities/names/{x}")
    for x in data.get("P6766", []):
        chunks, npid = [], x
        while npid:
            chunks.append(npid[:3])
            npid = npid[3:]
        sames.append(f"https://data.whosonfirst.org/{'/'.join(chunks)}/{x}.geojson")
    return sames


class Top:
    _label = "x"

    def __init__(self, ident=None, label=None):
        self.ident = ident
        self.equivalents = []

    def __setattr__(self, k, v):
        if k == "equivalent":
            self.equivalents.append(v.ident)
        else:
            object.__setattr__(self, k, v)


def test_the_mappers_equivalents_are_as_before_plus_bne_and_pleiades():
    mapper = WdMapper.__new__(WdMapper)
    mapper.ext_hash = dict(EQUIVALENT_URIS)
    data = {"id": "Q1", "P1667": ["7000084"], "P214": ["1", "2"], "P268": ["11888092r"],
            "P244": ["sh85000001", "n79021164", "x9"], "P6766": ["890424287"],
            "P8516": ["a"]}
    top = Top()
    mapper.process_equivalents(data, top)
    assert top.equivalents == old_process_equivalents(data)
    more = Top()
    mapper.process_equivalents({"id": "Q2", "P950": ["XX1"], "P1584": ["579885"]}, more)
    assert more.equivalents == ["https://datos.bne.es/resource/XX1",
                                "https://pleiades.stoa.org/places/579885"]


# --- lux config check -----------------------------------------------------------------------


def source(namespace, props, **extra):
    rec = {"name": "s", "type": "external", "namespace": namespace, **extra}
    if props is not None:
        rec["wikidata_property"] = props
    return rec


@pytest.mark.parametrize("record", [
    source("http://vocab.getty.edu/tgn/", ["P1667"]),
    source("http://id.loc.gov/authorities/names/", ["P244"]),
    source("https://data.bnf.fr/ark:/12148/", ["P268"]),
    source("http://viaf.org/viaf/", ["P214"]),
    source("https://data.example.org/", []),
    source("https://data.example.org/", None),
])
def test_a_source_matching_the_lists_has_no_problem(record):
    assert SourceCheck(None, record).wikidata_problems() == []


def test_a_property_not_indexed_is_a_warning():
    [p] = SourceCheck(None, source("https://data.example.org/", ["P99999"])).wikidata_problems()
    assert p.startswith("warning: wikidata_property P99999 is not in PREF_MAP")


def test_a_property_whose_prefix_never_reaches_the_source_is_a_warning():
    # tgn's values are indexed, but nothing under this namespace is looked up as tgn:
    [p] = SourceCheck(None, source("https://data.example.org/", ["P1667"])).wikidata_problems()
    assert "indexed as tgn:, but NAMESPACE_PREFIXES" in p and p.startswith("warning:")


def test_an_indexed_property_the_source_does_not_list_is_a_warning():
    [p] = SourceCheck(None, source("http://vocab.getty.edu/tgn/", None)).wikidata_problems()
    assert p == ("warning: PREF_MAP (lux_pipeline/sources/wikidata/base.py) indexes P1667 for "
                 "URIs in http://vocab.getty.edu/tgn/: add it to wikidata_property")


def test_config_check_warns_with_the_key_set_or_wikidata_configured(tmp_path):
    from webui_fixtures import make_configs
    cfgs = make_configs(tmp_path)
    assert "wikidata" not in (cfgs.external or {})
    cache = ConfigRecords(cfgs).find("aat")
    aat = cache.read("aat")
    aat.pop("wikidata_property", None)
    # no wikidata source and no wikidata_property: nothing to keep in step
    assert not any("PREF_MAP" in p for p in cache.validate("aat", aat))
    # the key set: checked, a warning (it does not stop a write)
    found = cache.validate("aat", {**aat, "wikidata_property": ["P99999"]})
    assert any(p.startswith("warning: wikidata_property P99999") for p in found)
    assert any("indexes P1014 for URIs in http://vocab.getty.edu/aat/" in p for p in found)
    # a wikidata source configured: every source checked
    cfgs.external["wikidata"] = {"name": "wikidata"}
    assert any("indexes P1014" in p for p in cache.validate("aat", aat))
