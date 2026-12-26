"""GnMapper.transform (sources/geonames/mapper.py) over a fetched feature's
RDF: the label a feature is given when it has no gn:name."""

from types import SimpleNamespace

import pytest

from lux_pipeline.sources.geonames.mapper import GnMapper

NS = "https://sws.geonames.org/"


@pytest.fixture
def gn():
    cfgs = SimpleNamespace(globals={}, internal={}, external={}, results={"merged": {}})
    return GnMapper({"all_configs": cfgs, "namespace": NS, "name": "geonames"})


def rdf(*names):
    body = "\n".join(names)
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"
         xmlns:gn="http://www.geonames.org/ontology#"
         xmlns:wgs="http://www.w3.org/2003/01/geo/wgs84_pos#">
  <gn:Feature rdf:about="https://sws.geonames.org/2988507/">
    {body}
    <wgs:lat>48.85341</wgs:lat>
    <wgs:long>2.3488</wgs:long>
  </gn:Feature>
</rdf:RDF>"""


def label(gn, *names):
    rec = gn.transform({"identifier": "2988507", "data": {"value": rdf(*names)}}, "Place")
    return rec["data"]["_label"]


def test_an_official_name_in_another_language_is_the_label(gn):
    assert label(gn, '<gn:officialName xml:lang="fr">Paris (fr)</gn:officialName>') == "Paris (fr)"


def test_an_alternate_name_in_another_language_is_the_label(gn):
    assert label(gn, '<gn:alternateName xml:lang="de">Paris (de)</gn:alternateName>') == "Paris (de)"


def test_gn_name_wins_as_before(gn):
    assert label(gn, "<gn:name>Paris</gn:name>",
                 '<gn:officialName xml:lang="fr">Paris (fr)</gn:officialName>') == "Paris"


def test_an_english_name_wins_as_before(gn):
    assert label(gn, '<gn:officialName xml:lang="fr">Paris (fr)</gn:officialName>',
                 '<gn:officialName xml:lang="en">Paris (en)</gn:officialName>') == "Paris (en)"
