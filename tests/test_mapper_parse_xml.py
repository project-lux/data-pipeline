"""Mapper.parse_xml: the root element of an XML record, which the BnF and
VIAF mappers each found with their own copy of the same lines."""

from types import SimpleNamespace

import pytest
from lxml import etree

from lux_pipeline.process.base.mapper import Mapper
from lux_pipeline.sources.bnf.mapper import BnfXmlMapper
from lux_pipeline.sources.oclc.mapper import ViafMapper

RDF = "http://www.w3.org/1999/02/22-rdf-syntax-ns#"
VIAF = "http://viaf.org/viaf/terms#"


def make(cls):
    cfgs = SimpleNamespace(globals={}, results={"merged": {}})
    return cls({"all_configs": cfgs, "namespace": "http://example.org/", "name": "x"})


class Rooted(Mapper):
    XML_ROOT = "/a:top"

    def __init__(self, config):
        Mapper.__init__(self, config)
        self.nss = {"a": "http://example.org/a"}


def test_the_root_element():
    top = make(Rooted).parse_xml('<top xmlns="http://example.org/a"><x/></top>')
    assert top.tag == "{http://example.org/a}top"


def test_xml_with_a_declaration_is_parsed_as_bytes():
    # lxml refuses a str that declares its encoding
    xml = '<?xml version="1.0" encoding="UTF-8"?><top xmlns="http://example.org/a">é</top>'
    assert make(Rooted).parse_xml(xml).text == "é"


def test_another_root_is_none():
    assert make(Rooted).parse_xml("<redirect/>") is None


def test_xml_that_does_not_parse_raises():
    with pytest.raises(etree.XMLSyntaxError):
        make(Rooted).parse_xml("<top")


def test_bnf_and_viaf_name_their_roots():
    bnf = make(BnfXmlMapper).parse_xml(f'<rdf:RDF xmlns:rdf="{RDF}"><rdf:Description/></rdf:RDF>')
    assert bnf.tag == f"{{{RDF}}}RDF"
    viaf = ViafMapper.__new__(ViafMapper)
    viaf.nss = {"viaf": VIAF}
    assert viaf.parse_xml(f'<VIAFCluster xmlns="{VIAF}"><viafID>1</viafID></VIAFCluster>').tag == f"{{{VIAF}}}VIAFCluster"
    assert viaf.parse_xml(f'<other xmlns="{VIAF}"/>') is None
