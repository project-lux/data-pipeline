"""BnfXmlMapper.transform (sources/bnf/mapper.py) over a record's RDF/XML
as the bnf datacache holds it: one record in, the Linked Art record out."""

from types import SimpleNamespace

import pytest

from lux_pipeline.sources.bnf.mapper import BnfXmlMapper

ARK = "https://data.bnf.fr/ark:/12148/"
FRENCH = {"id": "http://vocab.getty.edu/aat/300388306", "type": "Language", "_label": "French"}


@pytest.fixture
def bnf():
    cfgs = SimpleNamespace(globals={}, internal={}, external={}, results={"merged": {}})
    return BnfXmlMapper({"all_configs": cfgs, "namespace": ARK, "name": "bnf"})


def xml(ident, cls, *about):
    body = "\n".join(about)
    return f"""<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"
  xmlns:foaf="http://xmlns.com/foaf/0.1/" xmlns:skos="http://www.w3.org/2004/02/skos/core#"
  xmlns:rdagroup2elements="http://rdvocab.info/ElementsGr2/">
  <rdf:Description rdf:about="{ARK}{ident}">
    <skos:prefLabel>Someone</skos:prefLabel>
  </rdf:Description>
  <rdf:Description rdf:about="{ARK}{ident}#about">
    <rdf:type rdf:resource="http://xmlns.com/foaf/0.1/{cls}"/>
    <foaf:name>Someone</foaf:name>
    {body}
  </rdf:Description>
</rdf:RDF>"""


def transform(bnf, ident, cls, *about):
    return bnf.transform({"identifier": ident, "data": {"xml": xml(ident, cls, *about)}})["data"]


@pytest.mark.parametrize("cls", ["Person", "Organization"])
def test_no_note_is_no_description(bnf, cls):
    assert "referred_to_by" not in transform(bnf, "cb1", cls)


def test_a_persons_note_is_its_description_as_before(bnf):
    rec = transform(bnf, "cb1", "Person",
                    "<rdagroup2elements:biographicalInformation>Peintre</rdagroup2elements:biographicalInformation>")
    assert rec["referred_to_by"] == [{
        "type": "LinguisticObject", "content": "Peintre",
        "classified_as": [{"id": "http://vocab.getty.edu/aat/300435416", "type": "Type", "_label": "Description",
                           "classified_as": [{"id": "http://vocab.getty.edu/aat/300418049", "type": "Type",
                                              "_label": "Brief Text"}]}]}]


def test_a_groups_history_is_its_description_in_french_as_before(bnf):
    rec = transform(bnf, "cb1", "Organization",
                    "<rdagroup2elements:corporateHistory>Fondée en 1900</rdagroup2elements:corporateHistory>")
    [desc] = rec["referred_to_by"]
    assert desc["content"] == "Fondée en 1900"
    assert [l["id"] for l in desc["language"]] == [FRENCH["id"]]
