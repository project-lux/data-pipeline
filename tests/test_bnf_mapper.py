"""BnfXmlMapper.transform (sources/bnf/mapper.py) over a record's RDF/XML
as the bnf datacache holds it: one record in, the Linked Art record out."""

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from lux_pipeline.log import send_events_to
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


# --- BUG51: the gender is this person's -----------------------------------------

MALE = "http://vocab.getty.edu/aat/300189559"
FEMALE = "http://vocab.getty.edu/aat/300189557"


def two_people(own_gender):
    """A document whose first description is another person's, with a gender."""
    own = f"<foaf:gender>{own_gender}</foaf:gender>" if own_gender else ""
    other = (f'<rdf:Description rdf:about="{ARK}cb9#about">'
             '<rdf:type rdf:resource="http://xmlns.com/foaf/0.1/Person"/>'
             '<foaf:name>Someone else</foaf:name><foaf:gender>female</foaf:gender></rdf:Description>')
    doc = xml("cb1", "Person", own)
    return doc.replace(f'  <rdf:Description rdf:about="{ARK}cb1">',
                       other + f'\n  <rdf:Description rdf:about="{ARK}cb1">', 1)


def genders(rec):
    return [c["id"] for c in rec.get("classified_as", []) if c["id"] in (MALE, FEMALE)]


def test_the_gender_is_the_records_own_not_the_first_in_the_document(bnf):
    rec = bnf.transform({"identifier": "cb1", "data": {"xml": two_people("male")}})["data"]
    assert genders(rec) == [MALE]


def test_no_gender_of_its_own_is_no_gender(bnf):
    rec = bnf.transform({"identifier": "cb1", "data": {"xml": two_people(None)}})["data"]
    assert genders(rec) == []


def test_one_description_with_a_gender_as_before(bnf):
    assert genders(transform(bnf, "cb1", "Person", "<foaf:gender>female</foaf:gender>")) == [FEMALE]


# --- BUG52: an event when the XML is missing or does not parse ------------------

def _maps_events(tmp_path, bnf, record):
    prefix = str(tmp_path / "map-1")
    send_events_to(prefix, "w0")
    try:
        out = bnf.transform(record)
    finally:
        send_events_to(None)
    path = Path(prefix, "errors", "maps-w0.jsonl")
    got = [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []
    return out, got


def test_xml_that_does_not_parse_is_an_event(tmp_path, bnf):
    out, got = _maps_events(tmp_path, bnf, {"identifier": "cb1", "data": {"xml": "<a"}})
    assert out is None
    assert [g["failure"] for g in got] == ["unparseable_xml"] and "cb1" in got[0]["message"]


def test_a_row_with_no_xml_is_an_event(tmp_path, bnf):
    out, got = _maps_events(tmp_path, bnf, {"identifier": "cb1", "data": {}})
    assert out is None
    assert [g["failure"] for g in got] == ["no_xml"]


def test_a_document_with_no_record_root_is_none_without_an_event(tmp_path, bnf):
    out, got = _maps_events(tmp_path, bnf, {"identifier": "cb1", "data": {"xml": "<other/>"}})
    assert out is None and got == []


def test_a_good_record_raises_no_event(tmp_path, bnf):
    out, got = _maps_events(tmp_path, bnf, {"identifier": "cb1", "data": {"xml": xml("cb1", "Person")}})
    assert out["data"]["type"] == "Person" and got == []
