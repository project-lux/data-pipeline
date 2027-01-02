"""OrcidMapper's name: a missing part is left out, never written "None"
("None Smith"); with no part and no credit name there is no record."""

from types import SimpleNamespace

import pytest

from lux_pipeline.sources.orcid.mapper import OrcidMapper

URI = "https://orcid.org/0000-0002-1825-0097"


def xml(given=None, family=None, credit=None):
    parts = "".join(f"<personal-details:{tag}>{v}</personal-details:{tag}>"
                    for tag, v in (("given-names", given), ("family-name", family),
                                   ("credit-name", credit)) if v is not None)
    return ('<record:record xmlns:record="http://www.orcid.org/ns/record" '
            'xmlns:common="http://www.orcid.org/ns/common" '
            'xmlns:person="http://www.orcid.org/ns/person" '
            'xmlns:personal-details="http://www.orcid.org/ns/personal-details">'
            f'<common:orcid-identifier><common:uri>{URI}</common:uri></common:orcid-identifier>'
            f'<person:person><person:name>{parts}</person:name></person:person>'
            '</record:record>')


def mapped(**names):
    cfgs = SimpleNamespace(globals={}, results={"merged": {}})
    m = OrcidMapper({"all_configs": cfgs, "namespace": "https://orcid.org/", "name": "orcid"})
    out = m.transform({"identifier": "0000-0002-1825-0097", "data": {"xml": xml(**names)}}, "Person")
    return out and out["data"]


def primary(data):
    nm = data["identified_by"][0]
    return nm["content"], [(p["classified_as"][0]["_label"], p["content"]) for p in nm.get("part", [])]


@pytest.mark.parametrize("names,label,parts", [
    ({"family": "Smith"}, "Smith", [("Family Name", "Smith")]),
    ({"given": "Jane"}, "Jane", [("Given Name", "Jane")]),
    ({"given": "Jane", "family": "Smith"}, "Jane Smith",
     [("Given Name", "Jane"), ("Family Name", "Smith")]),
    ({"given": "Jane", "family": "Smith", "credit": "J. Smith"}, "J. Smith",
     [("Given Name", "Jane"), ("Family Name", "Smith")]),
])
def test_the_name_is_made_of_the_parts_there_are(names, label, parts):
    data = mapped(**names)
    assert data["_label"] == label
    assert primary(data) == (label, parts)


def test_no_name_at_all_is_no_record():
    assert mapped() is None
