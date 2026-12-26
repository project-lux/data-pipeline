"""ViafMapper.transform (sources/oclc/mapper.py): a cluster's XML, as the
viaf datacache holds it, in; the Linked Art record out."""

from types import SimpleNamespace

import pytest

from lux_pipeline.sources.oclc.mapper import ViafMapper

NS = 'xmlns:ns1="http://viaf.org/viaf/terms#"'
FEMALE = "http://vocab.getty.edu/aat/300189557"
MALE = "http://vocab.getty.edu/aat/300189559"


def cluster(gender=None, wkp="Q5879"):
    fixed = f"<ns1:fixed><ns1:gender>{gender}</ns1:gender></ns1:fixed>" if gender else ""
    return (f'<ns1:VIAFCluster {NS}><ns1:viafID>102333412</ns1:viafID>'
            '<ns1:nameType>Personal</ns1:nameType>'
            '<ns1:mainHeadings><ns1:data><ns1:text>Goethe, Johann Wolfgang von</ns1:text>'
            '<ns1:sources><ns1:s>LC</ns1:s></ns1:sources></ns1:data></ns1:mainHeadings>'
            f'{fixed}<ns1:sources><ns1:source nsid="Q5879">WKP|{wkp}</ns1:source></ns1:sources>'
            '</ns1:VIAFCluster>')


def wikidata(cls="Person"):
    """The wikidata source, its mapper's get_reference answering `cls`."""
    def get_reference(q):
        return SimpleNamespace(type=cls, id=f"http://www.wikidata.org/entity/{q}")
    return {"name": "wikidata", "mapper": SimpleNamespace(get_reference=get_reference)}


def viaf(external):
    cfgs = SimpleNamespace(globals={}, internal={}, external=external, results={"merged": {}})
    return ViafMapper({"all_configs": cfgs, "namespace": "http://viaf.org/viaf/", "name": "viaf"})


def transform(mapper, xml):
    return mapper.transform({"identifier": "102333412", "data": {"xml": xml}})["data"]


def classes(rec):
    return [c["id"] for c in rec.get("classified_as", [])]


# --- BUG23: an unknown gender code --------------------------------------------

def test_an_unknown_gender_code_maps_with_no_gender():
    rec = transform(viaf({"wikidata": wikidata()}), cluster(gender="c"))
    assert rec["_label"] == "Goethe, Johann Wolfgang von"
    assert FEMALE not in classes(rec) and MALE not in classes(rec)


@pytest.mark.parametrize("code, gender", [("a", FEMALE), ("b", MALE)])
def test_a_known_gender_code_as_before(code, gender):
    assert gender in classes(transform(viaf({"wikidata": wikidata()}), cluster(gender=code)))
