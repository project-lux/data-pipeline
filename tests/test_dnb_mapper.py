"""DnbMapper.transform (sources/dnb/mapper.py) over entity facts records
as the dnb datacache holds them: one record in, the Linked Art record out."""

from types import SimpleNamespace

import pytest

from lux_pipeline.sources.dnb.mapper import DnbMapper

GND = "https://d-nb.info/gnd/"
JPG = "https://upload.wikimedia.org/x/Goethe.jpg"


@pytest.fixture
def dnb():
    cfgs = SimpleNamespace(globals={}, internal={}, external={}, results={"merged": {}})
    return DnbMapper({"all_configs": cfgs, "namespace": GND, "name": "dnb"})


def person(**kw):
    return {"@id": f"{GND}118540238", "@type": "person", **kw}


def transform(dnb, rec):
    return dnb.transform({"identifier": "118540238", "data": rec}, None)["data"]


def image_labels(rec):
    [vi] = rec["representation"]
    return vi["_label"], vi["digitally_shown_by"][0]["_label"]


# --- BUG28: the depiction's labels ----------------------------------------------

def test_a_depiction_without_a_preferred_name_maps_with_empty_labels(dnb):
    rec = transform(dnb, person(depiction={"@id": JPG}))
    assert image_labels(rec) == ("Appearance of ", "Digital Image of ")


def test_a_depiction_with_a_preferred_name_as_before(dnb):
    rec = transform(dnb, person(preferredName="Goethe, Johann Wolfgang von", depiction=[{"@id": JPG}]))
    assert image_labels(rec) == ("Appearance of Goethe, Johann Wolfgang von",
                                 "Digital Image of Goethe, Johann Wolfgang von")
