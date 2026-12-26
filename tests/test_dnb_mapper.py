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


# --- BUG29: periodOfActivity ----------------------------------------------------

def active(rec):
    return [(a["timespan"]["begin_of_the_begin"], a["timespan"]["end_of_the_end"])
            for a in rec.get("carried_out", [])]


def test_a_period_of_activity_is_an_active_as_before(dnb):
    rec = transform(dnb, person(periodOfActivity="1800-1850"))
    assert rec["carried_out"] == [{
        "type": "Activity", "classified_as": [{"id": "http://vocab.getty.edu/aat/300393177",
                                               "type": "Type", "_label": "Professional Activities"}],
        # the end is the start of the end year, as it has always been
        "timespan": {"type": "TimeSpan", "begin_of_the_begin": "1800-01-01T00:00:00",
                     "end_of_the_end": "1850-01-01T00:00:00"}}]


@pytest.mark.parametrize("value", ["1800", "1800-1820-1850", "-1800", {"@value": "1800-1850"}])
def test_a_period_of_activity_that_is_not_two_dates_is_no_active(dnb, value):
    rec = transform(dnb, person(preferredName="X", periodOfActivity=value))
    assert rec["_label"] == "X" and active(rec) == []


def test_a_list_takes_its_first_value(dnb):
    rec = transform(dnb, person(periodOfActivity=["1800-1850", "1900-1950"]))
    assert active(rec) == [("1800-01-01T00:00:00", "1850-01-01T00:00:00")]
