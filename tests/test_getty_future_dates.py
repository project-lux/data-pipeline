"""Getty timestamps after today are estimates and are dropped.

The test was a fixed year, ``> 2025``: from 2026 on it dropped real
dates of the current year and kept future ones up to 2025's end. The
mapper now reads today's date once, in __init__, and compares to that.
"""

import datetime
from types import SimpleNamespace

import pytest

from lux_pipeline.sources.getty.mapper import AatMapper, UlanMapper


@pytest.fixture
def ulan():
    cfgs = SimpleNamespace(globals={}, results={"merged": {}})
    return UlanMapper({"all_configs": cfgs, "namespace": "http://vocab.getty.edu/ulan/",
                       "name": "ulan"})


def test_today_is_read_in_init(ulan):
    assert ulan.today == datetime.date.today().isoformat()
    assert not hasattr(ulan, "now_year")


@pytest.mark.parametrize("value,kept", [
    ("2026-03-01T00:00:00", True),     # this year, before today
    ("2026-12-09T23:59:59", True),     # today
    ("2026-12-10T00:00:00", False),    # tomorrow
    ("2031-01-01T00:00:00", False),    # an estimated death
    ("1850-06-01T00:00:00", True),
    ("-0300-01-01T00:00:00", True),    # BCE is never in the future
])
def test_a_date_after_today_is_dropped(ulan, value, kept):
    ulan.today = "2026-12-09"
    assert ulan.fix_getty_timestamp(value) == (value if kept else "")


def test_a_short_value_is_parsed_then_checked(ulan):
    ulan.today = "2026-12-09"
    assert ulan.fix_getty_timestamp("1850", "begin_of_the_begin") == "1850-01-01T00:00:00"
    assert ulan.fix_getty_timestamp("2031", "begin_of_the_begin") == ""


def test_every_getty_mapper_has_it():
    cfgs = SimpleNamespace(globals={}, results={"merged": {}})
    aat = AatMapper({"all_configs": cfgs, "namespace": "http://vocab.getty.edu/aat/", "name": "aat"})
    assert aat.today == datetime.date.today().isoformat()
