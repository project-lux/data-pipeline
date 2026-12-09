"""Mapper.process_period_record reads a period's dates from its name.

The ``else:`` of the century-range test set ``dates = content`` whenever
the name was not a century range, overwriting what the comma and the
single-century tests had found: only "Nth century - Mth century" (and
names that are a date as they stand) got a timespan.
"""

from types import SimpleNamespace

import pytest

from lux_pipeline.process.base.mapper import Mapper

NAME = "http://vocab.getty.edu/aat/300404670"


@pytest.fixture(scope="module")
def mapper():
    cfgs = SimpleNamespace(globals={}, results={"merged": {}})
    return Mapper({"all_configs": cfgs, "namespace": "http://example.org/", "name": "x"})


def period(content):
    return {"type": "Period",
            "identified_by": [{"type": "Name", "content": content,
                               "classified_as": [{"id": NAME, "type": "Type"}]}]}


def years(record):
    ts = record.get("timespan")
    if not ts:
        return None
    return ts["begin_of_the_begin"][:4], ts["end_of_the_end"][:4]


@pytest.mark.parametrize("content,expected", [
    ("Five Hu and the Sixteen kingdoms, 304-439", ("0304", "0439")),   # after the comma
    ("19th century", ("1800", "1899")),                                # one century
    ("early 12th century", ("1100", "1199")),
    ("12th century - 15th century", ("1100", "1499")),                 # a range of centuries
    ("1800-1850", ("1800", "1850")),                                   # the name as it stands
])
def test_each_form_of_name_gives_its_dates(mapper, content, expected):
    rec = mapper.process_period_record(period(content))
    assert years(rec) == expected
    assert rec["timespan"]["identified_by"][0]["content"] == content


def test_the_timespan_ends_on_the_last_day(mapper):
    rec = mapper.process_period_record(period("19th century"))
    assert rec["timespan"]["end_of_the_end"] == "1899-12-31T23:59:59"


def test_a_name_with_no_dates_gets_no_timespan(mapper):
    assert years(mapper.process_period_record(period("Bronze Age"))) is None


def test_an_existing_timespan_is_kept(mapper):
    rec = period("19th century")
    rec["timespan"] = {"type": "TimeSpan", "begin_of_the_begin": "1850"}
    assert mapper.process_period_record(rec)["timespan"] == {
        "type": "TimeSpan", "begin_of_the_begin": "1850"}
