"""RecordMerger.merge_activity keeps the narrower of two timespans. The
base record's BC dates had their sign stripped (so -0500..-0400 measured
as minus a century, and -0100..0100 as nothing) and the merged record's
did not parse at all, so a BC timespan from a later member could never
win. Both are now measured from signed years. AD timespans are as before
(pinned)."""

import pytest

from lux_pipeline.process.merger import RecordMerger


def ts(b, e, estimated=False):
    t = {"type": "TimeSpan"}
    if b:
        t["begin_of_the_begin"] = f"{b}T00:00:00"
    if e:
        t["end_of_the_end"] = f"{e}T23:59:59"
    if estimated:
        t["classified_as"] = [{"id": "x", "type": "Type", "_label": "Estimated"}]
    return t


def winner(rts, mts):
    rec = {"id": "https://lux.example/event/x", "type": "Period", "timespan": rts}
    object.__new__(RecordMerger).merge_activity(rec, {"timespan": mts}, "src", [])
    return "merge" if rec["timespan"] is mts else "rec"


@pytest.mark.parametrize("r,m,expected", [
    # BC: the narrower wins whichever side it is on
    (ts("-0500-01-01", "-0400-12-31"), ts("-0450-01-01", "-0440-12-31"), "merge"),
    (ts("-0450-01-01", "-0440-12-31"), ts("-0500-01-01", "-0400-12-31"), "rec"),
    (ts("1000-01-01", "1500-12-31"), ts("-0450-01-01", "-0440-12-31"), "merge"),
    (ts("-0450-01-01", "-0440-12-31"), ts("1000-01-01", "1500-12-31"), "rec"),
    # across the era: 200 years, not none
    (ts("-0100-01-01", "0100-12-31"), ts("0001-01-01", "0050-12-31"), "merge"),
    (ts("0001-01-01", "0050-12-31"), ts("-0100-01-01", "0100-12-31"), "rec"),
])
def test_bc_timespans_are_measured(r, m, expected):
    assert winner(r, m) == expected


@pytest.mark.parametrize("r,m,expected", [
    # as on main
    (ts("1900-01-01", "1950-12-31"), ts("1910-01-01", "1920-12-31"), "merge"),
    (ts("1910-01-01", "1920-12-31"), ts("1900-01-01", "1950-12-31"), "rec"),
    (ts("1910-01-01", "1920-12-31"), ts("1910-01-01", "1920-12-31"), "rec"),
    (ts("1910-03-01", "1910-03-31"), ts("1910-03-02", "1910-03-30"), "merge"),
    (ts("1900-01-01", None), ts("1910-01-01", "1920-12-31"), "merge"),
    (ts("1910-01-01", "1920-12-31"), ts("1900-01-01", None), "rec"),
    (ts("1900-01-01", "1950-12-31", estimated=True), ts("1800-01-01", "1990-12-31"), "merge"),
    (ts("1900-01-01", "1950-12-31"), ts("bad", "1920-12-31"), "rec"),
    (ts("bad", "1950-12-31"), ts("1910-01-01", "1920-12-31"), "merge"),
])
def test_ad_timespans_as_before(r, m, expected):
    assert winner(r, m) == expected


def test_an_instant_from_a_later_member_does_not_win_as_before():
    # a zero-length span is falsy: kept as on main
    r = {"type": "TimeSpan", "begin_of_the_begin": "1910-01-01T00:00:00",
         "end_of_the_end": "1920-12-31T23:59:59"}
    m = {"type": "TimeSpan", "begin_of_the_begin": "1915-06-01T00:00:00",
         "end_of_the_end": "1915-06-01T00:00:00"}
    assert winner(r, m) == "rec"
