"""RecordMerger.merge_activity keeps the narrower of two timespans. The
base record's BC dates had their sign stripped (so -0500..-0400 measured
as minus a century, and -0100..0100 as nothing) and the merged record's
did not parse at all, so a BC timespan from a later member could never
win. Both are now measured from signed years, as numbers (deep time
too); a reversed span with a BC end is never narrower. AD timespans are as
before (pinned), and so is what does not parse."""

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


def raw(b, e):
    return {"type": "TimeSpan", "begin_of_the_begin": b, "end_of_the_end": e}


@pytest.mark.parametrize("r,m,expected", [
    # a reversed BC span on the merging side is never narrower
    (ts("-0500-01-01", "-0400-12-31"), ts("-0400-01-01", "-0500-12-31"), "rec"),
    (ts("1000-01-01", "1500-12-31"), ts("0100-01-01", "-0100-12-31"), "rec"),
    # nor on the record's side: it counts as unmeasured (100,000 days)
    (ts("-0400-01-01", "-0500-12-31"), ts("-0500-01-01", "-0400-12-31"), "merge"),
    (ts("-0400-01-01", "-0500-12-31"), ts("1000-01-01", "1800-12-31"), "rec"),
    # a reversed AD span keeps its negative width, as on main: it wins on
    # the merging side and is never replaced on the record's
    (ts("1900-01-01", "1950-12-31"), ts("1920-01-01", "1910-12-31"), "merge"),
    (ts("1920-01-01", "1910-12-31"), ts("1912-01-01", "1913-12-31"), "rec"),
])
def test_reversed_spans(r, m, expected):
    assert winner(r, m) == expected


@pytest.mark.parametrize("r,m,expected", [
    # deep time, beyond a timedelta's 999,999,999 days: a 56-million-year
    # span is not replaced by a wider one, and a narrower one replaces it
    (ts("-201300000-01-01", "-145000000-12-31"), ts("1700-01-01", "1900-12-31"), "merge"),
    (ts("-201300000-01-01", "-145000000-12-31"), ts("-201300000-01-01", "-145000000-12-31"), "rec"),
    (ts("-201300000-01-01", "-145000000-12-31"), ts("-170000000-01-01", "-150000000-12-31"), "merge"),
    (ts("-170000000-01-01", "-150000000-12-31"), ts("-201300000-01-01", "-145000000-12-31"), "rec"),
    (ts("-0500-01-01", "-0400-12-31"), ts("-201300000-01-01", "-145000000-12-31"), "rec"),
    # five-digit BC years are measured
    (ts("-12000-01-01", "-10000-12-31"), ts("-11000-01-01", "-10500-12-31"), "merge"),
    (ts("-11000-01-01", "-10500-12-31"), ts("-12000-01-01", "-10000-12-31"), "rec"),
])
def test_deep_time_is_measured(r, m, expected):
    assert winner(r, m) == expected


def test_deep_time_widths_are_numbers():
    m = object.__new__(RecordMerger)
    width = m._timespan_width("-201300000-01-01T00:00:00", "-145000000-12-31T23:59:59")
    assert 56_300_000 < width / (365.2425 * 86400) < 56_300_002
    assert m._timespan_width("1900-01-01T00:00:00", "1900-01-02T00:00:00") == 86400


@pytest.mark.parametrize("b,e", [
    # not measured (as on main and before this fix): a number, year 0000
    # (strptime has no year zero), a five-digit AD year
    (1900, 1950), ("1900-01-01T00:00:00", 1950), (-500, -400),
    ("0000-01-01T00:00:00", "0010-12-31T23:59:59"),
    ("-0010-01-01T00:00:00", "0000-12-31T23:59:59"),
    ("10000-01-01T00:00:00", "10500-12-31T23:59:59"),
    ("-0100-01-01T00:00:00", "10500-12-31T23:59:59"),
])
def test_what_is_not_measured(b, e):
    assert object.__new__(RecordMerger)._timespan_width(b, e) is None


@pytest.mark.parametrize("r,m,expected", [
    # numeric dates (merge_activity raised TypeError on main): the record's
    # side is unmeasured, the merging side never wins
    (raw(1900, 1950), ts("1910-01-01", "1920-12-31"), "merge"),
    (raw(1900, 1950), ts("1000-01-01", "1500-12-31"), "rec"),
    (ts("1900-01-01", "1950-12-31"), raw(1910, 1920), "rec"),
    # year 0000 and five-digit AD years: the same
    (ts("0000-01-01", "0010-12-31"), ts("1910-01-01", "1920-12-31"), "merge"),
    (ts("1900-01-01", "1950-12-31"), ts("0000-01-01", "0000-12-31"), "rec"),
    (ts("1900-01-01", "1950-12-31"), ts("10000-01-01", "10000-12-31"), "rec"),
    (ts("10000-01-01", "10500-12-31"), ts("1910-01-01", "1920-12-31"), "merge"),
])
def test_unmeasured_sides(r, m, expected):
    assert winner(r, m) == expected
