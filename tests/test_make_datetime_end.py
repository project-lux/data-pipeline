"""make_datetime ends a range on its last second, whichever parser read it.

The EDTF fallback (ranges, ``185X``, ``1850~``, ``circa 1850``) gets its
upper bound as the last DAY of the range at 00:00:00 and took one second
off it, so every such end was a day early: ``1800 - 1899`` ended
``1899-12-30T23:59:59`` where ``1899`` alone ends on December 31.
"""

import pytest

from lux_pipeline.process.utils.mapper_utils import make_datetime


@pytest.mark.parametrize("value,begin,end", [
    ("1800 - 1899", "1800-01-01T00:00:00", "1899-12-31T23:59:59"),   # text range -> EDTF interval
    ("1800/1899", "1800-01-01T00:00:00", "1899-12-31T23:59:59"),
    ("185X", "1850-01-01T00:00:00", "1859-12-31T23:59:59"),          # unspecified digits
    ("1850~", "1849-01-01T00:00:00", "1851-12-31T23:59:59"),         # approximate: fuzzy bounds
    ("1850-02/1852-02", "1850-02-01T00:00:00", "1852-02-29T23:59:59"),  # month precision, leap year
])
def test_an_edtf_range_ends_on_its_last_day(value, begin, end):
    assert make_datetime(value) == (begin, end)


@pytest.mark.parametrize("value", ["1899", "1899-12", "1899-12-31"])
def test_the_iso_path_agrees(value):
    """The numpy path (a plain date) was right already; the two now agree."""
    assert make_datetime(value)[1] == "1899-12-31T23:59:59"
