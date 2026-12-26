"""WofMapper.transform (sources/wof/mapper.py): a Who's On First feature in,
the Place out, and above all its `defined_by`."""

from types import SimpleNamespace

import pytest
from shapely import wkt

from lux_pipeline.sources.wof.mapper import WofMapper


@pytest.fixture
def wof():
    cfgs = SimpleNamespace(globals={}, internal={}, external={}, results={"merged": {}})
    return WofMapper({"all_configs": cfgs, "namespace": "https://data.whosonfirst.org/", "name": "wof"})


def feature(geometry, **props):
    return {"id": 85632773, "properties": {"wof:name": "Somewhere", **props}, "geometry": geometry}


def defined_by(wof, feat):
    return wof.transform({"identifier": "85632773", "data": feat}, "Place")["data"].get("defined_by")


def square(x, y, size=1.0):
    """A closed ring, as floats (WoF writes them so)."""
    x, y = float(x), float(y)
    return [[x, y], [x + size, y], [x + size, y + size], [x, y + size], [x, y]]


POINT_GEOM = {"type": "Point", "coordinates": [2.5, 1.5]}


# --- BUG12: only mps: coordinates -----------------------------------------------

def test_a_feature_with_only_mps_coordinates_is_its_point(wof):
    feat = feature(POINT_GEOM, **{"mps:latitude": 1.5, "mps:longitude": 2.5})
    assert defined_by(wof, feat) == "POINT (2.5 1.5 )"


def test_lbl_coordinates_win_as_before(wof):
    feat = feature(POINT_GEOM, **{"lbl:latitude": 3.0, "lbl:longitude": 4.0,
                                  "mps:latitude": 1.5, "mps:longitude": 2.5})
    assert defined_by(wof, feat) == "POINT (4.0 3.0 )"


# --- BUG13: no shape and no point ------------------------------------------------

def test_a_feature_with_no_shape_and_no_point_is_kept_without_geometry(wof):
    rec = wof.transform({"identifier": "85632773", "data": feature(POINT_GEOM)}, "Place")
    assert rec["data"]["_label"] == "Somewhere"
    assert "defined_by" not in rec["data"]
