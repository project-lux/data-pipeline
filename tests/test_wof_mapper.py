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


# --- BUG21: a real multipolygon -----------------------------------------------------

def test_a_polygon_is_a_polygon_as_before(wof):
    feat = feature({"type": "Polygon", "coordinates": [square(0, 0)]})
    assert defined_by(wof, feat) == "POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))"


def test_a_multipolygon_of_one_ring_is_a_polygon_as_before(wof):
    feat = feature({"type": "MultiPolygon", "coordinates": [[square(0, 0)]]})
    assert defined_by(wof, feat) == "POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))"


def test_a_real_multipolygon_is_a_multipolygon_of_its_rounded_parts(wof):
    one = square(0.123456789, 0.0)
    feat = feature({"type": "MultiPolygon", "coordinates": [[one], [square(5, 5)]]},
                   **{"geom:bbox": "0.123456789,0,6,6"})
    got = wkt.loads(defined_by(wof, feat))
    assert got.geom_type == "MultiPolygon"
    assert [list(p.exterior.coords) for p in got.geoms] == [
        [(0.12346, 0.0), (1.12346, 0.0), (1.12346, 1.0), (0.12346, 1.0), (0.12346, 0.0)],
        [(5.0, 5.0), (6.0, 5.0), (6.0, 6.0), (5.0, 6.0), (5.0, 5.0)]]


def test_a_part_too_small_to_be_more_than_a_point_is_dropped(wof):
    tiny = square(9, 9, 0.001)
    feat = feature({"type": "MultiPolygon", "coordinates": [[square(0, 0)], [square(5, 5)], [tiny]]})
    got = wkt.loads(defined_by(wof, feat))
    assert got.geom_type == "MultiPolygon" and len(got.geoms) == 2


def test_one_part_left_is_a_polygon(wof):
    feat = feature({"type": "MultiPolygon", "coordinates": [[square(0, 0)], [square(9, 9, 0.001)]]})
    assert defined_by(wof, feat) == "POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))"


def test_when_every_part_is_too_small_the_bounding_box_as_before(wof):
    feat = feature({"type": "MultiPolygon", "coordinates": [[square(0, 0, 0.001)], [square(9, 9, 0.001)]]},
                   **{"geom:bbox": "0,0,9.001,9.001"})
    assert defined_by(wof, feat) == "POLYGON ((0 0, 9.001 0, 9.001 9.001, 0 9.001, 0 0))"


def test_a_part_with_many_points_is_simplified(wof):
    import math
    ring = [[round(10 * math.cos(2 * math.pi * i / 2000), 6), round(10 * math.sin(2 * math.pi * i / 2000), 6)]
            for i in range(2000)]
    ring.append(ring[0])
    feat = feature({"type": "MultiPolygon", "coordinates": [[ring], [square(50, 50)]]})
    got = wkt.loads(defined_by(wof, feat))
    assert got.geom_type == "MultiPolygon"
    assert 100 <= len(got.geoms[0].exterior.coords) <= 600


def test_a_polygon_in_integers_is_a_polygon(wof):
    ring = [[0, 0], [1, 0], [1, 1], [0, 1], [0, 0]]
    assert defined_by(wof, feature({"type": "Polygon", "coordinates": [ring]})) == \
        "POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))"


def test_a_part_with_two_points_is_dropped_not_the_record(wof):
    # Polygon() refuses fewer than three points: such a part is no ring
    feat = feature({"type": "MultiPolygon",
                    "coordinates": [[square(0, 0)], [square(5, 5)], [[[9.0, 9.0], [9.5, 9.5]]]]})
    got = wkt.loads(defined_by(wof, feat))
    assert got.geom_type == "MultiPolygon" and len(got.geoms) == 2


# --- BUG43: repeated points -------------------------------------------------------

def test_a_repeated_point_is_dropped_from_the_polygon(wof):
    ring = [[0.0, 0.0], [1.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 1.0], [0.0, 1.0], [0.0, 0.0]]
    assert defined_by(wof, feature({"type": "Polygon", "coordinates": [ring]})) == \
        "POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))"


def test_points_made_equal_by_the_rounding_are_dropped(wof):
    ring = [[0.0, 0.0], [1.0, 0.0], [1.000001, 0.000002], [1.0, 1.0], [0.0, 1.0], [0.0, 0.0]]
    assert defined_by(wof, feature({"type": "Polygon", "coordinates": [ring]})) == \
        "POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))"


def test_a_repeated_point_is_dropped_from_each_multipolygon_part(wof):
    a = square(0, 0)
    a.insert(1, list(a[0]))
    b = square(10, 10)
    b.insert(3, list(b[2]))
    geom = wkt.loads(defined_by(wof, feature({"type": "MultiPolygon", "coordinates": [[a], [b]]})))
    assert geom.geom_type == "MultiPolygon"
    assert [len(p.exterior.coords) for p in geom.geoms] == [5, 5]


def test_a_ring_left_with_too_few_points_falls_back_as_too_small(wof):
    # a sliver whose points round to two: too small, so the bounding box
    ring = [[0.0, 0.0], [1.0, 0.0], [1.000001, 0.0], [0.0, 0.000001], [0.0, 0.0]]
    feat = feature({"type": "Polygon", "coordinates": [ring]}, **{"geom:bbox": "0,0,2,2"})
    assert defined_by(wof, feat) == "POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))"
