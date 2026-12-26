"""RecordMerger.merge_place's choice between two places' geometries
(#168): a MULTIPOLYGON is an area, ranked as a polygon is (it was
"unknown", and lost to a point); a GeoJSON Feature or bare geometry is
read (it appended nothing, and the next line raised IndexError). Every
outcome between points, polygons, FeatureCollections, invalid WKT and
text is as it was (pinned below from main)."""

import json
import logging

import pytest

from lux_pipeline.process.merger import RecordMerger

V = {
    "point": "POINT ( -72.9 41.3 )",
    "point2": "POINT ( -72.92 41.31 )",
    "box": "POLYGON ((0 0, 0 1, 1 1, 1 0, 0 0))",
    "detailed": "POLYGON ((0 0, 0 1, 0.5 1.5, 1 1, 1 0, 0.5 -0.5, 0 0))",
    "fc": json.dumps({"type": "FeatureCollection", "features": [{"type": "Feature", "geometry": {
        "type": "Polygon", "coordinates": [[[0, 0], [0, 2], [2, 2], [2, 0], [0, 0]]]}}]}),
    "invalid": "POLYGON ((0 0, 0 1",
    "text": "near the river",
    # two boxes: 10 vertices in all
    "multi": "MULTIPOLYGON (((0 0, 0 1, 1 1, 1 0, 0 0)), ((5 5, 5 6, 6 6, 6 5, 5 5)))",
    # one triangle and one box: 4 + 5 = 9 vertices, fewer than "big" (11)
    "multi_small": "MULTIPOLYGON (((0 0, 0 1, 1 0, 0 0)), ((5 5, 5 6, 6 6, 6 5, 5 5)))",
    "big": "POLYGON ((0 0, 0 1, 0.5 1.5, 1 2, 1.5 2, 2 1.5, 2 1, 1.5 0, 1 -0.5, 0.5 -0.5, 0 0))",
    "feature": json.dumps({"type": "Feature", "geometry": {
        "type": "Polygon", "coordinates": [[[0, 0], [0, 3], [3, 3], [3, 0], [0, 0]]]}}),
    "bare": json.dumps({"type": "Polygon", "coordinates": [[[0, 0], [0, 4], [4, 4], [4, 0], [0, 0]]]}),
    "nogeom": json.dumps({"type": "Thing"}),
}
POINT = "POINT (-72.9 41.3)"
POINT2 = "POINT (-72.92 41.31)"
FC = "POLYGON ((0 0, 0 2, 2 2, 2 0, 0 0))"
FEATURE = "POLYGON ((0 0, 0 3, 3 3, 3 0, 0 0))"
BARE = "POLYGON ((0 0, 0 4, 4 4, 4 0, 0 0))"


def merged(a, b):
    """`defined_by` after merging b's into a's: a name from V for a value
    unchanged, the WKT written otherwise, None when deleted."""
    rec = {"id": "https://lux.example/place/x", "type": "Place", "defined_by": V[a]}
    object.__new__(RecordMerger).merge_place(rec, {"defined_by": V[b]}, "src", [])
    out = rec.get("defined_by")
    return next((k for k, v in V.items() if v == out), out)


# on main at ca7c16a9, every ordered pair of these
TODAY = [
    ('point', 'point2', POINT2),
    ('point', 'box', 'box'),
    ('point', 'detailed', 'detailed'),
    ('point', 'fc', FC),
    ('point', 'invalid', POINT),
    ('point', 'text', POINT),
    ('point2', 'point', 'point2'),
    ('point2', 'box', 'box'),
    ('point2', 'detailed', 'detailed'),
    ('point2', 'fc', FC),
    ('point2', 'invalid', POINT2),
    ('point2', 'text', POINT2),
    ('box', 'point', 'box'),
    ('box', 'point2', 'box'),
    ('box', 'detailed', 'detailed'),
    ('box', 'fc', 'box'),
    ('box', 'invalid', 'box'),
    ('box', 'text', 'box'),
    ('detailed', 'point', 'detailed'),
    ('detailed', 'point2', 'detailed'),
    ('detailed', 'box', 'detailed'),
    ('detailed', 'fc', 'detailed'),
    ('detailed', 'invalid', 'detailed'),
    ('detailed', 'text', 'detailed'),
    ('fc', 'point', 'fc'),
    ('fc', 'point2', 'fc'),
    ('fc', 'box', 'fc'),
    ('fc', 'detailed', 'detailed'),
    ('fc', 'invalid', FC),
    ('fc', 'text', FC),
    ('invalid', 'point', POINT),
    ('invalid', 'point2', POINT2),
    ('invalid', 'box', 'box'),
    ('invalid', 'detailed', 'detailed'),
    ('invalid', 'fc', FC),
    ('invalid', 'text', None),
    ('text', 'point', POINT),
    ('text', 'point2', POINT2),
    ('text', 'box', 'box'),
    ('text', 'detailed', 'detailed'),
    ('text', 'fc', FC),
    ('text', 'invalid', None),
]


@pytest.mark.parametrize("a,b,expected", TODAY)
def test_points_polygons_and_text_as_before(a, b, expected):
    assert merged(a, b) == expected


def test_no_geometry_to_merge_leaves_the_record_alone():
    rec = {"id": "x", "type": "Place", "defined_by": V["point"]}
    object.__new__(RecordMerger).merge_place(rec, {}, "src", [])
    assert rec["defined_by"] == V["point"]


@pytest.mark.parametrize("a,b,expected", [
    ("point", "multi", "multi"),        # was the point
    ("multi", "point", "multi"),        # was replaced by the point
    ("box", "multi", "multi"),          # 10 vertices against 5; was the box
    ("multi", "box", "multi"),
    ("multi", "big", "big"),            # 10 against 11
    ("big", "multi", "big"),
    ("multi_small", "detailed", "multi_small"),  # 9 against 7
    ("detailed", "multi_small", "multi_small"),
    ("multi", "text", "multi"),
    ("text", "multi", "multi"),
])
def test_a_multipolygon_is_an_area(a, b, expected):
    assert merged(a, b) == expected


@pytest.mark.parametrize("a,b,expected", [
    ("feature", "point", "feature"),    # was IndexError
    ("point", "feature", FEATURE),
    ("bare", "point", "bare"),
    ("point", "bare", BARE),
    ("feature", "bare", "feature"),     # 5 vertices each, the same precision: kept, as for polygons
    ("nogeom", "point", POINT),         # treated as absent
    ("point", "nogeom", POINT),
])
def test_a_geojson_feature_or_geometry_is_read(a, b, expected, caplog):
    caplog.set_level(logging.WARNING, logger="lux_pipeline")
    assert merged(a, b) == expected
    if "nogeom" in (a, b):
        assert "Unknown place.defined_by value" in caplog.text
