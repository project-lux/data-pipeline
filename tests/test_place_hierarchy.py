"""A source's place hierarchy kept with ``trust_place_hierarchy`` (#394):
merge keeps its members' ``part_of`` beside an external member's, and the
final mapper keeps a place's only parent when the place has a member from
such a source. Without the key, both are as before."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process.merger import MergeHandler
from lux_pipeline.sources.lux.final.mapper import Cleaner

YPM_NS = "https://ypm.example/place/"
ILS_NS = "https://ils.example/place/"
TGN_NS = "http://vocab.getty.edu/tgn/"
LUX = "https://lux.collections.yale.edu/data/place/"


def sources(trust):
    ypm = {"name": "ypm", "type": "internal", "namespace": YPM_NS}
    if trust:
        ypm["trust_place_hierarchy"] = True
    return {"ypm": ypm, "ils": {"name": "ils", "type": "internal", "namespace": ILS_NS},
            "tgn": {"name": "tgn", "type": "external", "namespace": TGN_NS}}


class Cfgs:
    def __init__(self, trust):
        self.srcs = sources(trust)
        self.internal = {k: v for k, v in self.srcs.items() if v["type"] == "internal"}

    def split_uri(self, uri):
        for src in self.srcs.values():
            if uri.startswith(src["namespace"]):
                return (src, uri[len(src["namespace"]):])
        return None


def place(src, ident, parent=None):
    data = {"id": f"{LUX}{ident}", "type": "Place"}
    if parent:
        data["part_of"] = [{"id": f"{LUX}{parent}", "type": "Place"}]
    return {"source": src, "identifier": ident, "data": data}


# --- merge --------------------------------------------------------------------


def merged_parts(trust, base_src="ypm"):
    cfgs = Cfgs(trust)
    m = object.__new__(MergeHandler)
    m.config = cfgs
    record = place(base_src, "base", parent="p-base")
    to_do = [(cfgs.srcs["ypm"], place("ypm", "y", parent="p-ypm")),
             (cfgs.srcs["ils"], place("ils", "i", parent="p-ils")),
             (cfgs.srcs["tgn"], place("tgn", "t", parent="p-tgn"))]
    to_do = m.pre_merge_fixes(record, to_do)
    parts = {r["identifier"]: [p["id"].rsplit("/", 1)[1] for p in r["data"].get("part_of", [])]
             for _, r in to_do}
    parts["base"] = [p["id"].rsplit("/", 1)[1] for p in record["data"].get("part_of", [])]
    return parts


def test_a_trusting_sources_hierarchy_is_kept_beside_the_external_one():
    assert merged_parts(True) == {"base": ["p-base"], "y": ["p-ypm"], "i": [], "t": ["p-tgn"]}
    # the base record from a source that does not trust its hierarchy
    assert merged_parts(True, base_src="ils")["base"] == []


def test_without_the_key_internal_hierarchies_go_as_before():
    assert merged_parts(False) == {"base": [], "y": [], "i": [], "t": ["p-tgn"]}


# --- the final mapper's only-parent rule --------------------------------------


class Idmap:
    """The parent's cluster: `members`."""

    def __init__(self, members):
        self.members = members

    def __getitem__(self, key):
        return self.members


def cleaner(trust, parent_members):
    m = object.__new__(Cleaner)
    m.configs = Cfgs(trust)
    m.idmap = Idmap(parent_members)
    # transform's steps that are not the hierarchy's
    m.process_names = lambda data: True
    m.process_images = lambda data: None
    m.check_for_metatypes = lambda data: None
    m.apply_record_fixes = lambda rec: rec
    return m


def parents(trust, equivalent=(), srcs=None, parent_members=(f"{ILS_NS}p##quaPlace",)):
    data = {"id": f"{LUX}x", "type": "Place",
            "part_of": [{"id": f"{LUX}parent", "type": "Place"}],
            "equivalent": [{"id": e, "type": "Place"} for e in equivalent]}
    rec = {"data": data}
    if srcs is not None:
        rec["sources"] = srcs
    out = cleaner(trust, list(parent_members)).transform(rec, "Place")
    return [p["id"] for p in out["data"].get("part_of", [])]


@pytest.mark.parametrize("equivalent,srcs", [
    ([f"{YPM_NS}1"], None),        # a member's URI among the equivalents
    ([], ["ils", "ypm"]),          # the sources the merge recorded
])
def test_a_trusting_sources_only_parent_is_kept(equivalent, srcs):
    assert parents(True, equivalent, srcs) == [f"{LUX}parent"]


@pytest.mark.parametrize("trust,equivalent,srcs", [
    (True, [f"{ILS_NS}1", f"{TGN_NS}1", "http://nothing.example/1"], ["ils"]),
    (False, [f"{YPM_NS}1"], ["ypm"]),
])
def test_otherwise_an_only_parent_with_no_external_member_goes(trust, equivalent, srcs):
    assert parents(trust, equivalent, srcs) == []


def test_an_only_parent_with_an_external_member_stays():
    assert parents(False, parent_members=(f"{TGN_NS}1##quaPlace",)) == [f"{LUX}parent"]
