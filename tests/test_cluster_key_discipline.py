"""A member that reidentifies to another cluster is merged and reported.

Merge workers own disjoint YUIDs. reidentify() resolves a record to min()
over {the record's own YUID} plus {one per equivalent}, so when the idmap
disagrees with itself a member handed to cluster X can resolve to Y. Merge
used to write each member's rewritten row (recordcache2) under the YUID it
resolved to, and so into a row another worker owned: postgres reported that
as `deadlock detected`. Merge writes no member rows now; what is left is
that the content is still merged and the disagreement is an `identity`
event.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process.merger import MergeHandler
from cache_doubles import RowCache

X = "https://lux.test/data/person/" + "1" * 32   # the cluster being built
Y = "https://lux.test/data/person/" + "0" * 32   # a DIFFERENT cluster


class StubConfigs:
    internal = {}

    def __init__(self, sources):
        self.sources = sources

    def split_uri(self, uri):
        for name, src in self.sources.items():
            if src["namespace"] in uri:
                return (src, uri.rsplit(src["namespace"], 1)[1])
        raise ValueError(uri)


class StubReidentifier:
    """Returns whatever YUID it is told to -- standing in for the equivalents
    disagreeing with the record's own assignment."""

    def __init__(self, yuid):
        self.yuid = yuid

    def reidentify(self, record, rectype=None):
        return {"data": dict(record["data"]), "yuid": self.yuid,
                "identifier": record.get("identifier", "")}


class StubMerger:
    def __init__(self):
        self.merged = []

    def merge(self, record, other):
        self.merged.append(other["yuid"])
        return record


class StubRefMgr:
    def delete_done_ref(self, eq):
        pass


def handler(resolves_to):
    dnb = {"name": "dnb", "type": "external", "merge_order": 1,
           "namespace": "https://d-nb.info/gnd/",
           "recordcache": RowCache({"118540238##quaPerson":
                                    {"identifier": "118540238##quaPerson",
                                     "data": {"id": "https://d-nb.info/gnd/118540238",
                                              "type": "Person"}}})}
    h = object.__new__(MergeHandler)
    h.config = StubConfigs({"dnb": dnb})
    h.idmap = {}
    h.merger = StubMerger()
    h.reference_manager = StubRefMgr()
    h.reidentifier = StubReidentifier(resolves_to)
    return h, dnb


def cluster_record():
    return {"data": {"id": X, "type": "Person"}, "source": "yuag"}


EQUIVS = ["https://d-nb.info/gnd/118540238##quaPerson"]


def escapes(monkeypatch):
    from lux_pipeline.process import merger
    seen = []
    monkeypatch.setattr(merger, "event",
                        lambda kind, message, **f: seen.append((kind, f)))
    return seen


def test_member_of_its_own_cluster_is_merged_quietly(monkeypatch):
    seen = escapes(monkeypatch)
    h, dnb = handler(X.rsplit("/", 1)[-1])
    h.merge(cluster_record(), list(EQUIVS))
    assert h.merger.merged == [X.rsplit("/", 1)[-1]]
    assert seen == []
    assert set(dnb) == {"name", "type", "merge_order", "namespace", "recordcache"}


def test_member_escaping_the_cluster_is_reported(monkeypatch):
    """The DNB record was handed to us as a member of X, but resolves to Y."""
    seen = escapes(monkeypatch)
    h, dnb = handler(Y.rsplit("/", 1)[-1])
    h.merge(cluster_record(), list(EQUIVS))
    assert [(k, f["failure"], f["reidentified_as"]) for k, f in seen] == \
        [("identity", "cluster_escape", Y.rsplit("/", 1)[-1])]


def test_escaping_record_still_contributes_its_content():
    """Skipping the row must not silently drop the record from the merge --
    the data is still a legitimate member of this cluster."""
    h, dnb = handler(Y.rsplit("/", 1)[-1])
    h.merge(cluster_record(), list(EQUIVS))
    assert h.merger.merged == [Y.rsplit("/", 1)[-1]], \
        "content should still be merged when the member escapes"
