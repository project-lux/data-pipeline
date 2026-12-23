"""Items merged on Wikidata, as same-as pairs (pipeline-configs
`wikidata_merged`, a member of `pairs`; docs/artifacts.md, "Pairs"): what
the real reconciler and collector make of a pair whose one side is a record
the source no longer has. AAT stands in for Wikidata: nothing here is
particular to either.
"""

import copy

import pytest

from lux_pipeline.artifacts.stores import pairs as store_mod
from lux_pipeline.process.reconciler import Reconciler
from lux_pipeline.sources.lux.final.reconciler import GlobalReconciler
from webui_fixtures import make_configs

AAT = "http://vocab.getty.edu/aat/"
MERGED, MERGED2, KEPT, OTHER = (f"{AAT}{n}" for n in (300000001, 300000002, 300000003, 300000004))


class Store:
    """The compiled store's `partners`, each pair both ways."""

    def __init__(self, equivs=(), diffs=()):
        self.dbs = {"equivs": {}, "diffs": {}}
        for which, pairs in (("equivs", equivs), ("diffs", diffs)):
            for a, b in pairs:
                self.dbs[which].setdefault(a, []).append(b)
                self.dbs[which].setdefault(b, []).append(a)

    def partners(self, which, uris):
        return {u: self.dbs[which][u] for u in uris if u in self.dbs[which]}

    def origins(self, which, a, b):
        return []


@pytest.fixture
def reconcile(tmp_path, monkeypatch):
    cfgs = make_configs(tmp_path, instantiate=True, sources=("ycba", "aat"))
    aat = cfgs.external["aat"]
    aat["mapper"].transform = lambda rec, rectype, reference=False: {
        "data": copy.deepcopy(rec["data"]), "source": "aat"}

    def run(cited, held, store):
        """The equivalents, less itself, of an internal record citing
        `cited` when AAT has the records `held`."""
        monkeypatch.setattr(store_mod.PairsStore, "opened", lambda configs: store)
        glob = object.__new__(GlobalReconciler)
        glob.configs, glob._has_store = cfgs, True
        glob.debug, glob.debug_graph = False, {}
        cfgs.results["merged"]["reconciler"] = glob
        for uri in held:
            aat["datacache"][uri[len(AAT):]] = {"id": uri, "type": "Type", "_label": uri[-1]}
        me = f"{cfgs.internal['ycba']['namespace']}concept/1"
        rec = {"source": "ycba", "identifier": "concept/1",
               "data": {"id": me, "type": "Type", "_label": "x",
                        "equivalent": [{"id": u, "type": "Type"} for u in cited]}}
        out = Reconciler(cfgs, None, None).reconcile(rec)
        return {e["id"] for e in out["data"]["equivalent"]} - {me}
    return run


def test_a_record_citing_a_merged_item_gets_the_one_it_is_now(reconcile):
    # the dump no longer has the merged item: nothing else leads to KEPT.
    # The id the record itself cites stays beside it, in the same cluster
    assert reconcile([MERGED], [KEPT], Store()) == set()
    assert reconcile([MERGED], [KEPT], Store([(MERGED, KEPT)])) == {MERGED, KEPT}


def test_one_merged_since_the_dump_joins_the_two_records(reconcile):
    # both still have a record: Q31856553 and Q57719 on 2026-12-22
    store = Store([(MERGED, KEPT)])
    assert reconcile([MERGED], [MERGED, KEPT], store) == {MERGED, KEPT}
    assert reconcile([KEPT], [MERGED, KEPT], store) == {MERGED, KEPT}


def test_items_the_source_no_longer_has_are_not_kept(reconcile):
    # the full list gives some items hundreds: none is left on the record
    store = Store([(MERGED, KEPT), (MERGED2, KEPT)])
    assert reconcile([KEPT], [KEPT], store) == {KEPT}


def test_a_merge_of_a_merge_is_followed(reconcile):
    store = Store([(MERGED, MERGED2), (MERGED2, KEPT)])
    assert reconcile([MERGED], [KEPT], store) == {KEPT}


def test_different_from_wins(reconcile):
    # a merge a curator says is wrong
    store = Store([(MERGED, KEPT)], diffs=[(MERGED, KEPT)])
    assert reconcile([MERGED], [MERGED, KEPT], store) == {MERGED}
    assert reconcile([KEPT], [MERGED, KEPT], store) == {KEPT}
