"""`lux update`'s merge (docs/incremental-update-spec.md, "Step 4"):
`plan_merge` (the clusters to build again and their base records,
``to_merge.txt`` and the work directory's ``reference_uris.txt``), and
`lux merge --work-dir` building them with the real `merge_slice` on the
W00 installation (a memory idmap in place of the filesystem one, which
has no `get_cluster`): a deleted member's cluster rebuilt without it, an
absorbed YUID's referrer rebuilt pointing at the winner, ``temp_dir``'s
references file neither read nor written, and a build's call to the phase
unchanged."""

import json
import sys
from argparse import Namespace
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))
sys.path.insert(0, str(Path(__file__).parent))

from lux_pipeline.cli.merge import CommandHandler
from lux_pipeline.process.tasks import _task_manager, merge_task
from lux_pipeline.process.tasks.merge_task import MergeManager
from lux_pipeline.process.update import merge as update_merge
from lux_pipeline.process.update.merge import MERGE_FILE, plan_merge, read_merge_list
from lux_pipeline.progress import null_progress
from lux_pipeline.storage.idmap.memory import IdMap
from lux_pipeline.storage.qlever.refgraph import ReferenceGraph

from test_refgraph import REFS, INTERNAL, TRUE, TYPE, server  # noqa: E402,F401
from webui_fixtures import TOKEN, make_configs  # noqa: E402

AAT = "http://vocab.getty.edu/aat/"
# the globals the reidentifier, merger and final mapper read
GLOBALS = ("primaryName", "alternateName", "sortName", "displayName", "alternateTitle",
           "officialName", "translatedTitle")
# temp_dir's references file in the old format, which merge refuses to read:
# reading it would fail the run
BUILD_REFS = "dist|uri\n"


class Map(IdMap):
    """The memory idmap as merge uses one."""
    update_token = TOKEN

    def enable_memory_cache(self):
        pass

    def disable_memory_cache(self):
        pass


def qua(uri, typ):
    return f"{uri}##qua{typ}"


def obj(ns, n, label, refs=()):
    return {"@context": "https://linked.art/ns/v1/linked-art.json", "id": f"{ns}object/{n}",
            "type": "HumanMadeObject", "_label": label,
            "classified_as": [{"id": f"{AAT}{r}", "type": "Type", "_label": f"aat {r}"}
                              for r in refs]}


def concept(n, label):
    return {"@context": "https://linked.art/ns/v1/linked-art.json", "id": f"{AAT}{n}",
            "type": "Type", "_label": label}


class World:
    """The W00 installation after an update's identify, before its merge:

    * object/1 changed (``changes.json``); cluster Y1, references aat
      300033618 (C1);
    * object/3 deleted from cluster Y2 = {object/2, object/3}; object/9
      deleted, its cluster Y6 emptied;
    * aat 300000010 joined aat 300000011: Y3 absorbed into Y4;
    * object/4 (Y5) references aat 300000010, so its merged record and the
      graph named Y3.
    """

    def __init__(self, tmp_path, monkeypatch, graph_url=None):
        cfgs = self.cfgs = make_configs(tmp_path / "inst", instantiate=True)
        idmap = self.idmap = Map()
        monkeypatch.setattr(cfgs, "get_idmap", lambda: idmap)
        monkeypatch.setattr(_task_manager.runtime, "get_configs", lambda *a, **kw: cfgs)
        for i, g in enumerate(GLOBALS):
            cfgs.globals_cfg[g] = f"30099990{i}"
            cfgs.globals[g] = idmap.mint(qua(f"{AAT}30099990{i}", "Type"), "concept")
        if graph_url:
            cfgs.refgraph_url = graph_url
            cfgs.refgraph_dir = str(tmp_path / "refgraph")
        ycba, aat = cfgs.internal["ycba"], cfgs.external["aat"]
        ns = self.ns = ycba["namespace"]
        self.merged = cfgs.results["merged"]["recordcache"]
        k = self.key = lambda n: qua(f"{ns}object/{n}", "HumanMadeObject")
        a = self.akey = lambda n: qua(f"{AAT}{n}", "Type")

        for n, label in (("300033618", "paintings"), ("300000010", "prints"),
                         ("300000011", "prints (visual works)")):
            aat["recordcache"][f"{n}##quaType"] = concept(n, label)
        self.c1 = idmap.mint(a("300033618"), "concept")
        self.y3 = idmap.mint(a("300000010"), "concept")
        self.y4 = idmap.mint(a("300000011"), "concept")
        # identify moved aat 300000010 to Y4: Y3 is left with no members
        idmap.delete(a("300000010"))
        idmap.set(a("300000010"), self.y4)

        records = {1: obj(ns, 1, "as harvested", ["300033618"]), 2: obj(ns, 2, "second"),
                   4: obj(ns, 4, "referrer", ["300000010"])}
        for n, rec in records.items():
            ycba["recordcache"][f"object/{n}"] = rec
        self.y1 = idmap.mint(k(1), "object")
        self.y2 = idmap.mint(k(2), "object")
        idmap.set(k(3), self.y2)
        self.y5 = idmap.mint(k(4), "object")
        self.y6 = idmap.mint(k(9), "object")
        # identify took the deleted members out (the harvest took their rows)
        idmap.delete(k(3))
        idmap.delete(k(9))

        # the last build's merged records, by YUID
        def merged(y, data):
            self.merged[y.rsplit("/", 1)[1]] = dict(data, id=y)

        merged(self.y2, dict(obj(ns, 2, "second"), equivalent=[
            {"id": f"{ns}object/2", "type": "HumanMadeObject"},
            {"id": f"{ns}object/3", "type": "HumanMadeObject"}]))
        merged(self.y3, concept("300000010", "prints"))
        merged(self.y5, dict(obj(ns, 4, "referrer"), classified_as=[
            {"id": self.y3, "type": "Type", "_label": "prints"}]))
        merged(self.y6, obj(ns, 9, "gone"))

        self.work = tmp_path / "update" / "work"
        self.work.mkdir(parents=True)
        self.identity = {"changed_clusters": {self.y1: [k(1)],
                                              self.y4: [a("300000010"), a("300000011")]},
                         "absorbed": {self.y3: self.y4},
                         "deleted_members": {k(3): self.y2, k(9): self.y6},
                         "new_yuids": [], "refused": 0}
        self.changes = {"changed": {"ycba": ["object/1"]},
                        "deleted": {"ycba": [{"identifier": "object/3"},
                                             {"identifier": "object/9"}]}, "taken": []}
        self.deleted = [{"qua": k(3), "yuid": self.y2, "members_left": [k(2)]},
                        {"qua": k(9), "yuid": self.y6, "members_left": []}]
        self.write()
        # a build's file in temp_dir, which the update must not touch
        self.temp_refs = Path(cfgs.temp_dir) / "reference_uris.txt"
        self.temp_refs.parent.mkdir(parents=True, exist_ok=True)
        self.temp_refs.write_text(BUILD_REFS)

    def write(self):
        for name, data in (("identity.json", self.identity), ("changes.json", self.changes),
                           ("deleted.json", self.deleted)):
            (self.work / name).write_text(json.dumps(data))

    def record(self, y):
        rec = self.merged[y.rsplit("/", 1)[1]]
        return rec["data"] if rec else None


class Inbound:
    """The graph's one question here: who references the absorbed YUID."""

    def __init__(self, refs):
        self.refs = refs
        self.asked = []

    def inbound(self, y):
        self.asked.append(y)
        return list(self.refs.get(y, ()))


@pytest.fixture
def world(tmp_path, monkeypatch):
    return World(tmp_path, monkeypatch)


# --- the list -----------------------------------------------------------------------


def test_the_list_from_its_four_sources_each_cluster_once(world):
    w = world
    graph = Inbound({w.y3: [w.y5]})
    plan = plan_merge(w.cfgs, w.idmap, str(w.work), graph=graph)
    assert graph.asked == [w.y3]
    # Y1: changed cluster and changed record (once); Y2: a deleted member's
    # cluster with members left; Y4: the absorption's winner; Y5: the
    # absorbed YUID's referrer. Not Y3 (absorbed) nor Y6 (emptied)
    assert plan["yuids"] == sorted([w.y1, w.y2, w.y4, w.y5])
    assert plan["skipped"] == [w.y6]
    assert read_merge_list(str(w.work)) == sorted([
        (w.y1, w.key(1)), (w.y2, w.key(2)), (w.y4, w.akey("300000010")),
        (w.y5, w.key(4))])
    # internal bases as the --recid lists of their source; the external one
    # a line of the work directory's references file, as write_done_refs writes it
    assert plan["internal"] == {"ycba": ["object/1", "object/2", "object/4"]}
    assert (w.work / "reference_uris.txt").read_text() == \
        f"0|{w.y4}|{w.akey('300000010')}\n"
    assert w.temp_refs.read_text() == BUILD_REFS


def test_a_changed_record_alone_is_looked_up_in_the_live_map(world):
    w = world
    w.identity = {"changed_clusters": {}, "absorbed": {}, "deleted_members": {}}
    w.deleted = []
    w.write()
    plan = plan_merge(w.cfgs, w.idmap, str(w.work))
    assert plan["yuids"] == [w.y1]


def test_the_lookups_are_strict(world, monkeypatch):
    w = world
    seen = []

    def strict(idmap, keys, **kw):
        seen.append(list(keys))
        return idmap.get_multi(keys)

    monkeypatch.setattr(update_merge, "strict_get_multi", strict)
    plan_merge(w.cfgs, w.idmap, str(w.work), graph=Inbound({}))
    asked = [k for batch in seen for k in batch]
    assert w.key(1) in asked                     # the changed record's key
    assert w.y2 in asked and w.y5 not in asked   # members of what is built


def test_a_rerun_keeps_the_earlier_list(world):
    w = world
    plan_merge(w.cfgs, w.idmap, str(w.work), graph=Inbound({w.y3: [w.y5]}))
    # the cascade has since replaced the referrer's edges: the graph no
    # longer names it, the earlier list still does
    plan = plan_merge(w.cfgs, w.idmap, str(w.work), graph=Inbound({}))
    assert w.y5 in plan["yuids"]


def test_an_external_cluster_with_no_record_still_reaches_the_references_pass(world):
    w = world
    del w.cfgs.external["aat"]["recordcache"]["300000010##quaType"]
    del w.cfgs.external["aat"]["recordcache"]["300000011##quaType"]
    plan = plan_merge(w.cfgs, w.idmap, str(w.work), graph=Inbound({}))
    assert plan["no_base"] == [w.y4]
    assert (w.y4, "") in read_merge_list(str(w.work))
    assert f"0|{w.y4}|" in (w.work / "reference_uris.txt").read_text()


# --- lux merge --work-dir, the real phase -----------------------------------------------------


def merge_args(work, **kw):
    values = dict(work_dir=str(work), engine="null", live_idmap=True)
    values.update(kw)
    return Namespace(**values)


def run_merge(w, workers=1):
    args = merge_args(w.work)
    m = MergeManager(w.cfgs, workers, args)
    for s in CommandHandler(w.cfgs).resolve_sources(args):
        m.prepare_single(s)
    m.process("null")
    return m


def test_merge_builds_the_affected_clusters(world, monkeypatch):
    w = world
    monkeypatch.setattr(update_merge, "plan_merge",
                        lambda cfgs, idmap, work_dir: plan_merge(
                            cfgs, idmap, work_dir, graph=Inbound({w.y3: [w.y5]})))
    m = run_merge(w)
    assert m.live_idmap and m.max_workers == 1 and m.names == ["ycba"]
    # the deleted member's cluster, without it
    y2 = w.record(w.y2)
    assert [e["id"] for e in y2["equivalent"]] == [f"{w.ns}object/2"]
    # the referrer of the absorbed YUID: the winner's YUID in place of the old
    y5 = w.record(w.y5)
    assert [c["id"] for c in y5["classified_as"]] == [w.y4]
    # the winner, built by the references pass from its external members
    y4 = w.record(w.y4)
    assert sorted(e["id"] for e in y4["equivalent"]) == [f"{AAT}300000010", f"{AAT}300000011"]
    # the changed record, as harvested
    assert w.record(w.y1)["_label"] == "as harvested"
    # the cascade's to delete, not merge's
    assert w.record(w.y3) is not None and w.record(w.y6) is not None
    # temp_dir's references file neither read (it would have failed) nor written
    assert w.temp_refs.read_text() == BUILD_REFS


def test_merge_asks_the_graph_for_an_absorbed_yuids_referrers(tmp_path, monkeypatch, server):
    w = World(tmp_path, monkeypatch, graph_url=server.url)
    server.token = ReferenceGraph(w.cfgs).token()
    server.add(w.y5, REFS, w.y3)
    server.add(w.y5, INTERNAL, TRUE)
    run_merge(w)
    assert [c["id"] for c in w.record(w.y5)["classified_as"]] == [w.y4]
    assert any(w.y3 in q and "?s lux:refs" in q for q in server.queries)


# --- the manager's calls to the phase ------------------------------------------------------------


class StubCfgs:
    max_workers = 4

    def __init__(self, tmp_path):
        self.data_dir = str(tmp_path / "data")
        self.temp_dir = str(tmp_path / "temp")
        self.log_dir = str(tmp_path / "logs")
        for d in (self.data_dir, self.temp_dir, self.log_dir):
            Path(d).mkdir(parents=True, exist_ok=True)
        Path(self.data_dir, "idmap_update_token.txt").write_text(f"{TOKEN}\n")
        Path(self.data_dir, "metatypes.json").write_text("{}")
        Path(self.temp_dir, "reference_uris.txt").write_text("0|y|u\n")
        self.internal = {n: {"name": n} for n in ("ypm", "ycba")}
        self.external = {"aat": {"name": "aat"}}
        self.results = {"merged": {"name": "merged"}}
        self.idmap = object()

    def get_idmap(self):
        return self.idmap


@pytest.fixture
def calls(monkeypatch):
    seen = []

    def merge_slice(cfgs, idmap, to_do, **kw):
        seen.append(dict(kw, to_do=[n for n, _c in to_do]))
        return {"records": {"n": len(to_do)}, "references": {"refs": True}
                if kw.get("do_references", True) else None}

    monkeypatch.setattr(merge_task, "merge_slice", merge_slice)
    return seen


def test_each_worker_takes_its_share_of_each_sources_list(tmp_path, calls):
    cfgs = StubCfgs(tmp_path)
    work = tmp_path / "work"
    m = MergeManager(cfgs, 2, merge_args(work, engine=None))
    m.recids_by_source = {"ypm": ["s/1", "s/2", "s/3"], "ycba": ["o/1"]}
    r0 = m._distributed(0, cfgs, null_progress)
    m._distributed(1, cfgs, null_progress)
    assert [(c["to_do"], c["recids"], c["do_references"]) for c in calls] == [
        (["ypm"], ["s/1", "s/3"], False), (["ycba"], ["o/1"], True),
        (["ypm"], ["s/2"], True)]
    assert all(c["work_dir"] == str(work) and c["use_snapshot"] is False for c in calls)
    assert [(c["my_slice"], c["max_slice"]) for c in calls] == [(0, 2), (0, 2), (1, 2)]
    assert r0 == {"records": [{"n": 1}, {"n": 1}], "references": {"refs": True}}


def test_a_worker_with_no_records_still_runs_the_references_pass(tmp_path, calls):
    cfgs = StubCfgs(tmp_path)
    m = MergeManager(cfgs, 3, merge_args(tmp_path / "work", engine=None))
    m.recids_by_source = {"ycba": ["o/1"]}
    m._distributed(2, cfgs, null_progress)
    assert [(c["to_do"], c["recids"], c["do_references"]) for c in calls] == [([], [], True)]


def test_work_dir_refuses_the_options_that_choose_records(tmp_path, calls):
    cfgs = StubCfgs(tmp_path)
    for opts in ({"recid": "o/1"}, {"only_refs": True}, {"no_refs": True}, {"resume": True},
                 {"my_worker": 0}):
        m = MergeManager(cfgs, 1, merge_args(tmp_path / "work", **opts))
        with pytest.raises(ValueError):
            m.check()


def test_work_dir_takes_internal_sources_only(tmp_path):
    cfgs = StubCfgs(tmp_path)
    args = merge_args(tmp_path / "work")
    assert CommandHandler(cfgs).resolve_sources(args) == ["ypm", "ycba"]
    m = MergeManager(cfgs, 1, args)
    m.prepare_single("aat")
    assert m.sources == []


def test_without_work_dir_the_phase_is_called_as_a_build_calls_it(tmp_path, calls):
    """No work_dir keyword reaches merge_slice from a build's run, and the
    rest are the keywords a build passed before."""
    cfgs = StubCfgs(tmp_path)
    m = MergeManager(cfgs, 4, Namespace())
    m.prepare_single("ypm")
    m._distributed(1, cfgs, null_progress)
    assert sorted(k for k in calls[0] if k != "to_do") == [
        "do_references", "max_slice", "my_slice", "progress", "recids", "resume",
        "use_snapshot"]
    assert m.work_dir is None and calls[0]["use_snapshot"] is True


def test_merge_slice_reads_the_work_dirs_references_only_when_given(monkeypatch):
    """`merge_slice(work_dir=None)` builds its ReferenceManager exactly as
    before; with a work directory, there."""
    from lux_pipeline.process.phases import merge as phase
    made = []

    class Stop(Exception):
        pass

    class RefMgr:
        def __init__(self, *a, **kw):
            made.append(kw)
            raise Stop()

    monkeypatch.setattr(phase, "ReferenceManager", RefMgr)
    monkeypatch.setattr(phase, "read_update_token", lambda cfgs: TOKEN)
    monkeypatch.setattr(phase, "Reidentifier", lambda *a: None)

    class I:
        update_token = None

    cfgs = Namespace(external={})
    for kw in ({}, {"work_dir": "/u/work"}):
        with pytest.raises(Stop):
            phase.merge_slice(cfgs, I(), [], use_snapshot=False, **kw)
    assert made == [{}, {"work_dir": "/u/work"}]
