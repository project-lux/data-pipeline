"""`lux update`'s reconcile (docs/incremental-update-spec.md, "Step 2"):
`lux reconcile --work-dir` and `reconcile_slice(work_dir=)`. The changed
records are mapped again from the datacache, the references they lead to
are fetched and reconciled, and every file goes to the update's work
directory, never temp_dir."""

import json
import sys
from argparse import Namespace
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))
sys.path.insert(0, str(Path(__file__).parent))

from lux_pipeline.cli.reconcile import CommandHandler
from lux_pipeline.process.phases import reconcile as phase
from lux_pipeline.process.phases.reconcile import reconcile_slice, select_sources
from lux_pipeline.process.tasks import _task_manager, reconcile_task
from lux_pipeline.process.tasks.reconcile_task import ReconcileManager
from lux_pipeline.progress import null_progress
from lux_pipeline.storage.idmap.memory import IdMap

from test_reconcile_task import StubConfigs  # noqa: E402
from webui_fixtures import make_configs  # noqa: E402

AAT = "http://vocab.getty.edu/aat/"


def write_changes(work, changed):
    work.mkdir(parents=True, exist_ok=True)
    (work / "changes.json").write_text(json.dumps({"changed": changed, "deleted": {},
                                                    "taken": []}))
    return str(work)


# --- the phase, with real caches and acquirers -------------------------------------


class Queue(dict):
    """A reference queue (all_refs, done_refs) as the reference manager
    uses one, in memory."""

    def get_multi(self, keys):
        return {k: self[k] for k in keys if k in self}

    def merge_refs(self, items):
        for k, dist, typ in items:
            self[k] = {"dist": dist, "type": typ}

    def popitems(self, n):
        out = []
        while self and len(out) < n:
            out.append(self.popitem())
        return out

    def delete_multi(self, keys):
        for k in keys:
            self.pop(k, None)


class Map(IdMap):
    update_token = "__20260101__"

    def enable_memory_cache(self):
        pass

    def disable_memory_cache(self):
        pass


def test_a_changed_record_is_mapped_again_and_its_new_reference_reconciled(tmp_path,
                                                                          monkeypatch):
    cfgs = make_configs(tmp_path / "inst", instantiate=True)
    ycba, aat = cfgs.internal["ycba"], cfgs.external["aat"]
    ns = ycba["namespace"]
    old = {"@context": "https://linked.art/ns/v1/linked-art.json", "id": f"{ns}object/1",
           "type": "HumanMadeObject", "_label": "as last built"}
    new = dict(old, _label="as harvested",
               classified_as=[{"id": f"{AAT}300033618", "type": "Type", "_label": "paintings"}])
    ycba["datacache"]["object/1"] = new          # the harvest stored it
    ycba["recordcache"]["object/1"] = old        # the build mapped the old one
    aat["datacache"]["300033618"] = {"id": f"{AAT}300033618", "type": "Type",
                                     "_label": "paintings (visual works)"}
    # Getty's JSON-LD is not the point: the reference is mapped as it is
    monkeypatch.setattr(aat["mapper"], "transform",
                        lambda rec, rectype, reference=False: {"data": dict(rec["data"]),
                                                               "source": "aat"})
    queues = {"all_refs": Queue(), "done_refs": Queue()}
    real = cfgs.instantiate_map
    monkeypatch.setattr(cfgs, "instantiate_map",
                        lambda n: {"store": queues[n]} if n in queues else real(n))
    reconciled = []

    class Reconciler:
        def __init__(self, *a, **kw):
            pass

        def reconcile(self, rec):
            reconciled.append(rec["data"]["id"])
            return rec

    monkeypatch.setattr(phase, "Reconciler", Reconciler)
    # a build's files in temp_dir, which the update must not touch
    temp = Path(cfgs.temp_dir)
    temp.mkdir(parents=True, exist_ok=True)
    (temp / "assertions-0.tsv").write_text("a\tb\ta\n")
    (temp / "metatypes-0.json").write_text("{}")
    work = tmp_path / "update-1" / "work"

    to_do = select_sources(cfgs, names=["ycba"], recids=["object/1"])
    reconcile_slice(cfgs, Map(), None, to_do, my_slice=0, max_slice=1, fresh=True,
                    work_dir=str(work))

    # mapped again from the datacache: the recordcache row is the new one
    assert ycba["recordcache"]["object/1"]["data"]["_label"] == "as harvested"
    # its new reference fetched (from the datacache), mapped, stored, reconciled
    assert reconciled == [f"{ns}object/1", f"{AAT}300033618"]
    assert aat["recordcache"]["300033618##quaType"]["data"]["id"] == f"{AAT}300033618"
    assert queues["done_refs"] == {f"{AAT}300033618##quaType": {"dist": 1}}
    # the assertions and metatypes are the update's
    assert sorted(p.name for p in work.iterdir()) == ["assertions-0.tsv", "metatypes-0.json"]
    lines = (work / "assertions-0.tsv").read_text().splitlines()
    assert any("300033618##quaType" in line for line in lines)
    assert any("object/1##quaHumanMadeObject" in line for line in lines)
    # and temp_dir's are as they were
    assert sorted(p.name for p in temp.iterdir()) == ["assertions-0.tsv", "metatypes-0.json"]
    assert (temp / "assertions-0.tsv").read_text() == "a\tb\ta\n"
    assert (temp / "metatypes-0.json").read_text() == "{}"


# --- the manager ---------------------------------------------------------------------


class Store:
    def __init__(self, log, name):
        self.log, self.name = log, name

    def clear(self):
        self.log.append(("clear", self.name))

    def release_claims(self):
        self.log.append(("release_claims", self.name))
        return 2


@pytest.fixture
def harness(tmp_path, monkeypatch):
    log = []
    cfgs = StubConfigs(tmp_path, log)
    cfgs.stores["all_refs"] = Store(log, "all_refs")
    cfgs.stores["done_refs"] = Store(log, "done_refs")
    monkeypatch.setattr(_task_manager.runtime, "get_configs", lambda: cfgs)
    calls = []

    def fake_slice(cfgs, idmap, networkmap, to_do, my_slice=-1, max_slice=-1,
                   do_references=True, progress=null_progress, distance_log=None,
                   skip_missing_indexes=False, fresh=False, work_dir=None):
        log.append(("reconcile_slice", my_slice, max_slice))
        calls.append(dict(to_do=[(n, r) for n, _c, r in to_do], my_slice=my_slice,
                          max_slice=max_slice, fresh=fresh, work_dir=work_dir,
                          do_references=do_references))
        return {"records": {}, "references": None}

    monkeypatch.setattr(reconcile_task, "reconcile_slice", fake_slice)

    def finish():
        raise AssertionError("an update's reconcile runs no tail")

    def manager(changed, workers=4, engine=None, **options):
        work = write_changes(tmp_path / "update" / "work", changed)
        args = Namespace(work_dir=work, engine=engine, **options)
        h = CommandHandler(cfgs)
        m = ReconcileManager(cfgs, workers, args)
        for s in h.resolve_sources(args):
            m.prepare_single(s)
        m.finish = finish
        return m

    return Namespace(cfgs=cfgs, log=log, calls=calls, manager=manager, tmp_path=tmp_path)


def test_each_sources_list_is_sliced_across_the_workers(harness):
    m = harness.manager({"ycba": ["o/1", "o/2", "o/3"], "ypm": ["s/1"]}, workers=2)
    assert m.names == ["ycba", "ypm"]
    assert m.max_workers == 2
    assert m.fresh and m.no_finish
    for n in range(m.max_workers):
        m._distributed(n, harness.cfgs, null_progress)
    assert [c["to_do"] for c in harness.calls] == [[("ycba", ["o/1", "o/3"]), ("ypm", ["s/1"])],
                                                   [("ycba", ["o/2"])]]
    assert [(c["my_slice"], c["max_slice"]) for c in harness.calls] == [(0, 2), (1, 2)]
    assert all(c["fresh"] and c["do_references"] for c in harness.calls)
    assert {c["work_dir"] for c in harness.calls} == {m.work_dir}


def test_two_workers_see_disjoint_halves_of_one_sources_list(harness):
    ids = [f"o/{i}" for i in range(10)]
    m = harness.manager({"ycba": ids}, workers=2)
    assert m.max_workers == 2             # the usual count, not one per source
    for n in range(2):
        m._distributed(n, harness.cfgs, null_progress)
    [[(_, first)], [(_, second)]] = [c["to_do"] for c in harness.calls]
    assert len(first) == len(second) == 5
    assert not set(first) & set(second)
    assert sorted(first + second) == sorted(ids)


def test_a_worker_with_no_records_of_a_source_skips_it(harness):
    m = harness.manager({"ycba": ["o/1"]}, workers=3)
    assert m.max_workers == 3
    for n in range(3):
        m._distributed(n, harness.cfgs, null_progress)
    assert [c["to_do"] for c in harness.calls] == [[("ycba", ["o/1"])], [], []]


def test_the_null_engine_runs_every_source_in_its_one_worker(harness):
    m = harness.manager({"ycba": ["o/1"], "ypm": ["s/1"]}, engine="null")
    assert m.max_workers == 1
    m.process("null")
    assert harness.calls[0]["to_do"] == [("ycba", ["o/1"]), ("ypm", ["s/1"])]


def test_the_queues_are_emptied_before_the_workers_and_no_tail_runs(harness):
    m = harness.manager({"ycba": ["o/1"]}, workers=1)
    m.process("null")
    names = [c[0] for c in harness.log]
    assert names.index("release_claims") < names.index("reconcile_slice")
    assert ("clear", "all_refs") in harness.log and ("clear", "done_refs") in harness.log
    assert names.index("clear") < names.index("reconcile_slice")


def test_only_the_work_dirs_files_from_an_earlier_attempt_go(harness):
    temp = Path(harness.cfgs.temp_dir)
    temp.mkdir(parents=True, exist_ok=True)
    (temp / "assertions-0.tsv").write_text("build")
    (temp / "metatypes-0.json").write_text("{}")
    m = harness.manager({"ycba": ["o/1"]}, workers=1)
    work = Path(m.work_dir)
    (work / "assertions-3.tsv").write_text("earlier attempt")
    (work / "metatypes-3.json").write_text("{}")
    m.process("null")
    assert not (work / "assertions-3.tsv").exists() and not (work / "metatypes-3.json").exists()
    assert (temp / "assertions-0.tsv").read_text() == "build"
    assert (temp / "metatypes-0.json").exists()
    assert (work / "changes.json").exists()


def test_no_changed_records_runs_no_worker(harness):
    m = harness.manager({})
    assert m.process("null") == [] and harness.calls == []
    assert harness.log == []


def test_work_dir_refuses_one_slice(harness):
    m = harness.manager({"ycba": ["o/1"]}, my_worker=0)
    with pytest.raises(ValueError, match="--my-worker does not apply"):
        m.process("null")


def test_the_command_names_the_sources_with_changes(harness):
    write_changes(harness.tmp_path / "w", {"ypm": ["s/1"], "ycba": []})
    h = CommandHandler(harness.cfgs)
    assert h.resolve_sources(Namespace(work_dir=str(harness.tmp_path / "w"),
                                       source="all")) == ["ypm"]


def test_without_work_dir_the_phase_is_called_as_a_build_calls_it(harness, monkeypatch):
    """No work_dir keyword reaches reconcile_slice from a build's run."""
    seen = []
    fake = reconcile_task.reconcile_slice

    def strict(*a, **kw):
        seen.append(sorted(kw))
        return fake(*a, **kw)

    monkeypatch.setattr(reconcile_task, "reconcile_slice", strict)
    m = ReconcileManager(harness.cfgs, 1, Namespace())
    m.prepare_single("ycba")
    m._distributed(0, harness.cfgs, null_progress)
    assert seen and "work_dir" not in seen[0]
