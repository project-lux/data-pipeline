"""Files held in memory while a phase reads them (storage/lmdb/pinned).

The idmap snapshot in merge and portal, and the stores and indexes in
reconcile, are memory-mapped LMDB files read at random by every worker.
Read in once, they were evicted part way through the phase (about 2,200
major page faults a second through a whole merge on databox_dev) and each
lookup became a disk read: 611 us against 1.7 us. The phase's driver now
reads each in and locks it (mlock) until its workers are done.
"""

import ctypes
import logging
import os
import sys
from argparse import Namespace
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

import pytest

from lux_pipeline.process.phases import portal
from lux_pipeline.process.tasks import _task_manager, merge_task, reconcile_task
from lux_pipeline.process.tasks.merge_task import MergeManager
from lux_pipeline.storage.lmdb import pinned as pinned_mod
from lux_pipeline.storage.lmdb.pinned import Pinned, pinned

from index_stubs import write_index


def a_file(tmp_path, name="a.lmdb", size=3 * 4096):
    p = tmp_path / name
    p.write_bytes(os.urandom(size))
    return str(p)


# --- holding files ----------------------------------------------------------------

def test_a_file_is_locked_and_released(tmp_path, caplog):
    if pinned_mod.libc() is None:
        pytest.skip("no mlock here")
    path = a_file(tmp_path)
    with caplog.at_level(logging.INFO, logger="lux_pipeline"):
        with pinned([path], "a test") as p:
            assert p.locked == [(path, 3 * 4096)] and p.left == []
            assert len(p._maps) == 1
        assert p._maps == []
    assert "Holding 1 file(s), 0.0 GB, in memory for a test" in caplog.text
    assert "Released 1 file(s) held in memory (a test)" in caplog.text


def test_files_are_held_in_order_while_they_fit_the_lock_limit(tmp_path, monkeypatch, caplog):
    if pinned_mod.libc() is None:
        pytest.skip("no mlock here")
    first, big, small = (a_file(tmp_path, "1.lmdb", 4096), a_file(tmp_path, "2.lmdb", 3 * 4096),
                         a_file(tmp_path, "3.lmdb", 4096))
    monkeypatch.setattr(pinned_mod, "lock_limit", lambda: 2 * 4096 + 100)
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        with pinned([first, big, small]) as p:
            assert [path for path, _ in p.locked] == [first, small]
            [(left, why)] = p.left
    assert left == big and "past what is left of the lock limit" in why and "ulimit -l" in why
    assert f"Not holding {big} in memory" in caplog.text


def test_switched_off_the_files_are_still_read_in_once(tmp_path, monkeypatch, caplog):
    path = a_file(tmp_path)
    read = []
    monkeypatch.setattr(pinned_mod, "read_through", read.append)
    monkeypatch.setenv("LUX_PIN_FILES", "0")
    with caplog.at_level(logging.INFO, logger="lux_pipeline"):
        with pinned([path]) as p:
            assert p.locked == [] and p.left == [(path, pinned_mod.OFF)]
    assert read == [path]
    assert "LUX_PIN_FILES is off" in caplog.text and "WARNING" not in caplog.text


@pytest.mark.parametrize("value,on", [(None, True), ("1", True), ("0", False),
                                      ("off", False), ("False", False)])
def test_the_switch(monkeypatch, value, on):
    if value is None:
        monkeypatch.delenv("LUX_PIN_FILES", raising=False)
    else:
        monkeypatch.setenv("LUX_PIN_FILES", value)
    assert pinned_mod.enabled() is on


def test_a_missing_file_is_said_and_an_empty_one_passed_over(tmp_path):
    empty = tmp_path / "empty.lmdb"
    empty.write_bytes(b"")
    with pinned([str(tmp_path / "gone.lmdb"), str(empty), None]) as p:
        assert p.locked == [] and p.left == [(str(tmp_path / "gone.lmdb"), "not there")]


class RefusingLibc:
    """mmap works, mlock is refused with ENOMEM."""

    def __init__(self):
        self.unmapped = []

    def mmap(self, addr, size, prot, flags, fd, off):
        return 4096 * 1000

    def mlock(self, addr, size):
        ctypes.set_errno(12)
        return -1

    def munmap(self, addr, size):
        self.unmapped.append((addr, size))
        return 0

    def munlock(self, addr, size):
        raise AssertionError("nothing was locked")


def test_a_refused_lock_leaves_the_file_read_in_and_unmapped(tmp_path, monkeypatch):
    path = a_file(tmp_path)
    lib = RefusingLibc()
    monkeypatch.setattr(pinned_mod, "libc", lambda: lib)
    monkeypatch.setattr(pinned_mod, "lock_limit", lambda: None)
    with pinned([path]) as p:
        [(left, why)] = p.left
        assert left == path and why.startswith("mlock refused: ") and why.endswith("read in once")
        assert p.locked == [] and p._maps == []
    assert lib.unmapped == [(4096 * 1000, 3 * 4096)]


def test_no_mlock_reads_it_in_once(tmp_path, monkeypatch):
    path = a_file(tmp_path)
    monkeypatch.setattr(pinned_mod, "libc", lambda: None)
    with pinned([path]) as p:
        assert p.left == [(path, "no mlock on this platform; read in once")]


def test_released_when_the_phase_fails(tmp_path):
    if pinned_mod.libc() is None:
        pytest.skip("no mlock here")
    holder = {}
    with pytest.raises(RuntimeError):
        with pinned([a_file(tmp_path)]) as p:
            holder["p"] = p
            raise RuntimeError("a worker failed")
    assert holder["p"]._maps == []


def test_the_lock_limit_is_raised_to_the_hard_one(monkeypatch):
    import resource
    calls = []
    monkeypatch.setattr(resource, "getrlimit", lambda what: (64 * 1024, 8 * 2**30))
    monkeypatch.setattr(resource, "setrlimit", lambda what, lim: calls.append(lim))
    assert pinned_mod.lock_limit() == 8 * 2**30
    assert calls == [(8 * 2**30, 8 * 2**30)]

    monkeypatch.setattr(resource, "getrlimit",
                        lambda what: (resource.RLIM_INFINITY, resource.RLIM_INFINITY))
    assert pinned_mod.lock_limit() is None


def test_a_hard_limit_that_cannot_be_raised_keeps_the_soft_one(monkeypatch):
    import resource

    def refuse(what, lim):
        raise ValueError("not allowed")
    monkeypatch.setattr(resource, "getrlimit", lambda what: (64 * 1024, 8 * 2**30))
    monkeypatch.setattr(resource, "setrlimit", refuse)
    assert pinned_mod.lock_limit() == 64 * 1024


# --- merge -------------------------------------------------------------------

class Recorder:
    """Stands in for `pinned`: records what it was asked to hold and when."""

    def __init__(self, log):
        self.log = log

    def __call__(self, paths, what=""):
        recorder = self

        class Ctx:
            def __enter__(self):
                recorder.log.append(("hold", list(paths), what))
                return Pinned(what)

            def __exit__(self, *exc):
                recorder.log.append(("release",))
        return Ctx()


def test_merge_holds_the_snapshot_while_its_workers_run(monkeypatch):
    log = []
    m = object.__new__(MergeManager)
    m.check = lambda: None

    def prepare():
        m.snapshot_file = "/indexes/idmap/idmap.lmdb"
        return "current"
    m.prepare_snapshot = prepare
    monkeypatch.setattr(merge_task, "pinned", Recorder(log))
    monkeypatch.setattr(_task_manager.TaskManager, "process",
                        lambda self, engine, prefix, view: log.append(("workers",)) or ["r"])
    assert m.process("null") == ["r"]
    assert log == [("hold", ["/indexes/idmap/idmap.lmdb"], "merge: the idmap snapshot"),
                   ("workers",), ("release",)]


def test_merge_with_no_snapshot_holds_nothing(monkeypatch):
    log = []
    m = object.__new__(MergeManager)
    m.check = lambda: None
    m.live_idmap, m.recids, m.my_worker = True, [], -1
    monkeypatch.setattr(merge_task, "pinned", Recorder(log))
    monkeypatch.setattr(_task_manager.TaskManager, "process",
                        lambda self, engine, prefix, view: [])
    m.process("null")
    assert m.snapshot_file is None
    assert log[0] == ("hold", [], "merge: the idmap snapshot")


# --- reconcile ---------------------------------------------------------------------

from test_reconcile_task import StubConfigs, harness, _in_tmp  # noqa: E402,F401  (fixtures)


def lcnaf(cfgs, tmp_path):
    cfgs.external["lcnaf"] = {"name": "lcnaf",
                              "reconcilerClass": "sources.lc.reconciler.LcnafReconciler",
                              "indexes": {"reconcile_label": {}, "reconcile_id": {}}}
    cfgs.setup_indexes(tmp_path / "indexes")


def test_reconcile_files_are_the_stores_then_the_usable_indexes(tmp_path):
    cfgs = StubConfigs(tmp_path)
    lcnaf(cfgs, tmp_path)
    label = write_index(cfgs, "lcnaf", "reconcile_label", {"smith": ["n1", "Person"]})
    # reconcile_id never made: the workers skip it, so it is not held
    cfgs.artifacts["pairs"] = {"type": "artifact", "files": ["pairs.lmdb"]}
    cfgs.artifacts["rule_tables"] = {"type": "artifact", "files": ["rule_tables.lmdb"]}
    cache = cfgs.artifacts_cache
    os.makedirs(cache.lmdb_directory, exist_ok=True)
    Path(cache.file_path("pairs.lmdb")).write_bytes(b"x")
    # rule_tables is configured but not made: nothing to hold
    assert reconcile_task.reconcile_files(cfgs) == [cache.file_path("pairs.lmdb"), label]


def test_reconcile_holds_them_while_its_workers_run_and_lets_go_before_the_tail(
        harness, tmp_path, monkeypatch):
    h = harness
    cfgs = h.configure()
    lcnaf(cfgs, tmp_path)
    label = write_index(cfgs, "lcnaf", "reconcile_label", {"smith": ["n1", "Person"]})
    idx = write_index(cfgs, "lcnaf", "reconcile_id", {"http://x": ["n1", "Person"]})
    monkeypatch.setattr(reconcile_task, "pinned", Recorder(h.log))
    h.manager(workers=1).process("null")
    names = h.names()
    hold = names.index("hold")
    assert h.log[hold] == ("hold", [label, idx], "reconcile: stores and indexes")
    assert names[hold + 1] == "reconcile_slice"
    assert names.index("release") < names.index("IdentityResolver")


def test_reconcile_of_chosen_records_holds_nothing(harness, monkeypatch):
    h = harness
    monkeypatch.setattr(reconcile_task, "pinned", Recorder(h.log))
    m = h.manager(sources=("ycba",), workers=1, recid="r1")
    m.process("null")
    assert ("hold", [], "reconcile: stores and indexes") in h.log


# --- portal ------------------------------------------------------------------------

def portal_holds(monkeypatch, get_idmap):
    """What `PortalTagger.run` holds in memory while its workers read the
    idmap: the walk and the tagging are stubbed out."""
    log = []
    monkeypatch.setattr(portal, "pinned", Recorder(log))
    monkeypatch.setattr(portal.PortalTagger, "distances",
                        lambda self, source: log.append(("walk", source)) or {})
    monkeypatch.setattr(portal.PortalTagger, "parallel", lambda self, fn, slices, *extra: iter([]))
    cfgs = Namespace(get_idmap=get_idmap)
    assert portal.PortalTagger(cfgs, workers=1).run({"ypm": "ypm"}) == (0, 0)
    assert log[1:] == [("walk", "ypm"), ("release",)]
    return log[0]


def test_portal_holds_a_snapshot_the_workers_will_use(monkeypatch, tmp_path):
    snap = portal.IdmapSnapshot
    real_problem = snap.problem
    monkeypatch.setattr(snap, "path", property(lambda s: "/i/idmap.lmdb"))
    monkeypatch.setattr(snap, "problem", lambda s: None)
    held = ("hold", ["/i/idmap.lmdb"], "portal: the idmap snapshot")
    assert portal_holds(monkeypatch, lambda: "live") == held
    monkeypatch.setattr(snap, "problem", lambda s: "stale")
    assert portal_holds(monkeypatch, lambda: "live") == ("hold", [], "portal: the idmap snapshot")
    # "live" is no Postgres map: it has none
    monkeypatch.setattr(snap, "problem", real_problem)
    assert portal_holds(monkeypatch, lambda: "live") == ("hold", [], "portal: the idmap snapshot")


def test_portal_holds_nothing_when_the_map_cannot_be_opened(monkeypatch, caplog):
    def broken():
        raise RuntimeError("no database")
    with caplog.at_level("INFO", logger="lux_pipeline"):
        assert portal_holds(monkeypatch, broken) == ("hold", [], "portal: the idmap snapshot")
    assert "not holding the idmap snapshot in memory (RuntimeError: no database)" in caplog.text
