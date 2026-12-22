"""Draining the reference queue in batches.

`pop_ref` claims a batch and hands it out one at a time, waits while another
worker may still be adding to the queue, and claims less as it drains;
`write_done_refs` streams the done references into ``reference_uris.txt``.
How a store claims a batch is its own tests' (`test_reference_queue_claim.py`).
"""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
sys.path.insert(0, str(Path(__file__).parent))

from lux_pipeline.process.reference_manager import ReferenceManager
from memory_refs import MemoryRefs  # noqa: E402

AAT = "http://vocab.getty.edu/aat/"


def key(i):
    return f"{AAT}{i:07d}##quaType"


def refs(n):
    """`n` references waiting, at distance 1."""
    return MemoryRefs({key(i): {"dist": 1, "type": "Type"} for i in range(n)})


# --- pop_ref keeps handing out one at a time --------------------------------

def popper(store, workers=1, idle_timeout=0, idle_poll=0):
    rm = object.__new__(ReferenceManager)
    rm.all_refs = store
    rm.ref_batch = 50
    rm._ref_buffer = []
    rm.ref_workers = workers
    rm.ref_idle_timeout = idle_timeout
    rm.ref_idle_poll = idle_poll
    return rm


def test_pop_ref_yields_one_at_a_time_from_a_batch():
    store = refs(120)
    rm = popper(store)
    seen = []
    while True:
        item = rm.pop_ref()
        if item is None:
            break
        seen.append(item)
    assert len(seen) == 120
    assert sorted(k for k, _ in seen) == [key(i) for i in range(120)]


# --- the queue going empty is not the phase being over ----------------------

def test_pop_ref_waits_for_work_another_worker_is_still_generating():
    """Processing a reference enqueues the references it finds, so an empty
    read while other workers are still expanding is transient. Quitting on it
    left whichever worker claimed the last batch to do the entire remaining
    expansion alone -- 23 of 24 workers exited within the same minute and the
    survivor ran on for 21 more."""
    store = refs(1)
    rm = popper(store, workers=24, idle_timeout=5, idle_poll=0)

    # drain what's there, then have a "peer" enqueue more mid-wait
    assert rm.pop_ref() is not None
    polls = []
    real_popitems = rm.all_refs.popitems

    def refill_on_second_poll(count=100):
        polls.append(count)
        if len(polls) == 2:
            store.merge_refs([(key(9999999), 1, "Type")])
        return real_popitems(count)

    rm.all_refs.popitems = refill_on_second_poll
    item = rm.pop_ref()
    assert item is not None, "gave up while a peer was still producing work"
    assert item[0] == key(9999999)


def test_pop_ref_gives_up_once_the_queue_stays_empty():
    """The wait is bounded, so a finished phase still ends and no shared
    state is needed to decide that."""
    rm = popper(refs(0), workers=24, idle_timeout=0.05, idle_poll=0.01)
    start = time.time()
    assert rm.pop_ref() is None
    assert time.time() - start < 5, "idle wait should be bounded by the timeout"


def test_a_single_worker_does_not_wait_at_all():
    """With one process nothing else can enqueue, so an empty queue really is
    the end -- don't make single-source runs sit through the idle timeout."""
    rm = popper(refs(0), workers=1, idle_timeout=30, idle_poll=30)
    start = time.time()
    assert rm.pop_ref() is None
    assert time.time() - start < 1


# --- claim size shrinks as the queue drains ---------------------------------

def test_claim_size_spreads_the_tail_across_workers():
    rm = popper(refs(48), workers=24)
    # 48 left over 24 workers: take 2, not all 48
    assert rm._claim_size() == 2
    # plenty of work: the flat batch is still the right answer
    rm.all_refs = refs(100000)
    assert rm._claim_size() == 50
    # never zero, or the worker would claim nothing and spin
    rm.all_refs = refs(1)
    assert rm._claim_size() == 1


def test_claim_size_is_unchanged_for_a_single_worker():
    rm = popper(refs(48), workers=1)
    assert rm._claim_size() == 50


# --- write_done_refs --------------------------------------------------------

class StubConfigs:
    max_distance = 3
    temp_dir = None     # set per test: where reference_uris.txt goes

    def is_qua(self, recid):
        return "##qua" in recid


class StubIdMap:
    """Resolves each reference URI to a YUID. By default every URI gets its
    own, so nothing dedupes; `shared` maps URIs onto one YUID."""

    def __init__(self, shared=None):
        self.shared = shared or {}
        self.calls = 0

    def get_multi(self, keys, chunk=1000):
        self.calls += 1
        out = {}
        for k in keys:
            if k in self.shared:
                out[k] = self.shared[k]
            else:
                digest = f"{abs(hash(k)):032x}"[:32]
                out[k] = f"https://lux.collections.yale.edu/data/concept/{digest}"
        return out


def make_rm(store, idmap=None, temp_dir=None):
    rm = object.__new__(ReferenceManager)
    rm.configs = StubConfigs()
    rm.configs.temp_dir = str(temp_dir) if temp_dir is not None else None
    rm.done_refs = store
    rm.idmap = idmap if idmap is not None else StubIdMap()
    return rm


def test_write_done_refs_batches_and_filters(tmp_path, monkeypatch):
    store = refs(100)
    for i in range(10):
        store.store[key(i)]["dist"] = 9
    rm = make_rm(store, temp_dir=tmp_path)

    rm.write_done_refs()

    lines = (tmp_path / "reference_uris.txt").read_text().splitlines()
    assert len(lines) == 90, "references past max_distance must be excluded"
    assert all(line.startswith("1|") for line in lines)
    # was three round trips per reference
    assert rm.done_refs.round_trips < 10


def test_write_done_refs_dedupes_by_yuid(tmp_path, monkeypatch):
    """Sibling URIs in one identity cluster must produce ONE line.

    iter_done_refs() slices this file by line number, so two lines for the
    same YUID go to different merge workers, which then build the same
    merged record and upsert the same rows in the same tables -- the
    cross-worker deadlock the merge phase hit once commits were deferred."""
    store = refs(10)
    yuid = "https://lux.collections.yale.edu/data/concept/" + "a" * 32
    cluster = {key(0): yuid, key(3): yuid, key(7): yuid}
    rm = make_rm(store, StubIdMap(shared=cluster), temp_dir=tmp_path)

    rm.write_done_refs()

    lines = [line.split("|", 2) for line in
             (tmp_path / "reference_uris.txt").read_text().splitlines()]
    assert len(lines) == 8, "the three-member cluster must collapse to one line"
    uris = [uri for (_, _, uri) in lines]
    assert len(set(uris) & set(cluster)) == 1
    # the surviving line carries the cluster's YUID, so merge doesn't have to
    # resolve it again in all 24 workers
    assert [y for (_, y, uri) in lines if uri in cluster] == [yuid]


def test_write_done_refs_keeps_refs_with_no_yuid(tmp_path, monkeypatch):
    """A reference the idmap doesn't know can't collide with anything, and
    run-merge reports it -- keep the line so the gap stays visible."""
    store = refs(5)
    idmap = StubIdMap()
    idmap.get_multi = lambda keys, chunk=1000: {k: None for k in keys}
    rm = make_rm(store, idmap, temp_dir=tmp_path)

    rm.write_done_refs()

    lines = (tmp_path / "reference_uris.txt").read_text().splitlines()
    assert len(lines) == 5
