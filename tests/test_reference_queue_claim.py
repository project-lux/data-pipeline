"""The reference queue's claim, nearest first from where the last one ended.

The claim was ``DELETE ... WHERE uri IN (SELECT uri FROM all_refs LIMIT n
FOR UPDATE SKIP LOCKED)``: a sequential scan from the start of the table
every time, over every claimed row vacuum had not yet removed. In the
2026-12-19 production build it grew from 4% to 40% of the refs phase as
the queue drained (120 ms a claim on average). Now each claim goes through
the (dist, uri) index from the last one's (dist, uri), back to the
beginning when it runs off the end; the index is made while the queue is
empty, and without it the old claim is kept.

Also: the queue is counted for the claim size at most every couple of
seconds, and references re-queued at a shorter distance are counted.

No live postgres: statements go to a stub cursor that hands back a result
per statement.
"""

import logging
import sys
import time
from pathlib import Path

import psycopg2
import psycopg2.extras
import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process.phases import reconcile as reconcile_phase
from lux_pipeline.process.reference_manager import ReferenceManager
from lux_pipeline.process.utils.timing import PhaseTimer
from lux_pipeline.storage.idmap.postgres import ReferenceMap

AAT = "http://vocab.getty.edu/aat/"


class Cursor:
    def __init__(self, conn):
        self.conn = conn
        self.result = []
        self.rowcount = -1

    def __enter__(self):
        return self

    def __exit__(self, *a):
        pass

    def execute(self, sql, params=None):
        self.conn.executed.append((sql, params))
        result = self.conn.results.pop(0) if self.conn.results else []
        if isinstance(result, Exception):
            raise result
        self.result = list(result)
        self.rowcount = len(self.result)

    def fetchall(self):
        rows, self.result = self.result, []
        return rows

    def fetchone(self):
        # each row once, as a real cursor hands them out
        return self.result.pop(0) if self.result else None


class Conn:
    def __init__(self, results=()):
        self.executed = []
        self.results = list(results)

    def cursor(self):
        return Cursor(self)


def queue(results=(), index=True):
    m = object.__new__(ReferenceMap)
    m.table = "all_refs"
    m.conn = Conn(results)
    m._conn_kw = {}
    m._claim_after = None
    m._claim_index = index
    m._marking = None if index is None else False
    return m


def claimed(rows, last):
    """What the claim statement returns: each row, then the last one's
    (dist, uri) in claim order."""
    return [(u, d, "Type", *last) for (u, d) in rows]


# --- the claim -------------------------------------------------------------------

def test_the_first_claim_starts_at_the_nearest():
    m = queue([claimed([(AAT + "1", 0), (AAT + "2", 1)], (1, AAT + "2"))])
    got = m.popitems(2)
    assert got == [(AAT + "1", {"dist": 0, "type": "Type"}),
                   (AAT + "2", {"dist": 1, "type": "Type"})]
    [(sql, params)] = m.conn.executed
    assert "ORDER BY dist, uri LIMIT %s FOR UPDATE SKIP LOCKED" in sql
    assert "WHERE (dist, uri) >" not in sql
    assert params == (2,)
    # the cursor is the database's last row, not python's max
    assert m._claim_after == (1, AAT + "2")


def test_the_next_claim_carries_on_from_the_last():
    m = queue([claimed([(AAT + "3", 1)], (1, AAT + "3"))])
    m._claim_after = (1, AAT + "2")
    m.popitems(50)
    [(sql, params)] = m.conn.executed
    assert "WHERE (dist, uri) > (%s, %s) ORDER BY dist, uri" in sql
    assert params == (1, AAT + "2", 50)
    assert m._claim_after == (1, AAT + "3")


def test_past_the_end_it_starts_again_from_the_beginning():
    # nothing after the cursor; a reference added behind it is found
    m = queue([[], claimed([(AAT + "0", 0)], (0, AAT + "0"))])
    m._claim_after = (3, AAT + "9")
    got = m.popitems(50)
    assert [u for u, _ in got] == [AAT + "0"]
    (s1, p1), (s2, p2) = m.conn.executed
    assert "WHERE (dist, uri) >" in s1 and p1 == (3, AAT + "9", 50)
    assert "WHERE (dist, uri) >" not in s2 and p2 == (50,)
    assert m._claim_after == (0, AAT + "0")


def test_empty_only_when_the_whole_queue_is():
    m = queue([[], []])
    m._claim_after = (2, AAT + "5")
    assert m.popitems(50) == []
    assert len(m.conn.executed) == 2
    # and the next claim starts at the beginning without a wasted scan
    assert m._claim_after is None


def test_an_empty_queue_from_the_start_is_one_statement():
    m = queue([[]])
    assert m.popitems(50) == []
    assert len(m.conn.executed) == 1


def test_a_reference_with_no_distance_restarts_the_cursor():
    m = queue([claimed([(AAT + "x", None)], (None, AAT + "x"))])
    m.popitems(1)
    assert m._claim_after is None


def test_nothing_asked_nothing_claimed():
    m = queue()
    assert m.popitems(0) == []
    assert m.conn.executed == []


def test_without_the_index_the_old_claim():
    m = queue([[(AAT + "1", 1, "Type")]], index=False)
    assert m.popitems(5) == [(AAT + "1", {"dist": 1, "type": "Type"})]
    [(sql, params)] = m.conn.executed
    assert "ORDER BY" not in sql and "LIMIT %s FOR UPDATE SKIP LOCKED" in sql
    assert params == (5,)


# --- the index and the claimed column ---------------------------------------------
# prepare_queue's statements: the index's regclass, whether the column is
# there, then (one missing) whether the queue is empty, the ALTER and the
# CREATE as needed, and both looked at again.

INDEX = [("all_refs_dist_uri_idx",)]
NO_INDEX = [(None,)]


def test_the_index_and_column_are_made_on_an_empty_queue():
    m = queue([NO_INDEX, [(False,)], [(True,)], [], [], INDEX, [(True,)]], index=None)
    assert m.prepare_queue() is True
    sql = [s for s, _ in m.conn.executed]
    assert sql[3] == "ALTER TABLE all_refs ADD COLUMN IF NOT EXISTS claimed BOOLEAN"
    assert sql[4] == "CREATE INDEX IF NOT EXISTS all_refs_dist_uri_idx ON all_refs (dist, uri)"
    assert m._claim_index is True and m.marks_claims


def test_a_queue_from_before_the_column_gets_it_when_empty():
    # #544's queue: the index, no column
    m = queue([INDEX, [(False,)], [(True,)], [], INDEX, [(True,)]], index=None)
    assert m.prepare_queue() is True
    sql = [s for s, _ in m.conn.executed]
    assert "ADD COLUMN" in sql[3] and not any("CREATE INDEX" in s for s in sql)
    assert m.marks_claims


def test_an_index_and_column_already_there_are_left_alone():
    m = queue([INDEX, [(True,)]], index=None)
    assert m.prepare_queue() is True
    assert len(m.conn.executed) == 2
    assert m.marks_claims


def test_a_full_queue_without_the_index_is_not_indexed_under_the_workers(caplog):
    m = queue([NO_INDEX, [(False,)], [(False,)]], index=None)
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        assert m.prepare_queue() is False
    assert not any("CREATE INDEX" in s or "ALTER" in s for s, _ in m.conn.executed)
    assert "claiming by sequential scan" in caplog.text
    assert not m.marks_claims


def test_a_full_queue_with_the_index_only_claims_by_deleting():
    m = queue([INDEX, [(False,)], [(False,)]], index=None)
    assert m.prepare_queue() is True
    assert not m.marks_claims
    m.conn.results = [claimed([(AAT + "1", 1)], (1, AAT + "1"))]
    m.popitems(1)
    assert "DELETE FROM all_refs" in m.conn.executed[-1][0]


def test_two_workers_making_them_at_once():
    clash = psycopg2.errors.UniqueViolation()
    m = queue([NO_INDEX, [(True,)], [(True,)], clash, INDEX, [(True,)]], index=None)
    assert m.prepare_queue() is True
    assert m.marks_claims


def test_the_first_claim_uses_an_index_it_finds():
    m = queue([INDEX, [(True,)], claimed([(AAT + "1", 1)], (1, AAT + "1"))], index=None)
    m.popitems(1)
    assert m._claim_index is True
    assert "ORDER BY dist, uri" in m.conn.executed[2][0]


def test_the_first_claim_never_makes_the_index():
    # done_refs is a ReferenceMap too: only the queue's owner makes the index
    # (an index on dist would stop done_refs' distance updates being HOT)
    m = queue([NO_INDEX, [(AAT + "1", 1, "Type")]], index=None)
    assert m.popitems(1) == [(AAT + "1", {"dist": 1, "type": "Type"})]
    assert m._claim_index is False
    assert not any("CREATE INDEX" in s or "ALTER" in s for s, _ in m.conn.executed)
    assert "ORDER BY" not in m.conn.executed[1][0]


# --- marking claims ---------------------------------------------------------------

def marking(results=()):
    m = queue(results)
    m._marking = True
    return m


def test_a_marked_claim_leaves_the_rows_in_the_queue():
    m = marking([claimed([(AAT + "1", 1)], (1, AAT + "1"))])
    assert m.popitems(5) == [(AAT + "1", {"dist": 1, "type": "Type"})]
    [(sql, params)] = m.conn.executed
    assert "claimed IS NOT TRUE ORDER BY dist, uri LIMIT %s FOR UPDATE SKIP LOCKED" in sql
    assert "UPDATE all_refs SET claimed = true FROM c" in sql
    assert "DELETE" not in sql
    assert params == (5,)


def test_a_marked_claim_carries_on_from_the_last_too():
    m = marking([claimed([(AAT + "3", 1)], (1, AAT + "3"))])
    m._claim_after = (1, AAT + "2")
    m.popitems(50)
    [(sql, params)] = m.conn.executed
    assert "WHERE (dist, uri) > (%s, %s) AND claimed IS NOT TRUE" in sql
    assert params == (1, AAT + "2", 50)


def test_finishing_takes_out_only_rows_still_claimed_at_that_distance():
    m = marking([[]])
    m.conn.executed.clear()
    m.finish_claims([(AAT + "2", 1), (AAT + "1", 2)])
    [(sql, params)] = m.conn.executed
    assert "a.claimed AND a.dist IS NOT DISTINCT FROM h.dist" in sql
    # locked in URI order, as merge_refs and delete_multi lock
    assert "ORDER BY a.uri FOR UPDATE OF a" in sql
    assert params == ([AAT + "1", AAT + "2"], [2, 1])


def test_marking_done_keeps_the_nearest_distance():
    m = marking([[]])
    m.mark_done([(AAT + "2", 3), (AAT + "1", 2), (AAT + "2", 1)])
    [(sql, params)] = m.conn.executed
    assert "ON CONFLICT (uri) DO UPDATE SET dist = least(all_refs.dist, EXCLUDED.dist)" in sql
    assert params == ([AAT + "1", AAT + "2"], [2, 1])


def test_a_deadlock_finishing_is_retried(monkeypatch):
    monkeypatch.setattr(time, "sleep", lambda s: None)
    m = marking([psycopg2.errors.DeadlockDetected(), []])
    m.finish_claims([(AAT + "1", 1)])
    assert len(m.conn.executed) == 2


def merges(monkeypatch, m):
    """merge_refs' statements, through execute_values."""
    monkeypatch.setattr(psycopg2.extras, "execute_values",
                        lambda cur, sql, rows, page_size: cur.execute(sql, rows))


def test_a_reference_found_nearer_is_let_go(monkeypatch):
    m = marking()
    merges(monkeypatch, m)
    m.merge_refs([(AAT + "1", 1, "Type")])
    sql = m.conn.executed[0][0]
    assert ("claimed = CASE WHEN all_refs.dist IS NULL OR EXCLUDED.dist < all_refs.dist "
            "THEN NULL ELSE all_refs.claimed END") in sql


def test_without_marking_a_merge_does_not_touch_the_column(monkeypatch):
    m = queue()
    merges(monkeypatch, m)
    m.merge_refs([(AAT + "1", 1, "Type")])
    assert "claimed" not in m.conn.executed[0][0]


def test_claims_left_by_a_stopped_worker_are_let_go():
    m = marking([[1, 2, 3]])
    assert m.release_claims() == 3
    assert m.conn.executed[0][0] == "UPDATE all_refs SET claimed = NULL WHERE claimed"
    # a queue that deletes its claims has none to let go
    assert queue([INDEX, [(False,)]], index=None).release_claims() == 0


def test_only_waiting_references_are_counted():
    m = marking([[(7,)]])
    assert m.queue_length(1200) == 7
    assert "WHERE claimed IS NOT TRUE" in m.conn.executed[0][0]


# --- the manager ---------------------------------------------------------------------

class CountedQueue:
    def __init__(self, n):
        self.n = n
        self.counted = 0
        self.prepared = 0

    def queue_length(self, ceiling):
        self.counted += 1
        return min(self.n, ceiling)

    def prepare_queue(self):
        self.prepared += 1


def manager(q, workers=24):
    rm = object.__new__(ReferenceManager)
    rm.all_refs = q
    rm.ref_batch = 50
    rm.ref_workers = workers
    rm.ref_count_every = 60.0
    rm._queue_count = None
    return rm


def test_the_queue_is_counted_at_most_every_so_often():
    q = CountedQueue(100000)
    rm = manager(q)
    assert [rm._claim_size() for _ in range(5)] == [50] * 5
    assert q.counted == 1
    # once the interval has passed it is counted again
    rm._queue_count = (time.monotonic() - 61, 100000)
    q.n = 48
    assert rm._claim_size() == 2
    assert q.counted == 2


def test_a_count_that_fails_does_not_stop_the_claim():
    class Broken:
        def queue_length(self, ceiling):
            raise RuntimeError("no")
    rm = manager(Broken())
    assert rm._claim_size() == 50


class Store:
    def __init__(self, rows=None):
        self.rows = dict(rows or {})
        self.merged = []
        self.deleted = []

    def get_multi(self, keys):
        return {k: self.rows[k] for k in keys if k in self.rows}

    def merge_refs(self, items):
        self.merged.extend(items)

    def delete_multi(self, keys):
        self.deleted.extend(keys)


def test_the_manager_prepares_the_queue_once(monkeypatch):
    q = CountedQueue(0)

    class Configs:
        internal_uri = "https://lux.collections.yale.edu/data/"
        internal = {}
        debug_reconciliation = False

        def instantiate_map(self, name):
            return {"store": q if name == "all_refs" else Store()}
    ReferenceManager(Configs(), idmap=None, workers=4)
    assert q.prepared == 1


def test_references_found_nearer_than_they_were_done_are_counted():
    rm = object.__new__(ReferenceManager)
    rm.all_refs = Store()
    rm.done_refs = Store({AAT + "1##quaType": {"dist": 3}, AAT + "2##quaType": {"dist": 1}})
    rm.ref_cache = {}
    rm.requeued_shorter = 0
    rm.resolve_refs({AAT + "1##quaType": [1, "Type"],     # done at 3, now 1: again
                     AAT + "2##quaType": [2, "Type"]})    # done at 1: nothing to do
    assert rm.done_refs.deleted == [AAT + "1##quaType"]
    assert rm.requeued_shorter == 1


def test_the_count_goes_into_the_phases_timing(tmp_path):
    timer = PhaseTimer("reconcile-refs", out_dir=str(tmp_path))
    rm = object.__new__(ReferenceManager)
    rm.requeued_shorter = 7
    reconcile_phase._count_requeued(timer, rm)
    assert timer.stages["requeued_shorter"][0] == 7
    assert rm.requeued_shorter == 0
    # nothing re-queued, no stage
    timer2 = PhaseTimer("reconcile", out_dir=str(tmp_path))
    reconcile_phase._count_requeued(timer2, rm)
    assert "requeued_shorter" not in timer2.stages


# --- the manager, marking ------------------------------------------------------------

class MarkingQueue:
    """all_refs and done_refs as the manager uses them, recording calls."""

    def __init__(self, batches):
        self.batches = list(batches)
        self.calls = []

    def popitems(self, count):
        self.calls.append(("claim",))
        return self.batches.pop(0) if self.batches else []

    def queue_length(self, ceiling):
        return ceiling

    def finish_claims(self, items):
        self.calls.append(("finish", sorted(items)))

    def mark_done(self, items):
        self.calls.append(("done", sorted(items)))


def marking_manager(batches):
    q = MarkingQueue(batches)
    rm = manager(q, workers=1)
    rm.done_refs = q
    rm.marking = True
    rm._handed = {}
    rm._done = {}
    rm._ref_buffer = []
    return rm, q


def ref(n, dist=1):
    return (f"{AAT}{n}##quaType", {"dist": dist, "type": "Type"})


def test_done_references_are_written_a_claim_at_a_time():
    rm, q = marking_manager([[ref(1), ref(2)], [ref(3)]])
    for _ in range(2):
        uri, f = rm.pop_ref()
        rm.did_ref(uri, f["dist"])
    assert q.calls == [("claim",)]          # nothing written per reference
    rm.pop_ref()                             # the next claim finishes the last
    assert q.calls[1:] == [
        ("done", [(AAT + "1##quaType", 1), (AAT + "2##quaType", 1)]),
        ("finish", [(AAT + "1##quaType", 1), (AAT + "2##quaType", 1)]),
        ("claim",)]


def test_a_reference_not_done_still_leaves_the_queue():
    # beyond max_distance, or not acquired: out of the queue as when the
    # claim deleted it, and not in done_refs
    rm, q = marking_manager([[ref(1, 9), ref(2)]])
    a = rm.pop_ref()
    b = rm.pop_ref()
    rm.did_ref(b[0], b[1]["dist"])
    assert rm.pop_ref() is None
    assert ("done", [(b[0], b[1]["dist"])]) in q.calls
    assert ("finish", sorted([(a[0], a[1]["dist"]), (b[0], b[1]["dist"])])) in q.calls


def test_the_last_claim_is_finished_before_the_worker_stops():
    rm, q = marking_manager([[ref(1)]])
    uri, f = rm.pop_ref()
    rm.did_ref(uri, 1)
    assert rm.pop_ref() is None
    assert q.calls[1][0] == "done" and q.calls[2][0] == "finish"
    assert rm._handed == {} and rm._done == {}


def test_without_marking_did_ref_writes_at_once():
    rm, q = marking_manager([[ref(1)]])
    rm.marking = False
    written = {}
    rm.done_refs = written
    uri, f = rm.pop_ref()
    rm.did_ref(uri, 1)
    assert written == {uri: {"dist": 1}}
    assert rm._handed == {}


def test_the_manager_marks_only_when_both_maps_can():
    class Marks(CountedQueue):
        marks_claims = True

    class Configs:
        internal_uri = "https://lux.collections.yale.edu/data/"
        internal = {}
        debug_reconciliation = False

        def __init__(self, done):
            self.done = done

        def instantiate_map(self, name):
            return {"store": Marks(0) if name == "all_refs" else self.done}

    class Done(Store):
        def mark_done(self, items):
            pass
    assert ReferenceManager(Configs(Done()), idmap=None, workers=4).marking is True
    # a done map that cannot take a batch: did_ref one at a time, as before
    assert ReferenceManager(Configs(Store()), idmap=None, workers=4).marking is False
