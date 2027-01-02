"""Regression tests for the flagged (previously unfixed) audit items:
atomic idmap operations, reference bookkeeping, cache hardening, and the
repaired storage modules. (The Redis stores' are in old/redis/tests.)

See docs/codebase.md, "Determinism", and DET-1 in
docs/reviews/to-do-2027-01-02/bugs.md.
"""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.storage.lmdb.base import TabLmdb
from lux_pipeline.storage.idmap.memory import IdMap as MemoryIdMap
from lux_pipeline.process.reference_manager import ReferenceManager
from memory_refs import MemoryRefs


# ---------------------------------------------------------------------------
# ReferenceManager: a reference found nearer is queued again
# ---------------------------------------------------------------------------

def test_a_ref_found_nearer_is_requeued_before_it_leaves_done():
    # A ref already done at distance 3, re-found at distance 1: it must be
    # back in all_refs at 1. The old order (delete-from-done first) could
    # lose it entirely on a crash between the two operations.
    rm = object.__new__(ReferenceManager)
    rm.ref_cache = {}
    rm.all_refs = MemoryRefs()
    rm.done_refs = MemoryRefs({"http://ref/x": {"dist": 3, "type": ""}})

    rm.resolve_refs({"http://ref/x": [1, "Type"]})
    assert rm.all_refs.store["http://ref/x"]["dist"] == 1
    assert rm.done_refs.store == {}


# ---------------------------------------------------------------------------
# TabLmdb: tab-containing members rejected; long keys reported not swallowed
# ---------------------------------------------------------------------------

def test_tablmdb_rejects_tab_members(tmp_path):
    db = TabLmdb.open(str(tmp_path / "t.lmdb"), "c")
    db["k"] = ["http://a", "http://b"]
    assert db["k"] == ["http://a", "http://b"]
    db["s"] = "http://single"
    assert db["s"] == "http://single"  # single member round-trips as str
    with pytest.raises(ValueError):
        db["bad"] = ["http://a\thttp://phantom"]
    with pytest.raises(ValueError):
        db["bad2"] = "with\ttab"


def test_tablmdb_long_key_contains_false(tmp_path):
    db = TabLmdb.open(str(tmp_path / "t2.lmdb"), "c")
    long_key = "http://very/" + "x" * 600
    assert long_key not in db  # reported absent, not crashed


# ---------------------------------------------------------------------------
# Repaired modules: memory idmap, filesystem caches
# ---------------------------------------------------------------------------

def test_memory_idmap_roundtrip():
    m = MemoryIdMap()
    y = m.mint("http://ext/a##quaType", "concept")
    assert m.get("http://ext/a##quaType") == y
    assert "http://ext/a##quaType" in m.get(y)
    m.set("http://ext/b##quaType", y)
    assert m.get("http://ext/b##quaType") == y
    m.delete("http://ext/b##quaType")
    assert m.get("http://ext/b##quaType") is None


def test_filesystem_caches_use_distinct_directories(tmp_path):
    from lux_pipeline.storage.cache import filesystem as fscache

    made = {}
    for cls in (fscache.InternalRecordCache, fscache.ExternalRecordCache):
        inst = cls({"name": "src", "base_dir": str(tmp_path)})
        made[cls.__name__] = inst.directory
    # Internal, External and yuid-keyed record caches previously all
    # defaulted to "src_record_cache" and overwrote each other on disk
    dirs = list(made.values())
    assert len(set(dirs)) == len(dirs), f"colliding cache dirs: {made}"


def test_filesystem_cache_set_get_delete(tmp_path):
    from lux_pipeline.storage.cache import filesystem as fscache

    c = fscache.DataCache({"name": "src", "base_dir": str(tmp_path)})
    c["some/ident"] = {"data": {"id": "x"}, "identifier": "some/ident"}
    assert "some/ident" in c
    del c["some/ident"]  # was AttributeError: no delete()
    assert "some/ident" not in c
