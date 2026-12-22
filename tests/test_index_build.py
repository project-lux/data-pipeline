"""Index builds from sorted runs (docs/artifacts.md, "Source indexes"):
`storage/lmdb/index_build.py`, the runs and the merge into one single-file
LMDB with its md5."""

import hashlib
import random
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.storage.lmdb.index_build import (IndexRunWriter, index_entries, merge_index,
                                                   open_index, recid_rank)


def read(path):
    idx = open_index(str(path))
    try:
        return dict(idx.items())
    finally:
        idx.close()


def rows(directory, worker, items, run_rows=None):
    w = IndexRunWriter(str(directory), worker, run_rows=run_rows)
    for key, recid, typ in items:
        w.add(key, recid, typ)
    return w.close()


# --- runs and the merge --------------------------------------------------------


def test_the_smallest_recid_wins_whatever_the_worker(tmp_path):
    d = tmp_path / "x.lmdb.runs"
    rows(d, 0, [("smith", "b", "Person"), ("acme", "c", "Group")])
    rows(d, 1, [("smith", "a", "Person"), ("zed", "z", "Type")])
    out = merge_index(str(tmp_path / "x.lmdb"), str(d), 2)
    assert out["entries"] == 3
    assert read(tmp_path / "x.lmdb") == {"acme": ["c", "Group"], "smith": ["a", "Person"],
                                         "zed": ["z", "Type"]}
    assert not d.exists()


def test_recids_are_compared_by_their_number():
    ids = [b"Q10", b"Q9", b"n2001012345", b"n79021164", b"300033618", b"30003361", b"abc",
           b"a1b", b"no2001000001", b"Q9a"]
    assert sorted(ids, key=recid_rank) == [
        b"30003361", b"300033618", b"Q9", b"Q9a", b"Q10", b"a1b", b"abc", b"n79021164",
        b"n2001012345", b"no2001000001"]


@pytest.mark.parametrize("workers", [1, 2])
def test_the_numerically_smallest_recid_wins(tmp_path, workers):
    d = tmp_path / "x.lmdb.runs"
    if workers == 1:
        rows(d, 0, [("k", "Q10", ""), ("k", "Q9", ""), ("v", "100", ""), ("v", "99", "")])
    else:
        rows(d, 0, [("k", "Q10", ""), ("v", "99", "")])
        rows(d, 1, [("k", "Q9", ""), ("v", "100", "")])
    merge_index(str(tmp_path / "x.lmdb"), str(d), workers)
    # bare ids, as the wikidata and VIAF indexes hold them
    assert read(tmp_path / "x.lmdb") == {"k": "Q9", "v": "99"}


def test_many_small_runs_give_the_same_index_as_one(tmp_path):
    rng = random.Random(7)
    items = [(f"k{rng.randrange(300)}", f"r{rng.randrange(1000):04d}", "Person") for _ in range(2000)]
    expect = {}
    for key, recid, typ in items:
        if key not in expect or recid < expect[key][0]:
            expect[key] = [recid, typ]
    for name, run_rows, workers in (("one", None, 1), ("many", 37, 3)):
        d = tmp_path / f"{name}.runs"
        for n in range(workers):
            rows(d, n, items[n::workers], run_rows=run_rows)
        merge_index(str(tmp_path / f"{name}.lmdb"), str(d), workers)
        assert read(tmp_path / f"{name}.lmdb") == expect


def test_the_index_is_one_file_with_its_md5(tmp_path):
    d = tmp_path / "runs"
    rows(d, 0, [("new", "n", "Group"), ("old", "o", "Type")])
    out = merge_index(str(tmp_path / "x.lmdb"), str(d), 1)
    assert sorted(p.name for p in tmp_path.iterdir()) == ["x.lmdb"]
    assert out["md5"] == hashlib.md5((tmp_path / "x.lmdb").read_bytes()).hexdigest()
    assert index_entries(str(tmp_path / "x.lmdb")) == 2 == out["entries"]


def test_a_new_merge_replaces_the_file(tmp_path):
    for key in ("old", "new"):
        d = tmp_path / "runs"
        rows(d, 0, [(key, "n", "Group")])
        merge_index(str(tmp_path / "x.lmdb"), str(d), 1)
    assert read(tmp_path / "x.lmdb") == {"new": ["n", "Group"]}


def test_an_unfinished_slice_is_refused_and_the_index_left_as_it_was(tmp_path):
    path = tmp_path / "x.lmdb"
    d = tmp_path / "runs"
    rows(d, 0, [("old", "o", "Type")])
    merge_index(str(path), str(d), 1)
    rows(d, 0, [("new", "n", "Group")])
    w = IndexRunWriter(str(d), 1)
    w.add("half", "h", "Type")
    w.spill()                       # a run, but never closed: no done marker
    with pytest.raises(RuntimeError, match=r"worker\(s\) 1 of 2"):
        merge_index(str(path), str(d), 2)
    assert read(path) == {"old": ["o", "Type"]}


def test_a_rerun_slice_replaces_its_earlier_runs(tmp_path):
    d = tmp_path / "runs"
    rows(d, 0, [("stale", "s", "Type")])
    rows(d, 0, [("fresh", "f", "Type")])
    merge_index(str(tmp_path / "x.lmdb"), str(d), 1)
    assert read(tmp_path / "x.lmdb") == {"fresh": ["f", "Type"]}


def test_a_tab_is_refused_as_tablmdb_refuses_it(tmp_path):
    w = IndexRunWriter(str(tmp_path / "runs"), 0)
    with pytest.raises(ValueError, match="tab"):
        w.add("k", "a\tb", "Type")


def test_the_map_grows_when_the_index_outgrows_it(tmp_path):
    d = tmp_path / "runs"
    rows(d, 0, [(f"key {i:06d} " + "x" * 200, f"r{i}", "Person") for i in range(20000)])
    out = merge_index(str(tmp_path / "x.lmdb"), str(d), 1, map_size=2**16)
    assert out["entries"] == 20000
