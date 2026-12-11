"""Index builds from sorted runs (docs/artifacts.md, "Source indexes", PR 1):
`storage/index_build.py`, `LmdbIndexLoader.write_runs` / `merge_runs` /
`process`, and `IndexLoadManager` splitting a source across its workers
and merging each index in the driver."""

import random
import sys
from argparse import Namespace
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))
sys.path.insert(0, str(Path(__file__).parent))

from lux_pipeline.process.base.index_loader import LmdbIndexLoader
from lux_pipeline.process.tasks.index_load_task import IndexLoadManager, builds_in_runs
from lux_pipeline.storage.idmap.lmdb import TabLmdb
from lux_pipeline.storage.index_build import IndexRunWriter, merge_index, runs_dir

from test_index_loader import RECORDS, make_loader  # noqa: E402


def read(path):
    idx = TabLmdb.open(str(path), "r", readahead=False)
    try:
        return dict(idx.items())
    finally:
        idx.close()


def write(path, entries):
    idx = TabLmdb.open(str(path), "c", map_size=2**24)
    idx.update(entries)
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


def test_no_overwrite_keeps_existing_entries_under_the_new(tmp_path):
    path = tmp_path / "x.lmdb"
    write(path, {"old": ["o", "Type"], "smith": ["z", "Person"]})
    d = tmp_path / "runs"
    rows(d, 0, [("smith", "b", "Person"), ("new", "n", "Group")])
    merge_index(str(path), str(d), 1, overwrite=False)
    assert read(path) == {"old": ["o", "Type"], "smith": ["b", "Person"], "new": ["n", "Group"]}


def test_overwrite_replaces_the_index(tmp_path):
    path = tmp_path / "x.lmdb"
    write(path, {"old": ["o", "Type"]})
    d = tmp_path / "runs"
    rows(d, 0, [("new", "n", "Group")])
    merge_index(str(path), str(d), 1)
    assert read(path) == {"new": ["n", "Group"]}
    assert sorted(p.name for p in tmp_path.iterdir()) == ["x.lmdb"]


def test_an_unfinished_slice_is_refused_and_the_index_left_as_it_was(tmp_path):
    path = tmp_path / "x.lmdb"
    write(path, {"old": ["o", "Type"]})
    d = tmp_path / "runs"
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


# --- the loader ----------------------------------------------------------------


def lmdb_loader(tmp_path, records=RECORDS, **kw):
    return make_loader(records, cls=LmdbIndexLoader, tmp_path=tmp_path, mapSizeExponent=24, **kw)


def test_slices_give_the_index_one_process_gives(tmp_path):
    one, many = tmp_path / "one", tmp_path / "many"
    one.mkdir()
    many.mkdir()
    records = [{"id": f"r{i:03d}", "type": "Person", "names": [f"name {i % 7}", f"N{i}"],
                "uris": [f"http://x.org/{i % 5}"]} for i in range(60)]
    lmdb_loader(one, records).process()
    for n in range(4):
        lmdb_loader(many, records).prepare(n, 4).write_runs(worker=n)
    assert lmdb_loader(many, records).merge_runs(4) == {"names": 67, "uris": 5}
    for name in ("names.lmdb", "uris.lmdb"):
        assert read(one / name) == read(many / name)
    assert read(one / "names.lmdb")["name 3"] == ["r003", "Person"]
    # and the index the in-memory build has always made
    memory = make_loader(records)
    memory.process()
    assert read(many / "names.lmdb") == memory.names_index
    assert read(many / "uris.lmdb") == memory.uris_index


def test_a_slice_reads_only_its_share(tmp_path):
    ldr = lmdb_loader(tmp_path).prepare(1, 2)
    assert ldr.write_runs(worker=1) == {"records": 1, "names": 1, "uris": 2}


def test_process_leaves_the_old_index_when_the_build_fails(tmp_path):
    write(tmp_path / "names.lmdb", {"old": ["o", "Type"]})

    class Broken:
        def acquire(self, recid, store=False):
            raise OSError("datacache gone")

    ldr = lmdb_loader(tmp_path, uris=False, acquirer=None)
    ldr.acquirer = Broken()
    with pytest.raises(OSError):
        ldr.process()
    assert read(tmp_path / "names.lmdb") == {"old": ["o", "Type"]}


def test_process_no_overwrite_keeps_the_existing_entries(tmp_path):
    write(tmp_path / "names.lmdb", {"stale": ["z", "Type"]})
    ldr = lmdb_loader(tmp_path, uris=False)
    assert ldr.process(overwrite=False) == {"records": 3, "names": 4, "uris": 0}
    assert read(tmp_path / "names.lmdb")["stale"] == ["z", "Type"]


def test_write_runs_without_an_index_warns(tmp_path, caplog):
    ldr = lmdb_loader(tmp_path, names=False, uris=False)
    assert ldr.write_runs() is None
    assert "no indexes configured" in caplog.text


# --- the manager ---------------------------------------------------------------


class Configs:
    max_workers = 3
    log_dir = None

    def __init__(self, tmp_path, **loaders):
        self.internal, self.results = {}, {}
        self.external = {name: {"name": name, "indexLoader": ldr} for name, ldr in loaders.items()}


def two_sources(tmp_path):
    out = {}
    for name in ("aat", "ulan"):
        d = tmp_path / name
        d.mkdir()
        out[name] = lmdb_loader(d)
    return out


def test_run_built_loaders_are_sliced_and_legacy_ones_are_whole(tmp_path):
    from lux_pipeline.sources.oclc.index_loader import ViafIndexLoader
    assert builds_in_runs(lmdb_loader(tmp_path))
    viaf = ViafIndexLoader({"name": "viaf", "all_configs": None, "datacache": None})
    assert not builds_in_runs(viaf)
    cfgs = Configs(tmp_path, aat=lmdb_loader(tmp_path), viaf=viaf)
    m = IndexLoadManager(cfgs, 3, Namespace())
    m.prepare_all()
    assert m.split_sources() == ([("external", "aat")], [("external", "viaf")])
    assert list(m.idle_workers()) == []


def test_every_worker_writes_a_slice_and_the_driver_merges(tmp_path):
    loaders = two_sources(tmp_path)
    cfgs = Configs(tmp_path, **loaders)
    m = IndexLoadManager(cfgs, 2, Namespace(overwrite=True))
    m.prepare_all()
    for n in range(2):
        m._distributed(n, cfgs, lambda **kw: None)
    merged = m.merge_all()          # two sources x two indexes: a pool of two
    assert merged == {"aat": {"names": 3, "uris": 2, "failed": False},
                      "ulan": {"names": 3, "uris": 2, "failed": False}}
    m.results = []
    assert m.summary() == {"sources": 2, "names": 6, "uris": 4, "failed": 0}
    assert read(tmp_path / "ulan" / "names.lmdb")["smith, john"] == ["a", "Person"]


def test_a_failed_slice_fails_its_source_at_the_merge(tmp_path, caplog):
    loaders = two_sources(tmp_path)
    cfgs = Configs(tmp_path, **loaders)
    m = IndexLoadManager(cfgs, 2, Namespace())
    m.prepare_all()
    m._distributed(0, cfgs, lambda **kw: None)      # worker 1 never ran
    m.max_workers = 2
    m.merge_all()
    m.results = []
    assert m.summary()["failed"] == 2
    assert "not finished their index runs" in caplog.text
    assert not (tmp_path / "aat" / "names.lmdb").exists()


def test_process_runs_the_workers_then_merges(tmp_path, monkeypatch):
    from lux_pipeline.process.tasks import _task_manager
    loaders = two_sources(tmp_path)
    cfgs = Configs(tmp_path, **loaders)
    monkeypatch.setattr(_task_manager.runtime, "get_configs", lambda: cfgs)
    m = IndexLoadManager(cfgs, 1, Namespace())
    m.prepare_all()
    m.process(engine="null")
    assert m.summary() == {"sources": 2, "names": 6, "uris": 4, "failed": 0}
    assert not (tmp_path / "aat" / "names.lmdb.runs").exists()


def test_one_slice_writes_runs_and_merge_only_merges_them(tmp_path, monkeypatch):
    from lux_pipeline.process.tasks import _task_manager
    loaders = two_sources(tmp_path)
    cfgs = Configs(tmp_path, **loaders)
    monkeypatch.setattr(_task_manager.runtime, "get_configs", lambda: cfgs)
    for n in range(2):
        m = IndexLoadManager(cfgs, 2, Namespace(my_worker=n))
        m.prepare_all()
        m.process(engine="null")
        assert m.merged is None
    assert (tmp_path / "aat" / "names.lmdb.runs").is_dir()
    m = IndexLoadManager(cfgs, 2, Namespace(merge_only=True))
    m.prepare_all()
    m.process()
    assert m.summary() == {"sources": 2, "names": 6, "uris": 4, "failed": 0}
    assert read(tmp_path / "aat" / "uris.lmdb")["http://wd.org/Q1"] == ["a", "Person"]


def test_a_full_run_clears_an_earlier_attempts_runs(tmp_path, monkeypatch):
    from lux_pipeline.process.tasks import _task_manager
    loaders = two_sources(tmp_path)
    stale = runs_dir(str(tmp_path / "aat" / "names.lmdb"))
    rows(stale, 5, [("stale", "s", "Type")])
    cfgs = Configs(tmp_path, **loaders)
    monkeypatch.setattr(_task_manager.runtime, "get_configs", lambda: cfgs)
    m = IndexLoadManager(cfgs, 1, Namespace())
    m.prepare_all()
    m.process(engine="null")
    assert "stale" not in read(tmp_path / "aat" / "names.lmdb")
