"""`IndexLoader` (docs/artifacts.md, "Source indexes"): the rows it takes
from a datacache (collision rule, byte-length drop, guessed types, only
the indexes asked for), progress, slicing, the runs it writes and the
index merged from them, and the subclasses still importing."""

import importlib
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process.base import index_loader as il
from lux_pipeline.process.base.index_loader import MAX_KEY_BYTES, IndexLoader, new_index
from lux_pipeline.progress import null_progress
from lux_pipeline.storage.index_build import merge_index, open_index


# --- stubs -------------------------------------------------------------------


class InCache:
    def __init__(self, records):
        self.records = records

    def len_estimate(self):
        return len(self.records)

    def iter_records(self):
        for r in self.records:
            yield {"identifier": r["id"], "data": r}

    def iter_records_slice(self, my_slice, max_slice):
        for i, r in enumerate(self.records):
            if i % max_slice == my_slice:
                yield {"identifier": r["id"], "data": r}


class Reconciler:
    def __init__(self, uris_forbidden=False, names_forbidden=False):
        self.uris_forbidden = uris_forbidden
        self.names_forbidden = names_forbidden

    def extract_names(self, rec):
        assert not self.names_forbidden, "extract_names called for a source without a name index"
        return {n: 1 for n in rec.get("names", [])}

    def extract_uris(self, rec):
        assert not self.uris_forbidden, "extract_uris called for a source without an equivalents index"
        return list(rec.get("uris", []))


class Acquirer:
    """Returns the cached record; None for identifiers in `missing`."""

    def __init__(self, cache, missing=()):
        self.cache = cache
        self.missing = set(missing)

    def acquire(self, recid, store=False):
        assert store is False
        if recid in self.missing:
            return None
        for r in self.cache.records:
            if r["id"] == recid:
                return {"data": r}
        return None


class Mapper:
    def guess_type(self, data):
        return "Guessed"


class Recorder:
    def __init__(self):
        self.calls = []

    def __call__(self, **kw):
        self.calls.append(kw)


def make_loader(records, missing=(), reconciler=None, names=True, uris=True, cls=IndexLoader):
    cache = InCache(records)
    cfg = {"name": "src", "all_configs": SimpleNamespace(), "datacache": cache,
           "namespace": "http://x.org/",
           "reconciler": reconciler or Reconciler(uris_forbidden=not uris, names_forbidden=not names),
           "acquirer": Acquirer(cache, missing), "mapper": Mapper()}
    return cls(cfg)


RECORDS = [
    {"id": "b", "type": "Person", "names": ["Smith, John", "J. Smith"], "uris": ["http://viaf.org/1"]},
    {"id": "a", "type": "Person", "names": ["smith, john"], "uris": ["http://viaf.org/1", "http://wd.org/Q1"]},
    {"id": "c", "type": "Group", "names": ["Acme"], "uris": []},
]


def read(path):
    idx = open_index(str(path))
    try:
        return dict(idx.items())
    finally:
        idx.close()


def build(ldr, tmp_path, indexes=("reconcile_label", "reconcile_id"), workers=1):
    """Each index's runs written by every slice of `ldr`'s records, then
    merged: ``{index: {key: [recid, type]}}``."""
    out = {}
    for n in range(workers):
        ldr.prepare(n, workers)
        ldr.write_runs({i: str(tmp_path / f"{i}.runs") for i in indexes}, worker=n)
    for i in indexes:
        merge_index(str(tmp_path / f"{i}.lmdb"), str(tmp_path / f"{i}.runs"), workers)
        out[i] = read(tmp_path / f"{i}.lmdb")
    return out


# --- the rows ----------------------------------------------------------------


def test_names_and_uris_keyed_with_smallest_recid_on_collision(tmp_path):
    out = build(make_loader(RECORDS), tmp_path)
    assert out["reconcile_label"] == {"smith, john": ["a", "Person"], "j. smith": ["b", "Person"],
                                      "acme": ["c", "Group"]}
    assert out["reconcile_id"] == {"http://viaf.org/1": ["a", "Person"],
                                   "http://wd.org/Q1": ["a", "Person"]}


def test_order_of_records_and_slicing_do_not_change_the_winner(tmp_path):
    one, many = tmp_path / "one", tmp_path / "many"
    one.mkdir()
    many.mkdir()
    records = [{"id": f"r{i:03d}", "type": "Person", "names": [f"name {i % 7}", f"N{i}"],
                "uris": [f"http://x.org/{i % 5}"]} for i in range(60)]
    assert build(make_loader(records), one) == build(make_loader(list(reversed(records))),
                                                     many, workers=4)
    assert read(one / "reconcile_label.lmdb")["name 3"] == ["r003", "Person"]


def test_long_names_are_dropped_by_byte_length(caplog):
    cjk = "名" * 200                  # 200 chars, 600 bytes: over the limit
    ascii_ok = "x" * (MAX_KEY_BYTES - 1)
    recs = [{"id": "a", "type": "Type", "names": [cjk, ascii_ok, ""], "uris": [""]}]
    with caplog.at_level("WARNING", logger="lux_pipeline"):
        rows = list(make_loader(recs).rows())
    assert rows == [("names", ascii_ok, "a", "Type")]
    assert "Dropping name as too long (200>500)" in caplog.text


def test_unacquirable_and_untyped_records_are_skipped_and_types_are_guessed():
    recs = [{"id": "a", "names": ["No Type"], "uris": []},            # type guessed
            {"id": "b", "type": "Person", "names": ["Gone"], "uris": []},   # acquirer returns None
            {"id": "", "type": "Person", "names": ["No Id"], "uris": []}]
    ldr = make_loader(recs, missing=["b"])
    assert list(ldr.rows()) == [("names", "no type", "a", "Guessed")]
    assert ldr.records == 3


def test_only_the_indexes_asked_for_are_extracted(tmp_path):
    ldr = make_loader(RECORDS, uris=False)
    assert ldr.write_runs({"reconcile_label": str(tmp_path / "n")}) == {
        "records": 3, "reconcile_label": 4}
    ldr = make_loader(RECORDS, names=False)
    assert ldr.write_runs({"reconcile_id": str(tmp_path / "u")}) == {
        "records": 3, "reconcile_id": 3}


def test_no_index_asked_for_reads_nothing():
    class Nothing(InCache):
        def iter_records(self):
            raise AssertionError("read")
    ldr = make_loader(RECORDS)
    ldr.in_cache = Nothing(RECORDS)
    assert ldr.write_runs({}) == {"records": 0}


def test_components_fall_back_to_the_config_when_the_runs_are_written(tmp_path):
    ldr = make_loader(RECORDS)
    ldr.reconciler = ldr.mapper = ldr.acquirer = None
    ldr.write_runs({"reconcile_label": str(tmp_path / "n")})
    assert ldr.reconciler is ldr.config["reconciler"] and ldr.acquirer is ldr.config["acquirer"]


def test_a_slice_reads_only_its_share(tmp_path):
    ldr = make_loader(RECORDS).prepare(1, 2)
    assert ldr.sliced()
    assert ldr.write_runs({"reconcile_label": str(tmp_path / "n"),
                           "reconcile_id": str(tmp_path / "u")}, worker=1) == {
        "records": 1, "reconcile_label": 1, "reconcile_id": 2}


# --- managed component -------------------------------------------------------


def test_progress_sees_the_total_the_description_and_every_record():
    rec = Recorder()
    ldr = make_loader(RECORDS).prepare(0, 1, progress=rec)
    list(ldr.rows())
    assert rec.calls[0] == {"total": 3, "completed": 0, "description": "src index"}
    assert sum(c.get("advance", 0) for c in rec.calls) == 3


def test_without_prepare_progress_reports_nowhere():
    ldr = make_loader(RECORDS)
    assert ldr.progress is null_progress
    list(ldr.rows())


def test_periodic_log_line(caplog, monkeypatch):
    monkeypatch.setattr(il, "LOG_EVERY", 2)
    with caplog.at_level("INFO", logger="lux_pipeline"):
        list(make_loader(RECORDS).rows())
    assert "2 of 3 in" in caplog.text


def test_the_base_class_builds_in_runs_not_whole(tmp_path):
    assert IndexLoader.builds_in_runs
    with pytest.raises(NotImplementedError):
        make_loader(RECORDS).build_whole({"reconcile_id": str(tmp_path / "x.lmdb")})


def test_new_index_is_one_file_without_a_lock(tmp_path):
    path = tmp_path / "x.lmdb"
    idx = new_index(str(path), 2**20)
    idx.update({"k": ["r", "Type"]})
    idx.close()
    assert sorted(p.name for p in tmp_path.iterdir()) == ["x.lmdb"]
    assert read(path) == {"k": ["r", "Type"]}


@pytest.mark.parametrize("module, cls, runs", [
    ("lux_pipeline.sources.lc.index_loader", "LCIndexLoader", True),
    ("lux_pipeline.sources.oclc.index_loader", "ViafIndexLoader", False),
    ("lux_pipeline.sources.wikidata.index_loader", "WdFileIndexLoader", False),
])
def test_subclasses_import_and_build_from_a_config(module, cls, runs):
    klass = getattr(importlib.import_module(module), cls)
    ldr = klass({"name": "x", "all_configs": SimpleNamespace(data_dir="/d"), "datacache": None,
                 "namespace": "http://x.org/"})
    assert isinstance(ldr, IndexLoader) and ldr.name == "x"
    assert klass.builds_in_runs is runs
