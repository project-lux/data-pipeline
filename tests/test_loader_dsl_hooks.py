"""What the loader DSL gives a source that used to need its own ``load()``:
the ``tabtext`` format, index rows written as `process` loads
(`index_entries`), a record's own time, and `keep_existing`."""

import gzip
import os
from types import SimpleNamespace

import pytest

from lux_pipeline.artifacts.indexes import load_rows
from lux_pipeline.process.base.loader import Loader


class Cache(dict):
    def __init__(self, *a):
        super().__init__(*a)
        self.times = {}

    def set(self, data, identifier=None, record_time=None, **kw):
        self[identifier] = data
        self.times[identifier] = record_time

    def commit(self):
        pass


def make(tmp_path, lines, typ="lines.gz/tabtext", cls=Loader, cache=None, **extra):
    dump = tmp_path / "dump.gz"
    with gzip.open(dump, "wt") as fh:
        fh.write("".join(lines))
    cfgs = SimpleNamespace(dumps_dir=str(tmp_path), temp_dir=str(tmp_path),
                           artifacts_cache=SimpleNamespace(lmdb_directory=str(tmp_path / "idx")))
    entry = {"path": str(dump), "type": typ}
    if "identifier" in extra:
        entry["identifier"] = extra.pop("identifier")
    cfg = {"name": "src", "all_configs": cfgs, "datacache": Cache() if cache is None else cache,
           "input_files": {"records": [entry]}, **extra}
    return cls(cfg), cfgs


def rows_of(cfgs, index="reconcile_id"):
    found = load_rows(cfgs, "src", index).latest()
    return found, [(k.decode(), r.decode()) for name in sorted(os.listdir(found.directory))
                   if name.endswith(".run")
                   for k, r, _t in found.runs.read(os.path.join(found.directory, name))]


# --- tabtext -----------------------------------------------------------------


def test_tabtext_keeps_the_text_under_data(tmp_path):
    ldr, _ = make(tmp_path, ["a1\t<x>one</x>\n", "\n", "a2\t<x>two</x>\r\n"])
    ldr.prepare()
    assert ldr.process() == 2
    assert ldr.out_cache == {"a1": {"data": "<x>one</x>"}, "a2": {"data": "<x>two</x>"}}


def test_tabtext_hands_the_text_and_identifier_to_the_hook_columns_whole(tmp_path):
    class Columns(Loader):
        def post_process_other(self, text, identifier):
            cols = text.split("\t")
            return None if cols[0] == "skip" else {"id": identifier, "cols": cols}

    # trailing empty columns are the record's, not white space to trim
    ldr, _ = make(tmp_path, ["7\tParis\t\t48.8\t\t\n", "8\tskip\n"], cls=Columns)
    ldr.prepare()
    ldr.process()
    assert ldr.out_cache == {"7": {"id": "7", "cols": ["Paris", "", "48.8", "", ""]}}


def test_tabtext_with_a_hook_of_one_argument(tmp_path):
    class Old(Loader):
        def post_process_other(self, text):
            return {"xml": text}

    ldr, _ = make(tmp_path, ["a1\t<x/>\n"], cls=Old)
    ldr.prepare()
    ldr.process()
    assert ldr.out_cache == {"a1": {"xml": "<x/>"}}


def test_tabtext_is_sliced_by_line(tmp_path):
    lines = [f"k{n}\tv{n}\n" for n in range(10)]
    seen = []
    for n in range(3):
        ldr, _ = make(tmp_path, lines)
        ldr.prepare(n, 3)
        ldr.process()
        seen.append(set(ldr.out_cache))
    # the DSL counts from one: the third, sixth and ninth lines are slice 0's
    assert seen[0] == {"k2", "k5", "k8"}
    assert set.union(*seen) == {f"k{n}" for n in range(10)} and sum(map(len, seen)) == 10


def test_tabtext_shapes_its_prefix_by_the_entrys_rule(tmp_path):
    ldr, _ = make(tmp_path, ["http://example.org/d/c/1\tone\n", "http://other.org/2\ttwo\n"],
                  namespace="http://example.org/d/", identifier={"from": "name", "form": ["namespace"]})
    ldr.prepare()
    ldr.process()
    assert ldr.out_cache == {"c/1": {"data": "one"}}
    assert ldr.outside_namespace == 1


def test_a_tabtext_line_with_no_prefix_fails_the_file(tmp_path):
    ldr, _ = make(tmp_path, ["no tab here\n"])
    ldr.prepare()
    with pytest.raises(RuntimeError, match="1 file\\(s\\) failed to load"):
        ldr.process()


# --- index rows --------------------------------------------------------------


class Indexing(Loader):
    index_rows = ("reconcile_id",)

    def index_entries(self, record):
        yield "reconcile_id", f"x:{record['data']['data']}", record["identifier"]


def test_process_writes_the_rows_index_entries_gives(tmp_path):
    ldr, cfgs = make(tmp_path, ["a1\tone\n", "a2\ttwo\n"], cls=Indexing,
                     indexes={"reconcile_id": {}})
    ldr.prepare()
    assert ldr.process() == 2
    found, rows = rows_of(cfgs)
    assert rows == [("x:one", "a1"), ("x:two", "a2")]
    assert found.slices == 1 and found.record["index"] == "reconcile_id"
    assert ldr._rows is None


def test_rows_are_dropped_for_an_index_the_source_does_not_configure(tmp_path):
    ldr, cfgs = make(tmp_path, ["a1\tone\n"], cls=Indexing)
    ldr.prepare()
    assert ldr.process() == 1
    assert load_rows(cfgs, "src", "reconcile_id").latest() is None


def test_a_record_not_stored_gives_no_rows(tmp_path):
    ldr, cfgs = make(tmp_path, ["a1\tone\n", "a2\ttwo\n"], cls=Indexing,
                     indexes={"reconcile_id": {}}, cache=Cache({"a1": {"data": "old"}}))
    ldr.prepare()
    ldr.process(overwrite=False)
    assert rows_of(cfgs)[1] == [("x:two", "a2")]


def test_a_slice_that_fails_leaves_its_rows_incomplete(tmp_path):
    ldr, cfgs = make(tmp_path, ["a1\tone\n", "broken\n"], cls=Indexing,
                     indexes={"reconcile_id": {}})
    ldr.prepare()
    with pytest.raises(RuntimeError):
        ldr.process()
    assert load_rows(cfgs, "src", "reconcile_id").latest() is None


def test_a_loader_without_index_rows_opens_none(tmp_path):
    ldr, cfgs = make(tmp_path, ["a1\tone\n"], indexes={"reconcile_id": {}})
    ldr.prepare()
    ldr.process()
    assert not os.path.exists(tmp_path / "idx")


# --- a record's own time, and keeping what is there --------------------------------


def test_a_hook_may_set_the_records_time(tmp_path):
    class Timed(Loader):
        def make_tabtext(self, path, comp, parent):
            record = super().make_tabtext(path, comp, parent)
            if record["identifier"] == "a1":
                record["record_time"] = "2026-12-01T00:00:00"
            return record

    ldr, _ = make(tmp_path, ["a1\tone\n", "a2\ttwo\n"], cls=Timed)
    ldr.prepare()
    ldr.process()
    cache = ldr.out_cache
    assert cache.times == {"a1": "2026-12-01T00:00:00"}
    assert cache == {"a1": {"data": "one"}, "a2": {"data": "two"}}


def test_keep_existing_never_loads_over_a_record(tmp_path):
    class Keeping(Loader):
        keep_existing = True

    ldr, _ = make(tmp_path, ["a1\tnew\n", "a2\tnew\n"], cls=Keeping,
                  cache=Cache({"a1": {"data": "fetched"}}))
    ldr.prepare()
    assert ldr.process(overwrite=True) == 1
    assert ldr.out_cache == {"a1": {"data": "fetched"}, "a2": {"data": "new"}}


# --- side files under their own input_files key --------------------------------------


def test_input_files_without_records_falls_back_to_the_dump_file(tmp_path, caplog):
    dump = tmp_path / "records.jsonl.gz"
    with gzip.open(dump, "wt") as fh:
        fh.write('{"id": "1"}\n')
    cfgs = SimpleNamespace(dumps_dir=str(tmp_path), temp_dir=str(tmp_path))
    ldr = Loader({"name": "src", "all_configs": cfgs, "datacache": Cache(),
                  "dumpFilePath": str(dump), "dumpFileType": "lines.gz/json",
                  "input_files": {"links": [{"url": "https://example.org/links.zip",
                                             "path": "links.zip"}]}})
    with caplog.at_level("ERROR", logger="lux_pipeline"):
        ldr.prepare()
    assert ldr.uses_dsl and [f["path"] for f in ldr.my_files] == [str(dump)]
    assert "No configured file" not in caplog.text
    ldr.process()
    assert ldr.out_cache == {"1": {"id": "1"}}
