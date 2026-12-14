"""The loader micro-DSL: every fixture case from the stale
rob_refactor:tests/test-loader.py as a pytest, plus slicing, max_records,
the legacy fallback, the post_process_json shim, deferred commits, index
TSVs and the lmdb container."""

import gzip
import os
import sys
import zlib
from pathlib import Path

import lmdb
import pytest
import ujson as json

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT))

from lux_pipeline.process.base import loader as loader_mod
from lux_pipeline.process.base.loader import Loader, Pointer

BASE = ROOT / "tests" / "loader_tests"


# --- stubs -------------------------------------------------------------------


class StubConfigs:
    def __init__(self, dumps_dir, temp_dir="."):
        self.dumps_dir = str(dumps_dir)
        self.temp_dir = str(temp_dir)


class Recorder:
    """A progress callable that remembers every call."""

    def __init__(self):
        self.calls = []

    def __call__(self, **kw):
        self.calls.append(kw)

    @property
    def advances(self):
        return sum(c.get("advance", 0) for c in self.calls)

    @property
    def totals(self):
        return [c["total"] for c in self.calls if "total" in c]

    @property
    def descriptions(self):
        return [c["description"] for c in self.calls if "description" in c]


class CommittingCache(dict):
    """What the legacy load() needs: a commit()."""

    def commit(self):
        pass


class DeferringCache(dict):
    """A cache with the postgres commit API, recording the calls."""

    def __init__(self):
        super().__init__()
        self.events = []

    def defer_commits(self, every=100, batch=0):
        self.events.append(("defer", every))

    def checkpoint(self):
        self.events.append("checkpoint")

    def resume_commits(self):
        self.events.append("resume")

    def commit(self):
        self.events.append("commit")


def make_loader(path, typ, name="test", cls=Loader, cache=None, tmp=None, **extra):
    cfg = {"name": name, "all_configs": StubConfigs(BASE, tmp or BASE),
           "datacache": {} if cache is None else cache,
           "input_files": {"records": [{"path": str(path), "type": typ}]}}
    cfg.update(extra)
    return cls(cfg)


def load(path, typ, my_slice=0, max_slice=1, **kw):
    rec = Recorder()
    ldr = make_loader(path, typ, **kw)
    ldr.prepare(my_slice, max_slice, progress=rec)
    ldr.process()
    return ldr, rec


# --- the fixture cases -------------------------------------------------------

CASES = [
    ("json", "json/record.json", "json"),
    ("json.gz", "json/record.json.gz", "json.gz"),
    ("other", "other/record.xml", "other"),
    ("zip_json", "zip_json/records.zip", "zip/json"),
    ("tar", "tar/records.tar", "tar/json"),
    ("tgz", "tar/records.tgz", "tar.gz/json"),
    ("tgz_l", "tar/records.tgz", "tar.gz/lines/json"),
    ("tbz", "tar/records.tar.bz2", "tar.bz2/json"),
    ("jsonl", "lines/records.jsonl", "lines/json"),
    ("jsonl.gz", "lines/records.jsonl.gz", "lines.gz/json"),
    ("zip_jsonl", "zip_json/records.zip", "zip/lines/json"),
    ("dir_zip_jsonl", "zip_json", "dir/zip/lines/json"),
    ("dir_jsonl", "dir", "dir/lines/json"),
    ("dir_json", "dir", "dir/json"),
    ("array_json", "array/records.json", "array/raw"),
    ("dict_json", "dict/records.json", "dict/raw"),
    ("tgz_lgz", "tar/records-gz.tar.gz", "tar.gz/lines.gz/json"),
]


@pytest.mark.parametrize("name,rel,typ", CASES, ids=[c[0] for c in CASES])
def test_single_record_fixture(name, rel, typ):
    ldr, rec = load(BASE / rel, typ, name=name)
    assert len(ldr.out_cache) == 1, ldr.out_cache
    assert ldr.uses_dsl is True
    assert rec.advances == 1
    assert rec.descriptions  # one per file
    (data,) = ldr.out_cache.values()
    if typ == "other":
        assert data == {"data": "<record>\n<id>1</id>\n</record>"}
    else:
        assert data == {"id": "1"}


def test_identifier_from_member_name_or_from_the_record():
    # a named file / member: the name without extensions is the identifier
    ldr, _ = load(BASE / "zip_json/records.zip", "zip/json")
    assert list(ldr.out_cache) == ["record"]
    # a line has no name: the record's id is used
    ldr, _ = load(BASE / "lines/records.jsonl", "lines/json")
    assert list(ldr.out_cache) == ["1"]
    # array / dict items with the json format are accepted already parsed
    ldr, _ = load(BASE / "array/records.json", "array/json")
    assert list(ldr.out_cache) == ["1"]


# --- the multi-record file ---------------------------------------------------

MULTI = BASE / "multi/records.jsonl"


def test_multi_all_records_with_counted_total():
    ldr, rec = load(MULTI, "lines/json")
    assert len(ldr.out_cache) == 20
    assert rec.advances == 20
    assert rec.totals == [20]
    assert ldr.seen == 20 and ldr.handled == 20 and ldr.stored == 20


def test_slicing_at_the_format_step():
    ldr, rec = load(MULTI, "lines/json", my_slice=0, max_slice=5)
    assert len(ldr.out_cache) == 4
    assert "5" in ldr.out_cache
    assert set(ldr.out_cache) == {"5", "10", "15", "20"}
    assert ldr.seen == 20 and ldr.handled == 4
    # the counted total is this slice's share
    assert rec.totals == [4]
    assert rec.advances == 4


def test_every_slice_together_covers_the_file_once():
    got = []
    for s in range(5):
        ldr, _ = load(MULTI, "lines/json", my_slice=s, max_slice=5)
        got.extend(ldr.out_cache)
    assert sorted(got, key=int) == [str(i) for i in range(1, 21)]


def test_max_records_stops_the_whole_load():
    rec = Recorder()
    ldr = make_loader(MULTI, "lines/json")
    ldr.prepare(0, 1, max_records=3, progress=rec)
    assert ldr.process() == 3
    assert set(ldr.out_cache) == {"1", "2", "3"}


def test_max_records_counts_this_slices_records():
    ldr = make_loader(MULTI, "lines/json")
    ldr.prepare(1, 2, max_records=3)
    ldr.process()
    assert list(ldr.out_cache) == ["1", "3", "5"]


def test_configured_total_is_reported_per_slice():
    rec = Recorder()
    ldr = make_loader(MULTI, "lines/json", totalRecords=20)
    ldr.prepare(0, 4, progress=rec)
    ldr.process()
    assert rec.totals == [5]


def test_overwrite_false_skips_records_already_in_the_cache():
    cache = {"1": {"id": "old"}, "2": {"id": "old"}}
    ldr = make_loader(MULTI, "lines/json", cache=cache)
    ldr.prepare(0, 1)
    assert ldr.process(overwrite=False) == 18
    assert cache["1"] == {"id": "old"}
    assert cache["3"] == {"id": "3"}


# --- the spec ----------------------------------------------------------------


def test_process_fmt_parses_and_rejects():
    ldr = make_loader("x", "json")
    assert ldr.process_fmt("tar.gz/lines.bz2/json") == [["tar", "gz"], ["lines", "bz2"], ["json"]]
    assert ldr.process_fmt("dir/zip/lines/json") == [["dir"], ["zip"], ["lines"], ["json"]]
    assert ldr.process_fmt("lmdb/json.z") == [["lmdb"], ["json", "z"]]
    assert ldr.process_fmt("dirs/json") == [["dirs"], ["json"]]
    with pytest.raises(ValueError, match="container type 'blob'"):
        ldr.process_fmt("blob/json")
    with pytest.raises(ValueError, match="compression type 'rar'"):
        ldr.process_fmt("tar.rar/json")
    with pytest.raises(ValueError, match="format type 'csv'"):
        ldr.process_fmt("lines/csv")
    with pytest.raises(ValueError, match="compression type 'bz'"):
        ldr.process_fmt("json.bz")
    with pytest.raises(ValueError, match="Badly specified"):
        ldr.process_fmt("tar.gz.bz2/json")


def test_guess_fmt_from_names():
    ldr = make_loader("x", "json")
    assert ldr.guess_fmt("a/b.jsonl.gz") == [["lines", "gz"], ["json"]]
    assert ldr.guess_fmt("a/b.json") == [["json"]]
    assert ldr.guess_fmt("a/b.json.bz2") == [["json", "bz2"]]
    assert ldr.guess_fmt("a/b.tgz") == [["tar", "gz"], ["json"]]
    assert ldr.guess_fmt("a/b.tar.bz2") == [["tar", "bz2"], ["json"]]
    assert ldr.guess_fmt("a/b.zip") == [["zip"], ["json"]]
    assert ldr.guess_fmt(str(BASE / "dir")) == [["dir"], ["json"]]
    with pytest.raises(ValueError, match="set 'type'"):
        ldr.guess_fmt("a/b.csv")


def test_entry_without_type_is_guessed_and_loaded():
    cfg = {"name": "g", "all_configs": StubConfigs(BASE), "datacache": {},
           "input_files": {"records": [{"path": str(BASE / "lines/records.jsonl.gz")}]}}
    ldr = Loader(cfg)
    ldr.prepare(0, 1)
    assert ldr.my_files[0]["fmt"] == [["lines", "gz"], ["json"]]
    ldr.process()
    assert list(ldr.out_cache) == ["1"]


# --- prepare: files, dumps_dir, legacy fallback ------------------------------


def test_bare_filename_is_resolved_against_dumps_dir():
    cfg = {"name": "r", "all_configs": StubConfigs(BASE), "datacache": {},
           "input_files": {"records": [{"path": "records.jsonl", "type": "lines/json"}]},
           "dumps_dir": "multi"}
    ldr = Loader(cfg)
    ldr.prepare(0, 1)
    assert ldr.my_files == [{"path": str(BASE / "multi" / "records.jsonl"), "fmt": [["lines"], ["json"]]}]
    ldr.process()
    assert len(ldr.out_cache) == 20


def test_url_without_path_uses_its_last_component():
    cfg = {"name": "u", "all_configs": StubConfigs(BASE / "lines"), "datacache": {},
           "input_files": {"records": [{"url": "https://example.org/dumps/records.jsonl",
                                        "type": "lines/json"}]}}
    ldr = Loader(cfg)
    ldr.prepare(0, 1)
    assert ldr.my_files[0]["path"] == str(BASE / "lines" / "records.jsonl")


def test_legacy_config_does_not_use_the_dsl():
    cfg = {"name": "old", "all_configs": StubConfigs(BASE), "datacache": {},
           "dumpFilePath": str(BASE / "lines/records.jsonl.gz")}
    ldr = Loader(cfg)
    assert ldr.in_path.endswith("records.jsonl.gz")
    ldr.prepare(0, 1)
    assert ldr.uses_dsl is False
    assert ldr.my_files == []
    assert ldr.process() == 0


def test_dump_file_type_makes_a_legacy_path_a_dsl_source():
    cfg = {"name": "typed", "all_configs": StubConfigs(BASE), "datacache": {},
           "dumpFilePath": str(BASE / "lines/records.jsonl.gz"), "dumpFileType": "lines.gz/json"}
    ldr = Loader(cfg)
    ldr.prepare(0, 1)
    assert ldr.uses_dsl is True
    ldr.process()
    assert list(ldr.out_cache) == ["1"]


def test_unknown_load_type_loads_nothing_but_is_still_dsl(caplog):
    ldr = make_loader(MULTI, "lines/json")
    ldr.prepare(0, 1, load_type="export")
    assert ldr.uses_dsl is True and ldr.my_files == []


def test_a_records_load_of_a_source_with_only_an_export_reads_the_export(caplog):
    # aat, tgn and ulan: a LUX export, harvested after; `lux load --source
    # aat` loads it without --type export
    ldr = make_loader(MULTI, "lines/json")
    ldr.config["input_files"] = {"export": ldr.config["input_files"]["records"]}
    with caplog.at_level("INFO", logger="lux_pipeline"):
        ldr.prepare(0, 1)
    assert ldr.load_type == "export" and [f["path"] for f in ldr.my_files] == [str(MULTI)]
    assert "test: no records files configured; loading its export (1 file(s))" in caplog.text
    assert "No configured file" not in caplog.text
    assert ldr.process() == len(ldr.out_cache) > 0


def test_records_are_read_when_there_are_any():
    ldr = make_loader(MULTI, "lines/json")
    ldr.config["input_files"]["export"] = [{"path": "elsewhere.jsonl", "type": "lines/json"}]
    ldr.prepare(0, 1)
    assert ldr.load_type == "records" and [f["path"] for f in ldr.my_files] == [str(MULTI)]
    # a dumpFilePath is records too; --file replaces whatever is configured
    only_export = {"export": [{"path": "elsewhere.jsonl", "type": "lines/json"}]}
    ldr = make_loader(MULTI, "lines/json", dumpFilePath=str(MULTI), dumpFileType="lines/json")
    ldr.config["input_files"] = dict(only_export)
    assert ldr.effective_load_type("records") == "records"
    ldr = make_loader(MULTI, "lines/json")
    ldr.config["input_files"] = dict(only_export)
    assert ldr.effective_load_type("records", path=str(MULTI)) == "records"
    assert ldr.effective_load_type("lmdb") == "lmdb"


class OldStyleLoader(Loader):
    """A source loader as several on main are written: its own __init__
    that never calls the base, and its own load()."""

    def __init__(self, config):
        self.in_path = config["dumpFilePath"]
        self.out_cache = config["datacache"]
        self.total = config.get("totalRecords", -1)

    def get_identifier_json(self, js):
        return f"old-{js['id']}"


def test_subclass_that_skips_base_init_still_prepares():
    ldr = OldStyleLoader({"dumpFilePath": str(BASE / "lines/records.jsonl.gz"),
                          "datacache": CommittingCache()})
    ldr.prepare(0, 1)
    assert ldr.uses_dsl is False
    # and its legacy load() is main's, untouched
    ldr.load()
    assert list(ldr.out_cache) == ["old-1"]


def test_legacy_load_default_gzipped_jsonl():
    class L(Loader):
        def get_identifier_json(self, js):
            return js["id"]
    ldr = L({"name": "l", "datacache": CommittingCache(),
             "dumpFilePath": str(BASE / "lines/records.jsonl.gz")})
    ldr.load()
    assert ldr.out_cache == {"1": {"id": "1"}}


# --- hooks -------------------------------------------------------------------


class OneArg(Loader):
    def post_process_json(self, js):
        js["seen_by"] = "one"
        return js


class TwoArg(Loader):
    def post_process_json(self, js, identifier):
        js["seen_by"] = f"two:{identifier}"
        return js


class Dropper(Loader):
    def post_process_json(self, js):
        return None if js["id"] in ("2", "3") else js


def test_post_process_json_shim_handles_both_signatures():
    ldr, _ = load(BASE / "zip_json/records.zip", "zip/json", cls=OneArg)
    assert ldr.out_cache["record"]["seen_by"] == "one"
    ldr, _ = load(BASE / "zip_json/records.zip", "zip/json", cls=TwoArg)
    assert ldr.out_cache["record"]["seen_by"] == "two:record"
    ldr, _ = load(BASE / "lines/records.jsonl", "lines/json", cls=TwoArg)
    assert ldr.out_cache["1"]["seen_by"] == "two:None"


def test_post_process_json_returning_none_drops_the_record():
    ldr, rec = load(MULTI, "lines/json", cls=Dropper)
    assert len(ldr.out_cache) == 18 and "2" not in ldr.out_cache
    assert rec.advances == 18


class SkipGz(Loader):
    def should_process_item(self, child):
        name = child.get_name() if isinstance(child, Pointer) else str(child)
        return not name.endswith(".gz")


def test_should_process_item_filters_children():
    ldr, _ = load(BASE / "tar/records-gz.tar.gz", "tar.gz/lines.gz/json", cls=SkipGz)
    assert ldr.out_cache == {}


class SubLoader(Loader):
    def extract_identifier(self, data):
        return f"sub-{data['id']}"


def test_extract_identifier_override():
    ldr, _ = load(BASE / "dict/records.json", "dict/raw", cls=SubLoader)
    assert list(ldr.out_cache) == ["sub-1"]


# --- commits, temp files, failures ------------------------------------------


def test_commits_are_deferred_and_checkpointed_per_record():
    cache = DeferringCache()
    ldr, _ = load(MULTI, "lines/json", cache=cache)
    assert len(cache) == 20
    assert cache.events[0] == ("defer", 1000)
    assert cache.events.count("checkpoint") == 20
    assert cache.events[-1] == "resume"
    assert "commit" not in cache.events


def test_plain_dict_cache_needs_no_commit_api():
    ldr, _ = load(MULTI, "lines/json", cache={})
    assert len(ldr.out_cache) == 20


class IndexingMapper:
    def extract_index_data(self, record):
        d = record["data"]
        return {"label": [(f"name {d['id']}", d["id"])],
                "equiv": [(d["id"], f"http://x/{d['id']}")],
                "ignored": [("a", "b")]}


def test_index_tsvs_are_written_per_slice(tmp_path):
    ldr = make_loader(MULTI, "lines/json", tmp=tmp_path, mapper=IndexingMapper(),
                      indexes={"reconcile_label": {}, "reconcile_id": {}})
    ldr.prepare(1, 2)
    ldr.process()
    labels = (tmp_path / "test_labels_1.tsv").read_text().splitlines()
    equivs = (tmp_path / "test_equivs_1.tsv").read_text().splitlines()
    assert len(labels) == 10 and labels[0] == "name 1\t1"
    assert len(equivs) == 10 and equivs[-1] == "19\thttp://x/19"
    assert not (tmp_path / "test_diffs_1.tsv").exists()
    assert ldr.temp_file_handles == {}


def test_no_temp_files_without_a_mapper(tmp_path):
    ldr = make_loader(MULTI, "lines/json", tmp=tmp_path, indexes={"reconcile_label": {}})
    ldr.prepare(0, 1)
    ldr.process()
    assert list(tmp_path.iterdir()) == []


def test_a_failing_file_is_logged_and_the_rest_still_load(tmp_path, caplog):
    cfg = {"name": "f", "all_configs": StubConfigs(BASE), "datacache": {},
           "input_files": {"records": [
               {"path": str(tmp_path / "missing.jsonl"), "type": "lines/json"},
               {"path": str(MULTI), "type": "lines/json"}]}}
    ldr = Loader(cfg)
    ldr.prepare(0, 1)
    with pytest.raises(RuntimeError, match="1 file\\(s\\) failed"):
        ldr.process()
    assert len(ldr.out_cache) == 20
    assert "Failed to load" in caplog.text


# --- containers that need built fixtures -------------------------------------


def test_dirs_recurses_in_sorted_order(tmp_path):
    for sub, ids in (("b", ["3", "4"]), ("a/aa", ["1"]), ("a", ["2"])):
        d = tmp_path / sub
        d.mkdir(parents=True, exist_ok=True)
        for i in ids:
            (d / f"{i}.json").write_text(json.dumps({"id": i}))
    rec = Recorder()
    ldr = make_loader(tmp_path, "dirs/json")
    ldr.prepare(0, 1, progress=rec)
    ldr.process()
    assert list(ldr.out_cache) == ["2", "1", "3", "4"]
    assert rec.totals[-1] == 4


def test_arraylines(tmp_path):
    fn = tmp_path / "arr.json"
    fn.write_text('[\n{"id": "1"},\n{"id": "2"},\n{"id": "3"}\n]\n')
    ldr, _ = load(fn, "arraylines/json")
    assert list(ldr.out_cache) == ["1", "2", "3"]


def test_xmls(tmp_path):
    fn = tmp_path / "recs.xml"
    fn.write_text("<root><rec><id>a</id></rec><rec><id>b</id></rec></root>")

    class XmlLoader(Loader):
        def post_process_other(self, data):
            return {"id": data.split("<id>")[1].split("</id>")[0], "xml": data}

    ldr, rec = load(fn, "xmls/other", cls=XmlLoader)
    assert list(ldr.out_cache) == ["a", "b"]
    assert ldr.out_cache["a"]["xml"].startswith("<rec>")
    assert rec.totals == [2]


def test_lmdb_container_with_zlib_records(tmp_path):
    path = str(tmp_path / "dist.lmdb")
    env = lmdb.open(path, max_dbs=3, map_size=2**24)
    db = env.open_db(b"data")
    with env.begin(write=True, db=db) as txn:
        for name, ident in (("aat", "300000001"), ("aat", "300000002"), ("ulan", "500000001")):
            txn.put(f"{name}:{ident}".encode(), zlib.compress(json.dumps({"id": ident}).encode()))
    env.close()

    rec = Recorder()
    ldr = make_loader(path, "lmdb/json.z", name="aat")
    ldr.prepare(0, 1, load_type="records", progress=rec)
    ldr.process()
    assert list(ldr.out_cache) == ["300000001", "300000002"]
    assert ldr._lmdb_envs == {}  # closed after the load
    assert ldr.lmdb_count_entries(path) == 2


def test_lmdb_load_type_counts_for_the_total(tmp_path):
    path = str(tmp_path / "dist.lmdb")
    env = lmdb.open(path, max_dbs=3, map_size=2**24)
    db = env.open_db(b"data")
    with env.begin(write=True, db=db) as txn:
        for i in range(6):
            txn.put(f"src:{i}".encode(), json.dumps({"id": str(i)}).encode())
    env.close()
    cfg = {"name": "src", "all_configs": StubConfigs(BASE), "datacache": {},
           "input_files": {"lmdb": [{"path": path, "type": "lmdb/json"}]}}
    rec = Recorder()
    ldr = Loader(cfg)
    ldr.prepare(0, 2, load_type="lmdb", progress=rec)
    assert ldr.total == 6
    ldr.process()
    assert rec.totals == [3]
    assert set(ldr.out_cache) == {"1", "3", "5"}



# --- prepare(path=..., path_type=...): lux load --file / --file-type ------------


def test_file_override_keeps_the_configured_type():
    # configured: one jsonl.gz; the override is another file of that shape
    ldr = make_loader(BASE / "missing.jsonl.gz", "lines.gz/json")
    ldr.prepare(0, 1, path=str(BASE / "lines/records.jsonl.gz"))
    assert ldr.my_files == [{"path": str(BASE / "lines/records.jsonl.gz"),
                             "fmt": [["lines", "gz"], ["json"]]}]
    ldr.process()
    assert len(ldr.out_cache) == 1


def test_file_type_overrides_the_configured_type():
    ldr = make_loader(BASE / "missing.jsonl.gz", "lines.gz/json")
    ldr.prepare(0, 1, path=str(BASE / "zip_json/records.zip"), path_type="zip/json")
    ldr.process()
    assert list(ldr.out_cache) == ["record"]


def test_file_override_guesses_without_a_single_configured_type():
    cfg = {"name": "t", "all_configs": StubConfigs(BASE), "datacache": {},
           "input_files": {"records": [{"path": "a.jsonl"}, {"path": "b.jsonl"}]}}
    ldr = Loader(cfg)
    ldr.prepare(0, 1, path=str(BASE / "lines/records.jsonl"))
    assert [f["path"] for f in ldr.my_files] == [str(BASE / "lines/records.jsonl")]
    ldr.process()
    assert len(ldr.out_cache) == 1


def test_file_override_for_a_legacy_loader_replaces_in_path():
    class Legacy(Loader):
        def __init__(self, config):
            self.config = config
            self.in_path = config["dumpFilePath"]

        def load(self):
            return self.in_path

    ldr = Legacy({"name": "old", "dumpFilePath": "/configured.gz", "all_configs": StubConfigs(BASE)})
    ldr.prepare(0, 1, path="/elsewhere.gz")
    assert ldr.uses_dsl is False and ldr.load() == "/elsewhere.gz"
    with pytest.raises(ValueError, match="reads its file its own way"):
        ldr.prepare(0, 1, path="/elsewhere.gz", path_type="lines.gz/json")
    with pytest.raises(ValueError, match="give --file-type"):
        ldr.prepare(0, 1, load_type="lmdb", path="/elsewhere.lmdb")


def test_file_override_with_a_type_puts_a_plain_dump_loader_on_the_dsl():
    # base Loader, dumpFilePath and no type: load() would read in_path; a
    # type sends it through the DSL instead
    cfg = {"name": "plain", "dumpFilePath": "/configured.jsonl.gz", "datacache": {},
           "all_configs": StubConfigs(BASE)}
    ldr = Loader(cfg)
    ldr.prepare(0, 1, path=str(BASE / "lines/records.jsonl"), path_type="lines/json")
    assert ldr.uses_dsl is True
    ldr.process()
    assert len(ldr.out_cache) == 1


def write_tab_export(fn, rows, gz=True):
    opener = gzip.open if gz else open
    with opener(fn, "wt") as fh:
        for line in rows:
            fh.write(line + "\n")


def test_file_override_for_an_export_goes_through_the_dsl(tmp_path):
    fn = tmp_path / "export_test.jsonl.gz"
    write_tab_export(fn, ['r1\t{"data": {"id": "1"}}', 'r2\t{"data": {"id": "2"}}'])
    ldr = make_loader(BASE / "lines/records.jsonl", "lines/json")
    ldr.prepare(0, 1, load_type="export", path=str(fn))
    # no export file configured, but its content says what it is
    assert ldr.my_files == [{"path": str(fn), "fmt": [["lines", "gz"], ["tabjson"]]}]
    ldr.process()
    assert ldr.out_cache == {"r1": {"id": "1"}, "r2": {"id": "2"}}


def test_file_override_with_unknown_content_and_no_export_configured_uses_load_export2(tmp_path):
    fn = tmp_path / "export_test.bin"
    fn.write_bytes(b"\x00\x01 not anything")
    cache = DeferringCache()
    ldr = make_loader(BASE / "lines/records.jsonl", "lines/json", cache=cache)
    ldr.prepare(0, 1, load_type="export", path=str(fn))
    assert ldr.my_files == [] and ldr.export_path == str(fn)
    # the next run without an override goes back to the default path
    ldr.prepare(0, 1, load_type="export")
    assert ldr.export_path is None


def test_file_override_content_beats_the_configured_type(tmp_path):
    # aat: its configured export is a zip of bz2 json; the file given is a
    # tab-prefixed export, which must not be opened as a zip
    fn = tmp_path / "export_aat.jsonl.gz"
    write_tab_export(fn, ['300025962\t{"id": "http://vocab.getty.edu/aat/300025962"}'])
    cfg = {"name": "aat", "all_configs": StubConfigs(BASE), "datacache": {},
           "input_files": {"export": [{"path": "aat/aat.zip", "type": "zip.bz2/json"}]}}
    ldr = Loader(cfg)
    ldr.prepare(0, 1, load_type="export", path=str(fn))
    assert ldr.my_files[0]["fmt"] == [["lines", "gz"], ["tabjson"]]
    ldr.process()
    assert ldr.out_cache == {"300025962": {"id": "http://vocab.getty.edu/aat/300025962"}}


def test_file_override_falls_back_to_the_configured_type_when_content_is_unknown(tmp_path):
    fn = tmp_path / "odd.dat"
    fn.write_bytes(b"\x00\x01 not anything")
    ldr = make_loader(BASE / "missing.jsonl.gz", "lines.gz/json")
    ldr.prepare(0, 1, path=str(fn))
    assert ldr.my_files[0]["fmt"] == [["lines", "gz"], ["json"]]


# --- tabjson -----------------------------------------------------------------


def test_tabjson_takes_the_identifier_from_the_prefix(tmp_path):
    fn = tmp_path / "ids.jsonl"
    write_tab_export(fn, ['a1\t{"id": "http://x.org/other"}',
                          'a2\t{"data": {"id": "http://x.org/2"}}',
                          'a3\t{"data": {"id": "3"}, "extra": 1}'], gz=False)
    ldr, _ = load(fn, "lines/tabjson")
    # the prefix wins over the record's id; a bare {"data": ...} is unwrapped
    assert ldr.out_cache == {"a1": {"id": "http://x.org/other"}, "a2": {"id": "http://x.org/2"},
                             "a3": {"data": {"id": "3"}, "extra": 1}}


def test_tabjson_is_sliced_like_any_format(tmp_path):
    fn = tmp_path / "ids.jsonl.gz"
    write_tab_export(fn, [f'r{i}\t{{"id": "{i}"}}' for i in range(5)])
    got = []
    for n in range(2):
        ldr, _ = load(fn, "lines.gz/tabjson", my_slice=n, max_slice=2)
        got.append(sorted(ldr.out_cache))
    # the same split as every format: together exactly once
    assert sorted(got[0] + got[1]) == [f"r{i}" for i in range(5)]
    assert not set(got[0]) & set(got[1]) and got[0] and got[1]


def test_tabjson_post_processes_with_the_identifier(tmp_path):
    class Upper(Loader):
        def post_process_json(self, data, identifier):
            return {**data, "seen_as": identifier}

    fn = tmp_path / "ids.jsonl"
    write_tab_export(fn, ['k\t{"id": "1"}'], gz=False)
    ldr, _ = load(fn, "lines/tabjson", cls=Upper)
    assert ldr.out_cache == {"k": {"id": "1", "seen_as": "k"}}


def test_tabjson_line_without_a_prefix_fails_the_file(tmp_path):
    fn = tmp_path / "ids.jsonl"
    write_tab_export(fn, ['{"id": "1"}'], gz=False)
    ldr = make_loader(fn, "lines/tabjson")
    ldr.prepare(0, 1)
    with pytest.raises(RuntimeError, match="1 file\\(s\\) failed"):
        ldr.process()


# --- the input_files "identifier" rule ---------------------------------------

NS = "http://example.org/data/"


def identifier_zip(tmp_path, members):
    import zipfile
    path = tmp_path / "records.zip"
    with zipfile.ZipFile(path, "w") as zh:
        for name, rec in members.items():
            zh.writestr(name, json.dumps(rec))
    return path


def load_with(tmp_path, path, typ, identifier, namespace=NS, cls=Loader, **entry):
    cfg = {"name": "ex", "namespace": namespace, "all_configs": StubConfigs(BASE, tmp_path),
           "datacache": {}, "input_files": {"records": [
               {"path": str(path), "type": typ, "identifier": identifier, **entry}]}}
    ldr = cls(cfg)
    ldr.prepare(0, 1)
    ldr.process()
    return ldr


MEMBERS = {
    "objects/a.json": {"id": NS + "class/1.2.3.json"},
    "objects/b.json": {"id": NS + "class/4.5"},
    "objects/c.json.gz": {"@id": NS + "other/x.jsonld"},
}


def test_identifier_from_the_record_namespace_and_extension(tmp_path):
    z = identifier_zip(tmp_path, MEMBERS)
    ldr = load_with(tmp_path, z, "zip/json",
                    {"from": "record", "fields": ["id", "@id"], "form": ["namespace", "extension"]})
    assert sorted(ldr.out_cache) == ["class/1.2.3", "class/4.5", "other/x"]


def test_identifier_record_short_form_is_last_segment_without_extension(tmp_path):
    z = identifier_zip(tmp_path, {"m1.json": {"id": NS + "class/1.2.3.json"},
                                  "m2.json": {"id": NS + "class/4.5"}})
    ldr = load_with(tmp_path, z, "zip/json", "record")
    assert sorted(ldr.out_cache) == ["1.2.3", "4.5"]          # today's rule would give "1" and "4"


def test_identifier_from_the_member_name(tmp_path):
    z = identifier_zip(tmp_path, {"class/1.2.3.json": {"id": "ignored"},
                                  "class/4.5.json.gz": {"id": "ignored"}})
    ldr = load_with(tmp_path, z, "zip/json", {"from": "name", "form": ["extension"]})
    assert sorted(ldr.out_cache) == ["class/1.2.3", "class/4.5"]
    ldr = load_with(tmp_path, z, "zip/json", {"from": "name"})          # default form
    assert sorted(ldr.out_cache) == ["1.2.3", "4.5"]


def test_without_the_key_or_with_name_identifiers_are_unchanged(tmp_path):
    z = identifier_zip(tmp_path, {"class/1.2.3.json": {"id": NS + "x/9.json"}})
    for rule in (None, "name"):
        ldr = load_with(tmp_path, z, "zip/json", rule)
        assert list(ldr.out_cache) == ["1"]                          # cut at the first "."


def test_a_value_outside_the_namespace_is_skipped_and_counted(tmp_path, caplog):
    z = identifier_zip(tmp_path, {"a.json": {"id": NS + "class/1"},
                                  "b.json": {"id": "http://elsewhere.org/class/2"}})
    with caplog.at_level("WARNING", logger="lux_pipeline"):
        ldr = load_with(tmp_path, z, "zip/json", {"from": "record", "form": ["namespace"]})
    assert list(ldr.out_cache) == ["class/1"] and ldr.outside_namespace == 1
    assert "'http://elsewhere.org/class/2' is not under the namespace" in caplog.text
    assert "1 record(s) skipped" in caplog.text


def test_lines_and_raw_items_use_the_rule_too(tmp_path):
    lines = tmp_path / "recs.jsonl"
    lines.write_text(json.dumps({"id": NS + "a/1.json"}) + "\n")
    ldr = load_with(tmp_path, lines, "lines/json", {"from": "record", "form": ["namespace", "extension"]})
    assert list(ldr.out_cache) == ["a/1"]
    arr = tmp_path / "recs.json"
    arr.write_text(json.dumps([{"uuid": "u-1", "id": "x"}]))
    ldr = load_with(tmp_path, arr, "array/raw", {"from": "record", "fields": "uuid", "form": []})
    assert list(ldr.out_cache) == ["u-1"]


def test_a_missing_field_fails_the_file(tmp_path):
    z = identifier_zip(tmp_path, {"a.json": {"other": 1}})
    with pytest.raises(RuntimeError, match="1 file\\(s\\) failed"):
        load_with(tmp_path, z, "zip/json", {"from": "record", "fields": ["uuid"]})


class OwnExtractor(Loader):
    def extract_identifier(self, data):
        return "own-" + data["id"]


def test_a_class_that_extracts_its_own_identifier_still_wins(tmp_path):
    z = identifier_zip(tmp_path, {"a.json": {"id": "1"}})
    ldr = load_with(tmp_path, z, "zip/json", "record", cls=OwnExtractor)
    assert list(ldr.out_cache) == ["own-1"]


@pytest.mark.parametrize("rule,typ,namespace,message", [
    ("member", "zip/json", NS, "should be \"name\", \"record\" or an object"),
    ({"from": "file"}, "zip/json", NS, "'from' is one of name, record"),
    ({"from": "record", "form": ["first"]}, "zip/json", NS, "'form' steps are namespace, last, extension"),
    ({"from": "record", "fields": []}, "zip/json", NS, "'fields' should be field names"),
    ({"from": "name", "fields": ["id"]}, "zip/json", NS, "'fields' is for"),
    ({"from": "name", "form": ["namespace"]}, "zip/json", NS, "applies to record values"),
    ({"from": "name", "form": ["namespace"]}, "lines/tabjson", None, "the source has none"),
    ({"from": "record", "form": ["namespace"]}, "zip/json", None, "the source has none"),
    ({"from": "record", "fieldz": ["id"]}, "zip/json", NS, "unknown keys: fieldz"),
    ({"from": "name"}, "array/raw", NS, "raw items have no name"),
])
def test_a_bad_rule_is_refused_at_prepare(tmp_path, rule, typ, namespace, message):
    cfg = {"name": "ex", "namespace": namespace, "all_configs": StubConfigs(BASE, tmp_path),
           "datacache": {}, "input_files": {"records": [
               {"path": str(tmp_path / "x"), "type": typ, "identifier": rule}]}}
    with pytest.raises(ValueError, match=__import__("re").escape(message)):
        Loader(cfg).prepare(0, 1)


def tab_lines(tmp_path, lines):
    fn = tmp_path / "recs.tsv"
    fn.write_text("".join(line + "\n" for line in lines))
    return fn


def test_tabjson_prefix_namespace_is_stripped(tmp_path):
    fn = tab_lines(tmp_path, [NS + 'class/1\t{"id": "a"}',
                              NS + 'class/1.2.json\t{"data": {"id": "b"}}'])
    ldr = load_with(tmp_path, fn, "lines/tabjson", {"from": "name", "form": ["namespace"]})
    # only the namespace goes: the rest of the prefix is kept as written
    assert ldr.out_cache == {"class/1": {"id": "a"}, "class/1.2.json": {"id": "b"}}


def test_tabjson_prefix_outside_the_namespace_is_skipped_and_counted(tmp_path, caplog):
    fn = tab_lines(tmp_path, [NS + 'class/1\t{"id": "a"}',
                              'http://elsewhere.org/class/2\tnot even JSON'])
    with caplog.at_level("WARNING", logger="lux_pipeline"):
        ldr = load_with(tmp_path, fn, "lines/tabjson", {"from": "name", "form": ["namespace"]})
    # skipped before its JSON is read, so the bad line does not fail the file
    assert list(ldr.out_cache) == ["class/1"] and ldr.outside_namespace == 1
    assert not ldr.failed_files
    assert "'http://elsewhere.org/class/2' is not under the namespace" in caplog.text


def test_tabjson_prefix_with_the_other_name_forms(tmp_path):
    fn = tab_lines(tmp_path, [NS + 'class/1.2.json\t{"id": "a"}'])
    ldr = load_with(tmp_path, fn, "lines/tabjson",
                    {"from": "name", "form": ["namespace", "extension"]})
    assert list(ldr.out_cache) == ["class/1.2"]
    ldr = load_with(tmp_path, fn, "lines/tabjson", {"from": "name"})    # default form
    assert list(ldr.out_cache) == ["1.2"]


def test_tabjson_without_a_rule_or_with_name_keeps_the_prefix(tmp_path):
    fn = tab_lines(tmp_path, [NS + 'class/1.2.json\t{"id": "a"}'])
    for rule in (None, "name"):
        ldr = load_with(tmp_path, fn, "lines/tabjson", rule)
        assert list(ldr.out_cache) == [NS + "class/1.2.json"]


def test_tabjson_identifier_from_the_record_ignores_the_prefix(tmp_path, caplog):
    fn = tab_lines(tmp_path, ['k1\t{"data": {"id": "' + NS + 'class/7.json"}}',
                              'k2\t{"id": "http://elsewhere.org/8"}'])
    with caplog.at_level("WARNING", logger="lux_pipeline"):
        ldr = load_with(tmp_path, fn, "lines/tabjson",
                        {"from": "record", "form": ["namespace", "extension"]})
    assert list(ldr.out_cache) == ["class/7"] and ldr.outside_namespace == 1


def test_tabjson_prefix_that_is_only_the_namespace_fails_the_file(tmp_path):
    fn = tab_lines(tmp_path, [NS + '\t{"id": "a"}'])
    with pytest.raises(RuntimeError, match="1 file\\(s\\) failed"):
        load_with(tmp_path, fn, "lines/tabjson", {"from": "name", "form": ["namespace"]})


def test_tabjson_rule_with_file_slicing(tmp_path):
    import gzip
    d = tmp_path / "exp"
    d.mkdir()
    for f in range(3):
        with gzip.open(d / f"export_ex_{f}.jsonl.gz", "wt") as fh:
            for r in range(2):
                fh.write(f'{NS}c/{f}-{r}\t{{"id": "x"}}\n')
    got = []
    for n in range(2):
        cfg = {"name": "ex", "namespace": NS, "all_configs": StubConfigs(BASE, tmp_path),
               "datacache": {}, "input_files": {"records": [
                   {"path": str(d), "type": "dir/lines.gz/tabjson", "slice": "files",
                    "identifier": {"from": "name", "form": ["namespace"]}}]}}
        ldr = Loader(cfg)
        ldr.prepare(n, 2)
        ldr.process()
        got += list(ldr.out_cache)
    assert sorted(got) == [f"c/{f}-{r}" for f in range(3) for r in range(2)]


def test_lux_load_file_keeps_the_configured_rule(tmp_path):
    z = identifier_zip(tmp_path, {"m.json": {"id": NS + "class/7.json"}})
    cfg = {"name": "ex", "namespace": NS, "all_configs": StubConfigs(BASE, tmp_path),
           "datacache": {}, "input_files": {"records": [
               {"path": "configured.zip", "type": "zip/json",
                "identifier": {"from": "record", "form": ["namespace", "extension"]}}]}}
    ldr = Loader(cfg)
    ldr.prepare(0, 1, path=str(z), path_type="zip/json")
    ldr.process()
    assert list(ldr.out_cache) == ["class/7"]


# --- archives as people make them: OS metadata, BOMs, a broken member -----------


def test_macos_metadata_in_a_zip_is_not_loaded(tmp_path):
    import zipfile
    z = tmp_path / "mac.zip"
    apple_double = b"\x00\x05\x16\x07\x00\x02\x00\x00Mac OS X        "
    with zipfile.ZipFile(z, "w") as zh:
        zh.writestr("objects/a.json", json.dumps({"id": "a"}))
        zh.writestr("__MACOSX/objects/._a.json", apple_double)
        zh.writestr("objects/._b.json", apple_double)
        zh.writestr("objects/.DS_Store", b"\x00\x00\x00\x01Bud1")
    ldr, rec = load(z, "zip/json")
    assert list(ldr.out_cache) == ["a"] and rec.totals[-1] == 1


def test_macos_metadata_in_a_directory_is_not_loaded(tmp_path):
    d = tmp_path / "recs"
    (d / "__MACOSX").mkdir(parents=True)
    (d / "a.json").write_text(json.dumps({"id": "a"}))
    (d / "._a.json").write_bytes(b"\x00\x05\x16\x07")
    (d / "__MACOSX" / "._a.json").write_bytes(b"\x00\x05\x16\x07")
    for typ in ("dir/json", "dirs/json"):
        ldr, _ = load(d, typ)
        assert list(ldr.out_cache) == ["a"], typ


def test_a_byte_order_mark_is_not_a_reason_to_fail(tmp_path):
    import zipfile
    z = tmp_path / "bom.zip"
    with zipfile.ZipFile(z, "w") as zh:
        zh.writestr("a.json", b"\xef\xbb\xbf" + json.dumps({"id": "a"}).encode())
    ldr, _ = load(z, "zip/json")
    assert ldr.out_cache == {"a": {"id": "a"}}


def test_a_member_that_is_not_json_is_named(tmp_path, caplog):
    import zipfile
    z = tmp_path / "broken.zip"
    with zipfile.ZipFile(z, "w") as zh:
        zh.writestr("objects/a.json", json.dumps({"id": "a"}))
        zh.writestr("objects/b.json", b"<html>not found</html>")
    with caplog.at_level("ERROR", logger="lux_pipeline"):
        with pytest.raises(RuntimeError, match="1 file\\(s\\) failed"):
            load(z, "zip/json")
    assert ("test: objects/b.json (22 bytes) is not JSON: Expected object or value; "
            "it starts b'<html>not found</html>'") in caplog.text


def test_the_json_step_reads_only_names_that_could_be_json(tmp_path, caplog):
    import zipfile
    z = tmp_path / "mixed.zip"
    with zipfile.ZipFile(z, "w") as zh:
        zh.writestr("objects/a.json", json.dumps({"id": "a"}))
        zh.writestr("objects/b.JSONL", json.dumps({"id": "b"}))
        zh.writestr("objects/c.jsonld.gz", json.dumps({"id": "c"}))     # name only: stored plain
        zh.writestr("objects/1.2.3", json.dumps({"id": "d"}))           # no extension: read
        zh.writestr("objects/index.csv", "id\na\n")
        zh.writestr("README.txt", "Peabody export")
        zh.writestr("notes.txt", "more")
    with caplog.at_level("WARNING", logger="lux_pipeline"):
        ldr, _ = load(z, "zip/json")
    assert sorted(ldr.out_cache) == ["1", "a", "b", "c"]
    assert ldr.not_json_names == {".csv": 1, ".txt": 2}
    assert "skipped 3 file(s) whose names are not JSON (1 .csv, 2 .txt)" in caplog.text


def test_a_file_the_entry_names_is_read_whatever_its_name(tmp_path):
    f = tmp_path / "dump.data"
    f.write_text(json.dumps({"id": "x"}))
    ldr, _ = load(f, "json")
    assert ldr.out_cache == {"dump": {"id": "x"}}      # keyed by its name, as any file is


class OnlyJson(Loader):
    json_extensions = (".json",)


def test_a_loader_may_narrow_the_extensions(tmp_path):
    d = tmp_path / "recs"
    d.mkdir()
    (d / "a.json").write_text(json.dumps({"id": "a"}))
    (d / "b.jsonld").write_text(json.dumps({"id": "b"}))
    ldr, _ = load(d, "dir/json", cls=OnlyJson)
    assert list(ldr.out_cache) == ["a"] and ldr.not_json_names == {".jsonld": 1}


def test_a_directory_of_records_skips_the_manifest(tmp_path, caplog):
    d = tmp_path / "recs"
    (d / "sub").mkdir(parents=True)
    (d / "a.json").write_text(json.dumps({"id": "a"}))
    (d / "manifest.csv").write_text("id\na\nb\n")
    (d / "sub" / "b.json").write_text(json.dumps({"id": "b"}))
    (d / "sub" / "checksums.md5").write_text("...")
    ldr, _ = load(d, "dir/json")
    assert list(ldr.out_cache) == ["a"] and ldr.not_json_names == {".csv": 1}
    with caplog.at_level("WARNING", logger="lux_pipeline"):
        ldr, _ = load(d, "dirs/json")
    assert sorted(ldr.out_cache) == ["a", "b"]
    assert ldr.not_json_names == {".csv": 1, ".md5": 1}
    assert "skipped 2 file(s) whose names are not JSON (1 .csv, 1 .md5)" in caplog.text
