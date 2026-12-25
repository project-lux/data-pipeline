"""`ExportManager` and `lux export`: which phase function each selection
calls and with what (its own slice, the targets, the directories, the
compression and chunk options), the ``--used`` export sharing sources out
between workers, the options that do not go together, what an earlier run
left, and the command end to end on the null engine, with the phase
functions as recorders. `export_used` and `export_cache_slice` themselves
against in-memory caches: the file names, one line per record, in the
forms ``lux load`` reads. The LMDB stores end to end."""

import gzip
import json
import os
import sys
from argparse import Namespace
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.cli.export import CommandHandler
from lux_pipeline.process.phases import export as phase
from lux_pipeline.process.tasks import _task_manager, export_task
from lux_pipeline.process.tasks._task_manager import WorkerFailed
from lux_pipeline.process.tasks.export_task import ExportManager, RUN_LABEL
from lux_pipeline.progress import StatusWriter, null_progress
from lux_pipeline.storage.cache.abstract import AbstractCache

PHASES = ("export_slice", "export_triples_slice", "export_used",
          "export_cache_slice")

MERGED = ("results", "merged", "recordcache")


# --- stubs -------------------------------------------------------------------


class StubConfigs:
    """Two internal sources, five external, the merged and marklogic
    results, and the directories. Every source has a datacache and a
    recordcache, the results a recordcache: stand-ins the recording phase
    functions never touch."""

    max_workers = 4

    def __init__(self, tmp_path, nt_dir=True):
        self.data_dir = str(tmp_path / "data")
        self.log_dir = str(tmp_path / "logs")
        self.exports_dir = str(tmp_path / "exports")
        if nt_dir:
            self.nt_dir = str(tmp_path / "nt")
        Path(self.log_dir).mkdir(parents=True, exist_ok=True)

        def source(n):
            return {"name": n, "datacache": object(), "recordcache": object()}
        self.internal = {n: source(n) for n in ("ypm", "ycba")}
        self.external = {n: source(n) for n in ("aat", "ulan", "lcsh", "tgn", "wikidata")}
        self.results = {"merged": {"name": "merged", "recordcache": object()},
                        "marklogic": {"name": "marklogic", "recordcache": object()}}


@pytest.fixture
def harness(tmp_path, monkeypatch):
    """A configuration, the phase functions replaced by recorders, and
    `runtime.get_configs` pointed at the configuration so the null engine's
    worker finds it."""
    monkeypatch.delenv("LUX_EXPORT_CHUNK", raising=False)
    monkeypatch.delenv("LUX_EXPORT_GZIP", raising=False)

    class Harness:
        def __init__(self):
            self.cfgs = None
            self.calls = []
            self.fail = False

        def configure(self, **kw):
            self.cfgs = StubConfigs(tmp_path, **kw)
            monkeypatch.setattr(_task_manager.runtime, "get_configs", lambda: self.cfgs)
            return self.cfgs

        def patch(self):
            def recorder(fname):
                def fn(cfgs, *args, **kw):
                    self.calls.append((fname, cfgs, args, kw))
                    if self.fail:
                        raise RuntimeError(f"{fname} raised")
                    return {"fn": fname, "args": args}
                return fn
            for fname in PHASES:
                monkeypatch.setattr(export_task, fname, recorder(fname))

        def manager(self, sources=("merged",), workers=4, **options):
            if self.cfgs is None:
                self.configure()
            self.patch()
            m = ExportManager(self.cfgs, workers, Namespace(**options))
            for s in sources:
                m.prepare_single(s)
            return m

        def run_all(self, m):
            m.check()
            for n in range(m.max_workers):
                m._distributed(n, self.cfgs, null_progress)

    return Harness()


GZ = dict(gz=True, gzip_level=5)


# --- dispatch ----------------------------------------------------------------


def test_the_default_is_the_merged_records_as_they_are(harness):
    h = harness
    m = h.manager(workers=1)
    assert (m.mapper, m.caches, m.format, m.used) == (None, ["recordcache"], "jsonl", False)
    result = m.run_single()
    fname, cfgs, args, kw = h.calls[0]
    assert fname == "export_cache_slice" and cfgs is h.cfgs
    assert args == ([MERGED], -1, -1)
    assert kw == dict(fmt="jsonl", out_dir=None, progress=null_progress, **GZ)
    assert result == {"fn": "export_cache_slice", "args": ([MERGED], -1, -1)}


def test_every_worker_gets_its_own_slice(harness):
    h = harness
    m = h.manager(workers=4, format="tabjson")
    h.run_all(m)
    assert [c[2] for c in h.calls] == [([MERGED], n, 4) for n in range(4)]
    assert {c[3]["fmt"] for c in h.calls} == {"tabjson"}


def test_marklogic_calls_export_slice(harness):
    h = harness
    m = h.manager(workers=1, export_type="marklogic")
    m.run_single()
    fname, _, args, kw = h.calls[0]
    assert (fname, args) == ("export_slice", (0, 1))
    assert kw == dict(chunk_size=1000, out_dir=None, progress=null_progress, **GZ)


def test_the_file_options_reach_the_phase(harness):
    h = harness
    m = h.manager(workers=1, export_type="marklogic", no_gz=True, chunk=50, gzip_level=3,
                  out_dir="/x")
    m.run_single()
    kw = h.calls[0][3]
    assert (kw["gz"], kw["chunk_size"], kw["gzip_level"], kw["out_dir"]) == (False, 50, 3, "/x")


def test_the_environment_supplies_chunk_and_gzip_level(harness, monkeypatch):
    h = harness
    monkeypatch.setenv("LUX_EXPORT_CHUNK", "250")
    monkeypatch.setenv("LUX_EXPORT_GZIP", "4")
    m = h.manager(workers=1, export_type="marklogic")
    m.run_single()
    assert (h.calls[0][3]["chunk_size"], h.calls[0][3]["gzip_level"]) == (250, 4)


def test_nt_goes_to_the_nt_dir(harness):
    h = harness
    m = h.manager(workers=2, export_type="nt")
    h.run_all(m)
    assert [(c[0], c[2]) for c in h.calls] == [("export_triples_slice", (0, 2)),
                                                ("export_triples_slice", (1, 2))]
    assert h.calls[0][3] == dict(mappers=["nt"], targets=[MERGED], out_dir=h.cfgs.nt_dir,
                                 progress=null_progress, **GZ)


def test_nt_with_one_worker_is_unsliced(harness):
    h = harness
    m = h.manager(workers=1, export_type="nt")
    m.run_single()
    assert h.calls[0][2] == (-1, -1)


def test_nt_falls_back_to_the_phase_default_without_an_nt_dir(harness):
    h = harness
    h.configure(nt_dir=False)
    m = h.manager(workers=1, export_type="nt")
    m.run_single()
    assert h.calls[0][3]["out_dir"] is None


def test_out_dir_overrides_the_nt_dir(harness):
    h = harness
    m = h.manager(workers=1, export_type="nt", out_dir="/x")
    m.run_single()
    assert h.calls[0][3]["out_dir"] == "/x"


def test_nt_of_sources_record_caches(harness):
    h = harness
    m = h.manager(sources=["aat", "ycba"], workers=1, export_type="nt")
    h.run_all(m)
    assert h.calls[0][3]["targets"] == [
        ("external", "aat", "recordcache"), ("internal", "ycba", "recordcache")]


def test_refs_goes_to_the_nt_dir_one_slice_a_worker(harness):
    h = harness
    m = h.manager(workers=2, export_type="refs")
    h.run_all(m)
    assert [(c[0], c[2]) for c in h.calls] == [("export_triples_slice", (0, 2)),
                                                ("export_triples_slice", (1, 2))]
    assert h.calls[0][3] == dict(mappers=["refs"], targets=[MERGED], out_dir=h.cfgs.nt_dir,
                                 progress=null_progress, **GZ)


def test_refs_and_nt_in_one_reading(harness):
    h = harness
    m = h.manager(workers=2, export_type="refs,nt")
    h.run_all(m)
    assert [(c[0], c[2]) for c in h.calls] == [("export_triples_slice", (0, 2)),
                                                ("export_triples_slice", (1, 2))]
    assert h.calls[0][3]["mappers"] == ["refs", "nt"]
    # both names' files from an earlier run are removed first
    assert m.outputs() == [(h.cfgs.nt_dir, f"export_merged_recordcache_{t}", "nt")
                           for t in ("refs", "nt")]


def test_refs_with_one_worker_is_unsliced_and_takes_out_dir(harness):
    h = harness
    m = h.manager(workers=1, export_type="refs", out_dir="/x", no_gz=True)
    m.run_single()
    fname, _, args, kw = h.calls[0]
    assert (fname, args, kw["out_dir"], kw["gz"]) == ("export_triples_slice", (-1, -1), "/x", False)


def test_refs_falls_back_to_the_phase_default_without_an_nt_dir(harness):
    h = harness
    h.configure(nt_dir=False)
    m = h.manager(workers=1, export_type="refs")
    m.run_single()
    assert h.calls[0][3]["out_dir"] is None


def test_used_shares_sources_out_and_caps_the_workers(harness):
    h = harness
    m = h.manager(sources=["aat", "ulan", "lcsh", "tgn", "wikidata"], workers=2,
                  cache="datacache", used=True, format="tabjson")
    assert m.hide_idle_workers
    h.run_all(m)
    assert [c[2][0] for c in h.calls] == ["aat", "lcsh", "wikidata", "ulan", "tgn"]
    assert h.calls[0][3] == dict(group="external", fmt="tabjson", out_dir=None,
                                 chunk_size=1000, progress=null_progress, **GZ)

    h.calls.clear()
    m = h.manager(sources=["aat", "ycba"], workers=8, cache="datacache", used=True)
    h.run_all(m)
    assert m.max_workers == 2
    assert [(c[2][0], c[3]["group"]) for c in h.calls] == [("aat", "external"),
                                                          ("ycba", "internal")]


def test_an_idle_used_worker_returns_nothing(harness):
    h = harness
    m = h.manager(sources=["aat"], workers=4, cache="datacache", used=True)
    assert m._distributed(3, h.cfgs, null_progress) == []
    assert h.calls == []


def test_process_on_the_null_engine(harness):
    h = harness
    m = h.manager(workers=4, my_worker=2, export_type="marklogic")
    results = m.process("null")
    assert results == [{"fn": "export_slice", "args": (2, 4)}]


def test_a_worker_failure_is_raised(harness):
    h = harness
    m = h.manager(workers=1)
    h.fail = True
    with pytest.raises(WorkerFailed):
        m.process("null")


# --- what does not go together -----------------------------------------------


@pytest.mark.parametrize("options, match", [
    (dict(export_type="qlever"), "Unknown export type: qlever"),
    (dict(format="zip"), "Unknown format: zip"),
    (dict(lmdb_keys="text"), "apply to --format lmdb"),
    (dict(merge_only=True), "apply to --format lmdb"),
    (dict(format="lmdb", lmdb_keys="int"), "Unknown key form"),
    (dict(format="lmdb", no_gz=True), "apply to files"),
    (dict(format="lmdb", gzip_level=1), "apply to files"),
    (dict(used=True), "takes --cache datacache and no other"),
    (dict(used=True, cache="datacache,recordcache"), "takes --cache datacache and no other"),
    (dict(export_type="nt", cache="datacache"), "a datacache holds the source's own records"),
    (dict(export_type="marklogic", format="tabjson"), "--type marklogic writes JSONL"),
    (dict(export_type="marklogic", format="lmdb"), "--type marklogic writes JSONL"),
    (dict(export_type="marklogic", cache="recordcache,other"), "maps the merged records"),
    (dict(export_type="nt", format="tabjson"), "--format tabjson does not apply"),
    (dict(export_type="nt", format="lmdb"), "--format lmdb does not apply"),
    (dict(export_type="refs", format="tabjson"), "--type refs writes N-Triples"),
    (dict(export_type="refs", cache="datacache"), "a datacache holds the source's own records"),
    (dict(export_type="refs", cache="recordcache,other"), "--type refs maps the merged records"),
])
def test_options_that_do_not_go_together(harness, options, match):
    with pytest.raises(ValueError, match=match):
        harness.manager(workers=1, **options)


@pytest.mark.parametrize("export_type, source, match", [
    ("marklogic", "ycba", "maps the merged records, not ycba"),
    ("nt", "marklogic", "the MarkLogic mapper.s configuration"),
    ("refs", "ycba", "--type refs maps the merged records, not ycba"),
    ("refs", "aat", "--type refs maps the merged records, not aat"),
    ("refs,nt", "aat", "--type refs,nt maps the merged records, not aat"),
])
def test_sources_a_mapper_cannot_take(harness, export_type, source, match):
    m = harness.manager(sources=[], export_type=export_type)
    with pytest.raises(ValueError, match=match):
        m.prepare_single(source)


def test_nothing_selected_is_refused_before_any_worker(harness):
    h = harness
    m = h.manager(sources=[], workers=1)
    with pytest.raises(ValueError, match="No source selected"):
        m.process("null")
    assert h.calls == []


def test_every_cache_named_must_exist(harness):
    h = harness
    h.configure()
    del h.cfgs.external["aat"]["datacache"]
    del h.cfgs.internal["ycba"]["recordcache"]
    m = h.manager(sources=["ycba", "aat"], workers=2, cache="datacache,recordcache")
    with pytest.raises(ValueError, match="ycba has no recordcache; aat has no datacache$"):
        m.check()


def test_used_needs_the_recordcache_too(harness):
    h = harness
    h.configure()
    del h.cfgs.external["aat"]["recordcache"]
    m = h.manager(sources=["aat"], workers=1, cache="datacache", used=True)
    with pytest.raises(ValueError, match="aat has no recordcache"):
        m.check()


def test_a_source_is_added_once(harness):
    m = harness.manager(sources=["aat", "aat"])
    assert m.sources == [("external", "aat")]


# --- export_used -------------------------------------------------------------


class MemCache(AbstractCache):
    def __init__(self, rows, multi=True):
        self.rows = rows
        if not multi:
            # no get_multi of its own: AbstractCache's, a get per key
            self.get_multi = lambda keys, raw=False: AbstractCache.get_multi(self, keys, raw=raw)
        self.queries = 0

    def get(self, k, _key_type=None, raw=False):
        return self[k]

    def iter_keys(self):
        return iter(self.rows)

    def get_multi(self, keys, raw=False):
        self.queries += 1
        return {k: {"identifier": k, "data": json.dumps(self.rows[k]) if raw else self.rows[k]}
                for k in keys if k in self.rows}

    def __getitem__(self, k):
        return {"identifier": k, "data": self.rows[k]} if k in self.rows else None

    def len_estimate(self):
        return len(self.rows)


class ExtConfigs:
    def __init__(self, tmp_path, keys, data, multi=True, group="external"):
        self.exports_dir = str(tmp_path / "exports")
        setattr(self, group, {"aat": {"name": "aat",
                                      "recordcache": MemCache(dict.fromkeys(keys, {})),
                                      "datacache": MemCache(data, multi)}})

    def split_qua(self, recid):
        return recid.split("##qua")


@pytest.fixture
def no_pool(monkeypatch):
    class Pool:
        @classmethod
        def get_instance(cls):
            return cls()

        def put_all(self, name):
            pass
    monkeypatch.setattr(phase, "PoolManager", Pool)


def read_lines(fn):
    with gzip.open(fn, "rt") as fh:
        return [line.rstrip("\n").split("\t", 1) for line in fh]


@pytest.mark.parametrize("multi", [True, False])
def test_export_used_writes_one_line_per_identifier(tmp_path, no_pool, caplog, multi):
    keys = ["300001##quaType", "300001##quaMaterial", "300002##quaType", "300003##quaType"]
    data = {"300001": {"id": "aat:300001"}, "300002": {"id": "aat:300002"}}
    cfgs = ExtConfigs(tmp_path, keys, data, multi)
    seen = []
    with caplog.at_level("WARNING", logger="lux_pipeline"):
        result = phase.export_used(cfgs, "aat", chunk_size=2,
                                   progress=lambda **kw: seen.append(kw))
    fn = os.path.join(cfgs.exports_dir, "export_aat_datacache_used.tabjson.gz")
    assert result == {"source": "aat", "written": 2, "missing": 1, "path": fn}
    lines = read_lines(fn)
    assert [ident for ident, _ in lines] == ["300001", "300002"]
    assert [json.loads(js) for _, js in lines] == [{"data": data["300001"]},
                                                   {"data": data["300002"]}]
    assert "1 identifiers in the recordcache have no datacache record" in caplog.text
    assert seen[0] == {"description": "aat", "total": 4}
    assert sum(kw.get("advance", 0) for kw in seen) == 4
    if multi:
        assert cfgs.external["aat"]["datacache"].queries == 2


def test_export_used_as_jsonl_plain_from_an_internal_source(tmp_path, no_pool):
    cfgs = ExtConfigs(tmp_path, ["1##quaType"], {"1": {"id": "x:1"}}, group="internal")
    result = phase.export_used(cfgs, "aat", group="internal", fmt="jsonl", gz=False)
    assert result["path"] == os.path.join(cfgs.exports_dir, "export_aat_datacache_used.jsonl")
    with open(result["path"]) as fh:
        assert [json.loads(line) for line in fh] == [{"id": "x:1"}]


def test_export_used_lines_load_as_tabjson(tmp_path, no_pool):
    """The loader's tabjson format reads the line back to the record."""
    from lux_pipeline.process.base.loader import Loader
    cfgs = ExtConfigs(tmp_path, ["300001##quaType"], {"300001": {"id": "aat:300001"}})
    fn = phase.export_used(cfgs, "aat")["path"]
    ldr = Loader.__new__(Loader)
    ldr.name = "aat"
    ldr.file_opener = lambda path, comp: gzip.open(path, "rb")
    ldr._post_process_json = lambda data, ident: data
    assert ldr.make_tabjson(fn, "gz", "test") == {"identifier": "300001",
                                                  "data": {"id": "aat:300001"}}


def test_export_used_leaves_no_file_when_empty(tmp_path, no_pool):
    cfgs = ExtConfigs(tmp_path, [], {})
    result = phase.export_used(cfgs, "aat", out_dir=str(tmp_path / "o"))
    assert result == {"source": "aat", "written": 0, "missing": 0, "path": None}
    assert os.listdir(tmp_path / "o") == []


# --- the command -------------------------------------------------------------


def run_command(cfgs, rest, tmp_path, source=None, workers=1, my_worker=-1):
    args = Namespace(command="export", source=source, max_workers=workers,
                     engine="null", no_ui=True, prefix=str(tmp_path / "export"),
                     log="INFO", max_records=-1, my_worker=my_worker)
    return CommandHandler(cfgs).process(args, list(rest))


def resolve(cfgs, source):
    return CommandHandler(cfgs).resolve_sources(Namespace(source=source))


def test_resolve_sources(tmp_path):
    cfgs = StubConfigs(tmp_path)
    assert resolve(cfgs, None) == ["merged"]
    assert resolve(cfgs, "all") == ["ypm", "ycba", "aat", "ulan", "lcsh", "tgn", "wikidata"]
    assert resolve(cfgs, "external") == ["aat", "ulan", "lcsh", "tgn", "wikidata"]
    assert resolve(cfgs, "wikidata,aat") == ["wikidata", "aat"]
    with pytest.raises(ValueError, match="Unknown source: nope"):
        resolve(cfgs, "nope")


def test_command_full_run(harness, tmp_path, capsys):
    h = harness
    h.configure()
    h.patch()
    m = run_command(h.cfgs, [], tmp_path, workers=1)
    assert isinstance(m, ExportManager)
    assert m.sources == [("results", "merged")]
    fname, _, args, kw = h.calls[0]
    assert (fname, args) == ("export_cache_slice", ([MERGED], -1, -1))
    assert (kw["fmt"], kw["gz"], kw["gzip_level"]) == ("jsonl", True, 5)
    assert isinstance(kw["progress"], StatusWriter)
    assert "status/log prefix:" in capsys.readouterr().out
    assert (tmp_path / "export" / "w0.status").exists()


def test_command_options(harness, tmp_path):
    h = harness
    h.configure()
    h.patch()
    m = run_command(h.cfgs, ["--type", "marklogic", "--no-gz", "--chunk", "10", "--gzip-level",
                             "2", "--out-dir", "/x"], tmp_path, workers=1)
    assert (m.mapper, m.gz, m.chunk_size, m.gzip_level, m.out_dir) == \
        ("marklogic", False, 10, 2, "/x")
    assert h.calls[0][0] == "export_slice"


def test_command_refs(harness, tmp_path):
    h = harness
    h.configure()
    h.patch()
    m = run_command(h.cfgs, ["--type", "refs"], tmp_path, workers=1)
    assert (m.mapper, m.sources) == ("refs", [("results", "merged")])
    fname, _, args, kw = h.calls[0]
    assert (fname, args, kw["out_dir"]) == ("export_triples_slice", (-1, -1), h.cfgs.nt_dir)


def test_command_refs_refuses_another_source(harness, tmp_path):
    h = harness
    h.configure()
    with pytest.raises(ValueError, match="maps the merged records, not ycba"):
        run_command(h.cfgs, ["--type", "refs"], tmp_path, source="ycba")
    assert h.calls == []


def test_command_used(harness, tmp_path):
    h = harness
    h.configure()
    h.patch()
    m = run_command(h.cfgs, ["--cache", "datacache", "--used", "--format", "tabjson"], tmp_path,
                    source="aat,tgn", workers=4)
    assert m.max_workers == 2
    assert [(c[0], c[2][0], c[3]["fmt"]) for c in h.calls] == [("export_used", "aat", "tabjson")]


def test_command_cache(harness, tmp_path):
    h = harness
    h.configure()
    h.patch()
    m = run_command(h.cfgs, ["--cache", "datacache"], tmp_path, source="ycba", workers=1)
    assert m.sources == [("internal", "ycba")]
    assert h.calls[0][0] == "export_cache_slice"
    assert h.calls[0][2] == ([("internal", "ycba", "datacache")], -1, -1)


def test_command_my_worker(harness, tmp_path):
    h = harness
    h.configure()
    h.patch()
    run_command(h.cfgs, ["--type", "nt"], tmp_path, workers=24, my_worker=3)
    run_command(h.cfgs, ["--cache", "datacache"], tmp_path, source="wikidata", workers=24,
                my_worker=5)
    assert [c[2][-2:] for c in h.calls] == [(3, 24), (5, 24)]


@pytest.mark.parametrize("rest", [["--type", "qlever"], ["--type", "merged"],
                                  ["--type", "sources"], ["--format", "zip"], ["--gz"]])
def test_command_rejects_the_old_options(harness, tmp_path, rest):
    h = harness
    h.configure()
    with pytest.raises(SystemExit):
        run_command(h.cfgs, rest, tmp_path)


def test_command_is_listed_by_help():
    from lux_pipeline.cli.help import list_commands
    assert ("export", "Export records: the merged records, or any caches, as JSONL, tabjson, "
                      "N-Triples or LMDB.") in list_commands()


# --- what an earlier run left ------------------------------------------------


EARLIER = ("export_merged_recordcache.jsonl.gz", "export_merged_recordcache_7.jsonl.gz",
           "export_merged_recordcache_30.jsonl", "export_merged_recordcache_3.tabjson.gz",
           "export_merged_recordcache_marklogic_0.jsonl.gz", "export_full_0.jsonl",
           "export_full_30.jsonl.gz", "export_aat_datacache_used.tabjson.gz", "notes.txt")


def earlier_export(out):
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    for fn in EARLIER:
        (out / fn).write_text("")
    return out


def left(out):
    return sorted(set(EARLIER) - {p.name for p in Path(out).iterdir()})


@pytest.mark.parametrize("options, gone", [
    # the same name in the same format, sliced or not, compressed or not:
    # never another format, a mapper's files or another stem's
    (dict(), ["export_merged_recordcache.jsonl.gz", "export_merged_recordcache_30.jsonl",
              "export_merged_recordcache_7.jsonl.gz"]),
    (dict(format="tabjson"), ["export_merged_recordcache_3.tabjson.gz"]),
    # the marklogic export also clears its files under their old name
    (dict(export_type="marklogic"), ["export_full_0.jsonl", "export_full_30.jsonl.gz",
                                     "export_merged_recordcache_marklogic_0.jsonl.gz"]),
])
def test_a_full_run_clears_the_files_of_its_names(harness, options, gone):
    h = harness
    cfgs = h.configure()
    out = earlier_export(cfgs.exports_dir)
    m = h.manager(workers=2, **options)
    m.process("null")
    assert left(out) == gone


def test_used_clears_its_own(harness):
    h = harness
    cfgs = h.configure()
    out = earlier_export(cfgs.exports_dir)
    m = h.manager(sources=["aat"], workers=1, cache="datacache", used=True, format="tabjson")
    assert m.clear_stale() == 1
    assert left(out) == ["export_aat_datacache_used.tabjson.gz"]


def test_nt_clears_in_the_nt_dir(harness):
    h = harness
    cfgs = h.configure()
    nt = Path(cfgs.nt_dir)
    nt.mkdir(parents=True)
    for fn in ("export_merged_recordcache_nt_0.nt.gz", "export_merged_recordcache_nt.nt",
               "lux_0.nt.gz"):
        (nt / fn).write_text("")
    exports = earlier_export(cfgs.exports_dir)
    assert h.manager(workers=2, export_type="nt").clear_stale() == 2
    assert [p.name for p in nt.iterdir()] == ["lux_0.nt.gz"]
    assert left(exports) == []


def test_refs_clears_its_own_in_the_nt_dir(harness):
    h = harness
    cfgs = h.configure()
    nt = Path(cfgs.nt_dir)
    nt.mkdir(parents=True)
    for fn in ("export_merged_recordcache_refs_0.nt.gz", "export_merged_recordcache_refs_31.nt.gz",
               "export_merged_recordcache_refs.nt", "export_merged_recordcache_nt_0.nt.gz"):
        (nt / fn).write_text("")
    exports = earlier_export(cfgs.exports_dir)
    assert h.manager(workers=2, export_type="refs").clear_stale() == 3
    # the nt export's files are another name's
    assert [p.name for p in nt.iterdir()] == ["export_merged_recordcache_nt_0.nt.gz"]
    assert left(exports) == []


def test_out_dir_is_where_it_clears(harness, tmp_path):
    h = harness
    cfgs = h.configure()
    exports = earlier_export(cfgs.exports_dir)
    other = earlier_export(tmp_path / "elsewhere")
    h.manager(workers=2, out_dir=str(other)).clear_stale()
    assert left(exports) == []
    assert "export_merged_recordcache.jsonl.gz" in left(other)


def test_one_slice_leaves_them(harness):
    h = harness
    cfgs = h.configure()
    out = earlier_export(cfgs.exports_dir)
    assert h.manager(workers=2, my_worker=1).clear_stale() == 0
    assert left(out) == []


# --- export_cache_slice: records as they are ----------------------------------


class SliceCache:
    """A cache of ``{identifier: data}`` that hands out records as the
    Postgres one does with raw=True: the data as JSON text."""

    def __init__(self, rows):
        self.rows = rows

    def _raw(self, k):
        d = self.rows[k]
        return {"identifier": k, "data": d if isinstance(d, str) else json.dumps(d)}

    def iter_records(self, raw=False):
        return (self._raw(k) for k in sorted(self.rows))

    def iter_records_slice(self, mySlice=0, maxSlice=10, raw=False):
        return (self._raw(k) for i, k in enumerate(sorted(self.rows)) if i % maxSlice == mySlice)

    def len_estimate(self):
        return len(self.rows)


class CacheConfigs:
    def __init__(self, tmp_path, rows):
        self.exports_dir = str(tmp_path / "exports")
        self.internal = {"ycba": {"name": "ycba", "datacache": SliceCache(rows),
                                  "recordcache": SliceCache({})}}
        self.external = {}
        self.results = {}


ROWS = {f"obj{i}": {"id": f"https://example.org/obj{i}", "n": i} for i in range(7)}
YCBA = [("internal", "ycba", "datacache")]


def test_export_cache_unsliced_as_tabjson(tmp_path, no_pool):
    cfgs = CacheConfigs(tmp_path, ROWS)
    seen = []
    out = phase.export_cache_slice(cfgs, YCBA, fmt="tabjson",
                                   progress=lambda **kw: seen.append(kw))
    fn = os.path.join(cfgs.exports_dir, "export_ycba_datacache.tabjson.gz")
    assert out == [{"source": "ycba", "cache": "datacache", "written": 7, "path": fn}]
    lines = read_lines(fn)
    # the line tabjson unwraps
    assert {ident: json.loads(js) for ident, js in lines} == {k: {"data": v} for k, v in ROWS.items()}
    assert seen[0] == {"description": "ycba datacache", "total": 7, "completed": 0}
    assert sum(kw.get("advance", 0) for kw in seen) == 7


def test_export_cache_as_jsonl_is_the_record_per_line(tmp_path, no_pool):
    cfgs = CacheConfigs(tmp_path, ROWS)
    fn = phase.export_cache_slice(cfgs, YCBA)[0]["path"]
    assert fn.endswith("export_ycba_datacache.jsonl.gz")
    with gzip.open(fn, "rt") as fh:
        assert [json.loads(line) for line in fh] == [ROWS[k] for k in sorted(ROWS)]


def test_export_cache_without_gzip(tmp_path, no_pool):
    cfgs = CacheConfigs(tmp_path, ROWS)
    fn = phase.export_cache_slice(cfgs, YCBA, 1, 3, gz=False)[0]["path"]
    assert fn.endswith("export_ycba_datacache_1.jsonl")
    with open(fn) as fh:
        assert [json.loads(line)["n"] for line in fh] == [1, 4]


def test_export_cache_gzip_level(tmp_path, no_pool):
    cfgs = CacheConfigs(tmp_path, {f"r{i}": {"text": "lux " * 200} for i in range(50)})
    fast = phase.export_cache_slice(cfgs, YCBA, out_dir=str(tmp_path / "a"), gzip_level=1)
    best = phase.export_cache_slice(cfgs, YCBA, out_dir=str(tmp_path / "b"), gzip_level=9)
    assert os.path.getsize(best[0]["path"]) < os.path.getsize(fast[0]["path"])


def test_export_cache_slices_cover_every_record_once(tmp_path, no_pool):
    cfgs = CacheConfigs(tmp_path, ROWS)
    got = []
    for n in range(3):
        out = phase.export_cache_slice(cfgs, YCBA, n, 3, fmt="tabjson")
        assert out[0]["path"].endswith(f"export_ycba_datacache_{n}.tabjson.gz")
        got += [ident for ident, _ in read_lines(out[0]["path"])]
    assert sorted(got) == sorted(ROWS)


def test_export_cache_leaves_no_file_for_an_empty_cache(tmp_path, no_pool):
    cfgs = CacheConfigs(tmp_path, ROWS)
    out = phase.export_cache_slice(cfgs, [("internal", "ycba", "recordcache")])
    assert out == [{"source": "ycba", "cache": "recordcache", "written": 0, "path": None}]
    assert os.listdir(cfgs.exports_dir) == []


def test_export_cache_lines_load_as_tabjson(tmp_path, no_pool):
    """The loader's tabjson format reads the line back to the record."""
    from lux_pipeline.process.base.loader import Loader
    cfgs = CacheConfigs(tmp_path, {"obj1": {"id": "x"}})
    fn = phase.export_cache_slice(cfgs, YCBA, fmt="tabjson")[0]["path"]
    ldr = Loader.__new__(Loader)
    ldr.name = "ycba"
    ldr.file_opener = lambda path, comp: gzip.open(path, "rb")
    ldr._post_process_json = lambda data, ident: data
    assert ldr.make_tabjson(fn, "gz", "test") == {"identifier": "obj1", "data": {"id": "x"}}


def test_the_files_sniff_as_lux_load_reads_them(tmp_path, no_pool):
    """What lux load --file works out for itself from each format."""
    from lux_pipeline.process.utils import sniff
    cfgs = CacheConfigs(tmp_path, ROWS)
    tab = phase.export_cache_slice(cfgs, YCBA, fmt="tabjson")[0]["path"]
    plain = phase.export_cache_slice(cfgs, YCBA)[0]["path"]
    assert sniff.sniff_spec(tab).spec == "lines.gz/tabjson"
    assert sniff.sniff_spec(plain).spec == "lines.gz/json"


def test_several_caches_of_several_sources_slice_across_the_workers(harness):
    h = harness
    m = h.manager(sources=["ycba", "wikidata"], workers=3, cache="datacache, recordcache")
    h.run_all(m)
    targets = [("internal", "ycba", "datacache"), ("internal", "ycba", "recordcache"),
               ("external", "wikidata", "datacache"), ("external", "wikidata", "recordcache")]
    assert [(c[0], c[2]) for c in h.calls] == [("export_cache_slice", (targets, n, 3))
                                              for n in range(3)]


# --- --format lmdb -------------------------------------------------------------

from lux_pipeline.storage.lmdb.distribution import DistributionStore, uuid_key  # noqa: E402


class YuidCache(SliceCache):
    """The merged cache: rows keyed by yuid."""

    def _raw(self, k):
        row = super()._raw(k)
        return {"yuid": row.pop("identifier"), **row}


def merged_rows(n=40):
    import uuid as _u
    import random as _r
    rnd = _r.Random(7)
    out = {}
    for i in range(n):
        u = str(_u.UUID(int=rnd.getrandbits(128), version=4))
        out[u] = {"id": f"https://lux.collections.yale.edu/data/x/{u}",
                  "type": ("Person", "Place", "Type")[i % 3]}
    return out


def run_lmdb(h, m):
    """Every worker in this process, then the driver tail, as the mp engine
    run does."""
    h.run_all(m)
    return m.build_stores()


def lmdb_configs(h, tmp_path, rows=None, distribution=True):
    cfgs = h.configure()
    if distribution:
        cfgs.distribution_dir = str(tmp_path / "dist")
    cfgs.results["merged"]["recordcache"] = YuidCache(rows if rows is not None else merged_rows())
    cfgs.internal["ycba"]["datacache"] = SliceCache({f"obj{i}": {"n": i} for i in range(9)})
    cfgs.internal["ypm"]["datacache"] = SliceCache({f"spec{i}": {"type": "HumanMadeObject"}
                                                    for i in range(5)})
    return cfgs


def test_lmdb_store_plans(harness, tmp_path):
    h = harness
    lmdb_configs(h, tmp_path)
    dist = str(tmp_path / "dist")
    m = h.manager(workers=2, format="lmdb")
    m.check()
    assert [(s["name"], s["path"], s["keys"]) for s in m.stores] == [
        ("export_merged_recordcache", f"{dist}/export_merged_recordcache.lmdb", "uuid")]
    m = h.manager(sources=["aat", "tgn"], workers=2, cache="datacache", used=True,
                  format="lmdb")
    m.check()
    assert [(s["name"], s["keys"], s["sources"]) for s in m.stores] == [
        ("export_datacache_used", "text", [["external", "aat"], ["external", "tgn"]])]
    m = h.manager(sources=["ycba"], workers=2, cache="datacache,recordcache", format="lmdb")
    m.check()
    assert [(s["name"], s["keys"]) for s in m.stores] == [("export_ycba_datacache", "text"),
                                                          ("export_ycba_recordcache", "text")]
    m = h.manager(sources=["ycba", "ypm"], workers=2, cache="datacache", format="lmdb",
                  lmdb_keys="uuid", out_dir="/o")
    m.check()
    assert [(s["path"], s["runs"], s["keys"]) for s in m.stores] == [
        ("/o/export_datacache.lmdb", "/o/export_datacache.lmdb.runs", "uuid")]


def test_lmdb_falls_back_to_exports_dir(harness, tmp_path):
    h = harness
    cfgs = lmdb_configs(h, tmp_path, distribution=False)
    m = h.manager(workers=1, format="lmdb")
    m.check()
    assert m.stores[0]["path"] == os.path.join(cfgs.exports_dir, "export_merged_recordcache.lmdb")


def test_lmdb_merged_store_end_to_end(harness, tmp_path, no_pool):
    h = harness
    rows = merged_rows(60)
    lmdb_configs(h, tmp_path, rows)
    m = h.manager(workers=3, format="lmdb")
    run_lmdb(h, m)
    path = tmp_path / "dist" / "export_merged_recordcache.lmdb"
    assert m.store_stats[0]["records"] == 60
    assert not (tmp_path / "dist" / "export_merged_recordcache.lmdb.runs").exists()
    with DistributionStore(str(path)) as s:
        assert (s.meta["keys"], s.meta["cache"], s.meta["sources"]) == \
            ("uuid", "recordcache", ["merged"])
        assert "used" not in s.meta
        # the baseline for incremental updates: no build or run to name, the time now
        assert RUN_LABEL.search("-" + s.meta["baseline"])
        assert s.meta["classes"] == {"Person": 20, "Place": 20, "Type": 20}
        assert list(s.keys("Place")) == sorted(uuid_key(u) for u, r in rows.items()
                                               if r["type"] == "Place")
        u = next(iter(rows))
        assert s.get(u) == rows[u]


def test_lmdb_slices_then_merge_only(harness, tmp_path, no_pool):
    h = harness
    lmdb_configs(h, tmp_path)
    runs = tmp_path / "dist" / "export_merged_recordcache.lmdb.runs"
    for n in range(3):
        m = h.manager(workers=3, format="lmdb")
        m.my_slice = n
        m.check()
        m._distributed(n, h.cfgs, null_progress)
    assert {f[:5] for f in os.listdir(runs)} == {"w0000", "w0001", "w0002"}
    assert not (tmp_path / "dist" / "export_merged_recordcache.lmdb").exists()
    m = h.manager(workers=3, format="lmdb", merge_only=True)
    m.process("null")
    with DistributionStore(str(tmp_path / "dist" / "export_merged_recordcache.lmdb")) as s:
        assert s.meta["records"] == 40


def test_lmdb_merge_only_without_runs_says_so(harness, tmp_path):
    h = harness
    lmdb_configs(h, tmp_path)
    m = h.manager(workers=2, format="lmdb", merge_only=True)
    with pytest.raises(RuntimeError, match="no runs to merge"):
        m.process("null")


def test_lmdb_full_run_clears_an_earlier_attempts_runs(harness, tmp_path, no_pool):
    h = harness
    lmdb_configs(h, tmp_path)
    runs = tmp_path / "dist" / "export_merged_recordcache.lmdb.runs"
    runs.mkdir(parents=True)
    (runs / "w0007-00000.run").write_bytes(b"left by a 24-way attempt")
    m = h.manager(workers=2, format="lmdb")
    m.check()
    m.clear_stale()
    run_lmdb(h, m)
    with DistributionStore(str(tmp_path / "dist" / "export_merged_recordcache.lmdb")) as s:
        assert s.meta["records"] == 40


def test_lmdb_cache_store_of_two_sources(harness, tmp_path, no_pool):
    h = harness
    lmdb_configs(h, tmp_path)
    m = h.manager(sources=["ycba", "ypm"], workers=2, cache="datacache", format="lmdb")
    run_lmdb(h, m)
    with DistributionStore(str(tmp_path / "dist" / "export_datacache.lmdb")) as s:
        assert (s.meta["records"], s.meta["unindexed"], s.meta["cache"]) == (14, 9, "datacache")
        assert s.meta["sources"] == ["ycba", "ypm"]
        assert [k.decode() for k in s.keys("HumanMadeObject")] == [f"ypm:spec{i}" for i in range(5)]
        assert s.get("ycba:obj3") == {"n": 3}


def test_lmdb_used_store(harness, tmp_path, no_pool):
    h = harness
    cfgs = lmdb_configs(h, tmp_path)
    cfgs.split_qua = lambda k: k.split("##qua")
    for name, ids in (("aat", ["300001", "300002"]), ("tgn", ["7000001"])):
        keys = [f"{i}##quaType" for i in ids] + [f"{ids[0]}##quaPlace"]
        cfgs.external[name]["recordcache"] = MemCache(dict.fromkeys(keys, {}))
        cfgs.external[name]["datacache"] = MemCache({i: {"id": i, "type": "Type"} for i in ids})
    m = h.manager(sources=["aat", "tgn"], workers=4, cache="datacache", used=True,
                  format="lmdb")
    assert m.hide_idle_workers
    run_lmdb(h, m)
    assert m.max_workers == 2
    with DistributionStore(str(tmp_path / "dist" / "export_datacache_used.lmdb")) as s:
        assert [k.decode() for k in s.keys("Type")] == ["aat:300001", "aat:300002", "tgn:7000001"]
        assert (s.meta["sources"], s.meta["cache"], s.meta["used"]) == (["aat", "tgn"],
                                                                         "datacache", True)


def test_cache_export_of_the_merged_cache_uses_its_yuid(tmp_path, no_pool):
    """A results cache's rows are keyed by yuid."""
    cfgs = CacheConfigs(tmp_path, {})
    rows = merged_rows(3)
    cfgs.results = {"merged": {"name": "merged", "recordcache": YuidCache(rows)}}
    out = phase.export_cache_slice(cfgs, [("results", "merged", "recordcache")], fmt="tabjson")
    assert sorted(i for i, _ in read_lines(out[0]["path"])) == sorted(rows)


def test_command_lmdb_options(harness, tmp_path, no_pool):
    h = harness
    lmdb_configs(h, tmp_path)
    h.patch()
    m = run_command(h.cfgs, ["--format", "lmdb", "--lmdb-keys", "text"],
                    tmp_path, workers=1)
    assert (m.format, m.lmdb_keys) == ("lmdb", "text")
    with DistributionStore(str(tmp_path / "dist" / "export_merged_recordcache.lmdb")) as s:
        assert s.meta["keys"] == "text" and s.meta["records"] == 40


def test_lmdb_null_engine_with_several_workers_only_writes_runs(harness, tmp_path, no_pool):
    """The null engine runs worker 0 alone: never a store from a third."""
    h = harness
    lmdb_configs(h, tmp_path)
    m = h.manager(workers=3, format="lmdb")
    m.process("null")
    assert not (tmp_path / "dist" / "export_merged_recordcache.lmdb").exists()
    assert os.path.exists(tmp_path / "dist" / "export_merged_recordcache.lmdb.runs" / "w0000.done")


def test_lmdb_merge_refuses_unfinished_slices(harness, tmp_path, no_pool):
    h = harness
    lmdb_configs(h, tmp_path)
    m = h.manager(workers=3, format="lmdb")
    m.check()
    m._distributed(0, h.cfgs, null_progress)
    m._distributed(2, h.cfgs, null_progress)
    m = h.manager(workers=3, format="lmdb", merge_only=True)
    with pytest.raises(RuntimeError, match=r"worker\(s\) 1 of 3 have not finished"):
        m.process("null")
    assert not (tmp_path / "dist" / "export_merged_recordcache.lmdb").exists()


def test_lmdb_one_worker_on_the_null_engine_builds(harness, tmp_path, no_pool):
    h = harness
    lmdb_configs(h, tmp_path)
    m = h.manager(workers=1, format="lmdb")
    m.process("null")
    with DistributionStore(str(tmp_path / "dist" / "export_merged_recordcache.lmdb")) as s:
        assert s.meta["records"] == 40


def test_lmdb_store_baseline_is_the_builds_label(harness, tmp_path, no_pool, monkeypatch):
    """The store says which full build it is: updates up to that label are
    in it. The build's prefix names it; a run of its own, that run's;
    a prefix with no label, the time now."""
    from datetime import datetime
    from lux_pipeline.process.tasks.export_task import baseline_label
    monkeypatch.delenv("LUX_PARENT_RUN", raising=False)
    assert baseline_label("/logs/export-2026-12-21-101010") == "2026-12-21-101010"
    assert baseline_label("/logs/b1", now=datetime(2026, 12, 22, 1, 2, 3)) == "2026-12-22-010203"
    monkeypatch.setenv("LUX_PARENT_RUN", "/logs/build-2026-12-20-030000")
    assert baseline_label("/logs/build-2026-12-20-030000/export-lmdb") == "2026-12-20-030000"
    h = harness
    lmdb_configs(h, tmp_path, merged_rows(6))
    m = h.manager(workers=1, format="lmdb")
    m.prefix = str(tmp_path / "logs" / "build-2026-12-20-030000" / "export-lmdb")
    run_lmdb(h, m)
    with DistributionStore(str(tmp_path / "dist" / "export_merged_recordcache.lmdb")) as s:
        assert s.meta["baseline"] == "2026-12-20-030000"
