"""The mapping export functions pinned against what the scripts did, with
the caches, the mappers and the pool stubbed. `export_slice`: every record
transformed as it is read with nothing looked up or stored (there is no
marklogic cache), --no-ml writing the stored text untransformed, gzip on
and off, the mapper error, the file names, no done flag, progress and the
return value. `export_triples_slice`: each record's path to the file,
sliced and unsliced iteration, a source's records through its own
configuration, one file per target, the record the qlever mapper cannot
express and the tidy-up."""

import datetime
import gzip
import logging
import os
import sys
from pathlib import Path

import pytest
import ujson

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process.phases import export as phase
from lux_pipeline.process.phases.export import export_slice, export_triples_slice

LUX = "https://lux.collections.yale.edu/data/"
AAT = "http://vocab.getty.edu/aat/"
T0 = datetime.datetime(2026, 10, 1, 12, 0, 0)
T1 = datetime.datetime(2026, 10, 2, 12, 0, 0)


def merged_row(yuid, insert_time=T1):
    """A merged row as iter_records_slice(raw=True) hands it out: the data
    column is the JSON text postgres stored, not a dict."""
    data = {"id": f"{LUX}{yuid}", "type": "Person", "_label": f"person {yuid}"}
    return {"yuid": yuid, "identifier": yuid, "data": ujson.dumps(data), "insert_time": insert_time}


def nt_row(yuid, rectype="Person"):
    """A merged row as the plain iterators hand it out: data parsed."""
    return {"yuid": yuid, "identifier": yuid, "data": {"id": f"{LUX}{yuid}", "type": rectype}}


def src_row(ns, ident, rectype="Type"):
    """A row of an external source's recordcache: a Linked Art record."""
    return {"identifier": ident, "data": {"id": f"{ns}{ident}", "type": rectype}}


# --- stubs -------------------------------------------------------------------


class Recorder:
    def __init__(self):
        self.calls = []

    def __call__(self, **kw):
        self.calls.append(kw)


class Idmap:
    update_token = "__20261027__"

    def __init__(self, log):
        self.log = log

    def enable_memory_cache(self):
        self.log.append(("memory_cache", True))


class Cache:
    """A record cache: the iterators, the batch fetch, the deferred-commit
    calls and the writes, all recorded. `rows` is what the iterators and
    get_multi answer from; `stored` is what was written."""

    def __init__(self, log, name, rows=(), estimate=None):
        self.log = log
        self.name = name
        self.config = {"name": name}
        self.rows = list(rows)
        self.estimate = estimate
        self.stored = {}

    def len_estimate(self):
        return len(self.rows) if self.estimate is None else self.estimate

    def iter_records(self, raw=False):
        self.log.append(("iter_records", self.name, raw))
        for r in self.rows:
            yield dict(r)

    def iter_records_slice(self, my_slice, max_slice, raw=False):
        self.log.append(("iter_records_slice", self.name, my_slice, max_slice, raw))
        for i, r in enumerate(self.rows):
            if i % max_slice == my_slice:
                yield dict(r)

    def get_multi(self, keys, raw=False):
        self.log.append(("get_multi", self.name, list(keys), raw))
        by = {r["yuid"]: r for r in self.rows}
        return {k: dict(by[k]) for k in keys if k in by}

    def defer_commits(self, every=100, batch=0):
        self.log.append(("defer_commits", self.name, every, batch))

    def checkpoint(self):
        self.log.append(("checkpoint", self.name))

    def resume_commits(self):
        self.log.append(("resume_commits", self.name))

    def __setitem__(self, key, value):
        self.log.append(("store", self.name, key))
        self.stored[key] = value


class NoEstimateCache(Cache):
    """A backend without the postgres estimate."""
    len_estimate = None


class MlMapper:
    """The marklogic mapper: transform(record, type) -> the document, or an
    exception for the yuids in `fail`. Records what shape the data had."""

    def __init__(self, log, fail=()):
        self.log = log
        self.fail = set(fail)

    def transform(self, record, rectype=None, reference=False):
        self.log.append(("transform", "marklogic", record["yuid"], rectype,
                         type(record["data"]).__name__))
        if record["yuid"] in self.fail:
            raise ValueError(f"cannot map {record['yuid']}")
        return {"data": {"id": record["data"]["id"], "type": rectype, "mapped": True},
                "yuid": record["yuid"]}


def make_qlever(log, fail=(), empty=()):
    """mapper2's QleverMapper: built per source from its configuration,
    transform(record) -> the record's triples."""

    class QleverMapper:
        def __init__(self, config):
            log.append(("QleverMapper", config["name"]))

        def transform(self, record, rectype=None, reference=False):
            rid = record["data"]["id"]
            log.append(("qlever", rid))
            if rid in fail:
                raise ValueError(f"not an IRI: {rid}")
            if rid in empty:
                return []
            return [f"<{rid}> <urn:type> <urn:{record['data']['type']}> .",
                    f'<{rid}> <urn:label> "{rid}" .']

    return QleverMapper


def make_pool(log):
    class PoolManager:
        @classmethod
        def get_instance(cls):
            return cls()

        def put_all(self, name):
            log.append(("put_all", name))

    return PoolManager


class StubConfigs:
    """The configuration the phase reads: the directories, the idmap and
    the merged and marklogic results. A test adds a source to
    ``external`` itself."""

    def __init__(self, tmp_path, log, merged=(), fail=(), estimate=None):
        self.log = log
        self.data_dir = str(tmp_path / "data")
        self.log_dir = str(tmp_path / "logs")
        # left for the phase to create
        self.exports_dir = str(tmp_path / "exports")
        os.makedirs(self.data_dir, exist_ok=True)
        os.makedirs(self.log_dir, exist_ok=True)
        self.idmap = Idmap(log)
        self.results = {
            "merged": {"name": "merged",
                       "recordcache": Cache(log, "merged", merged, estimate)},
            # the mapper's configuration; no record cache
            "marklogic": {"name": "marklogic", "recordcache": None,
                          "mapper": MlMapper(log, fail)},
        }
        self.external = {}

    def get_idmap(self):
        return self.idmap


@pytest.fixture
def harness(tmp_path, monkeypatch):
    """Build a configuration and the stubs, patch the pool and the qlever
    mapper into the phase module, and run one of the three functions; the
    shared `log` is the record of what happened."""

    class Harness:
        def __init__(self):
            self.log = []
            self.cfgs = None

        def configure(self, qlever_fail=(), qlever_empty=(), **kw):
            self.cfgs = StubConfigs(tmp_path, self.log, **kw)
            monkeypatch.setattr(phase, "PoolManager", make_pool(self.log))
            monkeypatch.setattr(phase, "QleverMapper",
                                make_qlever(self.log, qlever_fail, qlever_empty))
            return self.cfgs

        def export(self, my_slice=0, max_slice=1, **kw):
            if self.cfgs is None:
                self.configure()
            return export_slice(self.cfgs, my_slice, max_slice, **kw)

        def nt(self, my_slice=-1, max_slice=-1, **kw):
            if self.cfgs is None:
                self.configure()
            return export_triples_slice(self.cfgs, my_slice, max_slice, **kw)

        def refs(self, *args, **kw):
            return export_triples_slice(self.cfgs, *args, mappers=["refs"], **kw)

        def names(self):
            return [c[0] for c in self.log]

        def only(self, *kinds):
            return [c for c in self.log if c[0] in kinds]

        def lines(self, path):
            opener = gzip.open if path.endswith(".gz") else open
            with opener(path, "rt") as fh:
                return fh.read().splitlines()

        def merged(self):
            return self.cfgs.results["merged"]["recordcache"]

    return Harness()


# --- export_slice: the marklogic documents ------------------------------------


def test_every_record_is_transformed_and_written(harness):
    h = harness
    h.configure(merged=[merged_row("Y1", T0), merged_row("Y2", T1)])
    result = h.export()

    lines = h.lines(result["path"])
    assert [ujson.loads(l) for l in lines] == [
        {"data": {"id": f"{LUX}Y1", "type": "Person", "mapped": True}, "yuid": "Y1"},
        {"data": {"id": f"{LUX}Y2", "type": "Person", "mapped": True}, "yuid": "Y2"}]
    # each from parsed data, whatever its time
    assert h.only("transform") == [("transform", "marklogic", "Y1", "Person", "dict"),
                                   ("transform", "marklogic", "Y2", "Person", "dict")]
    assert result["written"] == 2
    assert result["path"] == os.path.join(h.cfgs.exports_dir,
                                          "export_merged_recordcache_marklogic.jsonl.gz")
    # the cursor's fetches are a stage of their own
    assert result["records"]["stages"]["read"]["calls"] == 2


def test_nothing_is_looked_up_or_stored(harness):
    """No marklogic cache: no lookup per chunk, no deferred commits, no
    write of the documents anywhere but the file."""
    h = harness
    h.configure(merged=[merged_row(f"Y{i}") for i in range(5)])
    result = h.export(chunk_size=2)
    assert not h.only("get_multi", "store", "defer_commits", "checkpoint", "resume_commits")
    assert h.merged().stored == {}
    assert result["written"] == 5


def test_in_a_run_a_record_the_mapper_cannot_transform_is_an_exports_event(harness, tmp_path):
    from lux_pipeline.log import send_events_to
    prefix = str(tmp_path / "export-run")
    send_events_to(prefix, "w0")
    h = harness
    h.configure(merged=[merged_row("Y1"), merged_row("Y2")], fail=["Y1"])
    h.export()
    (got,) = [ujson.loads(line) for line in
              Path(prefix, "errors", "exports-w0.jsonl").read_text().splitlines()]
    assert (got["failure"], got["mapper"], got["yuid"]) == ("record", "marklogic", "Y1")
    assert "cannot map Y1" in got["error"]


def test_a_record_the_mapper_cannot_transform_is_logged_and_left_out(harness, caplog):
    h = harness
    h.configure(merged=[merged_row("Y1"), merged_row("Y2")], fail=["Y1"])
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        result = h.export()
    assert "Y1 errored in marklogic mapper: cannot map Y1" in caplog.text
    assert [ujson.loads(l)["yuid"] for l in h.lines(result["path"])] == ["Y2"]
    assert result["written"] == 1
    # the timer counts the chunk, so the summary still says two records
    assert result["records"]["records"] == 2


def test_the_transformed_document_keeps_its_slashes(harness):
    h = harness
    h.configure(merged=[merged_row("Y1")])
    result = h.export()
    line = h.lines(result["path"])[0]
    assert f"{LUX}Y1" in line
    assert "\\/" not in line


def test_no_ml_writes_the_stored_text_untransformed(harness):
    h = harness
    h.configure(merged=[merged_row("Y1"), merged_row("Y2")])
    result = h.export(no_ml=True)
    assert h.lines(result["path"]) == [r["data"] for r in h.merged().rows]
    assert not h.only("get_multi", "transform", "store", "defer_commits", "checkpoint",
                      "resume_commits")
    assert result["path"].endswith("export_merged_recordcache.jsonl.gz")
    assert result["written"] == 2


def test_gz_writes_the_same_lines_compressed(harness):
    h = harness
    h.configure(merged=[merged_row("Y1", T0), merged_row("Y2")])
    plain = h.export(gz=False)
    assert plain["path"].endswith("export_merged_recordcache_marklogic.jsonl")
    with open(plain["path"], "rb") as fh:
        assert fh.read(1) == b"{"
    packed = h.export(gzip_level=1)
    assert packed["path"].endswith("export_merged_recordcache_marklogic.jsonl.gz")
    with gzip.open(packed["path"], "rb") as fh:
        fh.read(1)   # really gzip
    assert h.lines(packed["path"]) == h.lines(plain["path"])


def test_a_sliced_run_reads_its_slice_and_names_its_file_after_it(harness):
    h = harness
    h.configure(merged=[merged_row(f"Y{i}") for i in range(4)])
    result = h.export(my_slice=1, max_slice=2)
    assert h.only("iter_records_slice") == [("iter_records_slice", "merged", 1, 2, True)]
    assert [ujson.loads(l)["yuid"] for l in h.lines(result["path"])] == ["Y1", "Y3"]
    assert result["path"].endswith("export_merged_recordcache_marklogic_1.jsonl.gz")
    assert (result["records"]["slice"], result["records"]["max_slice"]) == (1, 2)


def test_no_done_flag_is_written(harness):
    """The flags were for run-all.sh's polling; lux build waits for the process."""
    h = harness
    h.configure(merged=[merged_row("Y1")])
    h.export()
    assert not (Path(h.cfgs.log_dir) / "flags").exists()


def test_out_dir_defaults_to_the_exports_dir_and_is_created(harness):
    h = harness
    h.configure(merged=[merged_row("Y1")])
    assert not os.path.exists(h.cfgs.exports_dir)
    result = h.export()
    assert os.path.dirname(result["path"]) == h.cfgs.exports_dir


def test_out_dir_is_used_when_given(harness, tmp_path):
    h = harness
    h.configure(merged=[merged_row("Y1")])
    out = tmp_path / "elsewhere" / "deeper"
    result = h.export(out_dir=str(out))
    assert Path(result["path"]).parent == out
    assert not os.path.exists(h.cfgs.exports_dir)


def test_progress_memory_cache_and_tidy_up(harness):
    h = harness
    p = Recorder()
    h.configure(merged=[merged_row(f"Y{i}") for i in range(6)], estimate=60)
    result = h.export(my_slice=0, max_slice=3, chunk_size=2, progress=p)

    assert [c["phase"] for c in p.calls if "phase" in c] == ["export"]
    assert [c["total"] for c in p.calls if "total" in c] == [20]
    assert [c["advance"] for c in p.calls if "advance" in c] == [2]
    assert p.calls[-1] == {"completed": 2, "done": True}
    assert h.only("memory_cache") == [("memory_cache", True)]
    assert h.only("put_all") == [("put_all", "localsocket")]
    assert set(result) == {"records", "written", "path"}
    assert result["records"]["phase"] == "export"
    assert result["records"]["complete"] is True
    assert (Path(h.cfgs.log_dir) / "timing-export-0.json").exists()


def test_a_cache_without_an_estimate_gives_no_total(harness):
    h = harness
    p = Recorder()
    cfgs = h.configure(merged=[merged_row("Y1")])
    cfgs.results["merged"]["recordcache"] = NoEstimateCache(h.log, "merged", [merged_row("Y1")])
    h.export(progress=p)
    assert [c["total"] for c in p.calls if "total" in c] == [0]


# --- export_triples_slice: the QLever mapper's (manage-data.py --nt) ----------


def test_each_merged_record_becomes_its_triples(harness):
    h = harness
    h.configure(merged=[nt_row("Y1"), nt_row("Y2", "Place")])
    result = h.nt()
    assert h.only("QleverMapper") == [("QleverMapper", "marklogic")]
    assert h.only("iter_records") == [("iter_records", "merged", False)]
    assert h.lines(result["paths"][0]) == [
        f"<{LUX}Y1> <urn:type> <urn:Person> .", f'<{LUX}Y1> <urn:label> "{LUX}Y1" .',
        f"<{LUX}Y2> <urn:type> <urn:Place> .", f'<{LUX}Y2> <urn:label> "{LUX}Y2" .']
    assert result["paths"] == [os.path.join(h.cfgs.exports_dir,
                                            "export_merged_recordcache_nt.nt.gz")]
    assert result["written"] == 2


def test_a_sliced_nt_run_reads_its_slice(harness):
    h = harness
    h.configure(merged=[nt_row(f"Y{i}") for i in range(4)])
    result = h.nt(my_slice=1, max_slice=2)
    assert h.only("iter_records_slice") == [("iter_records_slice", "merged", 1, 2, False)]
    assert [c[1] for c in h.only("qlever")] == [f"{LUX}Y1", f"{LUX}Y3"]
    assert result["paths"][0].endswith("export_merged_recordcache_nt_1.nt.gz")
    assert result["records"]["slice"] == 1


def test_a_record_the_qlever_mapper_cannot_express_is_logged_and_skipped(harness, caplog):
    h = harness
    h.configure(merged=[nt_row("Y1"), nt_row("Y2")], qlever_fail=[f"{LUX}Y1"])
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        result = h.nt()
    assert f"*** Y1 failed in the qlever mapper: not an IRI: {LUX}Y1" in caplog.text
    assert all(f"{LUX}Y2" in line for line in h.lines(result["paths"][0]))
    assert len(h.lines(result["paths"][0])) == 2
    assert result["written"] == 1
    assert result["records"]["skipped"] == 1


def test_empty_triples_are_counted_but_write_nothing(harness):
    h = harness
    h.configure(merged=[nt_row("Y1")], qlever_empty=[f"{LUX}Y1"])
    result = h.nt()
    assert h.lines(result["paths"][0]) == []
    assert result["written"] == 1


def test_nt_out_dir_progress_and_tidy_up(harness, tmp_path):
    h = harness
    p = Recorder()
    h.configure(merged=[nt_row(f"Y{i}") for i in range(4)], estimate=40)
    out = tmp_path / "nt"
    result = h.nt(my_slice=0, max_slice=2, out_dir=str(out), progress=p)
    assert Path(result["paths"][0]).parent == out
    assert [c["phase"] for c in p.calls if "phase" in c] == ["export-nt"]
    assert [c["total"] for c in p.calls if "total" in c] == [20]
    assert [c["advance"] for c in p.calls if "advance" in c] == [1, 1]
    assert p.calls[-1] == {"completed": 2, "done": True}
    assert h.log[-1] == ("put_all", "localsocket")
    assert set(result) == {"records", "written", "paths", "triples", "skipped_iris"}
    assert (Path(h.cfgs.log_dir) / "timing-export-nt-0.json").exists()


def test_a_sources_records_go_through_its_own_configuration_one_file_per_target(harness):
    h = harness
    cfgs = h.configure(merged=[nt_row("Y1")])
    cfgs.external["aat"] = {"name": "aat",
                            "recordcache": Cache(h.log, "aat-rec", [src_row(AAT, "300001")])}
    result = h.nt(targets=[("results", "merged", "recordcache"),
                           ("external", "aat", "recordcache")])
    assert h.only("QleverMapper") == [("QleverMapper", "marklogic"), ("QleverMapper", "aat")]
    assert [os.path.basename(p) for p in result["paths"]] == [
        "export_merged_recordcache_nt.nt.gz", "export_aat_recordcache_nt.nt.gz"]
    assert h.lines(result["paths"][1]) == [f"<{AAT}300001> <urn:type> <urn:Type> .",
                                          f'<{AAT}300001> <urn:label> "{AAT}300001" .']
    assert result["written"] == 2


def test_nt_without_gzip_is_plain(harness):
    h = harness
    h.configure(merged=[nt_row("Y1")])
    result = h.nt(gz=False)
    assert result["paths"][0].endswith("export_merged_recordcache_nt.nt")
    with open(result["paths"][0]) as fh:
        assert fh.readline().startswith(f"<{LUX}Y1>")


# --- export_triples_slice: the merged records' reference graph ----------------


NS = "https://lux.collections.yale.edu/ns/"
YCBA = "https://ycba.example/"


def refs_row(yuid, refs=(), members=(), rectype="Person"):
    data = {"id": f"{LUX}{yuid}", "type": rectype,
            "member_of": [{"id": f"{LUX}{r}", "type": "Set"} for r in refs],
            "equivalent": [{"id": m, "type": rectype} for m in members]}
    return {"yuid": yuid, "identifier": yuid, "data": data}


def refs_configs(h, rows):
    cfgs = h.configure(merged=rows)
    cfgs.internal_uri = LUX
    cfgs.internal = {"ycba": {"name": "ycba", "namespace": YCBA}}
    return cfgs


def test_each_merged_record_becomes_its_reference_triples(harness):
    h = harness
    refs_configs(h, [refs_row("Y1", ["Y2"], [f"{YCBA}obj/1", f"{AAT}300001"]),
                     refs_row("Y2", members=[f"{AAT}300002"], rectype="Set")])
    result = h.refs(-1, -1, gz=False)
    assert h.only("iter_records") == [("iter_records", "merged", False)]
    assert result["paths"] == [os.path.join(h.cfgs.exports_dir,
                                            "export_merged_recordcache_refs.nt")]
    assert h.lines(result["paths"][0]) == [
        f'<{LUX}Y1> <{NS}recordType> "Person" .',
        f"<{LUX}Y1> <{NS}refs> <{LUX}Y2> .",
        f"<{LUX}Y1> <{NS}member> <{YCBA}obj/1> .",
        f"<{LUX}Y1> <{NS}member> <{AAT}300001> .",
        f'<{LUX}Y1> <{NS}internal> "true"^^<http://www.w3.org/2001/XMLSchema#boolean> .',
        f'<{LUX}Y2> <{NS}recordType> "Set" .',
        f"<{LUX}Y2> <{NS}member> <{AAT}300002> ."]
    assert (result["written"], result["triples"], result["skipped_iris"]) == (2, 7, 0)
    assert set(result) == {"records", "written", "paths", "triples", "skipped_iris"}
    assert result["records"]["phase"] == "export-refs"


def test_a_sliced_refs_run_reads_its_slice_and_names_its_file(harness, tmp_path):
    h = harness
    refs_configs(h, [refs_row(f"Y{i}") for i in range(4)])
    out = tmp_path / "nt"
    result = h.refs(1, 2, out_dir=str(out))
    assert h.only("iter_records_slice") == [("iter_records_slice", "merged", 1, 2, False)]
    assert result["paths"] == [str(out / "export_merged_recordcache_refs_1.nt.gz")]
    assert [l.split()[0] for l in h.lines(result["paths"][0])] == [f"<{LUX}Y1>", f"<{LUX}Y3>"]
    assert h.log[-1] == ("put_all", "localsocket")


def test_unusable_iris_are_counted(harness):
    h = harness
    refs_configs(h, [refs_row("Y1", members=["not an iri", f"{AAT}300001"])])
    result = h.refs(-1, -1)
    assert result["skipped_iris"] == 1
    assert [l for l in h.lines(result["paths"][0]) if f"<{NS}member>" in l] == [
        f"<{LUX}Y1> <{NS}member> <{AAT}300001> ."]


def test_a_record_that_raises_is_an_exports_event_and_skipped(harness, tmp_path, monkeypatch):
    from lux_pipeline.log import send_events_to
    prefix = str(tmp_path / "export-run")
    send_events_to(prefix, "w0")
    h = harness
    refs_configs(h, [refs_row("Y1"), refs_row("Y2")])

    real = phase.RecordGraph.triples

    def boom(self, data):
        if data["id"].endswith("Y1"):
            raise ValueError("bad record")
        return real(self, data)
    monkeypatch.setattr(phase.RecordGraph, "triples", boom)
    result = h.refs(-1, -1)
    assert result["written"] == 1 and result["records"]["skipped"] == 1
    (got,) = [ujson.loads(line) for line in
              Path(prefix, "errors", "exports-w0.jsonl").read_text().splitlines()]
    assert (got["failure"], got["mapper"], got["key"]) == ("record", "refs", "Y1")


# --- both from one reading --------------------------------------------------


def test_both_files_come_from_one_reading(harness):
    h = harness
    rows = [refs_row("Y1", ["Y2"], [f"{YCBA}obj/1"]), refs_row("Y2")]
    refs_configs(h, rows)
    alone = [h.lines(p) for r in (h.refs(-1, -1), h.nt()) for p in r["paths"]]
    h.log.clear()
    result = h.nt(mappers=["nt", "refs"])
    assert h.only("iter_records") == [("iter_records", "merged", False)]
    assert [os.path.basename(p) for p in result["paths"]] == [
        "export_merged_recordcache_refs.nt.gz", "export_merged_recordcache_nt.nt.gz"]
    assert [h.lines(p) for p in result["paths"]] == alone
    assert (result["written"], result["triples"]) == (4, sum(map(len, alone)))
    assert result["records"]["phase"] == "export-triples"
    assert set(result["records"]["stages"]) == {"read", "refs", "nt"}


def test_a_record_one_mapper_cannot_express_still_goes_to_the_other(harness):
    h = harness
    refs_configs(h, [refs_row("Y1"), refs_row("Y2")])
    h.configure(merged=[refs_row("Y1"), refs_row("Y2")], qlever_fail=[f"{LUX}Y1"])
    h.cfgs.internal_uri = LUX
    result = h.nt(mappers=["refs", "nt"])
    refs, nt = (" ".join(h.lines(p)) for p in result["paths"])
    assert f"{LUX}Y1" in refs and f"{LUX}Y1" not in nt and f"{LUX}Y2" in nt
    assert result["records"]["skipped"] == 0 and result["written"] == 3


def test_the_reference_graph_is_taken_before_the_mapper_changes_the_record(harness, monkeypatch):
    """QleverMapper gives a Set with no classification one."""
    h = harness
    refs_configs(h, [refs_row("Y1", rectype="Set")])

    class Changes:
        def __init__(self, config):
            pass

        def transform(self, rec):
            rec["data"]["classified_as"] = [{"id": f"{LUX}T1", "type": "Type"}]
            return []
    monkeypatch.setattr(phase, "QleverMapper", Changes)
    refs, _ = h.nt(mappers=["nt", "refs"])["paths"]
    assert h.lines(refs) == [f'<{LUX}Y1> <{NS}recordType> "Set" .']
