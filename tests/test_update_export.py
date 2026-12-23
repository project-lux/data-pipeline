"""`lux update`'s export (docs/incremental-update-spec.md, "Step 6";
docs/update.md, "The export files"): `export_update` on the W00
installation with a ``marklogic`` results record (the real MlMapper) and
merged records seeded as merge writes them. The six files in
``<exports_dir>/updates/`` with the run's label; the JSONL the MarkLogic
mapper's documents for the built records only; the records file the built
records as they are; the deletes file the cascade's list; the discovery patch the QLever mapper's triples under
DELETE / INSERT DATA in batches; the refs patch the text
`ReferenceGraph.remove` / `replace` send; a built YUID with no merged
record counted missing; a mapper failure an event and counted; the change
logs moved only once every file is written; the manifest written last,
describing the others; a rerun rewriting the files; and the step run through `lux update --step export`."""

import copy
import gzip
import json
import logging
import os
import sys
import uuid
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))
sys.path.insert(0, str(Path(__file__).parent))

from lux_pipeline import runtime
from lux_pipeline.cli import _entry as entry
from lux_pipeline.process.change_log import ChangeLog
from lux_pipeline.process.update import export as upd_export
from lux_pipeline.process.update.cascade import built_lines
from lux_pipeline.process.update.export import EXPORT_FILE, export_update
from lux_pipeline.process.utils.io import Replacing
from lux_pipeline.progress import Run
from lux_pipeline.sources.lux.qlever.mapper import QleverMapper
from lux_pipeline.storage.qlever.refgraph import PREFIX, ReferenceGraph

from test_update_merge import Map  # noqa: E402
from webui_fixtures import FS, INTERNAL_URI, make_configs, make_installation  # noqa: E402

ML = "lux_pipeline.sources.lux.marklogic.mapper.MlMapper"
MARKLOGIC = {"name": "marklogic", "type": "results", "namespace": INTERNAL_URI,
             "datacacheClass": FS + "DataCache", "recordcacheClass": None,
             "mapperClass": ML, "acquirerClass": None}
# the globals the MarkLogic and QLever mappers read
ML_GLOBALS = ("active", "archives", "curation", "gender", "nationality", "occupation",
              "primaryName", "sortName")
LABEL = "2026-12-21-100000"
YCBA = "https://ycba-lux.s3.amazonaws.com/v3/"
AAT = "http://vocab.getty.edu/aat/"


def yuid(kind, n):
    return f"{INTERNAL_URI}{kind}/00000000-0000-4000-8000-{n:012d}"


def uu(y):
    return y.rsplit("/", 1)[1]


def object_record(y, n, refs=()):
    return {"@context": "https://linked.art/ns/v1/linked-art.json", "id": y,
            "type": "HumanMadeObject", "_label": f"object {n}",
            "identified_by": [{"type": "Name", "content": f"Object {n}",
                               "classified_as": [{"id": "urn:global:primaryName",
                                                  "type": "Type"}]}],
            "classified_as": [{"id": r, "type": "Type", "_label": "a type"} for r in refs],
            "equivalent": [{"id": f"{YCBA}object/{n}", "type": "HumanMadeObject",
                            "_label": f"object {n}"}]}


def concept_record(y, n):
    return {"@context": "https://linked.art/ns/v1/linked-art.json", "id": y, "type": "Type",
            "_label": f"concept {n}",
            "equivalent": [{"id": f"{AAT}{n}", "type": "Type", "_label": f"concept {n}"}]}


O1, O2, C1 = yuid("object", 1), yuid("object", 2), yuid("concept", 3)
GONE1, GONE2 = yuid("object", 8), yuid("concept", 9)
NO_ROW = yuid("object", 7)
DELETES = "".join(f"{y}\n" for y in sorted([GONE1, GONE2]))


class World:
    """An installation after an update's cascade: merge built O1, O2, C1
    (O1 references C1), NO_ROW (listed but with no merged record) and
    GONE1 (which the cascade then deleted, with GONE2); two change logs
    taken."""

    def __init__(self, tmp_path, monkeypatch):
        root = tmp_path / "inst"
        make_installation(root)
        (root / "config_cache" / "marklogic.json").write_text(json.dumps(MARKLOGIC))
        cfgs = make_configs(root, instantiate=True)
        self.idmap = Map()
        monkeypatch.setattr(cfgs, "get_idmap", lambda: self.idmap)
        for g in ML_GLOBALS:
            cfgs.globals[g] = f"urn:global:{g}"
        self.cfgs = cfgs
        self.merged = cfgs.results["merged"]["recordcache"]
        for y, rec in ((O1, object_record(O1, 1, [C1])), (O2, object_record(O2, 2)),
                       (C1, concept_record(C1, 3))):
            self.merged[uu(y)] = rec
        self.built = [O1, O2, C1]
        self.deleted = [GONE1, GONE2]
        self.prefix = Path(cfgs.log_dir) / f"update-{LABEL}"
        self.work = self.prefix / "work"
        self.work.mkdir(parents=True)
        (self.work / "to_merge.txt").write_text(
            "".join(f"{y}\t\n" for y in (O1, O2, NO_ROW, C1, GONE1)))
        (self.work / "cascade.json").write_text(json.dumps(
            {"deleted": [GONE2, GONE1], "kept": 1, "iterations": 2}))
        log = ChangeLog(cfgs)
        self.log = log
        os.makedirs(log.directory, exist_ok=True)
        self.taken = []
        for name in (f"ycba.{LABEL}.jsonl", f"ypm.{LABEL}.jsonl"):
            path = os.path.join(log.directory, name)
            Path(path).write_text('{"change": "update", "identifier": "x"}\n')
            self.taken.append(path)
        (self.work / "changes.json").write_text(json.dumps(
            {"changed": {"ycba": ["object/1"]}, "deleted": {}, "taken": self.taken,
             "external": {}}))
        self.out = Path(cfgs.exports_dir) / "updates"

    def export(self, **kw):
        return export_update(self.cfgs, str(self.work), **kw)

    def path(self, suffix):
        return self.out / f"update_{LABEL}{suffix}"

    def text(self, suffix):
        """The file's text, gunzipped when it is gzipped."""
        data = self.path(suffix).read_bytes()
        return (gzip.decompress(data) if suffix.endswith(".gz") else data).decode("utf-8")


@pytest.fixture
def world(tmp_path, monkeypatch):
    return World(tmp_path, monkeypatch)


def jsonl(path):
    with gzip.open(path, "rt") as fh:
        return [json.loads(line) for line in fh]


def operations(text):
    return [op for op in text.split(" ;\n") if op.strip()]


# --- the files ----------------------------------------------------------------------


def test_the_six_files_named_for_the_run(world):
    result = world.export()
    names = sorted(p.name for p in world.out.iterdir())
    assert names == sorted([f"update_{LABEL}.jsonl.gz", f"update_{LABEL}_records.jsonl.gz",
                            f"update_{LABEL}_deletes.txt", f"update_{LABEL}.ru.gz",
                            f"update_{LABEL}_refs.ru.gz", f"update_{LABEL}.json"])
    assert result["files"] == {"marklogic": str(world.path(".jsonl.gz")),
                               "records": str(world.path("_records.jsonl.gz")),
                               "deletes": str(world.path("_deletes.txt")),
                               "discovery": str(world.path(".ru.gz")),
                               "refs": str(world.path("_refs.ru.gz")),
                               "manifest": str(world.path(".json"))}


def test_the_records_file_is_the_built_records_as_they_are(world):
    world.export()
    path = world.path("_records.jsonl.gz")
    with open(path, "rb") as fh:
        assert fh.read(2) == b"\x1f\x8b"
    with gzip.open(path, "rt") as fh:
        text = fh.read()
    lines = text.splitlines()
    assert text == "".join(f"{line}\n" for line in lines)
    rows = world.merged.get_multi([uu(y) for y in world.built])
    # the text the merged export and the LMDB store hold, record by record
    assert lines == [upd_export.dumps(rows[uu(y)]["data"]) for y in world.built]
    records = [json.loads(line) for line in lines]
    assert records == [rows[uu(y)]["data"] for y in world.built]
    # not the MarkLogic mapper's documents
    assert all("json" not in rec for rec in records)
    # the store's key from the record's own id
    keys = [uuid.UUID(rec["id"].rsplit("/", 1)[1]).bytes for rec in records]
    assert keys == [uuid.UUID(uu(y)).bytes for y in world.built]
    # nothing deleted, nothing with no row
    ids = {rec["id"] for rec in records}
    assert not ids & {GONE1, GONE2, NO_ROW}


def test_the_manifest_is_written_last_and_describes_the_files(world, monkeypatch):
    committed = []
    plain = Replacing.commit

    def commit(self):
        # the export's own files, not the work files written beside them
        if os.path.dirname(self.path) == str(world.out):
            committed.append(os.path.basename(self.path))
        plain(self)

    monkeypatch.setattr(Replacing, "commit", commit)
    result = world.export()
    assert committed[-1] == f"update_{LABEL}.json" and len(committed) == 6
    man = json.loads(world.path(".json").read_text())
    assert man["label"] == LABEL
    assert man["created"].endswith("Z")
    others = {k: v for k, v in result["files"].items() if k != "manifest"}
    assert man["files"] == {k: os.path.basename(v) for k, v in others.items()}
    assert man["sizes"] == {k: os.path.getsize(v) for k, v in others.items()}
    assert {k: man[k] for k in ("exported", "export_failures", "discovery_failures",
                                "deleted", "missing")} == \
        {"exported": 3, "export_failures": 0, "discovery_failures": 0, "deleted": 2,
         "missing": 1}
    assert "manifest" not in man["files"] and "manifest" not in man["sizes"]


def test_the_change_logs_wait_for_the_manifest(world, monkeypatch):
    def broken(*a, **kw):
        raise RuntimeError("no manifest")

    monkeypatch.setattr(upd_export, "manifest", broken)
    with pytest.raises(RuntimeError, match="no manifest"):
        world.export()
    assert all(os.path.exists(p) for p in world.taken)
    assert not world.path(".json").exists()
    assert not list(world.out.glob("*.tmp"))


def test_the_jsonl_is_the_marklogic_mappers_documents_for_the_built_records(world):
    world.export()
    lines = jsonl(world.path(".jsonl.gz"))
    mapper = world.cfgs.results["marklogic"]["mapper"]
    expected = []
    for y in world.built:
        row = copy.deepcopy(world.merged.get_multi([uu(y)])[uu(y)])
        expected.append(json.loads(json.dumps(mapper.transform(row, row["data"]["type"]))))
    assert lines == expected
    assert [doc["json"]["id"] for doc in lines] == world.built


def test_the_deletes_file_is_the_cascades_list(world):
    world.export()
    assert world.path("_deletes.txt").read_text() == DELETES


def test_the_discovery_patch_deletes_every_subject_and_inserts_the_qlever_triples(world):
    world.export()
    text = world.text(".ru.gz")
    deletes = [op for op in operations(text) if op.startswith("DELETE")]
    for y in world.built + world.deleted:
        assert any(f"<{y}>" in op for op in deletes), y
    qlever = QleverMapper(world.cfgs.results["marklogic"])
    inserts = "".join(op for op in operations(text) if op.startswith("INSERT DATA"))
    for y in world.built:
        row = copy.deepcopy(world.merged.get_multi([uu(y)])[uu(y)])
        triples = qlever.transform(row)
        assert triples and all(t.startswith(f"<{y}> ") for t in triples)
        for t in triples:
            assert t in inserts
    # nothing for a deleted record or one with no merged row
    assert f"\n<{GONE1}> " not in inserts and f"<{NO_ROW}>" not in text


def test_batches_of_the_discovery_and_refs_patches(world):
    world.export(batch_size=2)
    for suffix in (".ru.gz", "_refs.ru.gz"):
        ops = operations(world.text(suffix))
        # one DELETE for the two deleted, then the three built in two
        # batches: DELETE and INSERT DATA each
        kinds = [op.split("\n", 1)[0] if not op.startswith("PREFIX") else
                 op.split("\n", 1)[1].split(" ", 1)[0] for op in ops]
        assert len(ops) == 5, suffix
        assert [k.split(" ", 1)[0] for k in kinds] == ["DELETE", "DELETE", "INSERT", "DELETE",
                                                       "INSERT"], suffix


def test_the_refs_patch_is_what_the_reference_graph_is_sent(world):
    world.export(batch_size=2)
    sent = []
    graph = ReferenceGraph(world.cfgs)
    graph.batch_size = 2
    graph.client.update = lambda text, timeout=None: sent.append(text)
    lines = built_lines(world.cfgs, world.merged, world.built)
    assert sorted(lines) == sorted(world.built)
    graph.remove(sorted(world.deleted))
    graph.replace([(y, lines[y]) for y in world.built])
    text = world.text("_refs.ru.gz")
    assert text == " ;\n".join(sent) + "\n"
    assert all(op.startswith(PREFIX) for op in sent)
    for y in world.built:
        for line in lines[y]:
            assert line.strip() in text


def test_a_built_yuid_with_no_merged_record_is_missing(world, caplog):
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        result = world.export()
    assert result["missing"] == 1 and result["exported"] == 3
    assert NO_ROW in caplog.text


def test_a_marklogic_mapper_failure_is_an_event_and_counted(world, monkeypatch, caplog):
    mapper = world.cfgs.results["marklogic"]["mapper"]
    plain = mapper.transform

    def transform(record, rectype=None, reference=False):
        if record["data"]["id"] == O2:
            raise ValueError("cannot map")
        return plain(record, rectype, reference)

    monkeypatch.setattr(mapper, "transform", transform)
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        result = world.export()
    assert result["export_failures"] == 1 and result["exported"] == 2
    assert [d["json"]["id"] for d in jsonl(world.path(".jsonl.gz"))] == [O1, C1]
    events = [r for r in caplog.records if r.name == "lux_pipeline.exports"]
    assert events and "errored in marklogic mapper: cannot map" in events[0].getMessage()
    # the discovery patch still has it
    assert f"<{O2}> " in world.text(".ru.gz")


def test_a_qlever_failure_deletes_the_subject_and_inserts_nothing(world, monkeypatch):
    plain = QleverMapper.transform

    def transform(self, record, rectype=None, reference=False):
        if record["data"]["id"] == C1:
            raise ValueError("cannot express")
        return plain(self, record, rectype, reference)

    monkeypatch.setattr(QleverMapper, "transform", transform)
    result = world.export()
    assert result["discovery_failures"] == 1 and result["exported"] == 3
    ops = operations(world.text(".ru.gz"))
    assert any(f"<{C1}>" in op for op in ops if op.startswith("DELETE"))
    inserted = [line for op in ops if op.startswith("INSERT") for line in op.splitlines()]
    assert not any(line.startswith(f"<{C1}> ") for line in inserted)
    # O1's reference to it stays
    assert any(line.startswith(f"<{O1}> ") and f"<{C1}>" in line for line in inserted)


# --- the change logs and reruns -----------------------------------------------------


def test_the_change_logs_are_moved_to_done_after_the_files(world):
    result = world.export()
    done = [os.path.join(world.log.done_directory, os.path.basename(p)) for p in world.taken]
    assert result["change_logs_done"] == done
    assert all(os.path.exists(p) for p in done)
    assert not any(os.path.exists(p) for p in world.taken)
    assert world.log.taken() == []


def test_a_failure_midway_moves_no_change_log_and_leaves_no_file(world, monkeypatch):
    def broken(*a, **kw):
        raise RuntimeError("the merged cache went away")

    monkeypatch.setattr(upd_export, "built_lines", broken)
    with pytest.raises(RuntimeError, match="went away"):
        world.export()
    assert all(os.path.exists(p) for p in world.taken)
    assert not (world.work / EXPORT_FILE).exists()
    assert list(world.out.iterdir()) == []


def test_a_rerun_rewrites_the_files(world):
    first = world.export()
    ru = world.text(".ru.gz")
    world.path(".ru.gz").write_text("junk")
    world.path("_deletes.txt").unlink()
    records = world.path("_records.jsonl.gz").read_bytes()
    world.path("_records.jsonl.gz").write_bytes(b"junk")
    world.path(".json").write_text("junk")
    again = world.export()
    assert world.text(".ru.gz") == ru
    assert world.path("_deletes.txt").read_text() == DELETES
    assert gzip.decompress(world.path("_records.jsonl.gz").read_bytes()) == \
        gzip.decompress(records)
    man = json.loads(world.path(".json").read_text())
    assert man["sizes"]["records"] == world.path("_records.jsonl.gz").stat().st_size
    # the change logs went to done the first time: found there
    assert again["change_logs_done"] == first["change_logs_done"]
    assert not list(world.out.glob("*.tmp"))


def test_export_json_holds_the_counts(world):
    result = world.export()
    on_disk = json.loads((world.work / EXPORT_FILE).read_text())
    assert on_disk == result
    assert on_disk["files"]["records"] == str(world.path("_records.jsonl.gz"))
    assert on_disk["files"]["manifest"] == str(world.path(".json"))
    assert {k: on_disk[k] for k in ("exported", "export_failures", "discovery_failures",
                                    "deleted", "missing")} == \
        {"exported": 3, "export_failures": 0, "discovery_failures": 0, "deleted": 2,
         "missing": 1}


def test_a_work_dir_not_under_an_update_prefix_is_labelled_with_the_time(world):
    other = world.work.parent.parent / "elsewhere" / "work"
    other.mkdir(parents=True)
    for name in ("to_merge.txt", "cascade.json", "changes.json"):
        (other / name).write_text((world.work / name).read_text())
    result = export_update(world.cfgs, str(other))
    name = os.path.basename(result["files"]["refs"])
    assert name.startswith("update_") and name.endswith("_refs.ru.gz")
    assert LABEL not in name


def test_nothing_built_or_deleted_still_writes_the_six_files(world):
    (world.work / "to_merge.txt").write_text("")
    (world.work / "cascade.json").write_text(json.dumps({"deleted": []}))
    result = world.export()
    assert result["exported"] == 0 and result["deleted"] == 0
    assert jsonl(world.path(".jsonl.gz")) == []
    assert jsonl(world.path("_records.jsonl.gz")) == []
    man = json.loads(world.path(".json").read_text())
    assert man["exported"] == 0 and man["sizes"]["deletes"] == 0
    for suffix in ("_deletes.txt", ".ru.gz", "_refs.ru.gz"):
        assert world.text(suffix) == ""


# --- the step ---------------------------------------------------------------------------


def test_lux_update_step_export(world, monkeypatch):
    monkeypatch.setattr(runtime, "get_configs", lambda *a, **kw: world.cfgs)
    prefix = str(world.prefix / "export")
    code = entry.run(["update", "--step", "export", "--work-dir", str(world.work),
                      "--prefix", prefix])
    assert code == 0
    rec = Run(prefix).record()
    assert rec["step"] == "export" and rec["exit"] == 0
    assert rec["counts"]["exported"] == 3
    assert rec["exports"]["refs"] == str(world.path("_refs.ru.gz"))
    assert rec["exports"]["records"] == str(world.path("_records.jsonl.gz"))
    assert rec["exports"]["manifest"] == str(world.path(".json"))
    assert (world.work / EXPORT_FILE).exists()
