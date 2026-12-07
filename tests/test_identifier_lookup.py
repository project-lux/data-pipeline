"""A library record's ``ils:yul:`` number adds ``about`` links to YCBA's
objects and exhibitions: the `IdentifierLookup` rule
(lux_pipeline/rules/identifiers.py) and its tables, copied in from YCBA's
``ils-objs.csv`` and ``ils-exhs.csv`` (`artifacts.copied.TableFile`), or
downloaded from YCBA's bucket (`artifacts.copied.TableDownload`). On the
W00 installation; no database; a download from a server on 127.0.0.1."""

import http.server
import json
import sys
import threading
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline import config_store
from lux_pipeline.artifacts import cache as artifact_cache
from lux_pipeline.artifacts.copied import TableDownload, TableFile, table_file_rows
from lux_pipeline.artifacts.stores import TableStore
from lux_pipeline.process.utils import rules as rule_utils
from lux_pipeline.rules.identifiers import IdentifierLookup
from webui_fixtures import make_configs, make_installation

SOURCES = ("ycba", "aat", "ils")
YCBA = "https://ycba-lux.s3.amazonaws.com/v3/"
OBJ1, OBJ2 = YCBA + "object/90/90b2.json", YCBA + "object/a7/a77f.json"
EXH = YCBA + "activity/3e/3e10.json"
NODE = "https://linked-art.library.yale.edu/node/"
CLASSES = ["LinguisticObject", "VisualItem", "Set"]


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.setattr(artifact_cache, "_warned", set())
    monkeypatch.delenv(artifact_cache.WARNINGS_ENV, raising=False)
    monkeypatch.setattr(rule_utils, "_stores", {})


def rule(table, cls, **extra):
    return {"name": table, "type": "rule",
            "ruleClass": "lux_pipeline.rules.identifiers.IdentifierLookup",
            "table": table, "sources": ["ils"], "classes": CLASSES,
            "prefix": "ils:yul:", "referenceType": cls, **extra}


FILES = {"name": "ils_ycba_links", "type": "artifact",
         "generatorClass": "lux_pipeline.artifacts.copied.TableFile",
         "files": ["ils-objs.csv", "ils-exhs.csv"],
         "tables": {"ils-objs.csv": "ils_ycba_objects", "ils-exhs.csv": "ils_ycba_exhibitions"}}
STORE = {"name": "rule_tables", "type": "artifact",
         "generatorClass": "lux_pipeline.artifacts.stores.RuleTables",
         "files": ["rule_tables.lmdb"], "artifacts": ["ils_ycba_links"]}
OBJS = f"583000,{OBJ1},{OBJ2},,\n8559851,{OBJ1}\n,{OBJ2}\n777,http://elsewhere.org/x\n"
EXHS = f"583000,{EXH},,\n"


def install(tmp_path, *records, objs=OBJS):
    root = make_installation(tmp_path, sources=SOURCES)
    for rec in records:
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec))
    cfgs = make_configs(root, sources=SOURCES)
    Path(cfgs.data_dir, "ils-objs.csv").write_text(objs)
    Path(cfgs.data_dir, "ils-exhs.csv").write_text(EXHS)
    return root, cfgs


def made(tmp_path, *more):
    root, cfgs = install(tmp_path, rule("ils_ycba_objects", "HumanMadeObject"),
                         rule("ils_ycba_exhibitions", "Activity"), FILES, STORE, *more)
    cache = cfgs.artifacts_cache
    for name in cache.make_order(["ils_ycba_links"]):
        cache.make(name)
    return root, cache


def work(number="583000", typ="LinguisticObject", **extra):
    return {"id": NODE + "w1", "type": typ, "_label": "A book",
            "identified_by": [{"type": "Identifier", "content": "yale:1"},
                              {"type": "Identifier", "content": f"ils:yul:{number}"},
                              {"type": "Identifier", "content": "ils:yul:mfhd:1"}], **extra}


def mapped(src, data):
    out = src["mapper"].transform({"identifier": "w1", "data": data}, data["type"])
    return src["acquirer"].do_post_map(out, data["type"], False)["data"]


def test_csv_tables_are_a_key_and_its_values(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text(OBJS)
    assert list(table_file_rows(str(path))) == [
        ({"line": 1}, "583000", [OBJ1, OBJ2]), ({"line": 2}, "8559851", [OBJ1]),
        ({"line": 4}, "777", ["http://elsewhere.org/x"])]


def test_the_files_are_the_tables_and_bad_rows_are_left_out(tmp_path):
    _, cache = made(tmp_path)
    entry = cache.entry("ils_ycba_links")
    assert [f["rows"] for f in entry["files"]] == [3, 1]
    s = TableStore(cache.path("rule_tables"))
    assert s.get("ils_ycba_objects:583000") == {
        "value": [OBJ1, OBJ2], "origin": {"artifact": "ils_ycba_links", "file": "ils-objs.csv",
                                          "line": 1}}
    assert s.get("ils_ycba_exhibitions:583000")["value"] == [EXH]
    assert s.get("ils_ycba_objects:777") is None
    s.close()
    [left] = cache.entry("rule_tables")["left_out"]
    assert left["problem"] == "http://elsewhere.org/x cannot be made canonical"


def test_a_library_work_gets_its_ycba_objects_and_exhibitions(tmp_path):
    root, _ = made(tmp_path)
    src = make_configs(root, instantiate=True, sources=SOURCES).internal["ils"]
    about = [{"id": "http://vocab.getty.edu/aat/300000001", "type": "Type"}]
    data = mapped(src, work(about=about))
    assert [(r["id"], r["type"]) for r in data["about"]] == [
        (about[0]["id"], "Type"), (EXH, "Activity"), (OBJ1, "HumanMadeObject"),
        (OBJ2, "HumanMadeObject")]
    assert [r["id"] for r in mapped(src, work("8559851"))["about"]] == [OBJ1]
    assert "about" not in mapped(src, work("1"))
    # not its classes
    assert "about" not in mapped(src, work(typ="HumanMadeObject"))


def test_the_library_mapper_reads_no_file(tmp_path):
    root, _ = install(tmp_path)
    src = make_configs(root, instantiate=True, sources=SOURCES).internal["ils"]
    assert not hasattr(src["mapper"], "ycbaobjs")
    assert "about" not in mapped(src, work())
    pkg = Path(__file__).parent.parent / "lux_pipeline" / "sources"
    assert not [p for p in pkg.rglob("*.py") if "ils-objs.csv" in p.read_text()]


@pytest.mark.parametrize("mode, have, ids", [
    ("append", [{"id": OBJ1, "type": "HumanMadeObject"}], [OBJ1, OBJ2]),
    ("replace", [{"id": EXH, "type": "Activity"}], [OBJ1, OBJ2]),
    ("add_if_none", [{"id": EXH, "type": "Activity"}], [EXH]),
    ("add_if_none", None, [OBJ1, OBJ2]),
])
def test_modes(mode, have, ids):
    r = IdentifierLookup(rule("t", "HumanMadeObject", mode=mode), None)
    data = work(**({"about": have} if have else {}))
    assert r.keys(data) == ("583000",)
    r.apply(data, {"583000": [OBJ1, OBJ2]})
    assert [x["id"] for x in data["about"]] == ids


def test_another_property():
    r = IdentifierLookup(rule("t", "HumanMadeObject", property="shows"), None)
    data = work()
    assert r.apply(data, {"583000": [OBJ1]}) == "shows: 1 HumanMadeObject"
    assert data["shows"] == [{"id": OBJ1, "type": "HumanMadeObject"}]


def test_record_problems(tmp_path):
    root, cfgs = install(tmp_path, STORE)
    good = rule("ils_ycba_objects", "HumanMadeObject")
    assert config_store.rule_problems("ils_ycba_objects", good, cfgs) == []
    found = config_store.rule_problems("ils_ycba_objects", {
        **{k: v for k, v in good.items() if k != "prefix"}, "referenceType": "Nothing",
        "mode": "sometimes", "colour": "red"}, cfgs)
    assert "mode should be one of append, replace, add_if_none, not 'sometimes'" in found
    assert "prefix is required by IdentifierLookup" in found
    assert "referenceType: Nothing is not a Linked Art class" in found
    assert any(p.startswith("warning: colour is not a key of IdentifierLookup") for p in found)


def test_table_file_record_problems(tmp_path):
    assert TableFile.record_problems(FILES) == []
    assert "tables names no table for ils-exhs.csv" in TableFile.record_problems(
        {**FILES, "tables": {"ils-objs.csv": "x"}})
    assert "tables should be {file: table name}" in TableFile.record_problems(
        {**FILES, "tables": ["x"]})
    _, cfgs = install(tmp_path, FILES)
    assert config_store.artifact_problems("ils_ycba_links", FILES, cfgs) == []


# --- the tables downloaded (YCBA's S3 bucket) -------------------------------------------------


@pytest.fixture
def served(tmp_path):
    """``(directory, base URL)``: files put in the directory are served."""
    root = tmp_path / "served"
    root.mkdir()

    class Quiet(http.server.SimpleHTTPRequestHandler):
        def __init__(self, *a, **kw):
            super().__init__(*a, directory=str(root), **kw)

        def log_message(self, *a):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Quiet)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield root, f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()
    server.server_close()


def download(base):
    return {**FILES, "generatorClass": "lux_pipeline.artifacts.copied.TableDownload",
            "input_files": {"records": [
                {"url": f"{base}/ils-objs-updated.csv", "path": "ils-objs.csv"},
                {"url": f"{base}/ils-exhs-updated.csv", "path": "ils-exhs.csv"}]},
            "note": "from YCBA", "maxAgeDays": 30}


def test_downloaded_tables_are_the_same_tables(tmp_path, served):
    root, base = served
    (root / "ils-objs-updated.csv").write_text(OBJS.replace("583000", "995830003408651"))
    (root / "ils-exhs-updated.csv").write_text(EXHS.replace("583000", "995830003408651"))
    rec = download(base)
    root, cfgs = install(tmp_path, rule("ils_ycba_objects", "HumanMadeObject"),
                         rule("ils_ycba_exhibitions", "Activity"), rec, STORE)
    assert config_store.artifact_problems("ils_ycba_links", rec, cfgs) == []
    cache = cfgs.artifacts_cache
    for name in cache.make_order(["ils_ycba_links"]):
        cache.make(name)
    entry = cache.entry("ils_ycba_links")
    assert entry["generator"] == "lux_pipeline.artifacts.copied.TableDownload"
    assert [(f["path"], f["rows"]) for f in entry["files"]] == [
        ("ils-objs.csv", 3), ("ils-exhs.csv", 1)]
    assert entry["from"] == {"note": "from YCBA"}
    # nothing read from data_dir
    assert Path(cfgs.data_dir, "ils-objs.csv").read_text() == OBJS
    s = TableStore(cache.path("rule_tables"))
    assert s.get("ils_ycba_objects:995830003408651")["value"] == [OBJ1, OBJ2]
    assert s.get("ils_ycba_exhibitions:995830003408651")["origin"] == {
        "artifact": "ils_ycba_links", "file": "ils-exhs.csv", "line": 1}
    assert s.get("ils_ycba_objects:583000") is None
    s.close()
    src = make_configs(root, instantiate=True, sources=SOURCES).internal["ils"]
    assert [r["id"] for r in mapped(src, work("995830003408651"))["about"]] == [EXH, OBJ1, OBJ2]


def test_a_downloaded_table_that_is_not_one_is_refused(tmp_path, served):
    root, base = served
    (root / "ils-objs-updated.csv").write_text(OBJS)
    (root / "ils-exhs-updated.csv").write_text("[1, 2]")
    rec = {**download(base), "files": ["ils-objs.csv", "ils-exhs.json"],
           "tables": {"ils-objs.csv": "ils_ycba_objects", "ils-exhs.json": "ils_ycba_exhibitions"}}
    rec["input_files"]["records"][1]["path"] = "ils-exhs.json"
    _, cfgs = install(tmp_path, rec)
    with pytest.raises(Exception, match="a JSON table is one object"):
        cfgs.artifacts_cache.make("ils_ycba_links")
    assert cfgs.artifacts_cache.entry("ils_ycba_links") is None


def test_table_download_record_problems():
    rec = download("http://127.0.0.1:1")
    assert TableDownload.record_problems(rec) == []
    assert "tables names no table for ils-exhs.csv" in TableDownload.record_problems(
        {**rec, "tables": {"ils-objs.csv": "x"}})
    assert any(p.startswith("files: ils-objs.txt is not a .json or .csv")
               for p in TableDownload.record_problems({**rec, "files": ["ils-objs.txt"]}))
