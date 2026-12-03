"""Record fixes (docs/artifacts.md, "Record edits: `record_fixes`", item 7):
the store compiled from its members (`artifacts/stores.RecordFixes`), the
sheet's Fixes tab as its first member (`SheetArtifact.fix_rows`), the rows
a record gets and their application (`process/utils/record_fixes.py`,
`Mapper.apply_record_fixes` as the last step of `post_mapping`, the merged
mapper's by YUID with ``UNLINK`` resolved through the idmap), and the rows
`lux show` lists. Replaces `Mapper.process_xpath_fixes`, which read
``xpath_fixes.json`` in every mapper's ``__init__``. On the W00
installation, no database."""

import json
import logging
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline import records
from lux_pipeline.artifacts import cache as artifact_cache
from lux_pipeline.artifacts.base import ArtifactError
from lux_pipeline.artifacts.stores import FixesStore, fix_row_problem, typed_argument
from lux_pipeline.cli import sheets as sheets_cli
from lux_pipeline.cli.show import summary_lines
from lux_pipeline.process.base.mapper import Mapper
from lux_pipeline.process.utils import record_fixes
from lux_pipeline.process.utils.record_fixes import apply, lookup_keys, rows_for
from lux_pipeline.sources.lux.final.mapper import Cleaner
from webui_fixtures import make_configs, make_installation, seed_records

AAT = "http://vocab.getty.edu/aat/"
ULAN = "http://vocab.getty.edu/ulan/"
YCBA = "https://ycba-lux.s3.amazonaws.com/v3/"
SOURCES = ("ycba", "aat", "ulan")
NAME = "/identified_by[classified_as/id='http://vocab.getty.edu/aat/300404670']/content"


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.setattr(artifact_cache, "_warned", set())
    monkeypatch.delenv(artifact_cache.WARNINGS_ENV, raising=False)
    monkeypatch.setattr(record_fixes, "_stores", {})


def row(source="ycba", identifier="obj/1", path="/_label", operation="UPDATE", argument="fixed",
        **extra):
    return {"source": source, "identifier": identifier, "class": "", "equivalent": "",
            "path": path, "operation": operation, "argument": argument, **extra}


def member(name, rows):
    return {"name": name, "type": "artifact", "generatorClass": "artifact_fixtures.Fixed",
            "files": [f"{name}.json"], "rows": rows}


def store_record(members):
    return {"name": "record_fixes", "type": "artifact",
            "generatorClass": "lux_pipeline.artifacts.stores.RecordFixes",
            "files": ["record_fixes.lmdb"], "artifacts": members}


def install(tmp_path, *records_):
    root = make_installation(tmp_path, sources=SOURCES)
    for rec in records_:
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec))
    return root


def made(tmp_path, *members):
    """An installation with `members` (``(name, rows)``) and the store
    compiled from them; returns the artifacts cache."""
    root = install(tmp_path, *(member(n, r) for n, r in members),
                   store_record([n for n, _ in members]))
    cache = make_configs(root, sources=SOURCES).artifacts_cache
    for name in cache.make_order([n for n, _ in members]):
        cache.make(name)
    return cache


def read(cache):
    return FixesStore(cache.path("record_fixes"))


# --- compiling ---------------------------------------------------------------------------------


def test_rows_are_compiled_typed_and_keyed(tmp_path):
    cache = made(tmp_path, ("m", [
        row(),
        row(identifier="", equivalent=f"{AAT}1 https://vocab.getty.edu/page/aat/2"),
        row(source="merged", identifier="", equivalent=ULAN + "500000001-agent", path=NAME,
            argument='"quoted"'),
        row(source="*", identifier="", equivalent=AAT + "3", path="/equivalent", operation="append",
            argument='{"id": "http://vocab.getty.edu/aat/4", "type": "Type"}'),
        row(path="/dimension/value", argument="12.5"),
        row(path="/", operation="DELETE", argument=""),
    ]))
    s = read(cache)
    first = s.get("ycba:obj/1")
    assert [r["n"] for r in first] == [0, 4, 5]
    assert first[0] == {"n": 0, "source": "ycba", "identifier": "obj/1", "path": "/_label",
                        "operation": "UPDATE", "argument": "fixed",
                        "origin": {"artifact": "m", "row": 1}}
    assert first[1]["argument"] == 12.5 and "argument" not in first[2]
    # one key per equivalent, each made canonical; the row is the same under both
    assert s.get(f"uri:{AAT}1") == s.get(f"uri:{AAT}2")
    assert s.get(f"uri:{AAT}1")[0]["equivalent"] == [AAT + "1", AAT + "2"]
    merged = s.get(f"uri:{ULAN}500000001")[0]
    assert merged["argument"] == "quoted" and merged["source"] == "merged"
    assert s.get(f"uri:{AAT}3")[0]["argument"] == {"id": AAT + "4", "type": "Type"}
    assert s.get(f"uri:{AAT}3")[0]["operation"] == "APPEND"
    assert s.meta()["members"]["m"]["rows"] == 6
    assert cache.entry("record_fixes")["files"][0]["rows"] == 6
    s.close()


BROKEN = "/created_by/part/carried_out_by[id='https://lux.collections.yale.edu/data/person/1'"


def test_a_bad_row_is_left_out_and_the_store_made_with_the_rest(tmp_path, caplog):
    """A sheet curated by hand: one mistake (row 101 of the live sheet, a
    predicate never closed) must not hold back every other fix."""
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        cache = made(tmp_path, ("m", [row(), row(identifier="obj/2", path=BROKEN, operation="DELETE",
                                                 argument=""), row(identifier="obj/3", argument="")]))
    assert "record_fixes: m row 2 left out: path" in caplog.text
    assert "record_fixes: m row 3 left out: UPDATE needs an argument" in caplog.text
    assert "2 bad rows left out, made with the other 1" in caplog.text
    s = read(cache)
    assert len(s) == 1 and s.get("ycba:obj/1")[0]["argument"] == "fixed"
    assert s.meta()["members"]["m"]["bad"] == 2 and s.meta()["left out"] == 2
    s.close()
    entry = cache.entry("record_fixes")
    assert [o["origin"] for o in entry["left_out"]] == ["m row 2", "m row 3"]
    assert "does not parse" in entry["left_out"][0]["problem"]
    # a warning until it is made without them; an error never
    level, why = cache.stale("record_fixes")
    assert level == "warning" and why.startswith("2 left out when it was made, the first m row 2: ")


def test_a_store_made_without_rows_left_out_has_no_left_out(tmp_path):
    cache = made(tmp_path, ("m", [row()]))
    assert "left_out" not in cache.entry("record_fixes")
    assert cache.stale("record_fixes") is None


def test_with_no_good_row_nothing_is_made(tmp_path):
    with pytest.raises(ArtifactError, match=r"record_fixes: no good row; 1 bad, the first m row 1: "
                                            r"UPDATE needs an argument"):
        made(tmp_path, ("m", [row(argument="")]))


def test_unconfigured_sources_and_uncanonical_uris_are_left_out_with_a_warning(tmp_path, caplog):
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        cache = made(tmp_path, ("m", [
            row(source="lux", identifier="7f581f7a"),
            row(identifier="", equivalent="http://www.wikidata.org/entity/Q1"),
            row(identifier="", equivalent=f"http://www.wikidata.org/entity/Q1 {AAT}1"),
            row(path="/part_of", operation="UNLINK", argument="http://example.org/x"),
        ]))
    assert "1 rows left out, their source is not configured: m row 1" in caplog.text
    assert "3 rows left out, a URI the configuration cannot make canonical: m row 2, m row 3, " \
           "m row 4" in caplog.text
    s = read(cache)
    # the row with one canonical equivalent of two is kept, under that one
    assert len(s) == 1 and s.get(f"uri:{AAT}1")[0]["equivalent"] == [AAT + "1"]
    assert s.meta()["members"]["m"] == {"rows": 1, "bad": 0, "source not configured": 1,
                                        "not canonical": 3}
    # the rows dropped whole are listed in the manifest; the one kept under
    # its canonical equivalent is not
    assert [o["origin"] for o in cache.entry("record_fixes")["left_out"]] == [
        "m row 1", "m row 2", "m row 4"]
    s.close()


def test_members_are_applied_in_order_and_a_shared_path_is_a_warning(tmp_path, caplog):
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        cache = made(tmp_path, ("a", [row(argument="first")]), ("b", [row(argument="second")]))
    assert "1 paths of a record changed by two members" in caplog.text
    rows = read(cache).get("ycba:obj/1")
    assert [(r["n"], r["argument"], r["origin"]["artifact"]) for r in rows] == [
        (0, "first", "a"), (1, "second", "b")]


@pytest.mark.parametrize("text,path,value", [
    ("plain", "/_label", "plain"),
    ('"12"', "/dimension/value", "12"),
    ("12", "/dimension/value", 12.0),
    ("12", "/_label", "12"),
    ('{"a": 1}', "/x", {"a": 1}),
    ("", "/x", None),
    (None, "/x", None),
    ({"a": 1}, "/x", {"a": 1}),
])
def test_typed_argument(text, path, value):
    assert typed_argument(text, path) == value


def test_an_argument_that_is_not_json():
    with pytest.raises(ValueError):
        typed_argument("{not json}", "/x")


def checked(**kw):
    r = {k: v for k, v in row(**kw).items() if v != ""}
    r["operation"] = r.get("operation", "").upper()
    return fix_row_problem(r)


@pytest.mark.parametrize("kw,problem", [
    ({}, None),
    ({"operation": "MOVE"}, "operation 'MOVE' is not one of"),
    ({"identifier": ""}, "neither identifier nor equivalent"),
    ({"source": ""}, "no source"),
    ({"source": "*"}, "source * rows are found by their equivalent"),
    ({"path": "_label"}, "does not start with /"),
    ({"path": "/a[["}, "does not parse"),
    ({"path": "/", "operation": "UPDATE"}, "only DELETE takes the whole record"),
    ({"path": "/", "operation": "DELETE"}, None),
    ({"operation": "APPEND", "path": "/a/b[1]"}, "must end in a property name"),
    ({"operation": "UNLINK", "argument": ""}, "UNLINK needs an argument"),
    ({"class": "Nonsense"}, "class: Nonsense is not a Linked Art class"),
    ({"class": "Person"}, None),
    ({"extra": 1}, "unknown fields extra"),
])
def test_fix_row_problems(kw, problem):
    got = checked(**kw)
    assert got == problem if problem is None else problem in got


# --- the rows a record gets --------------------------------------------------------------------


class Rows:
    """A stand-in store: ``{key: rows}``."""

    def __init__(self, entries):
        self.entries = entries

    def get_many(self, keys):
        return {k: self.entries[k] for k in keys if k in self.entries}


def stored(n, source="ycba", **kw):
    return {"n": n, "source": source, "path": "/_label", "operation": "UPDATE",
            "argument": f"r{n}", "origin": {"artifact": "m"}, **kw}


def test_lookup_keys_are_the_identifier_and_every_uri():
    data = {"id": YCBA + "obj/1", "equivalent": [{"id": AAT + "1"}, {"id": YCBA + "obj/1"}]}
    assert lookup_keys("ycba", "obj/1##quaHumanMadeObject", data) == [
        "ycba:obj/1", f"uri:{YCBA}obj/1", f"uri:{AAT}1"]


def test_rows_for_a_source_or_any_of_the_class_once_in_order():
    data = {"id": YCBA + "obj/1", "type": "HumanMadeObject",
            "equivalent": [{"id": AAT + "1"}, {"id": AAT + "2"}]}
    both = stored(1, equivalent=[AAT + "1", AAT + "2"])
    store = Rows({"ycba:obj/1": [stored(3)],
                  f"uri:{AAT}1": [both, stored(0, source="*"), stored(5, source="aat")],
                  f"uri:{AAT}2": [both, stored(2, **{"class": "Person"}),
                                  stored(4, **{"class": "HumanMadeObject"})]})
    assert [r["n"] for r in rows_for(store, "ycba", "obj/1", data)] == [0, 1, 3, 4]


def test_apply_runs_every_operation_and_delete_slash_drops():
    data = {"id": "r", "type": "Place", "_label": "x",
            "part_of": [{"id": AAT + "1", "type": "Place"}, {"id": AAT + "2", "type": "Place"}]}
    out = apply(data, [stored(0), stored(1, path="/part_of", operation="UNLINK", argument=AAT + "1"),
                       stored(2, path="/equivalent", operation="APPEND",
                              argument={"id": AAT + "9", "type": "Place"})])
    assert out == {"id": "r", "type": "Place", "_label": "r0",
                   "part_of": [{"id": AAT + "2", "type": "Place"}],
                   "equivalent": [{"id": AAT + "9", "type": "Place"}]}
    assert apply(data, [stored(0), stored(1, path="/", operation="DELETE")]) is None


# --- applied as a record is mapped -------------------------------------------------------------


def built(tmp_path, rows, store=True):
    records_ = [member("m", rows)] + ([store_record(["m"])] if store else [])
    root = install(tmp_path, *records_)
    if store:
        cache = make_configs(root, sources=SOURCES).artifacts_cache
        cache.make("m")
        cache.make("record_fixes")
    cfgs = make_configs(root, instantiate=True, sources=SOURCES)
    cfgs.results["merged"]["reconciler"] = SimpleNamespace(reconcile=lambda recid, kind: [])
    return cfgs


def a_ycba_record(n=1):
    return {"identifier": f"obj/{n}", "data": {"id": YCBA + f"obj/{n}", "type": "HumanMadeObject",
                                               "_label": "a thing"}}


def test_a_mapped_record_gets_its_fixes_and_is_stored_with_them(tmp_path):
    cfgs = built(tmp_path, [row(), row(source="*", identifier="", equivalent=YCBA + "obj/1",
                                       path="/referred_to_by", operation="APPEND",
                                       argument='{"type": "LinguisticObject", "content": "note"}')])
    src = cfgs.internal["ycba"]
    out = src["acquirer"].do_post_map(a_ycba_record(), "HumanMadeObject", True)
    assert out["data"]["_label"] == "fixed"
    assert out["data"]["referred_to_by"] == [{"type": "LinguisticObject", "content": "note"}]
    assert src["recordcache"]["obj/1"]["data"]["_label"] == "fixed"
    # another record, and another source's record with the same identifier, get nothing
    assert src["acquirer"].do_post_map(a_ycba_record(2), "HumanMadeObject", False)[
        "data"]["_label"] == "a thing"


def test_delete_slash_drops_the_record(tmp_path):
    cfgs = built(tmp_path, [row(source="aat", identifier="300000001", path="/", operation="DELETE",
                                argument="")])
    src = cfgs.external["aat"]
    rec = {"identifier": "300000001", "data": {"id": AAT + "300000001", "type": "Type"}}
    assert src["acquirer"].do_post_map(rec, "Type", True) is None
    assert src["recordcache"]["300000001##quaType"] is None


def test_without_a_store_nothing_changes_and_it_says_so_once(tmp_path, caplog):
    cfgs = built(tmp_path, [row()], store=False)
    src = cfgs.internal["ycba"]
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        for n in (1, 1):
            assert src["acquirer"].do_post_map(a_ycba_record(n), "HumanMadeObject", False)[
                "data"]["_label"] == "a thing"
    assert caplog.text.count("no record_fixes artifact in the configuration") == 1


def test_no_mapper_reads_the_fixes_file(tmp_path):
    """The sheet's ``xpath_fixes.json`` is applied only through the store,
    and no mapper opens the idmap or a file for it in ``__init__``."""
    cfgs = built(tmp_path, [row()], store=False)
    Path(cfgs.data_dir, "xpath_fixes.json").write_text(json.dumps([row()]))
    assert not hasattr(cfgs.internal["ycba"]["mapper"], "xpath_fixes")
    rec = cfgs.internal["ycba"]["mapper"].post_mapping(a_ycba_record(), "HumanMadeObject")
    assert rec["data"]["_label"] == "a thing"


def a_cleaner(cfgs, idmap):
    """The merged mapper without its ``__init__`` (which needs wikimedia's
    caches): only what `apply_record_fixes` reads."""
    m = object.__new__(Cleaner)
    m.configs, m.name, m.debug, m.idmap = cfgs, "merged", False, idmap
    return m


def test_the_merged_record_by_yuid_and_by_equivalent_and_unlink_by_yuid(tmp_path):
    uu = "0" * 35 + "1"
    parent = "https://lux.collections.yale.edu/data/concept/" + "0" * 35 + "2"
    cfgs = built(tmp_path, [
        row(source="merged", identifier=uu),
        row(source="merged", identifier="", equivalent=AAT + "300000001", path="/broader",
            operation="UNLINK", argument=AAT + "300000002", **{"class": "Type"}),
        row(source="ycba", identifier=uu, argument="not for merged"),
    ])
    idmap = {cfgs.make_qua(AAT + "300000002", "Type"): parent}
    rec = {"yuid": uu, "identifier": "some member's",
           "data": {"id": "https://lux.collections.yale.edu/data/concept/" + uu, "type": "Type",
                    "_label": "x", "equivalent": [{"id": AAT + "300000001", "type": "Type"}],
                    "broader": [{"id": parent, "type": "Type"},
                                {"id": parent[:-1] + "3", "type": "Type"}]}}
    out = a_cleaner(cfgs, idmap).apply_record_fixes(rec)
    assert out["data"]["_label"] == "fixed"
    assert out["data"]["broader"] == [{"id": parent[:-1] + "3", "type": "Type"}]
    # a source's mapper resolves nothing: its references are external URIs
    assert Mapper.resolve_yuid(None, AAT + "300000002", "Type") is None


# --- the sheet as the first member ---------------------------------------------------------------


SHEET = {"name": "google_sheets", "type": "artifact",
         "generatorClass": "lux_pipeline.artifacts.sheets.SheetArtifact",
         "files": ["sameAs/google.csv", "differentFrom/google.csv", "xpath_fixes.json",
                   "replacements.json", "parenthetical_places.json"]}


def test_the_sheets_fixes_tab_makes_the_store(tmp_path):
    import csv
    root = install(tmp_path, SHEET, store_record(["google_sheets"]))
    tabs = tmp_path / "tabs"
    tabs.mkdir()
    for name, rows in {"Same As": [], "Different From": [],
                       "Fixes": [["ycba", "obj/1", "HumanMadeObject", "", "/_label", "update", "fixed"],
                                 [], ["ycba", "obj/2", "", "", "/", "DELETE"]]}.items():
        with open(tabs / f"{name}.csv", "w", newline="") as fh:
            csv.writer(fh).writerows([["A", "B"], *rows])
    cfgs = make_configs(root, sources=SOURCES)
    sheets_cli.make_artifact(cfgs, str(tabs))
    # lux sheets made the store after the sheet (make_order)
    s = FixesStore(cfgs.artifacts_cache.path("record_fixes"))
    assert s.get("ycba:obj/1")[0]["origin"] == {"artifact": "google_sheets", "row": 2}
    assert s.get("ycba:obj/1")[0]["operation"] == "UPDATE"
    assert s.get("ycba:obj/2")[0]["origin"] == {"artifact": "google_sheets", "row": 4}
    s.close()


# --- lux show ------------------------------------------------------------------------------------


def test_journey_and_lux_show_list_the_rows_a_record_got(tmp_path):
    root = tmp_path / "inst"
    seeded = seed_records(make_configs(root, instantiate=True))
    uu = seeded["ycba"]["uuid"]
    for rec in (member("m", [row(identifier="object/1"), row(source="merged", identifier=uu,
                                                              argument="merged fix")]),
                store_record(["m"])):
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec))
    cache = make_configs(root).artifacts_cache
    cache.make("m")
    cache.make("record_fixes")
    cfgs = make_configs(root, instantiate=True)
    ref = records.resolve(cfgs, seeded["ycba"]["uri"])
    j = records.journey(cfgs, ref)
    assert {k: [r["n"] for r in v] for k, v in j["fixes"].items()} == {"ycba": [0], "merged": [1]}
    lines = summary_lines(j)
    assert "  fixes        1 row(s) for merged" in lines
    assert "                 m row 2: UPDATE /_label merged fix" in lines
