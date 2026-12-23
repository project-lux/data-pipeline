"""Pairs (docs/artifacts.md, "Pairs", item 9): the same-as and
different-from pairs as a compiled store (`artifacts/stores/pairs.Pairs`), its
members (`artifacts/pairs.PairFile` for a file made outside the pipeline,
the sheet's two tabs: tests/test_artifact_sheets.py), what reads it (the
merged source's `GlobalReconciler`, every mapper's `trash_different_from`
through it, identify's `load_diff_pairs`), and the pairs `lux show`
lists. On the W00
installation, no database."""

import json
import logging
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline import records
from lux_pipeline.config_checks import ArtifactCheck
from lux_pipeline.config_store import ConfigRecords, errors_only
from lux_pipeline.artifacts import cache as artifact_cache
from lux_pipeline.artifacts.stores import base as store_base
from lux_pipeline.artifacts.base import ArtifactError
from lux_pipeline.artifacts.pairs import PairFile, csv_pairs
from lux_pipeline.artifacts.stores.pairs import PairsStore, pair_key
from lux_pipeline.cli.show import summary_lines
from lux_pipeline.process import identity_resolver as ir
from lux_pipeline.process.base.mapper import Mapper
from lux_pipeline.artifacts.stores import pairs
from lux_pipeline.sources.lux.final.reconciler import GlobalReconciler
from webui_fixtures import INTERNAL_URI, make_configs, make_installation, seed_records

AAT = "http://vocab.getty.edu/aat/"
ULAN = "http://vocab.getty.edu/ulan/"
SOURCES = ("ycba", "aat", "ulan")
PAIR_FILE = "lux_pipeline.artifacts.pairs.PairFile"


def pair_file(name, relation, *files, **extra):
    return {"name": name, "type": "artifact", "generatorClass": PAIR_FILE,
            "relation": relation, "files": list(files), "maxAgeDays": None, **extra}


def store_record(members):
    return {"name": "pairs", "type": "artifact",
            "generatorClass": "lux_pipeline.artifacts.stores.pairs.Pairs",
            "files": ["pairs.lmdb"], "artifacts": members}


def install(tmp_path, *records_, files=None):
    """The W00 installation with `records_`, and `files` ({path relative to
    data_dir: text}) where a PairFile copies them from."""
    root = make_installation(tmp_path, sources=SOURCES)
    for rec in records_:
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec))
    cfgs = make_configs(root, sources=SOURCES)
    for rel, text in (files or {}).items():
        path = Path(cfgs.data_dir, rel)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    return root


SAME = "sameAs/recon.csv"
DIFF = "differentFrom/getty.csv"
FILES = {
    SAME: f"{AAT}1,{AAT}2,a label\n{AAT}3,https://vocab.getty.edu/page/aat/4\n",
    DIFF: f"s,o\n{ULAN}500000001-agent,{ULAN}500000002\n",
}


def made(tmp_path, *records_, files=FILES, members=None):
    """An installation with the two PairFile members (or `records_`) and the
    store; every one made. Returns the configuration."""
    records_ = records_ or (pair_file("recon", "sameAs", SAME), pair_file("getty", "differentFrom",
                                                                          DIFF))
    names = members or [r["name"] for r in records_]
    root = install(tmp_path, *records_, store_record(names), files=files)
    cfgs = make_configs(root, sources=SOURCES)
    cache = cfgs.artifacts_cache
    for name in cache.make_order(names):
        cache.artifact(name).make()
    return cfgs


def read(cfgs):
    return PairsStore(cfgs.artifacts_cache.artifact("pairs").path())


# --- the members --------------------------------------------------------------------------------


def test_csv_pairs_skips_a_header_and_keeps_later_cells(tmp_path):
    path = tmp_path / "p.csv"
    path.write_text(f"s,o\n\n{AAT}1,{AAT}2,label,9\nonly-one\n")
    assert list(csv_pairs(path)) == [(3, AAT + "1", AAT + "2", ["label", "9"]),
                                     (4, "only-one", "", [])]
    # a first line of URIs is a pair, not a header
    path.write_text(f"{AAT}1,{AAT}2\n")
    assert [n for n, *_ in csv_pairs(path)] == [1]


def test_a_pair_file_is_copied_in_and_says_from_where(tmp_path):
    cfgs = made(tmp_path)
    cache = cfgs.artifacts_cache
    copy = Path(cache.artifact("recon").path())
    assert copy == Path(cfgs.artifacts_dir, SAME)
    assert copy.read_text() == FILES[SAME]
    entry = cache.artifact("recon").entry
    assert entry["files"][0]["rows"] == 2
    assert entry["from"]["files"][SAME]["path"] == str(Path(cfgs.data_dir, SAME))
    assert entry["from"]["files"][SAME]["md5"] == entry["files"][0]["md5"]
    assert cache.artifact("recon").stale() is None


def test_a_pair_file_from_elsewhere_with_a_note(tmp_path):
    rec = pair_file("llm", "sameAs", "sameAs/llm.csv", **{"from": {"sameAs/llm.csv": "runs/x.csv"},
                                                          "note": "an LLM run, 2025"})
    cfgs = made(tmp_path, rec, files={"runs/x.csv": f"{AAT}1,{AAT}2\n"})
    entry = cfgs.artifacts_cache.artifact("llm").entry
    assert entry["from"]["note"] == "an LLM run, 2025"
    assert entry["from"]["files"]["sameAs/llm.csv"]["path"].endswith("runs/x.csv")


def test_a_pair_file_not_there_is_an_error(tmp_path):
    root = install(tmp_path, pair_file("recon", "sameAs", SAME))
    with pytest.raises(ArtifactError, match="does not exist; put the file there"):
        make_configs(root, sources=SOURCES).artifacts_cache.artifact("recon").make()


@pytest.mark.parametrize("extra,problem", [
    ({"relation": "closeMatch"}, "relation is 'closeMatch', not one of sameAs, differentFrom"),
    ({"from": "x.csv"}, "from should be {file: path}"),
    ({"from": {"other.csv": "x.csv"}}, "from names other.csv, not one of its files"),
    ({"files": ["sameAs/x.json"]}, "is not a .csv"),
])
def test_pair_file_record_problems(extra, problem):
    rec = {**pair_file("recon", "sameAs", SAME), **extra}
    assert any(problem in p for p in PairFile.record_problems(rec))


def test_lux_config_check_reports_a_pair_files_own_problems(tmp_path):
    root = install(tmp_path, pair_file("recon", "nearly", SAME))
    cfgs = make_configs(root, sources=SOURCES)
    problems = ConfigRecords(cfgs).find("recon").validate("recon", dict(cfgs.artifacts["recon"]))
    assert any("relation is 'nearly'" in p for p in problems)
    rec = pair_file("ok", "sameAs", "sameAs/other.csv")
    assert errors_only(ArtifactCheck("ok", rec, cfgs).own_problems()) == []


# --- compiling ----------------------------------------------------------------------------------


def test_pairs_are_canonical_both_ways_with_their_origins(tmp_path):
    cfgs = made(tmp_path)
    s = read(cfgs)
    assert s.partners("equivs", [AAT + "1", AAT + "2", AAT + "4"]) == {
        AAT + "1": [AAT + "2"], AAT + "2": [AAT + "1"], AAT + "4": [AAT + "3"]}
    assert s.partners("diffs", [ULAN + "500000001"]) == {ULAN + "500000001": [ULAN + "500000002"]}
    assert s.partners("equivs", [ULAN + "500000001"]) == {}
    # either way round
    assert s.origins("equivs", AAT + "2", AAT + "1") == [{"artifact": "recon", "line": 1}]
    assert s.origins("diffs", ULAN + "500000002", ULAN + "500000001") == [
        {"artifact": "getty", "line": 2}]
    meta = s.meta
    assert (meta["equivs"], meta["diffs"], meta["pairs"]) == (2, 1, 3)
    entry = cfgs.artifacts_cache.artifact("pairs").entry
    assert entry["files"][0]["rows"] == 3 and "left_out" not in entry
    assert Path(cfgs.artifacts_cache.artifact("pairs").path()).parent == \
        Path(cfgs.indexes_dir, "artifacts")


def test_a_pair_from_two_members_has_both_origins_and_a_file_its_name(tmp_path):
    other = "sameAs/more.csv"
    files = {**FILES, other: f"{AAT}2,{AAT}1\n{AAT}5,{AAT}6\n"}
    cfgs = made(tmp_path, pair_file("recon", "sameAs", SAME),
                pair_file("more", "sameAs", other, "sameAs/empty.csv"),
                files={**files, "sameAs/empty.csv": ""})
    s = read(cfgs)
    assert s.partners("equivs", [AAT + "1"]) == {AAT + "1": [AAT + "2"]}
    assert s.origins("equivs", AAT + "1", AAT + "2") == [
        {"artifact": "recon", "line": 1}, {"artifact": "more", "file": other, "line": 1}]


def test_bad_pairs_are_left_out_and_the_store_made_with_the_rest(tmp_path, caplog):
    files = {SAME: (f"{AAT}1,{AAT}2\n{AAT}1,not-a-uri\n{INTERNAL_URI}person/x,{AAT}7\n"
                    f"http://nowhere.org/1,{AAT}8\n{AAT}9,{AAT}9\n{AAT}10,https://vocab.getty.edu/aat/10\n"),
             DIFF: FILES[DIFF]}
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        cfgs = made(tmp_path, files=files)
    s = read(cfgs)
    assert s.partners("equivs", [AAT + "1"]) == {AAT + "1": [AAT + "2"]}
    entry = cfgs.artifacts_cache.artifact("pairs").entry
    assert [(o["origin"], o["problem"]) for o in entry["left_out"]] == [
        ("recon line 2", "'not-a-uri' is not an http(s) URI"),
        ("recon line 3", f"{INTERNAL_URI}person/x is a LUX URI: pairs join or separate the "
                         f"sources' records"),
        ("recon line 4", "http://nowhere.org/1 cannot be made canonical"),
    ]
    # the same record on both sides once canonical says nothing: counted only
    assert s.meta["members"]["recon"]["itself"] == 2
    assert "3 bad pairs left out, made with the other 2" in caplog.text
    level, why = cfgs.artifacts_cache.artifact("pairs").stale()
    assert level == "warning" and why.startswith("3 left out when it was made, the first recon "
                                                 "line 2")


def test_many_bad_pairs_keep_the_first_hundred_and_the_count(tmp_path, caplog):
    files = {SAME: f"{AAT}1,{AAT}2\n" + "x,y\n" * 150, DIFF: FILES[DIFF]}
    with caplog.at_level(logging.ERROR, logger="lux_pipeline"):
        cfgs = made(tmp_path, files=files)
    entry = cfgs.artifacts_cache.artifact("pairs").entry
    assert len(entry["left_out"]) == artifact_cache.LEFT_OUT_KEPT
    assert entry["left_out_count"] == 150
    assert cfgs.artifacts_cache.artifact("pairs").stale()[1].startswith("150 left out")
    # the first few logged one by one, not all of them
    assert caplog.text.count("left out: ") == pairs.LOGGED_BAD


def test_with_no_good_pair_nothing_is_made(tmp_path):
    with pytest.raises(ArtifactError, match="no good pair; 1 bad, the first recon line 1"):
        made(tmp_path, pair_file("recon", "sameAs", SAME), files={SAME: f"{AAT}1,nope\n"})


def test_a_pair_both_same_and_different_is_a_warning_and_different_wins(tmp_path, caplog):
    files = {SAME: f"{AAT}1,{AAT}2\n", DIFF: f"{AAT}2,{AAT}1\n"}
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        cfgs = made(tmp_path, files=files)
    assert f"{AAT}1 and {AAT}2 are both the same and different (recon line 1; getty line 1): " \
           f"different-from wins" in caplog.text
    s = read(cfgs)
    assert s.meta["both"] == 1
    assert s.partners("diffs", [AAT + "1"]) == {AAT + "1": [AAT + "2"]}


def test_a_member_giving_the_wrong_shape_is_an_error():
    gen = pairs.Pairs({"name": "pairs", "files": ["pairs.lmdb"], "artifacts": ["m"]},
                       SimpleNamespace(canonicalize=lambda u: u), members={})
    for item, match in (((AAT + "1", AAT + "2"), "not \\(which, a, b"),
                        (("same", AAT + "1", AAT + "2"), "not equivs or diffs"),
                        (("equivs", AAT + "1", AAT + "2", "row 2"), "not a dict")):
        with pytest.raises(ArtifactError, match=match):
            gen.check("m", item)


def test_write_store_with_several_databases(tmp_path):
    path = str(tmp_path / "s.lmdb")
    out = store_base.write_store(path, b"equivs", {"a": [1]}, {"k": 1},
                             more={b"diffs": {"b": [2], "x" * 600: [3]}})
    assert out["entries"] == 1
    assert out["databases"]["diffs"] == {"entries": 1, "too long": 1}
    s = PairsStore(path)
    s.other_dbs = (b"diffs",)
    assert s.get_from(b"diffs", "b") == [2] and s.get("a") == [1]
    # a key too long for LMDB is never there, and asking is no error
    assert s.get_from(b"diffs", "x" * 600) is None
    assert s.get_many_from(b"diffs", ["b", "x" * 600]) == {"b": [2]}


# --- reading ------------------------------------------------------------------------------------


def global_reconciler(cfgs):
    return GlobalReconciler({"name": "merged", "namespace": INTERNAL_URI, "all_configs": cfgs})


def test_the_global_reconciler_reads_the_store(tmp_path):
    cfgs = made(tmp_path)
    r = global_reconciler(cfgs)
    assert r.reconcile(AAT + "1", "uri") == {AAT + "2"}
    assert r.reconcile({"data": {"id": AAT + "9", "equivalent": [{"id": AAT + "3"}]}},
                       "uri") == {AAT + "4"}
    assert r.reconcile(ULAN + "500000002", "diffs") == {ULAN + "500000001"}
    assert r.reconcile(AAT + "1", "name") is None


def test_a_mapper_trashes_an_equivalent_the_store_says_is_different(tmp_path):
    cfgs = made(tmp_path)
    cfgs.results["merged"]["reconciler"] = global_reconciler(cfgs)
    m = Mapper.__new__(Mapper)
    m.configs, m.global_reconciler = cfgs, None
    rec = {"data": {"id": ULAN + "500000001", "type": "Person",
                    "equivalent": [{"id": ULAN + "500000002"}, {"id": AAT + "1"}]}}
    assert m.trash_different_from(rec)["data"]["equivalent"] == [{"id": AAT + "1"}]


def test_identify_reads_the_stores_different_from_pairs(tmp_path):
    cfgs = made(tmp_path)
    obj = ir.IdentityResolver.__new__(ir.IdentityResolver)
    obj.prefix_in, obj.configs = {}, cfgs
    obj.shorten = lambda uri: uri
    a, b = f"{ULAN}500000001##quaPerson", f"{ULAN}500000002##quaPerson"
    assert obj.load_diff_pairs({a, b, AAT + "1##quaType"}) == {(a, b)}


def test_a_record_but_the_store_not_made_reads_nothing(tmp_path, caplog):
    root = install(tmp_path, pair_file("recon", "sameAs", SAME), store_record(["recon"]),
                   files=FILES)
    cfgs = make_configs(root, sources=SOURCES)
    r = global_reconciler(cfgs)
    assert r.reconcile(AAT + "1", "uri") == set()
    obj = ir.IdentityResolver.__new__(ir.IdentityResolver)
    obj.prefix_in, obj.configs = {}, cfgs
    with caplog.at_level(logging.ERROR, logger="lux_pipeline"):
        assert obj.load_diff_pairs({AAT + "1"}) == set()
    assert "the pairs artifact is not made" in caplog.text


def test_without_the_record_it_says_so_and_has_no_pairs(tmp_path, caplog):
    cfgs = make_configs(install(tmp_path), sources=SOURCES)
    r = global_reconciler(cfgs)
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        assert r.reconcile(AAT + "1", "uri") == set()
        assert r.reconcile(AAT + "1", "diffs") == set()
    assert "No pairs artifact: no same-as or different-from pairs" in caplog.text
    assert pairs.PairsStore.opened(cfgs) is None


def test_the_store_path_is_resolved_once_a_minute(tmp_path, monkeypatch):
    cfgs = made(tmp_path)
    calls = []
    real = type(cfgs).artifact_path
    monkeypatch.setattr(type(cfgs), "artifact_path",
                        lambda self, *a: calls.append(a) or real(self, *a))
    for _ in range(3):
        assert pairs.PairsStore.opened(cfgs) is not None
    assert len(calls) == 1
    monkeypatch.setattr(store_base.OpenStores, "path_seconds", 0)
    pairs.PairsStore.opened(cfgs)
    assert len(calls) == 2


# --- lux show ---------------------------------------------------------------------------------


def test_journey_and_lux_show_list_a_records_pairs(tmp_path):
    root = tmp_path / "inst"
    seeded = seed_records(make_configs(root, instantiate=True))
    aat_uri = seeded["aat"]["uri"]
    rec = pair_file("recon", "sameAs", SAME)
    for r in (rec, store_record(["recon"])):
        (root / "config_cache" / f"{r['name']}.json").write_text(json.dumps(r))
    cfgs = make_configs(root)
    Path(cfgs.data_dir, SAME).parent.mkdir(parents=True, exist_ok=True)
    Path(cfgs.data_dir, SAME).write_text(f"{aat_uri},{AAT}2\n")
    for name in ("recon", "pairs"):
        cfgs.artifacts_cache.artifact(name).make()
    cfgs = make_configs(root, instantiate=True)
    j = records.Journey(cfgs, records.resolve(cfgs, aat_uri)).look()
    assert j["pairs"] == [{"relation": "sameAs", "uri": aat_uri, "partner": AAT + "2",
                           "origin": [{"artifact": "recon", "line": 1}]}]
    lines = summary_lines(j)
    assert f"  pairs        1 for {aat_uri}" in lines
    assert f"                 sameAs {AAT}2 (recon line 1)" in lines


def test_journey_without_the_record_has_no_pairs(tmp_path):
    root = tmp_path / "inst"
    seeded = seed_records(make_configs(root, instantiate=True))
    cfgs = make_configs(root, instantiate=True)
    j = records.Journey(cfgs, records.resolve(cfgs, seeded["aat"]["uri"])).look()
    assert j["pairs"] is None
    assert not any(line.strip().startswith("pairs") for line in summary_lines(j))


def test_pair_key_is_either_way_round():
    assert pair_key("diffs", "b", "a") == pair_key("diffs", "a", "b") == "diffs\ta\tb"


# --- Getty's distinguished-from pairs -----------------------------------------------------------

from lux_pipeline.process.network import http as network_http
from lux_pipeline.artifacts import getty

GETTY_FILES = ["differentFrom/aat_different_from.csv", "differentFrom/ulan_different_from.csv"]
GETTY_RECORD = {"name": "getty_differents", "type": "artifact",
                "generatorClass": "lux_pipeline.artifacts.getty.DistinguishedFrom",
                "files": GETTY_FILES,
                "predicates": {GETTY_FILES[0]: getty.DISTINGUISHED_FROM["aat"],
                               GETTY_FILES[1]: getty.DISTINGUISHED_FROM["ulan"]}}


def getty_answers(monkeypatch, answers):
    """Getty's endpoint stubbed: `answers` {predicate: [(from, to) or a
    binding]}; returns the queries asked."""
    asked = []

    class Answer:
        status_code = 200

        def __init__(self, text):
            self.text = text

    def get(url, params=None, timeout=None, headers=None, verify=True):
        asked.append(params["query"])
        pred = next((p for p in answers if f"<{p}>" in params["query"]), None)
        rows = [r if isinstance(r, dict) else {"from": {"type": "uri", "value": r[0]},
                                               "to": {"type": "uri", "value": r[1]}}
                for r in answers.get(pred, [])]
        return Answer(json.dumps({"head": {"vars": ["from", "to"]},
                                  "results": {"bindings": rows}}))
    monkeypatch.setattr(network_http.requests, "get", get)
    monkeypatch.setattr(network_http.time, "sleep", lambda s: None)
    return asked


AAT_PAIRS = [(AAT + "300000002", AAT + "300000001"), (AAT + "300000001", AAT + "300000002"),
             (AAT + "300000002", AAT + "300000001")]
ULAN_PAIRS = [(ULAN + "500000001", ULAN + "500000002")]


def test_getty_distinguished_from_pairs_are_asked_for_and_compiled(tmp_path, monkeypatch):
    asked = getty_answers(monkeypatch, {getty.DISTINGUISHED_FROM["aat"]: AAT_PAIRS,
                                        getty.DISTINGUISHED_FROM["ulan"]: ULAN_PAIRS})
    cfgs = made(tmp_path, GETTY_RECORD)
    assert asked == [getty.DistinguishedFrom.query(f"{getty.GVP}aat2100_distinguished_from"),
                     getty.DistinguishedFrom.query(f"{getty.GVP}ulan1007_distinguished_from")]
    assert asked[0] == (
        "SELECT ?from ?to WHERE { ?from <http://www.cidoc-crm.org/cidoc-crm/P140i_was_attributed_by> "
        "?a . ?a <http://www.cidoc-crm.org/cidoc-crm/P177_assigned_property_of_type> "
        f"<{getty.GVP}aat2100_distinguished_from> ; <http://www.cidoc-crm.org/cidoc-crm/P141_assigned> ?to }}")
    cache = cfgs.artifacts_cache
    # sorted, each pair once (both ways round kept: the store makes them one)
    distinguished = cache.artifact("getty_differents")
    assert Path(distinguished.path(GETTY_FILES[0])).read_text().splitlines() == [
        "from,to", f"{AAT}300000001,{AAT}300000002", f"{AAT}300000002,{AAT}300000001"]
    assert [f["rows"] for f in cache.artifact("getty_differents").entry["files"]] == [2, 1]
    s = read(cfgs)
    assert s.partners("diffs", [AAT + "300000001", ULAN + "500000002"]) == {
        AAT + "300000001": [AAT + "300000002"], ULAN + "500000002": [ULAN + "500000001"]}
    assert s.origins("diffs", AAT + "300000001", AAT + "300000002") == [
        {"artifact": "getty_differents", "file": GETTY_FILES[0], "line": 2},
        {"artifact": "getty_differents", "file": GETTY_FILES[0], "line": 3}]
    assert cache.artifact("getty_differents").stale() is None


def test_a_getty_predicate_with_no_pair_makes_nothing(tmp_path, monkeypatch):
    getty_answers(monkeypatch, {getty.DISTINGUISHED_FROM["aat"]: AAT_PAIRS})
    root = install(tmp_path, GETTY_RECORD)
    with pytest.raises(ArtifactError, match="no pair for .*ulan1007_distinguished_from; is the "
                                            "predicate right"):
        make_configs(root, sources=SOURCES).artifacts_cache.artifact("getty_differents").make()


def test_a_getty_row_that_is_not_two_uris_makes_nothing(tmp_path, monkeypatch):
    literal = {"from": {"type": "uri", "value": AAT + "1"}, "to": {"type": "literal", "value": "x"}}
    getty_answers(monkeypatch, {getty.DISTINGUISHED_FROM["aat"]: [literal],
                                getty.DISTINGUISHED_FROM["ulan"]: ULAN_PAIRS})
    root = install(tmp_path, GETTY_RECORD)
    with pytest.raises(ArtifactError, match="a row that is not two URIs"):
        make_configs(root, sources=SOURCES).artifacts_cache.artifact("getty_differents").make()


@pytest.mark.parametrize("predicates,problem", [
    ({GETTY_FILES[0]: getty.DISTINGUISHED_FROM["aat"]}, "predicates has none for " + GETTY_FILES[1]),
    ({**GETTY_RECORD["predicates"], "x.csv": getty.GVP + "x"}, "predicates names x.csv"),
    ({GETTY_FILES[0]: "aat2100", GETTY_FILES[1]: 3}, "predicates should be {file: predicate URI}"),
])
def test_getty_record_problems(predicates, problem):
    rec = {**GETTY_RECORD, "predicates": predicates}
    assert any(problem in p for p in getty.DistinguishedFrom.record_problems(rec))
    assert getty.DistinguishedFrom.record_problems(GETTY_RECORD) == []


# --- a file kept in the codebase, and a copied file's source changing -------------------------

from lux_pipeline.artifacts.pairs import package_path

YUL = "package:lux_pipeline.sources.yale.library/data/yul-wiki-recon.csv"


def test_yul_wiki_recon_is_kept_in_the_library_source():
    # curated by hand, not to be made again: preserved in the codebase
    path = package_path(YUL)
    assert path.endswith("lux_pipeline/sources/yale/library/data/yul-wiki-recon.csv")
    first = next(csv_pairs(path))
    assert first[1].startswith("https://linked-art.library.yale.edu/node/")
    assert first[2].startswith("https://www.wikidata.org/entity/Q")
    assert sum(1 for _ in csv_pairs(path)) == 11991


def test_a_pair_file_from_the_codebase(tmp_path):
    rec = pair_file("yul_wiki_recon", "sameAs", "sameAs/yul-wiki-recon.csv",
                    **{"from": {"sameAs/yul-wiki-recon.csv": YUL}})
    root = install(tmp_path, rec)
    cfgs = make_configs(root, sources=SOURCES)
    assert errors_only(ArtifactCheck("yul_wiki_recon", rec, cfgs).own_problems()) \
        == []
    entry = cfgs.artifacts_cache.artifact("yul_wiki_recon").make()
    assert entry["files"][0]["rows"] == 11991
    assert entry["from"]["files"]["sameAs/yul-wiki-recon.csv"]["path"] == package_path(YUL)
    assert cfgs.artifacts_cache.artifact("yul_wiki_recon").stale() is None


@pytest.mark.parametrize("spec,problem", [
    ("package:lux_pipeline.sources.yale.library/data/nope.csv", "is not in the codebase"),
    ("package:lux_pipeline.no_such_package/x.csv", "no package lux_pipeline.no_such_package"),
    ("package:lux_pipeline.sources", "a package file is package:<package>/<path>"),
])
def test_a_package_file_that_is_not_there_is_a_record_problem(spec, problem):
    rec = pair_file("x", "sameAs", "sameAs/x.csv", **{"from": {"sameAs/x.csv": spec}})
    assert any(problem in p for p in PairFile.record_problems(rec))


def test_a_copied_file_changed_or_gone_makes_it_stale_until_made_again(tmp_path):
    cfgs = made(tmp_path)
    cache = cfgs.artifacts_cache
    src = Path(cfgs.data_dir, SAME)
    src.write_text(FILES[SAME] + f"{AAT}5,{AAT}6\n")
    assert cache.artifact("recon").stale() == \
        ("warning", f"{src} changed since {SAME} was copied from it")
    # a worker reading a store does not read its members' inputs
    assert cache.artifact("recon", check_sources=False).stale() is None
    cache.artifact("recon").make()
    assert cache.artifact("recon").stale() is None
    src.unlink()
    assert cache.artifact("recon").stale() == \
        ("warning", f"{src}, which {SAME} is copied from, is gone")


# --- pairs a SPARQL endpoint gives (Wikidata's different-from) ---------------------------------

from lux_pipeline.artifacts.pairs import SparqlPairs

SPARQL_FILES = ["differentFrom/plain.csv", "differentFrom/disambiguations.csv"]
SPARQL_RECORD = {"name": "wd_differents", "type": "artifact",
                 "generatorClass": "lux_pipeline.artifacts.pairs.SparqlPairs",
                 "relation": "differentFrom", "files": SPARQL_FILES,
                 "endpoint": "https://sparql.example.org/sparql",
                 "queries": {SPARQL_FILES[0]: "SELECT ?from ?to WHERE { plain }",
                             SPARQL_FILES[1]: "SELECT ?to ?page ?from WHERE { disambiguations }"},
                 "note": "P1889"}


def tsv_answers(monkeypatch, answers, status=200):
    """The endpoint stubbed: `answers` {word in the query: TSV text};
    returns the (query, Accept) asked."""
    asked = []

    class Answer:
        def __init__(self, text):
            self.status_code, self.text = status, text

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def iter_content(self, chunk_size=None):
            data = self.text.encode()
            for k in range(0, len(data), 7):
                yield data[k:k + 7]

    def get(url, params=None, timeout=None, headers=None, stream=False, verify=True):
        asked.append((params["query"], headers["Accept"]))
        word = params["query"].split("{ ", 1)[1].split(" }", 1)[0]
        return Answer(answers[word])
    monkeypatch.setattr(network_http.requests, "get", get)
    monkeypatch.setattr(network_http.time, "sleep", lambda s: None)
    return asked


def tsv(names, *rows):
    return "\t".join("?" + n for n in names) + "\n" + "".join(
        "\t".join(f"<{c}>" if c.startswith("http") else c for c in r) + "\n" for r in rows)


def test_sparql_pairs_are_asked_for_as_tsv_written_once_each_and_compiled(tmp_path, monkeypatch):
    asked = tsv_answers(monkeypatch, {
        # both ways round, twice, and a pair with itself: one pair
        "plain": tsv(["from", "to"], (AAT + "2", AAT + "1"), (AAT + "1", AAT + "2"),
                     (AAT + "2", AAT + "1"), (AAT + "3", AAT + "3")),
        # columns in another order, a third one ignored
        "disambiguations": tsv(["to", "page", "from"], (ULAN + "2", AAT + "9", ULAN + "1"))})
    cfgs = made(tmp_path, SPARQL_RECORD)
    assert asked == [(SPARQL_RECORD["queries"][f], "text/tab-separated-values")
                     for f in SPARQL_FILES]
    cache = cfgs.artifacts_cache
    assert Path(cache.artifact("wd_differents").path(SPARQL_FILES[0])).read_text().splitlines() == [
        "from,to", f"{AAT}1,{AAT}2"]
    assert Path(cache.artifact("wd_differents").path(SPARQL_FILES[1])).read_text().splitlines() == [
        "from,to", f"{ULAN}1,{ULAN}2"]
    # no TSV left beside them
    written = Path(cache.artifact("wd_differents").path(SPARQL_FILES[0])).parent
    assert sorted(p.name for p in written.iterdir()
                  if "plain" in p.name or "disamb" in p.name) == ["disambiguations.csv", "plain.csv"]
    entry = cache.artifact("wd_differents").entry
    assert [f["rows"] for f in entry["files"]] == [1, 1]
    assert entry["from"] == {"endpoint": SPARQL_RECORD["endpoint"], "note": "P1889"}
    s = read(cfgs)
    assert s.partners("diffs", [AAT + "1", ULAN + "2"]) == {AAT + "1": [AAT + "2"],
                                                            ULAN + "2": [ULAN + "1"]}
    assert s.origins("diffs", ULAN + "1", ULAN + "2") == [
        {"artifact": "wd_differents", "file": SPARQL_FILES[1], "line": 2}]
    assert cache.artifact("wd_differents").stale() is None


def test_sparql_rows_not_two_iris_are_left_out_with_a_warning(tmp_path, monkeypatch, caplog):
    tsv_answers(monkeypatch, {
        "plain": tsv(["from", "to"], (AAT + "1", AAT + "2"), (AAT + "1", '"a literal"'),
                     (AAT + "4", "_:b0"), (AAT + "5",)),
        "disambiguations": tsv(["from", "to"], (ULAN + "1", ULAN + "2"))})
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        cfgs = made(tmp_path, SPARQL_RECORD)
    assert Path(cfgs.artifacts_cache.artifact("wd_differents").path(SPARQL_FILES[0])).read_text(
        ).splitlines() == ["from,to", f"{AAT}1,{AAT}2"]
    assert "3 rows not two IRIs left out" in caplog.text


@pytest.mark.parametrize("answer,error", [
    (tsv(["from", "to"]), "gives no pair for differentFrom/plain.csv; is the query right"),
    (tsv(["a", "b"], (AAT + "1", AAT + "2")), "the answer has a, b, not from and to"),
    ("<html>busy</html>\n", "did not answer with a SPARQL TSV result"),
])
def test_a_sparql_answer_with_no_pairs_makes_nothing(tmp_path, monkeypatch, answer, error):
    tsv_answers(monkeypatch, {"plain": answer,
                              "disambiguations": tsv(["from", "to"], (ULAN + "1", ULAN + "2"))})
    root = install(tmp_path, SPARQL_RECORD)
    cache = make_configs(root, sources=SOURCES).artifacts_cache
    with pytest.raises(ArtifactError, match=error):
        cache.artifact("wd_differents").make()
    assert cache.artifact("wd_differents").entry is None


def test_a_sparql_error_is_reported(tmp_path, monkeypatch):
    tsv_answers(monkeypatch, {"plain": "syntax error", "disambiguations": ""}, status=400)
    root = install(tmp_path, SPARQL_RECORD)
    with pytest.raises(ArtifactError, match="answered 400: syntax error"):
        make_configs(root, sources=SOURCES).artifacts_cache.artifact("wd_differents").make()


@pytest.mark.parametrize("change,problem", [
    ({"queries": {SPARQL_FILES[0]: "SELECT ?from ?to WHERE {}"}},
     "queries has none for " + SPARQL_FILES[1]),
    ({"queries": {**SPARQL_RECORD["queries"], "x.csv": "SELECT ?from ?to {}"}},
     "queries names x.csv"),
    ({"queries": {SPARQL_FILES[0]: "SELECT ?a ?b {}", SPARQL_FILES[1]: "SELECT ?from ?to {}"}},
     "queries should be {file: SPARQL query selecting ?from and ?to}"),
    ({"relation": "near"}, "relation is 'near', not one of"),
])
def test_sparql_pairs_record_problems(change, problem):
    assert any(problem in p for p in SparqlPairs.record_problems({**SPARQL_RECORD, **change}))
    assert SparqlPairs.record_problems(SPARQL_RECORD) == []


def test_sparql_pairs_record_problems_in_config_check(tmp_path):
    root = install(tmp_path, {**SPARQL_RECORD, "relation": "near"})
    cfgs = make_configs(root, sources=SOURCES)
    problems = ArtifactCheck("wd_differents", cfgs.artifacts["wd_differents"], cfgs).own_problems()
    assert any("relation is 'near'" in p for p in problems)


# --- different-from inside each source, through Wikidata -----------------------------------

from lux_pipeline.artifacts.wikidata import SourceDifferents

WD_FILES = ["differentFrom/wikidata_aat.csv", "differentFrom/wikidata_ulan.csv"]
WD_RECORD = {"name": "wd_source_differents", "type": "artifact",
             "generatorClass": "lux_pipeline.artifacts.wikidata.SourceDifferents",
             "relation": "differentFrom", "files": WD_FILES,
             "properties": {WD_FILES[0]: "P1014", WD_FILES[1]: "P245"},
             "query": "SELECT ?from ?to WHERE { {property} }",
             "endpoint": "https://sparql.example.org/sparql"}


def test_source_differents_asks_each_property_and_makes_its_values_uris(tmp_path, monkeypatch):
    asked = tsv_answers(monkeypatch, {
        "P1014": '?from\t?to\n"300000002"\t"300000001"\n"300000001"\t"300000002"\n'
                 '"300000003"\t<http://example.org/an-iri>\n',
        "P245": '?to\t?from\n"500000002"\t"500000001"^^<http://www.w3.org/2001/XMLSchema#string>\n'})
    cfgs = made(tmp_path, WD_RECORD)
    assert [q for q, _ in asked] == ["SELECT ?from ?to WHERE { P1014 }",
                                     "SELECT ?from ?to WHERE { P245 }"]
    cache = cfgs.artifacts_cache
    differents = cache.artifact("wd_source_differents")
    assert Path(differents.path(WD_FILES[0])).read_text().splitlines() == [
        "from,to", f"{AAT}300000001,{AAT}300000002"]
    s = read(cfgs)
    assert s.partners("diffs", [AAT + "300000001", ULAN + "500000001"]) == {
        AAT + "300000001": [AAT + "300000002"], ULAN + "500000001": [ULAN + "500000002"]}
    assert s.origins("diffs", ULAN + "500000001", ULAN + "500000002") == [
        {"artifact": "wd_source_differents", "file": WD_FILES[1], "line": 2}]


def test_source_differents_makes_lc_values_names_or_subjects(tmp_path, monkeypatch):
    rec = {**WD_RECORD, "files": ["differentFrom/wikidata_lc.csv"],
           "properties": {"differentFrom/wikidata_lc.csv": "P244"}}
    tsv_answers(monkeypatch, {"P244": '?from\t?to\n"n79021164"\t"sh85000001"\n"x1"\t"n2"\n'})
    root = install(tmp_path, rec)
    cache = make_configs(root, sources=SOURCES).artifacts_cache
    cache.artifact("wd_source_differents").make()
    assert Path(cache.artifact("wd_source_differents").path("differentFrom/wikidata_lc.csv")
                ).read_text().splitlines() == [
        "from,to", "http://id.loc.gov/authorities/names/n79021164,"
                   "http://id.loc.gov/authorities/subjects/sh85000001"]


@pytest.mark.parametrize("change,problem", [
    ({"properties": {WD_FILES[0]: "P1014"}}, "properties has none for " + WD_FILES[1]),
    ({"properties": {WD_FILES[0]: "P1014", WD_FILES[1]: "ulan"}},
     "properties should be {file: Wikidata property, P...}"),
    ({"properties": {WD_FILES[0]: "P1014", WD_FILES[1]: "P99999"}}, "P99999 (" + WD_FILES[1]
     + ") is not in the wikidata source's PREF_MAP"),
    ({"properties": {WD_FILES[0]: "P1014", WD_FILES[1]: "P305"}}, "P305 (" + WD_FILES[1]
     + ") has no URI form"),
    ({"query": "SELECT ?from ?to WHERE { ?a wdt:P1667 ?from }"}, "with {property} where"),
])
def test_source_differents_record_problems(change, problem):
    assert any(problem in p for p in SourceDifferents.record_problems({**WD_RECORD, **change}))
    assert SourceDifferents.record_problems(WD_RECORD) == []


# --- pairs in downloaded N-Triples (DNB's subject mappings) ---------------------------------

import gzip
import http.server
import threading

from lux_pipeline.artifacts.pairs import NtPairs, nt_triples, tar_triples

SKOS = "http://www.w3.org/2004/02/skos/core#"
NT_LINES = [
    f"<{AAT}1> <{SKOS}prefLabel> \"Acting\"@en .",
    f"<{AAT}1> <{SKOS}closeMatch> <{ULAN}500000001> .",
    f"<{ULAN}500000001> <{SKOS}closeMatch> <{AAT}1> .",
    f"<{AAT}2> <{SKOS}exactMatch> <{ULAN}500000002> .",
    f"<{AAT}3> <http://purl.org/dc/terms/isPartOf> <{ULAN}500000003> .",
    f"<{AAT}4> <{SKOS}closeMatch> <http://vocab.getty.edu/ ulan/500000004> .",
    f"<{AAT}5> <{SKOS}closeMatch> <https://elsewhere.example.org/5> .",
]


@pytest.fixture
def served(tmp_path):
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


def nt_record(base, **extra):
    f = "dnb/mapping.nt.gz"
    return {"name": "dnb_mappings", "type": "artifact",
            "generatorClass": "lux_pipeline.artifacts.pairs.NtPairs", "files": [f],
            "input_files": {"records": [{"url": f"{base}/mapping.nt.gz", "path": f}]},
            "relations": {SKOS + "closeMatch": "sameAs", SKOS + "exactMatch": "sameAs"},
            "note": "DNB", "maxAgeDays": 180, **extra}


def test_nt_triples_reads_iri_objects_gzipped_or_not(tmp_path):
    plain, packed = tmp_path / "a.nt", tmp_path / "a.nt.gz"
    plain.write_text("\n".join(NT_LINES) + "\n")
    with gzip.open(packed, "wt") as fh:
        fh.write("\n".join(NT_LINES) + "\n")
    got = list(nt_triples(plain))
    assert got == list(nt_triples(packed))
    assert [n for n, *_ in got] == [2, 3, 4, 5, 6, 7]    # the label is a literal
    assert got[0] == (2, AAT + "1", SKOS + "closeMatch", ULAN + "500000001")


def test_nt_pairs_downloads_and_gives_its_relations_pairs(tmp_path, served, caplog):
    root, base = served
    with gzip.open(root / "mapping.nt.gz", "wt") as fh:
        fh.write("\n".join(NT_LINES) + "\n")
    rec = nt_record(base)
    caplog.set_level(logging.WARNING, logger="lux_pipeline")
    cfgs = made(tmp_path, rec)
    assert ArtifactCheck("dnb_mappings", rec, cfgs).own_problems() == []
    entry = cfgs.artifacts_cache.artifact("dnb_mappings").entry
    assert entry["generator"] == "lux_pipeline.artifacts.pairs.NtPairs"
    assert entry["files"][0]["rows"] == len(NT_LINES) and entry["from"] == {"note": "DNB"}
    s = read(cfgs)
    assert s.partners("equivs", [AAT + "1", AAT + "2", AAT + "3"]) == {
        AAT + "1": [ULAN + "500000001"], AAT + "2": [ULAN + "500000002"]}
    assert s.origins("equivs", AAT + "1", ULAN + "500000001") == [
        {"artifact": "dnb_mappings", "line": 2}, {"artifact": "dnb_mappings", "line": 3}]
    # an IRI with a space: left out here with a warning, not a bad pair
    assert "1 triples with whitespace in an IRI left out (lines 6)" in caplog.text
    # a URI no source has: a bad pair, as for any member
    assert [b["origin"] for b in cfgs.artifacts_cache.artifact("pairs").entry["left_out"]] == [
        "dnb_mappings line 7"]


@pytest.mark.parametrize("relations,problem", [
    ({SKOS + "closeMatch": "close"}, "is 'close', not one of"),
    ({"closeMatch": "sameAs"}, "relations should be {predicate URI: sameAs or differentFrom}"),
    ({}, "relations should be"),
])
def test_nt_pairs_record_problems(relations, problem):
    assert any(problem in p for p in NtPairs.record_problems({"relations": relations}))


def test_a_download_with_a_download_generator_is_no_warning(tmp_path):
    rec = nt_record("http://127.0.0.1:1")
    root = install(tmp_path, rec)
    cfgs = make_configs(root, sources=SOURCES)
    assert ArtifactCheck("dnb_mappings", rec, cfgs).own_problems() == []
    other = {**rec, "generatorClass": "lux_pipeline.artifacts.pairs.PairFile",
             "relation": "sameAs"}
    assert any("both a generatorClass and something to download" in p
               for p in ArtifactCheck("dnb_mappings", other, cfgs).own_problems())


# --- pairs in a downloaded tar of N-Triples (BnF's external references) ----------------------

import io
import tarfile


def tar_record(base, **extra):
    f = "bnf/externalrefs_nt.tar.gz"
    return {"name": "bnf_links", "type": "artifact",
            "generatorClass": "lux_pipeline.artifacts.pairs.NtPairs", "files": [f],
            "input_files": {"records": [{"url": f"{base}/refs.tar.gz", "path": f}]},
            "relations": {SKOS + "closeMatch": "sameAs", SKOS + "exactMatch": "sameAs"},
            "include": ["dump_a.nt", "dump_c*.nt", "dump_gone.nt"],
            "rewrites": {r"^http://vocab\.getty\.edu/ulanx/([0-9]+)$": r"http://vocab.getty.edu/ulan/\1"},
            **extra}


def write_tar(path, members):
    with tarfile.open(path, "w:gz") as tf:
        for name, lines in members.items():
            data = ("\n".join(lines) + "\n").encode()
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tf.addfile(info, io.BytesIO(data))


def test_nt_pairs_reads_the_included_members_of_a_tar(tmp_path, served, caplog):
    root, base = served
    write_tar(root / "refs.tar.gz", {
        "dump_a.nt": [f"<{AAT}1> <{SKOS}closeMatch> <{ULAN}500000001> .",
                      # mended by the rewrite before it is made canonical
                      f"<{AAT}2> <{SKOS}exactMatch> <http://vocab.getty.edu/ulanx/500000002> ."],
        "dump_b.nt": [f"<{AAT}3> <{SKOS}exactMatch> <{ULAN}500000003> ."],
        "sub/dump_c1.nt": [f"<{AAT}4> <{SKOS}exactMatch> <{ULAN}500000004> ."],
    })
    rec = tar_record(base)
    caplog.set_level(logging.WARNING, logger="lux_pipeline")
    cfgs = made(tmp_path, rec)
    assert ArtifactCheck("bnf_links", rec, cfgs).own_problems() == []
    s = read(cfgs)
    # dump_b is not included
    assert s.partners("equivs", [AAT + "1", AAT + "2", AAT + "3", AAT + "4"]) == {
        AAT + "1": [ULAN + "500000001"], AAT + "2": [ULAN + "500000002"],
        AAT + "4": [ULAN + "500000004"]}
    assert s.origins("equivs", AAT + "2", ULAN + "500000002") == [
        {"artifact": "bnf_links", "member": "dump_a.nt", "line": 2}]
    assert s.origins("equivs", AAT + "4", ULAN + "500000004") == [
        {"artifact": "bnf_links", "member": "dump_c1.nt", "line": 1}]
    assert "no member matches 'dump_gone.nt' (renamed?)" in caplog.text
    assert not cfgs.artifacts_cache.artifact("pairs").entry.get("left_out")


def test_a_tar_without_include_reads_every_nt_member(tmp_path):
    path = tmp_path / "refs.tar"
    write_tar(path, {"x.nt": [f"<{AAT}1> <{SKOS}closeMatch> <{ULAN}500000001> ."],
                     "readme.txt": [f"<{AAT}9> <{SKOS}closeMatch> <{ULAN}500000009> ."]})
    assert [t[0] for t in tar_triples(path)] == ["x.nt"]


@pytest.mark.parametrize("extra,problem", [
    ({"include": "dump_a.nt"}, "include should be a list of file name globs"),
    ({"include": []}, "include should be a list"),
    ({"rewrites": ["a"]}, "rewrites should be {regular expression: replacement}"),
    ({"rewrites": {"(": "x"}}, "rewrites: '(' -> 'x'"),
    ({"rewrites": {"a": r"\2"}}, "rewrites: 'a' -> '\\\\2'"),
])
def test_nt_pairs_include_and_rewrites_problems(extra, problem):
    got = NtPairs.record_problems({"relations": {SKOS + "closeMatch": "sameAs"}, **extra})
    assert any(problem in p for p in got), got
