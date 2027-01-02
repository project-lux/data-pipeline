"""Files copied in (artifacts/copied.py): `UriJudgments`, a list of URIs
each given the record's judgment, as a member of the entity judgments store
(ULAN's unidentified people, ``{"id": null}``); `PairFile` shares
`CopiedFile`'s copying (tests/test_pairs.py). On the W00 installation; no
database, no network."""

import json
import logging
import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.config_checks import ArtifactCheck
from lux_pipeline.artifacts.base import ArtifactError
from lux_pipeline.artifacts.copied import CopiedFile, UriJudgments, uri_lines
from lux_pipeline.artifacts.pairs import PairFile
from lux_pipeline.artifacts.stores.entity_judgments import JudgmentStore
from webui_fixtures import make_configs, make_installation

ULAN = "http://vocab.getty.edu/ulan/"
SOURCES = ("ycba", "aat", "ulan")
LIST = "unidentified_people_ulan.csv"
TEXT = f"who\n{ULAN}500385134\n\n{ULAN}500385142\nnot a uri\nhttp://elsewhere.example.org/1\n"


def listed(**extra):
    return {"name": "unidentified", "type": "artifact",
            "generatorClass": "lux_pipeline.artifacts.copied.UriJudgments",
            "files": [LIST], "judgment": {"id": None}, "note": "no one", **extra}


def store(members):
    return {"name": "entity_judgments", "type": "artifact",
            "generatorClass": "lux_pipeline.artifacts.stores.entity_judgments.EntityJudgments",
            "files": ["entity_judgments.lmdb"], "artifacts": members}


def installed(tmp_path, *records, text=TEXT):
    root = make_installation(tmp_path, sources=SOURCES)
    for rec in records:
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec, indent=2))
    cfgs = make_configs(root, sources=SOURCES)
    if text is not None:
        Path(cfgs.data_dir, LIST).write_text(text)
    return cfgs


def test_uri_lines_skip_a_header_and_blank_lines(tmp_path):
    path = tmp_path / "x.csv"
    path.write_text(TEXT)
    assert list(uri_lines(path)) == [(2, ULAN + "500385134"), (4, ULAN + "500385142"),
                                     (5, "not a uri"), (6, "http://elsewhere.example.org/1")]


def test_a_list_is_copied_judged_and_compiled(tmp_path, caplog):
    cfgs = installed(tmp_path, listed(), store(["unidentified"]))
    cache = cfgs.artifacts_cache
    caplog.set_level(logging.WARNING, logger="lux_pipeline")
    for name in cache.make_order(["unidentified"]):
        cache.artifact(name).make()
    entry = cache.artifact("unidentified").entry
    assert entry["files"][0]["rows"] == 4
    assert entry["from"]["note"] == "no one"
    assert entry["from"]["files"][LIST]["path"] == os.path.join(cfgs.data_dir, LIST)
    assert "1 lines that are not URIs left out (lines 5)" in caplog.text
    s = JudgmentStore(cache.artifact("entity_judgments").path())
    assert s.get(ULAN + "500385134") == {
        "id": None, "origin": [{"artifact": "unidentified", "line": 2}]}
    assert s.get(ULAN + "500115493") is None
    assert cache.artifact("unidentified").stale() is None


def test_the_list_changed_makes_it_stale_until_made_again(tmp_path):
    cfgs = installed(tmp_path, listed())
    cache = cfgs.artifacts_cache
    cache.artifact("unidentified").make()
    Path(cfgs.data_dir, LIST).write_text(TEXT + f"{ULAN}500000001\n")
    level, why = cache.artifact("unidentified").stale()
    assert level == "warning" and "changed since" in why
    cache.artifact("unidentified").make()
    assert cache.artifact("unidentified").stale() is None


def test_no_list_makes_nothing(tmp_path):
    cfgs = installed(tmp_path, listed(), text=None)
    with pytest.raises(ArtifactError, match="does not exist; put the file there"):
        cfgs.artifacts_cache.artifact("unidentified").make()


@pytest.mark.parametrize("change,problem", [
    ({"judgment": {"id": None, "origin": {"line": 1}}}, "origin is each URI's file and line"),
    ({"judgment": {"label": "x"}}, "judgment: unknown keys label"),
    ({"judgment": {"type": "Nothing"}}, "judgment: type: Nothing is not a Linked Art class"),
    ({"files": ["x.json"]}, "x.json is not a .csv or .txt; UriJudgments copies lists of URIs"),
])
def test_uri_judgments_record_problems(change, problem):
    assert any(problem in p for p in UriJudgments.record_problems(listed(**change)))
    assert UriJudgments.record_problems(listed()) == []


def test_a_good_record_has_no_config_check_problems(tmp_path):
    cfgs = installed(tmp_path, listed())
    assert ArtifactCheck("unidentified", listed(), cfgs).own_problems() == []
    missing = {k: v for k, v in listed().items() if k != "judgment"}
    assert any("judgment" in p for p in
               ArtifactCheck("unidentified", missing, cfgs).own_problems())


def test_pair_files_copy_as_copied_files():
    assert issubclass(PairFile, CopiedFile) and issubclass(UriJudgments, CopiedFile)


def test_the_getty_fetcher_no_longer_refuses_ids():
    from lux_pipeline.process.base.fetcher import Fetcher
    from lux_pipeline.sources.getty.fetcher import GettyFetcher
    assert GettyFetcher.validate_identifier is Fetcher.validate_identifier


# --- asked of a SPARQL endpoint: artifacts/getty.SparqlUriJudgments -----------------------------


from lux_pipeline.process.network import http as network_http
from lux_pipeline.artifacts.getty import ENDPOINT, SparqlUriJudgments

QUERY = ("PREFIX gvp: <http://vocab.getty.edu/ontology#> SELECT ?uri WHERE "
         "{ ?uri gvp:broaderPreferred <http://vocab.getty.edu/ulan/500355043> }")


def asked(**extra):
    return {"name": "unidentified", "type": "artifact",
            "generatorClass": "lux_pipeline.artifacts.getty.SparqlUriJudgments",
            "files": [LIST], "judgment": {"id": None}, "query": QUERY, "note": "no one", **extra}


def answers(monkeypatch, bindings, status=200):
    seen = []

    class Answer:
        def __init__(self):
            self.status_code = status
            self.text = json.dumps({"head": {"vars": ["uri"]}, "results": {"bindings": bindings}})

    def get(url, params=None, timeout=None, headers=None, verify=True):
        seen.append((url, params["query"]))
        return Answer()
    monkeypatch.setattr(network_http.requests, "get", get)
    monkeypatch.setattr(network_http.time, "sleep", lambda s: None)
    return seen


def uri(u):
    return {"uri": {"type": "uri", "value": u}}


def test_the_uris_a_query_selects_are_written_judged_and_compiled(tmp_path, monkeypatch):
    seen = answers(monkeypatch, [uri(ULAN + "500385142"), uri(ULAN + "500385134"),
                                 uri(ULAN + "500385134")])
    cfgs = installed(tmp_path, asked(), store(["unidentified"]), text=None)
    cache = cfgs.artifacts_cache
    for name in cache.make_order(["unidentified"]):
        cache.artifact(name).make()
    assert seen == [(ENDPOINT, QUERY)]
    entry = cache.artifact("unidentified").entry
    assert entry["files"][0]["rows"] == 2
    assert entry["from"] == {"endpoint": ENDPOINT, "note": "no one"}
    # the file a copied UriJudgments reads: what --from-file publishes
    assert Path(cache.artifact("unidentified").path()).read_text() == (
        f"uri\n{ULAN}500385134\n{ULAN}500385142\n")
    s = JudgmentStore(cache.artifact("entity_judgments").path())
    assert s.get(ULAN + "500385134") == {
        "id": None, "origin": [{"artifact": "unidentified", "line": 2}]}
    s.close()


@pytest.mark.parametrize("bindings, message", [
    ([], "selects no URI; is the query right?"),
    ([{"uri": {"type": "literal", "value": "x"}}], "a row that is not a URI"),
])
def test_nothing_or_not_uris_makes_nothing(tmp_path, monkeypatch, bindings, message):
    answers(monkeypatch, bindings)
    cfgs = installed(tmp_path, asked(), text=None)
    with pytest.raises(ArtifactError, match=message):
        cfgs.artifacts_cache.artifact("unidentified").make()
    assert cfgs.artifacts_cache.artifact("unidentified").entry is None


def test_a_saved_answer_is_a_stand_in_until_the_endpoint_answers(tmp_path, monkeypatch):
    answers(monkeypatch, [], status=403)
    cfgs = installed(tmp_path, asked(), text=None)
    cache = cfgs.artifacts_cache
    with pytest.raises(ArtifactError, match="403"):
        cache.artifact("unidentified").make()
    saved = tmp_path / "saved.csv"
    saved.write_text(f"uri\n{ULAN}500385134\n")
    cache.artifact("unidentified").stand_in({LIST: str(saved)})
    assert cache.artifact("unidentified").stale()[1].startswith("a stand-in")
    assert [u for u, _ in SparqlUriJudgments(asked(), cfgs).judgments(
        {LIST: cache.artifact("unidentified").path()})] == [ULAN + "500385134"]


@pytest.mark.parametrize("change, problem", [
    ({"query": "SELECT ?x WHERE {}"}, "query should be a SPARQL query selecting ?uri"),
    ({"files": ["a.csv", "b.csv"]}, "SparqlUriJudgments writes one .csv"),
    ({"judgment": {"type": "Nothing"}}, "judgment: type: Nothing is not a Linked Art class"),
])
def test_sparql_uri_judgments_record_problems(tmp_path, change, problem):
    assert any(problem in p for p in SparqlUriJudgments.record_problems(asked(**change)))
    cfgs = installed(tmp_path, asked(), text=None)
    assert ArtifactCheck("unidentified", asked(), cfgs).own_problems() == []


# --- the Getty answers kept in the codebase (Getty's endpoint no longer gives them) ------------

from lux_pipeline.artifacts.copied import package_path
from lux_pipeline.artifacts.getty import ReplacementFile

KEPT = "package:lux_pipeline.sources.getty/data/"
AAT = "http://vocab.getty.edu/aat/"


def kept_replacements(**extra):
    return {"name": "getty_replacement_uris", "type": "artifact",
            "generatorClass": "lux_pipeline.artifacts.getty.ReplacementFile",
            "files": ["getty_replacement_uris.json"],
            "from": {"getty_replacement_uris.json": KEPT + "getty_replacement_uris.json"},
            "maxAgeDays": None, "errorAgeDays": None, **extra}


def kept_unidentified():
    return listed(**{"name": "unidentified_people_ulan",
                     "from": {LIST: KEPT + "unidentified_people_ulan.csv"},
                     "maxAgeDays": None, "errorAgeDays": None})


def test_the_kept_getty_files_are_in_the_codebase():
    rep = json.loads(Path(package_path(KEPT + "getty_replacement_uris.json")).read_text())
    rows = rep["results"]["bindings"]
    assert len(rows) > 30_000 and all("from" in b and "to" in b for b in rows)
    ids = [u for _, u in uri_lines(package_path(KEPT + "unidentified_people_ulan.csv"))]
    assert len(ids) > 30_000 and all(u.startswith(ULAN) for u in ids)
    # the group nodes are not themselves unidentified people
    assert not {ULAN + g for g in ("500355043", "500780113", "500476273", "500514400")} & set(ids)


def test_kept_getty_files_are_copied_judged_and_compiled(tmp_path):
    cfgs = installed(tmp_path, kept_replacements(), kept_unidentified(),
                     store(["getty_replacement_uris", "unidentified_people_ulan"]), text=None)
    cache = cfgs.artifacts_cache
    for name in cache.make_order(["getty_replacement_uris", "unidentified_people_ulan"]):
        cache.artifact(name).make()
    rep = json.loads(Path(package_path(KEPT + "getty_replacement_uris.json")).read_text())
    first = rep["results"]["bindings"][0]
    assert cache.artifact("getty_replacement_uris").entry["files"][0]["rows"] == \
        len(rep["results"]["bindings"])
    s = JudgmentStore(cache.artifact("entity_judgments").path())
    assert s.get(first["from"]["value"])["id"] == first["to"]["value"]
    some = next(u for _, u in uri_lines(package_path(KEPT + "unidentified_people_ulan.csv")))
    assert s.get(some)["id"] is None
    assert cache.artifact("getty_replacement_uris").stale() is None
    assert cache.artifact("unidentified_people_ulan").stale() is None
    for name, rec in (("getty_replacement_uris", kept_replacements()),
                      ("unidentified_people_ulan", kept_unidentified())):
        assert ArtifactCheck(name, rec, cfgs).own_problems() == []


def test_a_kept_replacements_file_that_is_not_a_sparql_result_makes_nothing(tmp_path):
    bad = tmp_path / "bad.json"
    bad.write_text(json.dumps({"results": {"bindings": [{"from": {"value": AAT + "1"}}]}}))
    cfgs = installed(tmp_path, kept_replacements(**{"from": {"getty_replacement_uris.json": str(bad)}}),
                     text=None)
    with pytest.raises(ArtifactError, match="every row should have from and to"):
        cfgs.artifacts_cache.artifact("getty_replacement_uris").make()
    assert issubclass(ReplacementFile, CopiedFile)
