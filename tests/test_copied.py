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

from lux_pipeline import config_store
from lux_pipeline.artifacts import cache as artifact_cache
from lux_pipeline.artifacts.base import ArtifactError
from lux_pipeline.artifacts.copied import CopiedFile, UriJudgments, uri_lines
from lux_pipeline.artifacts.pairs import PairFile
from lux_pipeline.artifacts.stores import JudgmentStore
from webui_fixtures import make_configs, make_installation

ULAN = "http://vocab.getty.edu/ulan/"
SOURCES = ("ycba", "aat", "ulan")
LIST = "unidentified_people_ulan.csv"
TEXT = f"who\n{ULAN}500385134\n\n{ULAN}500385142\nnot a uri\nhttp://elsewhere.example.org/1\n"


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.setattr(artifact_cache, "_warned", set())
    monkeypatch.delenv(artifact_cache.WARNINGS_ENV, raising=False)


def listed(**extra):
    return {"name": "unidentified", "type": "artifact",
            "generatorClass": "lux_pipeline.artifacts.copied.UriJudgments",
            "files": [LIST], "judgment": {"id": None}, "note": "no one", **extra}


def store(members):
    return {"name": "entity_judgments", "type": "artifact",
            "generatorClass": "lux_pipeline.artifacts.stores.EntityJudgments",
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
        cache.make(name)
    entry = cache.entry("unidentified")
    assert entry["files"][0]["rows"] == 4
    assert entry["from"]["note"] == "no one"
    assert entry["from"]["files"][LIST]["path"] == os.path.join(cfgs.data_dir, LIST)
    assert "1 lines that are not URIs left out (lines 5)" in caplog.text
    s = JudgmentStore(cache.path("entity_judgments"))
    assert s.get(ULAN + "500385134") == {
        "id": None, "origin": [{"artifact": "unidentified", "line": 2}]}
    assert s.get(ULAN + "500115493") is None
    assert cache.stale("unidentified") is None


def test_the_list_changed_makes_it_stale_until_made_again(tmp_path):
    cfgs = installed(tmp_path, listed())
    cache = cfgs.artifacts_cache
    cache.make("unidentified")
    Path(cfgs.data_dir, LIST).write_text(TEXT + f"{ULAN}500000001\n")
    level, why = cache.stale("unidentified")
    assert level == "warning" and "changed since" in why
    cache.make("unidentified")
    assert cache.stale("unidentified") is None


def test_no_list_makes_nothing(tmp_path):
    cfgs = installed(tmp_path, listed(), text=None)
    with pytest.raises(ArtifactError, match="does not exist; put the file there"):
        cfgs.artifacts_cache.make("unidentified")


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
    assert config_store.artifact_problems("unidentified", listed(), cfgs) == []
    missing = {k: v for k, v in listed().items() if k != "judgment"}
    assert any("judgment" in p for p in
               config_store.artifact_problems("unidentified", missing, cfgs))


def test_pair_files_copy_as_copied_files():
    assert issubclass(PairFile, CopiedFile) and issubclass(UriJudgments, CopiedFile)


def test_the_getty_fetcher_no_longer_refuses_ids():
    from lux_pipeline.process.base.fetcher import Fetcher
    from lux_pipeline.sources.getty.fetcher import GettyFetcher
    assert GettyFetcher.validate_identifier is Fetcher.validate_identifier
