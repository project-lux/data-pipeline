"""The member mixins of the artifact generators (`artifacts.copied.GivesTables`,
`GivesJudgments`, `artifacts.pairs.GivesPairs`): what a generator must do to
give tables, judgments or pairs to a compiled store.

The problems each generator's ``record_problems`` reports, and their order,
are ``lux config check``'s output: these pin the text they had when the
mixins replaced the module functions."""

import pytest

from lux_pipeline.artifacts.base import ArtifactError
from lux_pipeline.artifacts.copied import (
    GivesJudgments, GivesTables, TableDownload, TableFile, UriJudgments)
from lux_pipeline.artifacts.getty import SparqlUriJudgments
from lux_pipeline.artifacts.pairs import GivesPairs, NtPairs, PairFile, SparqlPairs
from lux_pipeline.artifacts.periods import PeriodsByName
from lux_pipeline.artifacts.wikidata import SourceDifferents
from lux_pipeline.config_checks import ArtifactCheck
from webui_fixtures import make_configs, make_installation

TABLE_KINDS = "a JSON object, or a CSV of key and values"


def test_each_generator_has_its_mixin():
    assert issubclass(TableFile, GivesTables) and issubclass(TableDownload, GivesTables)
    assert issubclass(UriJudgments, GivesJudgments)
    assert issubclass(SparqlUriJudgments, GivesJudgments)
    for cls in (PairFile, SparqlPairs, NtPairs, SourceDifferents, PeriodsByName):
        assert issubclass(cls, GivesPairs), cls
    assert TableFile.required_keys == TableDownload.required_keys == ("tables",)


# --- lux config check: a tables record with a wrong file, a missing and an extra table ------------


def tables_record(cls, **extra):
    return {"name": "ils_ycba_links", "type": "artifact",
            "generatorClass": f"lux_pipeline.artifacts.copied.{cls}",
            "files": ["ils-objs.txt", "ils-exhs.csv"],
            "tables": {"ils-exhs.csv": "ils_ycba_exhibitions", "ils-other.csv": "ils_ycba_other"},
            **extra}


@pytest.fixture
def cfgs(tmp_path):
    sources = ("ycba", "aat", "ils")
    return make_configs(make_installation(tmp_path, sources=sources), sources=sources)


def test_config_check_of_a_table_file(cfgs):
    rec = tables_record("TableFile")
    assert ArtifactCheck("ils_ycba_links", rec, cfgs).own_problems() == [
        f"files: ils-objs.txt is not a .json or .csv; TableFile copies tables ({TABLE_KINDS})",
        "tables names no table for ils-objs.txt",
        "tables names ils-other.csv, not one of its files"]


def test_config_check_of_a_table_download(cfgs):
    rec = tables_record("TableDownload", input_files={"records": [
        {"url": "http://127.0.0.1:1/a.txt", "path": "ils-objs.txt"},
        {"url": "http://127.0.0.1:1/b.csv", "path": "ils-exhs.csv"}]})
    assert ArtifactCheck("ils_ycba_links", rec, cfgs).own_problems() == [
        f"files: ils-objs.txt is not a .json or .csv; a table is {TABLE_KINDS}",
        "tables names no table for ils-objs.txt",
        "tables names ils-other.csv, not one of its files"]


# --- record_problems, every problem in its order -----------------------------------------------

TABLES = {"name": "t", "type": "artifact", "files": ["a.txt", "b.csv"],
          "tables": {"b.csv": "tb", "c.csv": "tc"}, "from": {"z.csv": "x"}}
RELATION = "relation is 'same', not one of sameAs, differentFrom"


@pytest.mark.parametrize("cls,record,problems", [
    (TableFile, TABLES, [
        "from names z.csv, not one of its files",
        f"files: a.txt is not a .json or .csv; TableFile copies tables ({TABLE_KINDS})",
        "tables names no table for a.txt",
        "tables names c.csv, not one of its files"]),
    (TableFile, {**TABLES, "tables": ["x"]}, [
        "from names z.csv, not one of its files",
        f"files: a.txt is not a .json or .csv; TableFile copies tables ({TABLE_KINDS})",
        "tables should be {file: table name}"]),
    (TableDownload, TABLES, [
        f"files: a.txt is not a .json or .csv; a table is {TABLE_KINDS}",
        "tables names no table for a.txt",
        "tables names c.csv, not one of its files"]),
    (UriJudgments, {"files": ["a.json"], "from": {"q.csv": "x"}, "judgment": {"type": "Nothing"}}, [
        "from names q.csv, not one of its files",
        "files: a.json is not a .csv or .txt; UriJudgments copies lists of URIs",
        "judgment: type: Nothing is not a Linked Art class"]),
    (SparqlUriJudgments, {"files": ["a.json"], "judgment": {"id": None, "origin": {"line": 1}},
                          "query": "SELECT ?x"}, [
        "judgment: origin is each URI's file and line, not the record's",
        "query should be a SPARQL query selecting ?uri",
        "files: SparqlUriJudgments writes one .csv"]),
    (PairFile, {"relation": "same", "files": ["a.json"], "from": {"q.csv": "x"}}, [
        RELATION,
        "from names q.csv, not one of its files",
        "files: a.json is not a .csv; PairFile copies CSVs of pairs"]),
    (SparqlPairs, {"relation": "same", "files": ["a.json", "b.csv"],
                   "queries": {"b.csv": "SELECT ?from ?to", "c.csv": "SELECT ?from ?to"}}, [
        RELATION,
        "queries has none for a.json",
        "queries names c.csv, not one of its files",
        "files: a.json is not a .csv; SparqlPairs writes CSVs of pairs"]),
    (SourceDifferents, {"relation": "same", "query": "x", "files": ["a.csv", "b.csv"],
                        "properties": {"a.csv": "P1", "c.csv": "P214"}}, [
        RELATION,
        "query should be a SPARQL query selecting ?from and ?to, with {property} where each "
        "file's property goes",
        "properties has none for b.csv",
        "properties names c.csv, not one of its files",
        "properties: P1 (a.csv) is not in the wikidata source's PREF_MAP "
        "(lux_pipeline/sources/wikidata/base.py)"]),
    (NtPairs, {"relations": {"http://p": "same"}}, [
        "relations: http://p is 'same', not one of sameAs, differentFrom"]),
])
def test_record_problems_in_order(cls, record, problems):
    assert cls.record_problems(record) == problems


# --- what the members give ---------------------------------------------------------------------


def generator(cls, tmp_path, **record):
    root = make_installation(tmp_path, sources=("ycba",))
    return cls({"name": "m", "type": "artifact", **record}, make_configs(root, sources=("ycba",)))


def test_tables_give_rows_with_their_origins(tmp_path):
    (tmp_path / "a.csv").write_text("k1,v1, ,v2\n\nk2,v3\n")
    (tmp_path / "b.json").write_text('{"x": 1, "y": [2]}')
    files = {"a.csv": str(tmp_path / "a.csv"), "b.json": str(tmp_path / "b.json")}
    gen = generator(TableFile, tmp_path, files=list(files), tables={"a.csv": "ta", "b.json": "tb"})
    assert list(gen.table_rows(files)) == [
        ("ta", "k1", ["v1", "v2"], {"file": "a.csv", "line": 1}),
        ("ta", "k2", ["v3"], {"file": "a.csv", "line": 3}),
        ("tb", "x", 1, {"file": "b.json", "entry": 1}),
        ("tb", "y", [2], {"file": "b.json", "entry": 2})]
    assert list(gen.table_rows({"a.csv": files["a.csv"]}))[0][3] == {"line": 1}
    assert gen.count_rows(files["a.csv"]) == 2
    with pytest.raises(ArtifactError, match="m: no tables to say which table each file is"):
        generator(TableDownload, tmp_path, files=["a.csv"]).check_tables()


def test_judgments_are_given_each_uri(tmp_path, caplog):
    (tmp_path / "a.csv").write_text("uri\nhttp://x.org/1\nnot one\n")
    (tmp_path / "b.txt").write_text("http://x.org/2\n")
    files = {"a.csv": str(tmp_path / "a.csv"), "b.txt": str(tmp_path / "b.txt")}
    gen = generator(UriJudgments, tmp_path, files=list(files), judgment={"id": None})
    assert list(gen.judgments(files)) == [
        ("http://x.org/1", {"id": None, "origin": {"file": "a.csv", "line": 2}}),
        ("http://x.org/2", {"id": None, "origin": {"file": "b.txt", "line": 1}})]
    assert "m: a.csv: 1 lines that are not URIs left out (lines 3)" in caplog.text
    assert list(gen.judgments({"b.txt": files["b.txt"]})) == [
        ("http://x.org/2", {"id": None, "origin": {"line": 1}})]


def test_pairs_are_given_as_the_relations_database(tmp_path):
    (tmp_path / "a.csv").write_text("s,o\nhttp://x.org/1,http://x.org/2\n")
    files = {"a.csv": str(tmp_path / "a.csv")}
    gen = generator(PairFile, tmp_path, files=list(files), relation="differentFrom")
    assert gen.which() == "diffs" and gen.which("sameAs") == "equivs"
    assert list(gen.pairs(files)) == [("diffs", "http://x.org/1", "http://x.org/2", {"line": 2})]
    assert list(gen.pairs(files, "sameAs")) == [
        ("equivs", "http://x.org/1", "http://x.org/2", {"line": 2})]
    with pytest.raises(ArtifactError, match="m: relation is 'same', not one of sameAs"):
        generator(PairFile, tmp_path, files=list(files), relation="same").which()
