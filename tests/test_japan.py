"""NDL (Japan) subject headings (`sources/japan`): the bulk RDF loaded as
the JSON NDL's web site gives, mapped, and the redirects that rename a
subject Wikidata's P349 names as a name authority (`artifacts/ndl.py`,
issue #12). No database, no network."""

import json
import sys
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

import webui_fixtures
from lux_pipeline.artifacts import cache as artifact_cache
from lux_pipeline.artifacts.ndl import SubjectRedirects
from lux_pipeline.artifacts.stores import entity_judgments
from lux_pipeline.sources.japan.fetcher import JapanShFetcher
from lux_pipeline.sources.japan.loader import JapanShLoader
from lux_pipeline.sources.japan.mapper import JapanShMapper
from webui_fixtures import make_configs, make_installation

SH = "http://id.ndl.go.jp/auth/ndlsh/"
NA = "http://id.ndl.go.jp/auth/ndlna/"
WD = "http://www.wikidata.org/entity/"
LCSH = "http://id.loc.gov/authorities/subjects/"

HEAD = """<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"
  xmlns:rdfs="http://www.w3.org/2000/01/rdf-schema#" xmlns:owl="http://www.w3.org/2002/07/owl#"
  xmlns:skos="http://www.w3.org/2004/02/skos/core#" xmlns:xl="http://www.w3.org/2008/05/skos-xl#"
  xmlns:ndl="http://ndl.go.jp/dcndl/terms/" xmlns:dct="http://purl.org/dc/terms/">
"""
AUDIT = """
  <skos:Concept rdf:about="http://id.ndl.go.jp/auth/ndlsh/00564570">
    <!-- a comment is no property -->
    <dct:modified>2018-06-04T10:21:24</dct:modified>
    <dct:created>1980-06-20</dct:created>
    <xl:prefLabel rdf:nodeID="n00564570"/>
    <rdfs:label>会計検査</rdfs:label>
    <owl:sameAs rdf:resource="http://id.ndl.go.jp/auth/ndlsh/会計検査"/>
    <xl:altLabel rdf:nodeID="n00564570-4"/>
    <xl:altLabel rdf:nodeID="n00564570-02"/>
    <skos:closeMatch rdf:resource="http://id.loc.gov/authorities/subjects/sh85009477"/>
    <skos:closeMatch>http://id.loc.gov/authorities/subjects/sh 85095200</skos:closeMatch>
    <rdfs:seeAlso rdf:resource="http://id.ndl.go.jp/auth/ndlsh/世界史"/>
    <skos:exactMatch rdf:resource="http://id.loc.gov/authorities/subjects/sh1"/>
    <skos:broader rdf:resource="http://id.ndl.go.jp/auth/ndlsh/00564569"/>
    <skos:broader rdf:resource="http://id.ndl.go.jp/auth/ndlna/00569730"/>
    <dct:source>世界大百科事典 第2版</dct:source>
    <skos:note>地理区分</skos:note>
    <skos:inScheme rdf:resource="http://id.ndl.go.jp/auth#topicalTerms"/>
  </skos:Concept>
  <rdf:Description rdf:nodeID="n00564570">
    <xl:literalForm>会計検査</xl:literalForm>
    <ndl:transcription xml:lang="ja-Kana">カイケイケンサ</ndl:transcription>
    <ndl:transcription xml:lang="ja-Latn">Kaikeikensa</ndl:transcription>
  </rdf:Description>
  <rdf:Description rdf:nodeID="n00564570-4"><xl:literalForm>Auditing</xl:literalForm>
    <dct:description>LCSH (20120601)</dct:description></rdf:Description>
  <rdf:Description rdf:nodeID="n00564570-02"><xl:literalForm>監査</xl:literalForm>
    <ndl:transcription xml:lang="ja-Kana">カンサ</ndl:transcription></rdf:Description>
"""
SUBDIVISION = """
  <skos:Concept rdf:about="http://id.ndl.go.jp/auth/ndlsh/001119859">
    <xl:prefLabel rdf:nodeID="n001119859"/><rdfs:label>調律（細目）</rdfs:label>
    <skos:inScheme rdf:resource="http://id.ndl.go.jp/auth#generalSubdivision"/>
  </skos:Concept>
  <rdf:Description rdf:nodeID="n001119859"><xl:literalForm>調律（細目）</xl:literalForm></rdf:Description>
"""
PLACE = """
  <skos:Concept rdf:about="http://id.ndl.go.jp/auth/ndlna/00573825">
    <rdfs:label>中国--歴史</rdfs:label>
    <skos:inScheme rdf:resource="http://id.ndl.go.jp/auth#geographicNames"/>
  </skos:Concept>
"""
# what NDL's own .json has for AUDIT, less the labels of what it links to and sameAs
AUDIT_JSON = {
    "uri": SH + "00564570", "type": {"uri": "http://www.w3.org/2004/02/skos/core#Concept"},
    "modified": "2018-06-04T10:21:24", "created": "1980-06-20",
    "prefLabel": {"literalForm": "会計検査", "transcription": "カイケイケンサ",
                  "transcription-l": [{"@value": "カイケイケンサ", "@language": "ja-Kana"},
                                      {"@value": "Kaikeikensa", "@language": "ja-Latn"}]},
    "label": "会計検査",
    "altLabel": [{"literalForm": "Auditing", "description": "LCSH (20120601)"},
                 {"literalForm": "監査", "transcription": "カンサ",
                  "transcription-l": [{"@value": "カンサ", "@language": "ja-Kana"}]}],
    "closeMatch": [{"uri": LCSH + "sh85009477"}, {"uri": LCSH + "sh 85095200"}],
    "seeAlso": [{"uri": SH + "世界史"}], "exactMatch": [{"uri": LCSH + "sh1"}],
    "broader": [{"uri": SH + "00564569"}, {"uri": NA + "00569730"}],
    "source": ["世界大百科事典 第2版"], "note": ["地理区分"],
    "inScheme": {"uri": "http://id.ndl.go.jp/auth#topicalTerms"},
}


# --- the loader ------------------------------------------------------------------------------


def loader(tmp_path, *files, my_slice=0, max_slice=1):
    with zipfile.ZipFile(tmp_path / "ndlsh-rdf.zip", "w") as zh:
        for n, text in enumerate(files, 1):
            zh.writestr(f"ndlsh-rdf-{n}.rdf", text)
    ldr = JapanShLoader({"name": "japansh", "namespace": SH, "datacache": {},
                         "all_configs": SimpleNamespace(dumps_dir=str(tmp_path),
                                                        temp_dir=str(tmp_path)),
                         "input_files": {"records": [{"path": "ndlsh-rdf.zip",
                                                      "type": "zip/ndlrdf/raw"}]}})
    ldr.prepare(my_slice, max_slice)
    assert ldr.uses_dsl is True
    return ldr


def test_the_rdf_is_stored_as_ndls_own_json(tmp_path):
    ldr = loader(tmp_path, HEAD + AUDIT + PLACE + "</rdf:RDF>", HEAD + SUBDIVISION + "</rdf:RDF>")
    ldr.process()
    # the place is a name authority: not this source's record
    assert set(ldr.out_cache) == {"00564570", "001119859"} and ldr.other_concepts == 1
    assert ldr.out_cache["00564570"] == AUDIT_JSON


def test_slices_share_the_records(tmp_path):
    files = (HEAD + AUDIT + PLACE + "</rdf:RDF>", HEAD + SUBDIVISION + "</rdf:RDF>")
    got = []
    for n in range(2):
        ldr = loader(tmp_path, *files, my_slice=n, max_slice=2)
        ldr.process()
        got.append(set(ldr.out_cache))
    assert got[0] | got[1] == {"00564570", "001119859"} and not got[0] & got[1]


def test_a_file_that_does_not_parse_fails_the_load(tmp_path):
    ldr = loader(tmp_path, HEAD + AUDIT)
    with pytest.raises(Exception):
        ldr.process()


# --- the mapper ------------------------------------------------------------------------------


@pytest.fixture
def mapper():
    return JapanShMapper({"name": "japansh", "namespace": SH,
                          "all_configs": SimpleNamespace(globals={}, results={"merged": {}})})


def test_a_heading_is_a_concept(mapper):
    out = mapper.transform({"identifier": "00564570", "data": AUDIT_JSON})
    data = out["data"]
    assert out["source"] == "japansh" and out["identifier"] == "00564570"
    assert (data["id"], data["type"], data["_label"]) == (SH + "00564570", "Type", "会計検査")
    names = [(n["content"], n["classified_as"][0]["_label"],
              [x["_label"] for x in n.get("language", [])]) for n in data["identified_by"]]
    assert names == [("会計検査", "Primary Name", ["Japanese"]),
                     ("カイケイケンサ", "Alternate Name", ["Japanese"]),
                     ("Kaikeikensa", "Alternate Name", ["Japanese"]),
                     ("Auditing", "Alternate Name", []),
                     ("監査", "Alternate Name", ["Japanese"]),
                     ("カンサ", "Alternate Name", ["Japanese"])]
    # the exact match, not the close one; the parent concept, not the place
    assert [e["id"] for e in data["equivalent"]] == [LCSH + "sh1"]
    assert [b["id"] for b in data["broader"]] == [SH + "00564569"]


def test_a_subdivision_or_an_unnamed_record_is_not_mapped(mapper):
    scheme = "http://id.ndl.go.jp/auth#"
    for data in ({"label": "調律（細目）", "inScheme": {"uri": scheme + "generalSubdivision"}},
                 {"label": "x"}, {"inScheme": {"uri": scheme + "topicalTerms"}}):
        assert mapper.transform({"identifier": "1", "data": data}) is None


def test_a_heading_asked_for_as_another_class_has_no_parent(mapper):
    data = mapper.transform({"identifier": "00564570", "data": AUDIT_JSON}, "Place")["data"]
    assert data["type"] == "Place" and "broader" not in data
    ref = mapper.transform({"identifier": "00564570", "data": AUDIT_JSON}, "Type", reference=True)
    assert set(ref["data"]) - {"@context"} == {"id", "type", "_label"}


def test_the_fetcher_takes_an_id_not_a_headings_text():
    f = JapanShFetcher({"name": "japansh", "fetch": SH + "{identifier}.json",
                        "all_configs": SimpleNamespace(allow_network=False)})
    for ok in ("00564570", "031230426", "s00946354", "a1100012339"):
        assert f.make_fetch_uri(ok) == f"{SH}{ok}.json"
    for bad in ("会計検査", "123", "00564570/x", ""):
        assert f.make_fetch_uri(bad) is None


# --- the redirects ----------------------------------------------------------------------------

REDIRECTS = {"name": "ndl_subject_redirects", "type": "artifact",
             "generatorClass": "lux_pipeline.artifacts.ndl.SubjectRedirects",
             "files": ["ndl_subject_redirects.csv"], "sources": ["japansh"]}
STORE = {"name": "entity_judgments", "type": "artifact",
         "generatorClass": "lux_pipeline.artifacts.stores.entity_judgments.EntityJudgments",
         "files": ["entity_judgments.lmdb"], "artifacts": ["ndl_subject_redirects"]}
SOURCES = ("ycba", "aat", "japansh", "wikidata")


@pytest.fixture
def installation(monkeypatch, tmp_path):
    monkeypatch.setattr(artifact_cache, "_warned", set())
    monkeypatch.setattr(entity_judgments, "_stores", {})
    monkeypatch.setitem(webui_fixtures.SOURCES, "japansh",
                        ("external", SH, SH + "{identifier}.json",
                         {"mapperClass": "lux_pipeline.sources.japan.mapper.JapanShMapper"}))
    monkeypatch.setitem(webui_fixtures.SOURCES, "wikidata",
                        ("external", WD, WD + "{identifier}.json",
                         {"mapperClass": "lux_pipeline.sources.wikidata.mapper.WdMapper"}))
    root = make_installation(tmp_path, sources=SOURCES, extra={"base": {
        "other_external_matches": ["id.ndl.go.jp/auth/ndlna/"],
        "external_uri_rewrites": {"https://id.ndl.go.jp/auth/": "http://id.ndl.go.jp/auth/"}}})
    for rec in (REDIRECTS, STORE):
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec))
    return root


def test_a_subject_wikidata_names_is_renamed_and_a_name_is_not(installation):
    cache = make_configs(installation, sources=SOURCES).artifacts_cache
    cache.datacache("japansh")["00564570"] = AUDIT_JSON
    for name in cache.make_order(["ndl_subject_redirects", "entity_judgments"]):
        cache.make(name)
    cache.close()

    cfgs = make_configs(installation, instantiate=True, sources=SOURCES)
    cfgs.results["merged"]["reconciler"] = SimpleNamespace(reconcile=lambda recid, kind: [])
    src = cfgs.external["wikidata"]
    from cromulent import model
    top = model.Type(ident=WD + "Q1", label="audit")
    src["mapper"].process_equivalents({"id": "Q1", "P349": ["00564570", "00054222"]}, top)
    data = model.factory.toJSON(top)
    assert [e["id"] for e in data["equivalent"]] == [NA + "00564570", NA + "00054222"]
    # and the same by the https URI another source might write
    data["classified_as"] = [{"id": NA.replace("http:", "https:") + "00564570", "type": "Type"}]
    out = src["acquirer"].do_post_map({"identifier": "Q1", "data": data}, "Type", False)["data"]
    assert [e["id"] for e in out["equivalent"]] == [SH + "00564570", NA + "00054222"]
    assert out["classified_as"][0]["id"] == SH + "00564570"


def test_nothing_loaded_makes_no_redirects(installation):
    with pytest.raises(Exception, match="datacache is empty"):
        make_configs(installation, sources=SOURCES).artifacts_cache.make("ndl_subject_redirects")


def test_record_problems():
    assert SubjectRedirects.record_problems(REDIRECTS) == []
    assert SubjectRedirects.record_problems(dict(REDIRECTS, files=["a.json"])) == [
        "files: SubjectRedirects writes one .csv"]
