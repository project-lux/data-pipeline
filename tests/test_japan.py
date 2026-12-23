"""NDL (Japan) subject headings and names (`sources/japan`): the bulk RDF
and the MARC file loaded as the JSON NDL's web site gives, mapped, and the redirects that rename a
subject Wikidata's P349 names as a name authority (`artifacts/ndl.py`,
issue #12). No database, no network."""

import io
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
from lux_pipeline.sources.japan.loader import JapanLoader, JapanShLoader, span
from lux_pipeline.sources.japan.mapper import JapanMapper, JapanShMapper
from lux_pipeline.process.utils import marc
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


# --- the names: JAPAN/MARC (A) ----------------------------------------------------------------


def marc_record(ident, *fields, status="n", when="20250401101421.0"):
    """An ISO 2709 record of `fields`: (tag, indicators, "$a...$d...")."""
    texts = [("001", ident), ("005", when)]
    texts += [(tag, ind + text.replace("$", "\x1f")) for tag, ind, text in fields]
    directory, body = b"", b""
    for tag, text in texts:
        value = text.encode("utf-8") + b"\x1e"
        directory += f"{tag}{len(value):04d}{len(body):05d}".encode()
        body += value
    base = 24 + len(directory) + 1
    total = base + len(body) + 1
    return f"{total:05d}{status}z  a22{base:05d}n  4500".encode() + directory + b"\x1e" + body + b"\x1d"


SOSEKI = ("00054222", ("010", "  ", "$an  79032889"),
          ("024", "7 ", "$a0000 0001 2100 0000$2isni"), ("024", "7 ", "$aDA1$2nii"),
          ("100", "1 ", "$6880-01$a夏目, 漱石,$d1867-1916"),
          ("372", "  ", "$a英文学$a俳句"), ("374", "  ", "$a小説家"),
          ("400", "1 ", "$6880-02$wr$i幼名$a塩原, 金之助"), ("400", "1 ", "$aNatsume, Sōseki"),
          ("500", "1 ", "$wr$i本名$a夏目, 金之助,$d1867-1916$000000002"),
          ("500", "3 ", "$wr$i家族$a夏目 (家)$000000003"),
          ("500", "1 ", "$a正岡, 子規$000000004"),
          ("678", "0 ", "$a英語教師"), ("678", "0 ", "$a専攻: 文学論"),
          ("680", "  ", "$i本名: 夏目, 金之助."), ("682", "  ", "$i没年追加 (20170309)"),
          ("880", "1 ", "$6100-01/$1$aナツメ, ソウセキ,$d1867-1916"),
          ("880", "1 ", "$6100-01/(B$aNatsume, Soseki,$d1867-1916"),
          ("880", "1 ", "$6400-02/$1$aシオバラ, キンノスケ"))
NEW_SOCIETY = ("00000010", ("110", "2 ", "$a日本見本学会"), ("410", "2 ", "$wd$a見本学会"),
               ("510", "2 ", "$wa$a東京見本学会$000000011"),
               ("678", "1 ", "$a1998-"), ("678", "1 ", "$a1998年5月名称変更"),
               ("678", "1 ", "$a1950-1960, 1970-1980"))
TOWN = ("00000020", ("151", "  ", "$a見本町"), ("451", "  ", "$iLCCN: n79066419$aMihon-machi (Japan)"),
        ("678", "1 ", "$a1973-2005"))
SUBJECT = ("00000021", ("151", "  ", "$a見本町$x歴史"), ("451", "  ", "$iLCCN: sh85051286$aMihon--History"))
WORK = ("00000030", ("130", " 0", "$a見本物語"), ("500", "1 ", "$wr$i著者$a夏目, 漱石$000054222"))
CLAN = ("00000003", ("100", "3 ", "$a夏目 (家)"), ("678", "0 ", "$a名主"))


def names_loader(tmp_path, *records, cache=None, my_slice=0, max_slice=1):
    with zipfile.ZipFile(tmp_path / "jma.zip", "w") as zh:
        zh.writestr("jma.dat", b"".join(marc_record(*r) for r in records))
        zh.writestr("jma_confirmation.txt", "001 00054222\n")
    ldr = JapanLoader({"name": "japan", "namespace": NA, "datacache": cache,
                       "all_configs": SimpleNamespace(dumps_dir=str(tmp_path), temp_dir=str(tmp_path)),
                       "input_files": {"records": [{"path": "jma.zip", "type": "zip/marc/raw"}]}})
    ldr.prepare(my_slice, max_slice)
    return ldr


class TimedCache(dict):
    def __init__(self):
        self.times = {}

    def set(self, data, identifier=None, record_time=None):
        self[identifier] = data
        self.times[identifier] = record_time


@pytest.fixture
def names(tmp_path):
    cache = TimedCache()
    names_loader(tmp_path, SOSEKI, NEW_SOCIETY, TOWN, SUBJECT, WORK, CLAN, cache=cache).process()
    return cache


def test_a_marc_record_is_stored_as_ndls_own_json(names):
    assert len(names) == 6 and names.times["00054222"] == "2025-04-01T10:14:21"
    assert names["00054222"] == {
        "uri": NA + "00054222", "modified": "2025-04-01T10:14:21",
        "primaryTopic": {
            "uri": "http://id.ndl.go.jp/auth/entity/00054222",
            "type": {"uri": "http://xmlns.com/foaf/0.1/Person"}, "name": "夏目漱石",
            "fieldOfActivityOfThePerson": ["英文学, 俳句", "文学論"],
            "biographicalInformation": ["英語教師"], "professionOrOccupation": ["小説家"],
            "dateOfBirth": "1867", "dateOfDeath": "1916", "P50233": [{"uri": NA + "00000003"}]},
        "prefLabel": {
            "literalForm": "夏目, 漱石, 1867-1916", "transcription": "ナツメ, ソウセキ, 1867-1916",
            "transcription-l": [{"@value": "ナツメ, ソウセキ, 1867-1916", "@language": "ja-Kana"},
                                {"@value": "Natsume, Soseki, 1867-1916", "@language": "ja-Latn"}]},
        "label": "夏目, 漱石, 1867-1916",
        "altLabel": [{"literalForm": "塩原, 金之助", "description": "幼名",
                      "transcription": "シオバラ, キンノスケ",
                      "transcription-l": [{"@value": "シオバラ, キンノスケ", "@language": "ja-Kana"}]},
                     {"literalForm": "Natsume, Sōseki"}],
        "exactMatch": [{"uri": "http://id.loc.gov/authorities/names/n79032889"},
                       {"uri": "https://isni.org/isni/0000000121000000"}],
        "note": ["本名: 夏目, 金之助"], "historyNote": ["没年追加 (20170309)"],
        "realName": [{"uri": NA + "00000002", "label": "夏目, 金之助, 1867-1916"}],
        "related": [{"uri": NA + "00000004", "label": "正岡, 子規"}],
        "inScheme": {"uri": "http://id.ndl.go.jp/auth#personalNames"}}


def test_a_body_a_place_and_a_subject(names):
    body = names["00000010"]
    assert body["primaryTopic"]["dateOfEstablishment"] == ["1998"]
    assert body["primaryTopic"]["corporateHistory"] == ["1998年5月名称変更"]
    assert body["previousName"] == [{"uri": NA + "00000011", "label": "東京見本学会"}]
    assert body["altLabel"] == [{"literalForm": "見本学会", "description": "略称"}]
    town = names["00000020"]
    assert town["exactMatch"] == [{"uri": "http://id.loc.gov/authorities/names/n79066419"}]
    assert town["altLabel"] == [{"literalForm": "Mihon-machi (Japan)"}]
    assert town["note"] == ["1973-2005"] and "primaryTopic" not in town
    assert names["00000021"]["label"] == "見本町--歴史"
    assert names["00000021"]["exactMatch"] == [{"uri": LCSH + "sh85051286"}]
    assert names["00000003"]["inScheme"]["uri"].endswith("#familyNames")


def test_name_slices_share_the_records(tmp_path):
    got = []
    for n in range(2):
        cache = TimedCache()
        names_loader(tmp_path, SOSEKI, TOWN, CLAN, cache=cache, my_slice=n, max_slice=2).process()
        got.append(set(cache))
    assert got[0] | got[1] == {"00054222", "00000020", "00000003"} and not got[0] & got[1]


@pytest.mark.parametrize("raw", [b"<rdf:RDF>", marc_record(*TOWN)[:-9], b"00010"])
def test_a_file_that_is_not_marc_or_is_cut_short_raises(raw):
    with pytest.raises(ValueError):
        list(marc.records(io.BytesIO(raw)))


def test_marc_records_may_be_followed_by_a_line_break():
    assert len(list(marc.records(io.BytesIO(marc_record(*TOWN) + b"\r\n")))) == 1


@pytest.mark.parametrize("text, dates", [
    ("1743-", ("1743", "")), ("-907,", ("", "907")), ("1663?-1728", ("1663?", "1728")),
    ("18??-", ("18??", "")), ("157-87B. C. ,", ("157 B.C.", "87 B.C.")),
    ("江戸時代後期", None), ("17世紀", None), ("-", None), ("1998年5月名称変更", None)])
def test_a_span_of_dates(text, dates):
    assert span(text) == dates


@pytest.fixture
def names_mapper():
    return JapanMapper({"name": "japan", "namespace": NA,
                        "all_configs": SimpleNamespace(globals={}, results={"merged": {}})})


def test_a_person_is_mapped(names, names_mapper):
    data = names_mapper.transform({"identifier": "00054222", "data": names["00054222"]})["data"]
    assert (data["id"], data["type"], data["_label"]) == (NA + "00054222", "Person",
                                                          "夏目, 漱石, 1867-1916")
    assert [(n["content"], bool(n.get("language"))) for n in data["identified_by"]] == [
        ("夏目, 漱石, 1867-1916", True), ("ナツメ, ソウセキ, 1867-1916", True),
        ("Natsume, Soseki, 1867-1916", True), ("夏目漱石", True), ("塩原, 金之助", True),
        ("シオバラ, キンノスケ", True), ("Natsume, Sōseki", False)]
    assert data["born"]["timespan"]["begin_of_the_begin"].startswith("1867-01-01")
    assert data["died"]["timespan"]["end_of_the_end"].startswith("1916-12-31")
    assert [s["content"] for s in data["referred_to_by"]] == [
        "英語教師", "小説家", "専攻: 英文学, 俳句", "専攻: 文学論"]
    # the record of the real name is the same person; one only related is not
    assert [e["id"] for e in data["equivalent"]] == [
        "http://id.loc.gov/authorities/names/n79032889",
        "https://isni.org/isni/0000000121000000", NA + "00000002"]


def test_a_renamed_body_is_not_the_same_body(names, names_mapper):
    data = names_mapper.transform({"identifier": "00000010", "data": names["00000010"]})["data"]
    assert data["type"] == "Group" and "equivalent" not in data
    assert data["attributed_by"][0]["assigned"][0]["id"] == NA + "00000011"
    assert data["formed_by"]["timespan"]["begin_of_the_begin"].startswith("1998")
    assert "dissolved_by" not in data


def test_what_is_and_is_not_mapped(names, names_mapper):
    kinds = {}
    for ident, data in names.items():
        out = names_mapper.transform({"identifier": ident, "data": data})
        kinds[ident] = out and out["data"]["type"]
    assert kinds == {"00054222": "Person", "00000010": "Group", "00000020": "Place",
                     "00000021": None, "00000030": None, "00000003": "Group"}
    ref = names_mapper.transform({"identifier": "00000020", "data": names["00000020"]}, "Place", True)
    assert set(ref["data"]) - {"@context"} == {"id", "type", "_label"}
    # asked for as a class it is not, a record has the names and links only
    other = names_mapper.transform({"identifier": "00054222", "data": names["00054222"]}, "Group")
    assert other["data"]["type"] == "Group" and "born" not in other["data"]


@pytest.mark.parametrize("text, begin, end", [
    ("993", "0993-01-01", "0993-12-31"), ("18??", "1800-01-01", "1899-12-31"),
    ("1663?", "1662-01-01", "1664-12-31"), ("157 B.C.", "-0157-01-01", "-0157-12-31")])
def test_a_year(names_mapper, text, begin, end):
    found = names_mapper.time_span(text)
    assert str(found.begin_of_the_begin).startswith(begin)
    assert str(found.end_of_the_end).startswith(end)
