"""The type_overrides artifact (docs/artifacts.md, item 2): `LanguageTypes`
asks Wikidata for the items with an ISO 639 code and their AAT, LC and LC
vocabulary identifiers, keeps the AAT ones Getty has under its languages
hierarchy, and writes {uri: "Language"}; compiled into the entity judgments
store, the mappers apply it as they map a record. Both SPARQL endpoints are
stubbed."""

import json
import logging
import sys
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlparse

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process.network import http as network_http
from lux_pipeline.artifacts.base import ArtifactError
from webui_fixtures import make_configs, make_installation

WD = "http://www.wikidata.org/entity/"
AAT = "http://vocab.getty.edu/aat/"
ESPERANTO, FRENCH, JIBU = WD + "Q143", WD + "Q150", WD + "Q3914448"
RECORD = {"name": "type_overrides", "type": "artifact",
          "generatorClass": "lux_pipeline.artifacts.languages.LanguageTypes",
          "files": ["type_overrides.json"], "maxAgeDays": 180}
STORE = {"name": "entity_judgments", "type": "artifact",
         "generatorClass": "lux_pipeline.artifacts.stores.entity_judgments.EntityJudgments",
         "files": ["entity_judgments.lmdb"], "artifacts": ["type_overrides"]}

# what the stubbed endpoints know
ITEMS = [ESPERANTO, FRENCH, JIBU]
IDENTIFIERS = {
    "P1014": [(ESPERANTO, "300388282"), (FRENCH, "300388306"),
              (JIBU, "300016098"),                       # Jibu, the people: not a language
              (FRENCH, "6000320089674"),                 # malformed
              (ESPERANTO, "300389334")],                 # replaced by a language
    "P244": [(ESPERANTO, "sh85044883"), (FRENCH, "sh85051829"), (FRENCH, "n79021783")],
    "P4801": [(ESPERANTO, "languages/epo"), (FRENCH, "languages/fre"), (FRENCH, "iso639-1/fr")],
}
AAT_LANGUAGES = [AAT + "300388282", AAT + "300388306", AAT + "300388607"]
AAT_REPLACED = [(AAT + "300389334", AAT + "300388607")]


def bindings(rows):
    return json.dumps({"head": {}, "results": {"bindings": rows}})


def uri(v):
    return {"type": "uri", "value": v}


def literal(v):
    return {"type": "literal", "value": v}


class Answer:
    def __init__(self, text, status=200):
        self.text, self.status_code = text, status


def endpoints(monkeypatch, items=ITEMS, identifiers=IDENTIFIERS, aat=AAT_LANGUAGES,
              replaced=AAT_REPLACED):
    """Stub requests.get: Wikidata answers the items and identifier queries,
    Getty the hierarchy and replaced-ids queries. Returns the queries
    asked, as (host, query)."""
    asked = []

    def get(url, params=None, timeout=None, headers=None, verify=True):
        query = params["query"]
        host = urlparse(url).netloc
        asked.append((host, query))
        if host == "query.wikidata.org":
            if "?value" not in query:
                return Answer(bindings([{"item": uri(i)} for i in items]))
            prop = query.rsplit("wdt:", 1)[1].split()[0]
            return Answer(bindings([{"item": uri(i), "value": literal(v)}
                                    for i, v in identifiers.get(prop, [])]))
        if host == "data.getty.edu":
            if "isReplacedBy" in query:
                return Answer(bindings([{"old": uri(o), "new": uri(n)} for o, n in replaced]))
            return Answer(bindings([{"s": uri(s)} for s in aat]))
        raise AssertionError(url)
    monkeypatch.setattr(network_http.requests, "get", get)
    return asked


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.setattr(network_http.time, "sleep", lambda s: None)


def install(tmp_path, record=RECORD):
    root = make_installation(tmp_path)
    (root / "config_cache" / "type_overrides.json").write_text(json.dumps(record))
    return make_configs(root)


def test_the_overrides_are_the_languages_and_their_identifiers(tmp_path, monkeypatch):
    cfgs = install(tmp_path)
    asked = endpoints(monkeypatch)
    entry = cfgs.artifacts_cache.artifact("type_overrides").make()
    data = json.loads(Path(cfgs.artifacts_dir, "type_overrides.json").read_text())
    assert data == {u: "Language" for u in [
        ESPERANTO, FRENCH, JIBU,                         # every item with a code
        AAT + "300388282", AAT + "300388306",            # AAT languages
        AAT + "300389334", AAT + "300388607",            # a replaced id and its replacement
        "http://id.loc.gov/authorities/subjects/sh85044883",
        "http://id.loc.gov/authorities/subjects/sh85051829",
        "http://id.loc.gov/vocabulary/languages/epo",
        "http://id.loc.gov/vocabulary/languages/fre"]}
    assert list(data) == sorted(data)
    assert entry["files"][0]["rows"] == 11
    # no source needed: only the two endpoints were asked, the items first
    assert [h for h, _ in asked] == ["query.wikidata.org", "data.getty.edu", "data.getty.edu",
                                     "query.wikidata.org", "query.wikidata.org",
                                     "query.wikidata.org"]
    assert "?item wdt:P218|wdt:P219|wdt:P220 []" in asked[0][1]
    assert "gvp:broaderExtended aat:300389739" in asked[1][1]


def test_the_records_settings_are_used(tmp_path, monkeypatch):
    cfgs = install(tmp_path, {**RECORD, "codeProperties": ["P220"], "aatRoot": "300000000",
                              "lcVocabularies": ["languages", "iso639-1"]})
    asked = endpoints(monkeypatch)
    cfgs.artifacts_cache.artifact("type_overrides").make()
    data = json.loads(Path(cfgs.artifacts_dir, "type_overrides.json").read_text())
    assert "http://id.loc.gov/vocabulary/iso639-1/fr" in data
    assert "?item wdt:P220 []" in asked[0][1]
    assert "aat:300000000" in asked[1][1]


def test_counts_are_logged(tmp_path, monkeypatch, caplog):
    cfgs = install(tmp_path)
    endpoints(monkeypatch)
    with caplog.at_level(logging.INFO, logger="lux_pipeline"):
        cfgs.artifacts_cache.artifact("type_overrides").make()
    assert ("type_overrides: 11 identifiers of languages: wikidata 3, aat 2, aat replaced 1, "
            "aat not a language 2, lcsh 2, lc not a subject 1, lc vocabulary 2, "
            "lc vocabulary other 1") in caplog.text


@pytest.mark.parametrize("kwargs,message", [
    ({"items": []}, "no item has any of P218, P219, P220"),
    ({"aat": []}, "nothing under aat:300389739"),
])
def test_an_empty_answer_makes_nothing(tmp_path, monkeypatch, kwargs, message):
    cfgs = install(tmp_path)
    endpoints(monkeypatch, **kwargs)
    with pytest.raises(ArtifactError, match=message):
        cfgs.artifacts_cache.artifact("type_overrides").make()
    assert cfgs.artifacts_cache.entries() == {}


def test_a_much_smaller_answer_is_refused(tmp_path, monkeypatch):
    cfgs = install(tmp_path)
    endpoints(monkeypatch)
    cfgs.artifacts_cache.artifact("type_overrides").make()
    endpoints(monkeypatch, items=[ESPERANTO], identifiers={}, replaced=[])
    with pytest.raises(ArtifactError, match="down from 11"):
        cfgs.artifacts_cache.artifact("type_overrides").make()


def test_post_reconcile_changes_nothing():
    """It used to apply the overrides to a copy nothing stored."""
    from lux_pipeline.process.base.mapper import Mapper
    m = Mapper.__new__(Mapper)
    rec = {"data": {"id": "x", "type": "Type", "equivalent": [{"id": AAT + "300388306"}]}}
    assert m.post_reconcile(rec) is None and rec["data"]["type"] == "Type"


LCSH = "http://id.loc.gov/authorities/subjects/"


def lcsh_record(ident, label, close=()):
    """An LCSH heading as the dump has it (compacted madsrdf): a Topic."""
    return {"identifier": ident, "data": {"@graph": [
        {"@id": LCSH + ident, "@type": ["madsrdf:Topic", "madsrdf:Authority", "skos:Concept"],
         "madsrdf:authoritativeLabel": {"@language": "en", "@value": label},
         "madsrdf:hasCloseExternalAuthority": [{"@id": c} for c in close]}]}}


@pytest.fixture
def built(tmp_path, monkeypatch):
    """An installation with ycba, aat, lcsh and lcnaf whose type_overrides
    artifact (from the stubbed endpoints, plus Esperanto's LCSH id) and the
    entity judgments store compiled from it are made before the mappers are
    built."""
    root = make_installation(tmp_path, sources=("ycba", "aat", "lcsh", "lcnaf"))
    (root / "config_cache" / "type_overrides.json").write_text(json.dumps(RECORD))
    (root / "config_cache" / "entity_judgments.json").write_text(json.dumps(STORE))
    endpoints(monkeypatch)
    cache = make_configs(root).artifacts_cache
    cache.artifact("type_overrides").make()
    cache.artifact("entity_judgments").make()
    cfgs = make_configs(root, instantiate=True)
    # merged's reconciler, which trash_different_from asks for known
    # different-from pairs: this installation has none configured
    cfgs.differents = {}
    cfgs.results["merged"]["reconciler"] = SimpleNamespace(
        reconcile=lambda recid, kind: cfgs.differents.get(recid, []))
    return cfgs


def test_an_lcsh_language_heading_is_stored_as_a_language(built):
    """LCSH language headings are madsrdf:Topic records, which the LC mapper
    maps as Type; the override, applied as the record is mapped, is what
    the recordcache keeps (and so what reconcile and merge read)."""
    src = built.external["lcsh"]
    mapped = src["mapper"].transform(lcsh_record("sh85051829", "French language",
                                                 [WD + "Q150"]), None)
    assert mapped["data"]["type"] == "Type"
    stored = src["acquirer"].do_post_map(mapped, "Type", True)
    assert stored["data"]["type"] == "Language"
    # the identity key is the same either way (Language's parent is Type)
    assert stored["identifier"] == "sh85051829##quaType"
    assert src["recordcache"]["sh85051829##quaType"]["data"]["type"] == "Language"


def test_by_its_own_id_when_wikidata_is_not_a_source(built):
    """Without wikidata configured, fix_links drops the Wikidata link LC
    gives; the heading's own id, which the list has from P244, still
    matches."""
    src = built.external["lcsh"]
    mapped = src["mapper"].transform(lcsh_record("sh85044883", "Esperanto", [WD + "Q143"]), None)
    stored = src["acquirer"].do_post_map(mapped, "Type", True)
    assert stored["data"]["type"] == "Language"
    assert all("wikidata" not in e["id"] for e in stored["data"].get("equivalent", []))


def test_an_lcsh_topic_that_is_no_language_stays_a_type(built):
    src = built.external["lcsh"]
    mapped = src["mapper"].transform(lcsh_record("sh85074776", "Laser fusion"), None)
    assert src["acquirer"].do_post_map(mapped, "Type", True)["data"]["type"] == "Type"


def test_an_internal_record_with_a_language_equivalent(built):
    src = built.internal["ycba"]
    ns = src["namespace"]
    rec = {"identifier": "concept/1", "data": {
        "id": ns + "concept/1", "type": "Type", "_label": "French",
        "equivalent": [{"id": AAT + "300388306", "type": "Type", "_label": "French"}]}}
    stored = src["acquirer"].do_post_map(rec, "Type", True)
    assert stored["data"]["type"] == "Language"
    assert src["recordcache"]["concept/1"]["data"]["type"] == "Language"


def test_a_known_different_equivalent_does_not_count(built):
    """trash_different_from runs first: an equivalent the different-from
    index says is not the same thing gives no class."""
    src = built.internal["ycba"]
    ns = src["namespace"]
    built.differents[ns + "concept/2"] = [AAT + "300388306"]
    rec = {"identifier": "concept/2", "data": {
        "id": ns + "concept/2", "type": "Type", "_label": "Frenchness",
        "equivalent": [{"id": AAT + "300388306", "type": "Type", "_label": "French"}]}}
    stored = src["acquirer"].do_post_map(rec, "Type", True)
    assert stored["data"]["type"] == "Type" and not stored["data"]["equivalent"]


def test_the_store_is_opened_once_per_process(built):
    from lux_pipeline.artifacts.stores.entity_judgments import JudgmentStore
    a = JudgmentStore.opened(built)
    assert a is JudgmentStore.opened(built)
    # Wikidata is not a source here: only the AAT and LC ids are judged
    assert len(a) == 6 and a.get(AAT + "300388306")["type"] == "Language"


def test_the_record_checks_clean(tmp_path):
    from lux_pipeline.config_checks import ArtifactCheck
    cfgs = install(tmp_path)
    assert ArtifactCheck("type_overrides", RECORD, cfgs).own_problems() == []
    assert ArtifactCheck(
        "type_overrides", {**RECORD, "aatroot": "1"}, cfgs).own_problems() == [
        "warning: aatroot is not a key of LanguageTypes or of every artifact: a typo is ignored"]


# --- the AAT part from a kept list (Getty's endpoint cannot give it), Wikidata and LC live ----

KEPT_AAT = [AAT + "300388282", AAT + "300389334", AAT + "300000009"]


def with_kept_aat(tmp_path, lines=None):
    kept = tmp_path / "aat_languages.csv"
    kept.write_text("uri\n" + "\n".join(KEPT_AAT if lines is None else lines) + "\n")
    return {**RECORD, "aatFrom": str(kept)}, kept


def test_a_kept_aat_list_stands_for_getty_and_the_rest_is_asked(tmp_path, monkeypatch, caplog):
    record, kept = with_kept_aat(tmp_path)
    cfgs = install(tmp_path, record)
    asked = endpoints(monkeypatch)
    with caplog.at_level(logging.INFO, logger="lux_pipeline"):
        entry = cfgs.artifacts_cache.artifact("type_overrides").make()
    data = json.loads(Path(cfgs.artifacts_dir, "type_overrides.json").read_text())
    assert data == {u: "Language" for u in [
        ESPERANTO, FRENCH, JIBU, *KEPT_AAT,             # the kept AAT list, as it is
        "http://id.loc.gov/authorities/subjects/sh85044883",
        "http://id.loc.gov/authorities/subjects/sh85051829",
        "http://id.loc.gov/vocabulary/languages/epo",
        "http://id.loc.gov/vocabulary/languages/fre"]}
    # Getty is not asked, nor Wikidata for AAT ids
    assert [h for h, _ in asked] == ["query.wikidata.org"] * 3
    assert not any("P1014" in q for _, q in asked)
    assert "wikidata 3, aat kept 3, lcsh 2" in caplog.text
    assert entry["from"]["aatFrom"]["path"] == str(kept)
    cache = cfgs.artifacts_cache
    assert cache.artifact("type_overrides").stale() is None
    kept.write_text(kept.read_text() + AAT + "300000010\n")
    level, why = cache.artifact("type_overrides").stale()
    assert level == "warning" and "its aatFrom, changed" in why


def test_the_kept_aat_list_in_the_codebase_is_aat_ids(tmp_path, monkeypatch):
    record = {**RECORD, "aatFrom": "package:lux_pipeline.sources.getty/data/aat_languages.csv"}
    cfgs = install(tmp_path, record)
    endpoints(monkeypatch)
    cfgs.artifacts_cache.artifact("type_overrides").make()
    data = json.loads(Path(cfgs.artifacts_dir, "type_overrides.json").read_text())
    aat = [u for u in data if u.startswith(AAT)]
    assert len(aat) > 1000 and AAT + "300388282" in aat


@pytest.mark.parametrize("lines,message", [
    ([AAT + "1", "http://www.wikidata.org/entity/Q1"], "lines that are not AAT URIs"),
    ([], "names no AAT URI"),
])
def test_a_bad_kept_aat_list_makes_nothing(tmp_path, monkeypatch, lines, message):
    record, _ = with_kept_aat(tmp_path, lines)
    cfgs = install(tmp_path, record)
    endpoints(monkeypatch)
    with pytest.raises(ArtifactError, match=message):
        cfgs.artifacts_cache.artifact("type_overrides").make()


def test_aat_from_record_problems():
    from lux_pipeline.artifacts.languages import LanguageTypes
    assert LanguageTypes.record_problems(RECORD) == []
    assert LanguageTypes.record_problems(
        {**RECORD, "aatFrom": "package:lux_pipeline.sources.getty/data/aat_languages.csv"}) == []
    assert "is not in the codebase" in LanguageTypes.record_problems(
        {**RECORD, "aatFrom": "package:lux_pipeline.sources.getty/data/nothing.csv"})[0]
    assert "aatFrom should be a path" in LanguageTypes.record_problems({**RECORD, "aatFrom": 3})[0]
