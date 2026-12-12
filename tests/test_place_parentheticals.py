"""The ``place_parentheticals`` artifact (`artifacts/places.PlaceParentheticals`):
the library's place-name parentheticals resolved to parents through LCNAF's
label index and records (TGN where LCNAF links one), and to types from the
curated list; and the two rules that read the tables
(`artifacts/rules/places.ParentheticalPlace`, `ParentheticalPlaceType`). On the W00
installation; no database, no network."""

import csv
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.artifacts import cache as artifact_cache
from lux_pipeline.artifacts.places import PlaceParentheticals, lc_links, read_list, tgn_place
from lux_pipeline.artifacts.copied import package_path
from lux_pipeline.artifacts.stores import rule_tables
from lux_pipeline.artifacts.rules.places import ParentheticalPlace, ParentheticalPlaceType, parenthetical
from index_stubs import write_index
from lux_pipeline.storage.idmap.lmdb import TabLmdb
from webui_fixtures import make_configs, make_installation

SOURCES = ("ycba", "aat", "ils", "lcsh", "lcnaf")
NODE = "https://linked-art.library.yale.edu/node/"
NAF = "http://id.loc.gov/authorities/names/"
SH = "http://id.loc.gov/authorities/subjects/"
WD = "http://www.wikidata.org/entity/"
TGN = "http://vocab.getty.edu/tgn/"
AAT = "http://vocab.getty.edu/aat/"
PRIMARY = "http://vocab.getty.edu/aat/300404670"
FILES = ["place_parentheticals/parents.json", "place_parentheticals/types.json",
         "place_parentheticals/unresolved.tsv"]


def lib(n):
    return f"{NODE}00000000-0000-4000-8000-{n:012d}"


GENERATOR = {"name": "place_parentheticals", "type": "artifact",
             "generatorClass": "lux_pipeline.artifacts.places.PlaceParentheticals",
             "files": FILES, "sources": ["ils", "lcnaf", "lcsh", "wikidata"],
             "inputs": ["lcnaf.reconcile_label", "lcsh.reconcile_label"], "maxAgeDays": None}
RULE_TABLES = {"name": "rule_tables", "type": "artifact",
               "generatorClass": "lux_pipeline.artifacts.stores.rule_tables.RuleTables",
               "files": ["rule_tables.lmdb"], "artifacts": ["place_parentheticals"]}
PARENT_RULE = {"name": "parenthetical_places", "type": "rule",
               "ruleClass": "lux_pipeline.artifacts.rules.places.ParentheticalPlace",
               "table": "parenthetical_places", "sources": ["ils"], "mode": "replace"}
TYPE_RULE = {"name": "parenthetical_place_types", "type": "rule",
             "ruleClass": "lux_pipeline.artifacts.rules.places.ParentheticalPlaceType",
             "table": "parenthetical_place_types", "sources": ["ils"]}

# the library's records: (number, type, primary name)
LIBRARY = [
    (1, "Place", "Lyon (France)"),
    (2, "Place", "Nice (France)."),                 # punctuation after: read too
    (3, "Place", "San Diego (Calif.)"),             # an LC abbreviation: California
    (4, "Place", "Austin (Tex.)"),                  # LCNAF links two TGN places: Wikidata's one
    (5, "Place", "Montréal (Quebec)"),              # LC's heading Québec (Province); no TGN anywhere
    (6, "Place", "Kent (England : County)"),        # no England heading here; a type
    (7, "Place", "Bologna (Italy : Province)"),     # a parent and a type
    (8, "Place", "Atlantis (Extinct city)"),        # a type only
    (9, "Place", "Nowhere (Utopia)"),               # nothing
    (10, "Place", "Trastevere (Rome, Italy)"),      # the second piece
    (11, "Place", "Somewhere (District)"),          # a type word with no concept chosen
    (12, "Place", "Paris (Smith)"),                 # an LCNAF heading, but a Person
    (13, "Type", "Lyon (France)"),                  # not a Place: not read
    (14, "Place", "Plain"),
    (15, "Place", "Kassel (Hesse)"),                # the one heading Hesse (...): Hesse (Germany)
    (16, "Place", "Elm (Springfield)"),             # several Springfield (...): none
    (17, "Place", "Timbuktu (Africa)"),             # an LCSH heading
]


def mads(ident, label, *links, full=False, ns=NAF):
    """An LCNAF (or LCSH) datacache record linking to `links`."""
    rwo = "http://www.loc.gov/mads/rdf/v1#identifiesRWO" if full else "madsrdf:identifiesRWO"
    return {"@context": "http://id.loc.gov/authorities/names/context.json",
            "@graph": [{"@id": ns + ident, "@type": ["madsrdf:Authority", "madsrdf:Geographic"],
                        "madsrdf:authoritativeLabel": label,
                        rwo: [{"@id": link} for link in links]}]}


LCNAF = {
    "n1": mads("n1", "France", TGN + "1000070-place", "http://www.wikidata.org/entity/Q142"),
    "n2": mads("n2", "California", TGN + "7007157"),
    "n3": mads("n3", "Texas", TGN + "7007826", TGN + "2715892", WD + "Q1439"),
    "n4": mads("n4", "Québec (Province)", WD + "Q176", full=True),
    "n5": mads("n5", "Italy", "https://vocab.getty.edu/tgn/1000080-place"),
    "n6": mads("n6", "Smith", ),
    "n7": mads("n7", "Hesse (Germany)"),
    "n8": mads("n8", "Springfield (Ill.)"),
    "n9": mads("n9", "Springfield (Mass.)"),
}
# the label indexes, as LCIndexLoader writes them: label lower-cased -> [identifier, class]
LABELS = {"france": ["n1", "Place"], "california": ["n2", "Place"], "texas": ["n3", "Place"],
          "québec (province)": ["n4", "Place"], "italy": ["n5", "Place"], "smith": ["n6", "Person"],
          "hesse (germany)": ["n7", "Place"], "hesse (germany). verfassung": ["n70", "LinguisticObject"],
          "hessen (germany)": ["n71", "Place"],
          "springfield (ill.)": ["n8", "Place"], "springfield (mass.)": ["n9", "Place"]}
LCSH = {"sh1": mads("sh1", "Africa", TGN + "7001242", ns=SH)}
SH_LABELS = {"africa": ["sh1", "Place"]}
# Wikidata's datacache, as its loader keeps a record: a property's values as a list
WIKIDATA = {"Q1439": {"id": "Q1439", "P1667": ["7007826"]}, "Q176": {"id": "Q176", "P31": ["Q11828004"]}}


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.setattr(artifact_cache, "_warned", set())
    monkeypatch.setattr(rule_tables, "_stores", {})


def library_record(n, typ, name):
    return {"id": lib(n), "type": typ, "_label": name,
            "identified_by": [{"type": "Name", "content": name,
                               "classified_as": [{"id": PRIMARY, "type": "Type"}]}]}


def install(tmp_path, records=(GENERATOR, RULE_TABLES, PARENT_RULE, TYPE_RULE), index=True):
    root = make_installation(tmp_path, sources=SOURCES)
    naf = json.loads((root / "config_cache" / "lcnaf.json").read_text())
    naf["indexes"] = {"reconcile_label": {}}
    (root / "config_cache" / "lcnaf.json").write_text(json.dumps(naf))
    # TGN configured, so its URIs are canonical (the fixture has no TGN source)
    tgn = dict(naf, name="tgn", namespace=TGN, matches=["vocab.getty.edu/tgn/"],
               fetch="https://vocab.getty.edu/tgn/{identifier}.jsonld", merge_order=12,
               mapperClass="lux_pipeline.sources.getty.mapper.TgnMapper")
    del tgn["indexes"]
    (root / "config_cache" / "tgn.json").write_text(json.dumps(tgn))
    sh = json.loads((root / "config_cache" / "lcsh.json").read_text())
    sh["indexes"] = {"reconcile_label": {}}
    (root / "config_cache" / "lcsh.json").write_text(json.dumps(sh))
    wd = dict(tgn, name="wikidata", namespace=WD, matches=["www.wikidata.org/entity/"],
              fetch="https://www.wikidata.org/wiki/Special:EntityData/{identifier}.json",
              merge_order=13, mapperClass="lux_pipeline.sources.wikidata.mapper.WdMapper")
    (root / "config_cache" / "wikidata.json").write_text(json.dumps(wd))
    for rec in records:
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec))
    cfgs = make_configs(root, sources=SOURCES)
    cache = cfgs.artifacts_cache
    ils, naf_cache = cache.datacache("ils"), cache.datacache("lcnaf")
    for n, typ, name in LIBRARY:
        ils[lib(n).rsplit("/", 1)[1]] = library_record(n, typ, name)
    for ident, data in LCNAF.items():
        naf_cache[ident] = data
    for ident, data in LCSH.items():
        cache.datacache("lcsh")[ident] = data
    for ident, data in WIKIDATA.items():
        cache.datacache("wikidata")[ident] = data
    cache.close()
    if index:
        for source, labels in (("lcnaf", LABELS), ("lcsh", SH_LABELS)):
            write_index(cfgs, source, "reconcile_label", labels)
    return root


def made(tmp_path):
    root = install(tmp_path)
    cfgs = make_configs(root, sources=SOURCES)
    cache = cfgs.artifacts_cache
    for name in cache.make_order(["place_parentheticals", "rule_tables"]):
        cache.make(name)
    return root, cfgs


def read_file(cfgs, rel):
    path = cfgs.artifacts_cache.path("place_parentheticals", rel)
    if rel.endswith(".json"):
        return json.loads(Path(path).read_text())
    with open(path, newline="") as fh:
        return list(csv.reader(fh, delimiter="\t"))


# --- reading ------------------------------------------------------------------------------


def test_a_parenthetical_with_punctuation_after_it():
    assert parenthetical("Quebec (Province).") == "Province"
    assert parenthetical("Lyon (France)") == "France"
    assert parenthetical(" Lyon (France) ;") == "France"
    assert parenthetical("Odd (name) here") is None
    assert parenthetical("Plain") is None


def test_lc_links_compact_and_full_keys():
    assert lc_links(LCNAF["n1"], NAF + "n1") == [TGN + "1000070-place",
                                                  "http://www.wikidata.org/entity/Q142"]
    assert lc_links(LCNAF["n4"], NAF + "n4") == ["http://www.wikidata.org/entity/Q176"]
    assert lc_links({"value": LCNAF["n2"]["@graph"]}, NAF + "n2") == [TGN + "7007157"]
    assert lc_links(LCNAF["n1"], NAF + "nope") == []


def test_items_with_prefix(tmp_path):
    db = TabLmdb.open(str(tmp_path / "x.lmdb"), "c")
    for k, v in LABELS.items():
        db[k] = v
    db.commit()
    assert [k for k, _ in db.items_with_prefix("hesse (")] == [
        "hesse (germany)", "hesse (germany). verfassung"]       # not hessen (germany)
    assert list(db.items_with_prefix("springfield (", 1)) == [("springfield (ill.)", ["n8", "Place"])]
    assert list(db.items_with_prefix("zzz")) == [] and list(db.items_with_prefix("")) == []
    db.close()


def test_tgn_place():
    assert tgn_place(TGN + "1000070-place") == TGN + "1000070"
    assert tgn_place("https://vocab.getty.edu/tgn/1000080") == TGN + "1000080"
    assert tgn_place("http://www.wikidata.org/entity/Q142") is None


def test_the_curated_lists_read():
    types = read_list(PlaceParentheticals.optional_keys["types"], ("text", "uri"))
    assert types["Province"]["uri"] == AAT + "300000774"
    assert types["District"]["uri"] == ""        # a type word, no concept chosen
    aliases = read_list(PlaceParentheticals.optional_keys["aliases"], ("text", "heading"))
    assert aliases["Calif."]["heading"] == "California"
    assert aliases["R.S.F.S.R."]["heading"] == "Russia (Federation)"
    # no text is both a type and an alias
    assert not set(types) & set(aliases)
    assert Path(package_path(PlaceParentheticals.optional_keys["types"])).is_file()


# --- making it ----------------------------------------------------------------------------


def test_the_tables_and_the_report(tmp_path):
    root, cfgs = made(tmp_path)
    assert read_file(cfgs, FILES[0]) == {
        "Calif.": TGN + "7007157",
        "France": TGN + "1000070",      # the -place link
        "Italy": TGN + "1000080",       # https and -place: canonical; for Bologna and Trastevere
        "Quebec": NAF + "n4",           # no TGN link, nor on its Wikidata item: LCNAF's own
        "Tex.": TGN + "7007826",        # two TGN links: its Wikidata item's one
        "Hesse": NAF + "n7",            # the one Place heading Hesse (...)
        "Africa": TGN + "7001242",      # LCSH's
    }
    assert read_file(cfgs, FILES[1]) == {
        "County": AAT + "300000771", "Extinct city": AAT + "300167671",
        "Province": AAT + "300000774"}
    report = read_file(cfgs, FILES[2])
    assert report[0] == ["text", "records", "why"]
    assert sorted(r[0] for r in report[1:]) == ["England : County", "Smith", "Springfield", "Utopia"]
    why = {r[0]: r[2] for r in report[1:]}
    assert why["Utopia"] == "Utopia: no lcnaf/lcsh heading 'Utopia'"
    assert why["Smith"] == "Smith: the lcnaf heading 'Smith' is a Person"
    assert why["Springfield"] == ("Springfield: several lcnaf headings Springfield (...): "
                                  "springfield (ill.), springfield (mass.)")
    entry = cfgs.artifacts_cache.entry("place_parentheticals")
    assert {f["path"]: f["rows"] for f in entry["files"]} == {FILES[0]: 7, FILES[1]: 3, FILES[2]: None}


def test_the_rules_use_them(tmp_path):
    root, cfgs = made(tmp_path)
    assert not cfgs.artifacts_cache.entry("rule_tables").get("left_out")
    rules = rule_tables.RuleSet(cfgs, "ils").for_class("Place")
    store = rule_tables.tables_store(cfgs)

    def apply(n):
        data = library_record(*LIBRARY[n - 1])
        done = dict(rule_tables.apply(rules, data, store))
        return data, done

    data, done = apply(7)       # Bologna (Italy : Province)
    assert data["part_of"] == [{"id": TGN + "1000080", "type": "Place", "_label": "Italy"}]
    assert data["classified_as"] == [{"id": AAT + "300000774", "type": "Type", "_label": "Province"}]
    assert set(done) == {"parenthetical_places", "parenthetical_place_types"}
    data, _ = apply(2)          # Nice (France).
    assert data["part_of"][0]["id"] == TGN + "1000070"
    data, done = apply(8)       # Atlantis (Extinct city): a type, no parent
    assert "part_of" not in data and data["classified_as"][0]["id"] == AAT + "300167671"
    data, done = apply(9)       # Nowhere (Utopia)
    assert done == {} and "part_of" not in data and "classified_as" not in data


def test_the_type_rule_modes():
    found = {"Province": AAT + "300000774"}
    rec = library_record(7, "Place", "Bologna (Italy : Province)")
    rec["classified_as"] = [{"id": AAT + "300000774", "type": "Type"}]
    rule = ParentheticalPlaceType(TYPE_RULE, None)
    assert rule.mode == "append"
    assert rule.keys(rec) == ["Italy", "Italy : Province", "Province"]
    assert rule.apply(rec, found) is None                  # has it already
    rec["classified_as"] = [{"id": AAT + "300008389", "type": "Type"}]
    assert rule.apply(rec, found) == f"classified_as {AAT}300000774 (Province)"
    assert len(rec["classified_as"]) == 2
    rec["classified_as"] = [{"id": AAT + "300008389", "type": "Type"}]
    only = ParentheticalPlaceType(dict(TYPE_RULE, mode="add_if_none"), None)
    assert only.apply(rec, found) is None and len(rec["classified_as"]) == 1
    assert ParentheticalPlace.modes[0] == "replace"


def test_record_problems():
    assert PlaceParentheticals.record_problems(GENERATOR) == []
    assert PlaceParentheticals.record_problems(dict(GENERATOR, files=FILES[:2])) == [
        "files should be one ending parents.json (the parents table), one ending types.json "
        "(the types table) and one .tsv (the report)"]
    assert PlaceParentheticals.record_problems(
        dict(GENERATOR, inputs=["lcnaf.reconcile_label"])) == [
        "inputs should name each authority's label index; it does not name lcsh.reconcile_label"]
    assert PlaceParentheticals.record_problems(
        dict(GENERATOR, authorities="lcnaf", inputs=["lcnaf.reconcile_label"])) == []


def test_it_needs_the_label_indexes_made(tmp_path):
    root = install(tmp_path, records=(GENERATOR,), index=False)
    cfgs = make_configs(root, sources=SOURCES)
    with pytest.raises(Exception, match=r"input lcnaf.reconcile_label: never made; .*make its "
                                        r"inputs first: lux artifact --type "
                                        r"lcnaf.reconcile_label,lcsh.reconcile_label"):
        cfgs.artifacts_cache.make("place_parentheticals")


def test_an_authority_not_among_its_inputs(tmp_path):
    root = install(tmp_path, records=(dict(GENERATOR, inputs=["lcnaf.reconcile_label"]),))
    cfgs = make_configs(root, sources=SOURCES)
    with pytest.raises(Exception, match="lcsh.reconcile_label is not among its inputs"):
        cfgs.artifacts_cache.make("place_parentheticals")


def test_a_label_index_made_again_makes_it_stale(tmp_path):
    root, cfgs = made(tmp_path)
    cache = cfgs.artifacts_cache
    assert cache.stale("place_parentheticals", check_sources=False) is None
    assert cache.make_order(["lcnaf.reconcile_label"]) == [
        "lcnaf.reconcile_label", "place_parentheticals", "rule_tables"]
    write_index(cfgs, "lcnaf", "reconcile_label", dict(LABELS, extra=["n99", "Place"]))
    assert cache.stale("place_parentheticals", check_sources=False) == (
        "warning", "input lcnaf.reconcile_label made again since it was made")


def test_it_needs_both_datacaches_loaded(tmp_path):
    root = make_installation(tmp_path, sources=SOURCES)
    (root / "config_cache" / "place_parentheticals.json").write_text(json.dumps(GENERATOR))
    cfgs = make_configs(root, sources=SOURCES)
    level, why = cfgs.artifacts_cache.stale("place_parentheticals")
    assert level == "error"
