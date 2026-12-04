"""The ``periods_by_name`` artifact (`artifacts/periods.PeriodsByName`):
LCSH's period labels resolved to the library's Period records by the span
their names say (`process/utils/period_spans`), and the records with one
key made equivalents, as members of ``rule_tables`` and ``pairs``. On the
W00 installation; no database, no network."""

import csv
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.artifacts import cache as artifact_cache
from lux_pipeline.artifacts.periods import PeriodsByName, lcsh_periods, primary_name
from lux_pipeline.artifacts.stores import PairsStore
from lux_pipeline.process.utils import pairs as pair_utils
from lux_pipeline.process.utils import rules as rule_utils
from lux_pipeline.process.utils.period_spans import name_key, show, span_key
from webui_fixtures import make_configs, make_installation

SOURCES = ("ycba", "aat", "ils", "lcsh", "lcnaf")
NODE = "https://linked-art.library.yale.edu/node/"
SH = "http://id.loc.gov/authorities/subjects/"
PRIMARY = "http://vocab.getty.edu/aat/300404670"


def lib(n):
    return f"{NODE}00000000-0000-4000-8000-{n:012d}"


GENERATOR = {"name": "periods_by_name", "type": "artifact",
             "generatorClass": "lux_pipeline.artifacts.periods.PeriodsByName",
             "files": ["periods_by_name.json", "sameAs/periods.csv"],
             "sources": ["ils", "lcsh"], "library": "ils", "subjects": "lcsh",
             "table": "periods_by_name", "maxAgeDays": None}
RULE_TABLES = {"name": "rule_tables", "type": "artifact",
               "generatorClass": "lux_pipeline.artifacts.stores.RuleTables",
               "files": ["rule_tables.lmdb"], "artifacts": ["periods_by_name"]}
PAIRS = {"name": "pairs", "type": "artifact",
         "generatorClass": "lux_pipeline.artifacts.stores.Pairs",
         "files": ["pairs.lmdb"], "artifacts": ["periods_by_name"]}
RULE = {"name": "lcsh_period_components", "type": "rule",
        "ruleClass": "lux_pipeline.rules.periods.PeriodComponents",
        "table": "periods_by_name", "sources": ["lcsh"]}

# the library's records: (number, type, name, as the primary name or the _label)
LIBRARY = [
    (1, "Period", "19th century", True),
    (2, "Period", "1800-1900", False),
    (3, "Period", "Victoria, 1837-1901", True),
    (4, "Period", "Victoria 1837-1901.", True),
    (5, "Period", "New York", True),       # a place the library typed Period
    (6, "Period", "New York", True),
    (7, "Type", "1789-1799", True),        # not a Period: not read
    (8, "Period", "Silurian", True),
]


def library_record(n, typ, name, primary):
    rec = {"id": lib(n), "type": typ, "_label": name if not primary else "x"}
    if primary:
        rec["identified_by"] = [{"type": "Name", "content": name,
                                 "classified_as": [{"id": PRIMARY, "type": "Type"}]}]
    return rec


def heading(ident, label, *components, own_type="madsrdf:ComplexSubject"):
    """An LCSH record: `components` are (madsrdf type, label) blank nodes,
    or a URI for a component with one."""
    top = {"@id": SH + ident, "@type": ["madsrdf:Authority", own_type],
           "madsrdf:authoritativeLabel": {"@language": "en", "@value": label}}
    graph, refs = [top], []
    for n, comp in enumerate(components):
        if isinstance(comp, str):
            refs.append({"@id": comp, "@type": "madsrdf:Geographic"})
            continue
        typ, lbl = comp
        bid = f"_:{ident}b{n}"
        refs.append({"@id": bid})
        graph.append({"@id": bid, "@type": ["madsrdf:Authority", typ],
                      "madsrdf:authoritativeLabel": {"@value": lbl}})
    if refs:
        top["madsrdf:componentList"] = {"@list": refs}
    return {"@context": "http://id.loc.gov/authorities/subjects/context.json", "@graph": graph}


LCSH = {
    "sh1": heading("sh1", "France--History--1800-1899", SH + "sh85051369",
                   ("madsrdf:Temporal", "1800-1899"), ("madsrdf:Topic", "Group instruction")),
    "sh2": heading("sh2", "Great Britain--History--Victoria, 1837-1901", SH + "sh85057122",
                   ("madsrdf:Temporal", "Victoria, 1837-1901")),
    "sh3": heading("sh3", "Capua (Italy)--History--Siege, 1501", SH + "sh85000001",
                   ("madsrdf:Temporal", "Siege, 1501")),
    "sh4": heading("sh4", "19th century", own_type="madsrdf:Temporal"),
    "sh5": heading("sh5", "Japan--History--10th century", SH + "sh85069409",
                   ("madsrdf:Temporal", "10th century")),
    "sh6": heading("sh6", "10th century", own_type="madsrdf:Temporal"),
    "sh7": heading("sh7", "England--New York", ("madsrdf:Geographic", "New York")),
}


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.setattr(artifact_cache, "_warned", set())
    monkeypatch.delenv(artifact_cache.WARNINGS_ENV, raising=False)
    monkeypatch.setattr(rule_utils, "_stores", {})
    monkeypatch.setattr(pair_utils, "_stores", {})


def install(tmp_path, records=(GENERATOR, RULE_TABLES, PAIRS, RULE)):
    root = make_installation(tmp_path, sources=SOURCES)
    for rec in records:
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec))
    cfgs = make_configs(root, sources=SOURCES)
    cache = cfgs.artifacts_cache
    ils, lcsh = cache.datacache("ils"), cache.datacache("lcsh")
    for n, typ, name, primary in LIBRARY:
        ils[lib(n).rsplit("/", 1)[1]] = library_record(n, typ, name, primary)
    for ident, data in LCSH.items():
        lcsh[ident] = data
    cache.close()
    return root


def made(tmp_path):
    root = install(tmp_path)
    cfgs = make_configs(root, sources=SOURCES)
    cache = cfgs.artifacts_cache
    for name in cache.make_order(["periods_by_name", "rule_tables", "pairs"]):
        cache.make(name)
    return root, cfgs


# --- the spans ------------------------------------------------------------------------------


@pytest.mark.parametrize("names", [
    ["1800-1900", "1800 to 1900", "1801-1900", "1800-1899", "1800-99", "19th century",
     "19th Century.", "19thcentury", "19th cent", "Nineteenth century", "19e siècle",
     "XIXe siècle", "Siglo XIX", "18--", "[18--].", "1800s"],
    ["1840-1849", "1840-1850", "184-", "1840s"],
    ["184-?", "[184-?].", "ca. 1840s"],                 # ? is approximate: a key of its own
    ["17th-18th centuries", "17th and 18th centuries", "17th to 18th century", "1600-1800"],
    ["333 B.C.-634 A.D.", "333 B. C.-634 A. D."],
    ["510-30 B.C.", "B.C. 510-30"],
    ["Victoria, 1837-1901", "Victoria 1837-1901.", "Victoria,1837-1901", "1837-1901 (Victoria)"],
    ["Revolution, 1911-1912", "Revolution of 1911-1912", "Revolution 1911-12."],
    ["Coup d'état, 2014", "Coup d'etat, 2014"],
    ["ca. 1870", "[ca. 1870].", "c. 1870", "approximately 1870", "circa 1870"],
])
def test_names_of_one_span_have_one_key(names):
    keys = {span_key(n) for n in names}
    assert len(keys) == 1 and None not in keys, {n: span_key(n) for n in names}


def test_spans_as_years():
    assert show(span_key("19th century")) == "1800..1899"
    assert show(span_key("To 1863")) == "..1863"
    assert show(span_key("1863-")) == "1863.."
    assert show(span_key("510-30 B.C.")) == "510 BC..30 BC"
    assert show(span_key("Early 19th century")) == "early | 1800..1832"
    assert show(span_key("Colonial period, ca. 1600-1775")) == "colonial period | ca | 1600..1775"
    # approximate, one day, a single year: not the same span
    assert len({span_key("1870"), span_key("ca. 1870"), span_key("1870 02 22")}) == 3


@pytest.mark.parametrize("name", ["Silurian", "13th centiry", "1830-196", "Heian period, 794-185",
                                  "15th and 18th century", "Early to 1100", "", None])
def test_what_it_cannot_read(name):
    assert span_key(name) is None


def test_names_it_cannot_read_meet_when_written_alike():
    assert name_key("Silurian") == name_key("silurian.") == ("=", "silurian")
    assert name_key("Silurian") != name_key("Devonian")
    assert name_key("") is None and name_key(None) is None


# --- reading the sources ------------------------------------------------------------------


def test_primary_name_else_label():
    assert primary_name(library_record(1, "Period", "19th century", True)) == "19th century"
    assert primary_name(library_record(2, "Period", "1800-1900", False)) == "1800-1900"
    assert primary_name({}) == ""


def test_lcsh_periods_reads_temporal_blank_components_and_its_own_type():
    assert lcsh_periods(LCSH["sh1"], SH + "sh1") == (["1800-1899"], None)
    assert lcsh_periods(LCSH["sh7"], SH + "sh7") == ([], None)
    assert lcsh_periods(LCSH["sh4"], SH + "sh4") == ([], "19th century")
    assert lcsh_periods(LCSH["sh1"], SH + "nope") == ([], None)


# --- making it ----------------------------------------------------------------------------


def test_the_table_and_the_pairs(tmp_path):
    root, cfgs = made(tmp_path)
    cache = cfgs.artifacts_cache
    table = json.loads(Path(cache.path("periods_by_name", "periods_by_name.json")).read_text())
    assert table == {
        "1800-1899": lib(1),             # 19th century and 1800-1900: the first
        "victoria, 1837-1901": lib(3),
        "10th century": SH + "sh6",      # no library record: LCSH's own period
    }                                    # Siege, 1501: nothing has it; Group instruction: no period
    with open(cache.path("periods_by_name", "sameAs/periods.csv"), newline="") as fh:
        rows = list(csv.reader(fh))
    assert rows[0] == ["from", "to", "key"]
    assert sorted(rows[1:]) == sorted([
        [lib(1), lib(2), "1800..1899"],
        [lib(1), SH + "sh4", "1800..1899"],
        [lib(3), lib(4), "victoria | 1837..1901"],
        [lib(5), lib(6), "new york"],
    ])
    entry = cache.entry("periods_by_name")
    assert {f["path"]: f["rows"] for f in entry["files"]} == {
        "periods_by_name.json": 3, "sameAs/periods.csv": 4}


def test_the_stores_take_them(tmp_path):
    root, cfgs = made(tmp_path)
    store = PairsStore(cfgs.artifacts_cache.path("pairs"))
    assert {k: sorted(v) for k, v in store.partners("equivs", [lib(1)]).items()} == {
        lib(1): sorted([lib(2), SH + "sh4"])}
    assert store.partners("equivs", [lib(4)]) == {lib(4): [lib(3)]}
    assert store.origins("equivs", lib(1), lib(2)) == [{"artifact": "periods_by_name", "line": 2}]
    assert not cfgs.artifacts_cache.entry("pairs").get("left_out")
    assert not cfgs.artifacts_cache.entry("rule_tables").get("left_out")


def test_an_lcsh_heading_gets_the_library_period(tmp_path):
    root, _ = made(tmp_path)
    src = make_configs(root, instantiate=True, sources=SOURCES).external["lcsh"]
    out = src["mapper"].transform({"identifier": "sh2", "data": json.loads(json.dumps(LCSH["sh2"]))},
                                  "Type")
    data = src["acquirer"].do_post_map(out, "Type", False)["data"]
    assert [r["id"] for r in data["created_by"]["influenced_by"]] == [SH + "sh85057122", lib(3)]


def test_record_problems():
    assert PeriodsByName.record_problems(GENERATOR) == []
    assert PeriodsByName.record_problems(dict(GENERATOR, files=["periods_by_name.json"])) == [
        "files should be one .json (the table) and one .csv (the pairs)"]


def test_it_needs_both_datacaches_loaded(tmp_path):
    root = make_installation(tmp_path, sources=SOURCES)
    for rec in (GENERATOR,):
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec))
    cfgs = make_configs(root, sources=SOURCES)
    level, why = cfgs.artifacts_cache.stale("periods_by_name")
    assert level == "error"
    with pytest.raises(Exception, match="datacache is empty"):
        cfgs.artifacts_cache.make("periods_by_name")
