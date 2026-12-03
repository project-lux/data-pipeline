"""Record rules (docs/artifacts.md, "Record rules"): ``rule`` configuration
records, the ``rule_tables`` store compiled from its members' table rows
and checked by each table's rule, the rules applied in `post_mapping`
after the entity judgments, and the first rule, `ParentheticalPlace`,
whose table is the sheet's Parenthetical Places tab. On the W00
installation; no database, no network."""

import csv
import json
import logging
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline import config_store
from lux_pipeline.artifacts import cache as artifact_cache
from lux_pipeline.artifacts.base import ArtifactError
from lux_pipeline.artifacts.stores import TableStore
from lux_pipeline.cli import sheets as sheets_cli
from lux_pipeline.process import sheets
from lux_pipeline.process.utils import rules as rule_utils
from lux_pipeline.rules.base import Rule, rule_class, table_rules
from lux_pipeline.rules.places import (ParentheticalPlace, candidates, parent_of, parenthetical,
                                       primary_name)
from webui_fixtures import make_configs, make_installation

LCNAF = "http://id.loc.gov/authorities/names/"
AAT = "http://vocab.getty.edu/aat/"
PRIMARY = {"id": AAT + "300404670", "type": "Type"}
SOURCES = ("ycba", "aat", "lcnaf")
GERMANY, FRANCE, ENGLAND = LCNAF + "n80125898", LCNAF + "n79058874", LCNAF + "n82068148"
PLACES = "parenthetical_places"


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.setattr(artifact_cache, "_warned", set())
    monkeypatch.delenv(artifact_cache.WARNINGS_ENV, raising=False)
    monkeypatch.setattr(rule_utils, "_stores", {})


def rule_record(name=PLACES, **extra):
    return {"name": name, "type": "rule", "ruleClass": "lux_pipeline.rules.places.ParentheticalPlace",
            "table": PLACES, "sources": ["lcnaf"], "classes": ["Place"], **extra}


def member(name, rows):
    return {"name": name, "type": "artifact", "generatorClass": "artifact_fixtures.Tabled",
            "files": [f"{name}.json"], "rows": rows}


def store_record(members):
    return {"name": "rule_tables", "type": "artifact",
            "generatorClass": "lux_pipeline.artifacts.stores.RuleTables",
            "files": ["rule_tables.lmdb"], "artifacts": members}


def install(tmp_path, *records):
    root = make_installation(tmp_path, sources=SOURCES)
    for rec in records:
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec))
    return root


def made(tmp_path, rows, *more, members=None):
    """An installation with the rule, a member giving `rows` and the store
    made from it; returns the artifacts cache."""
    members = members or [member("m", rows)]
    root = install(tmp_path, rule_record(), *members, store_record([m["name"] for m in members]),
                   *more)
    cache = make_configs(root, sources=SOURCES).artifacts_cache
    for name in cache.make_order([m["name"] for m in members]):
        cache.make(name)
    return cache


def place(name, uri=LCNAF + "n00000001", **extra):
    return {"id": uri, "type": "Place", "_label": name,
            "identified_by": [{"type": "Name", "content": name, "classified_as": [PRIMARY]}],
            **extra}


# --- the parser: the library mapper's, for every source ------------------------------------


KNOWN = {"France", "Germany", "England", "London, England", "Paris, France", "Sweden",
         "Austria", "Calif."}


@pytest.mark.parametrize("name, parent", [
    ("Lyon (France)", "France"),
    ("Soho (London, England)", "London, England"),        # known whole
    ("Sanssouci (Potsdam, Germany)", "Germany"),          # the second part first
    ("Mitte (Berlin, Atlantis)", None),
    ("X (Germany, Bavaria)", "Germany"),                  # then the first
    ("Saint-Denis (Abbey : Paris, France)", "Paris, France"),
    ("Cley (Norfolk, England : Parish)", "England"),
    ("Malmö (Sweden : Kommun)", "Sweden"),
    ("Danube (Austria and Hungary)", "Austria"),
    ("Danube (Hungary and Austria)", "Austria"),
    ("Paris (Texas)", None),
    ("No parentheses", None),
    ("Bad(France)", None),                                # no space before the parenthesis
])
def test_parent_of(name, parent):
    par = parenthetical(name)
    assert (parent_of(par, KNOWN) if par else None) == parent
    if parent:
        assert parent in candidates(par)


def test_the_whole_text_first_when_the_table_has_it():
    # as the LCNAF mapper looked it up; the library's parser split it
    assert parent_of("England : Parish", {"England", "England : Parish"}) == "England : Parish"
    assert parent_of("England : Parish", {"England"}) == "England"


def test_a_side_of_a_colon_is_stripped_before_it_is_looked_up():
    # the library mapper looked up " Paris, France" (leading space) as it
    # came from the split, missed it, and fell back to France
    assert parent_of("Abbey : Paris, France", {"Paris, France", "France"}) == "Paris, France"


def test_the_name_is_the_first_primary_name_else_the_label():
    rec = {"_label": "Label (France)", "identified_by": [
        {"type": "Name", "content": "Alt (Germany)", "classified_as": [{"id": AAT + "300264273"}]},
        {"type": "Name", "content": "Primary (England)", "classified_as": [PRIMARY]}]}
    assert primary_name(rec) == "Primary (England)"
    assert primary_name({"_label": "Label (France) "}) == "Label (France)"
    assert primary_name({}) == ""


def test_parenthetical_place_replaces_or_adds_if_none():
    found = {"France": FRANCE}
    rec = place("Lyon (France)", part_of=[{"id": GERMANY, "type": "Place"}])
    rule = ParentheticalPlace(rule_record(), None)
    assert rule.keys(rec) == ["France"]
    assert rule.apply(rec, found) == f"part_of {FRANCE} (France)"
    assert rec["part_of"] == [{"id": FRANCE, "type": "Place", "_label": "France"}]

    rec = place("Lyon (France)", part_of=[{"id": GERMANY, "type": "Place"}])
    rule = ParentheticalPlace(rule_record(mode="add_if_none"), None)
    assert rule.apply(rec, found) is None and rec["part_of"][0]["id"] == GERMANY
    rec = place("Lyon (France)")
    assert rule.apply(rec, found) and rec["part_of"][0]["id"] == FRANCE
    # never a place part of itself
    rec = place("France (France)", uri=FRANCE)
    assert rule.apply(rec, found) is None and "part_of" not in rec


# --- the store -----------------------------------------------------------------------------------


def test_the_store_keeps_each_tables_rows_checked_by_its_rule(tmp_path, caplog):
    cache = made(tmp_path, [
        [PLACES, " France ", FRANCE],
        [PLACES, "Germany", GERMANY.replace("http://", "https://")],   # made canonical
        [PLACES, "Atlantis", "not a uri"],
        [PLACES, "", GERMANY],
        [PLACES, "Mars", "http://example.org/nowhere"],               # no source has it
        ["periods_by_name", "jurassic", "x"],                         # no rule reads it
        [PLACES, "France", ENGLAND],                                  # later wins
    ])
    s = TableStore(cache.path("rule_tables"))
    assert s.lookup([(PLACES, "France"), (PLACES, "Germany"), (PLACES, "Atlantis")]) == {
        (PLACES, "France"): ENGLAND, (PLACES, "Germany"): GERMANY}
    assert s.get(f"{PLACES}:France")["origin"] == {"artifact": "m", "row": 7}
    meta = s.meta()
    assert meta["tables"] == {PLACES: 2} and meta["members"]["m"]["no rule"] == 1
    s.close()
    entry = cache.entry("rule_tables")
    assert [x["origin"] for x in entry["left_out"]] == [
        f"m row {n} ({PLACES})" for n in (3, 4, 5)]
    assert entry["left_out"][0]["problem"] == "'not a uri' is not a URI"
    assert "cannot be made canonical" in entry["left_out"][2]["problem"]
    assert "no configured rule reads periods_by_name (1 rows)" in caplog.text
    assert "1 keys given twice with different values" in caplog.text
    level, why = cache.stale("rule_tables")
    assert level == "warning" and "3 left out" in why


def test_with_no_good_row_nothing_is_made(tmp_path):
    root = install(tmp_path, rule_record(), member("m", [[PLACES, "A", "x"]]),
                   store_record(["m"]))
    cache = make_configs(root, sources=SOURCES).artifacts_cache
    cache.make("m")
    with pytest.raises(ArtifactError, match="no good row"):
        cache.make("rule_tables")


# --- applied as a record is mapped ---------------------------------------------------------------


def lcnaf(tmp_path, rows, *more):
    made(tmp_path, rows, *more)
    return make_configs(tmp_path, instantiate=True, sources=SOURCES).external["lcnaf"]


def mapped(src, rec, identifier="n00000001"):
    return src["acquirer"].do_post_map({"identifier": identifier, "data": rec}, rec["type"], False)


def test_a_mapped_place_gets_its_parent(tmp_path):
    src = lcnaf(tmp_path, [[PLACES, "France", FRANCE], [PLACES, "London, England", ENGLAND]])
    assert mapped(src, place("Lyon (France)"))["data"]["part_of"] == [
        {"id": FRANCE, "type": "Place", "_label": "France"}]
    assert mapped(src, place("Soho (London, England)"))["data"]["part_of"][0]["id"] == ENGLAND
    # what the table does not know, and what is not a Place, are left alone
    assert "part_of" not in mapped(src, place("Lyon (Atlantis)"))["data"]
    group = {"id": LCNAF + "n00000002", "type": "Group", "_label": "Band (France)"}
    assert "part_of" not in mapped(src, group, "n00000002")["data"]


def test_only_the_rules_sources_and_classes(tmp_path):
    made(tmp_path, [[PLACES, "France", FRANCE]],
         rule_record("for_aat", sources=["aat"], classes=["Type"]))
    cfgs = make_configs(tmp_path, instantiate=True, sources=SOURCES)
    rs = rule_utils.RuleSet(cfgs, "lcnaf")
    assert [r.name for r in rs.rules] == [PLACES]
    assert rs.for_class("Place") and not rs.for_class("Type")
    assert not rule_utils.RuleSet(cfgs, "ycba")
    assert [r.name for r in rule_utils.RuleSet(cfgs, "aat").for_class("Type")] == ["for_aat"]


def test_rules_come_after_the_judgments_and_before_the_fixes(tmp_path, monkeypatch):
    from lux_pipeline.process.base.mapper import Mapper
    order = []
    for step in ("apply_judgments", "apply_rules", "apply_record_fixes"):
        monkeypatch.setattr(Mapper, step, lambda self, rec, step=step: order.append(step) or rec)
    src = lcnaf(tmp_path, [[PLACES, "France", FRANCE]])
    mapped(src, place("Lyon (France)"))
    assert order == ["apply_judgments", "apply_rules", "apply_record_fixes"]


def test_without_a_store_nothing_changes_and_it_says_so_once(tmp_path, caplog):
    root = install(tmp_path, rule_record())
    src = make_configs(root, instantiate=True, sources=SOURCES).external["lcnaf"]
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        for _ in range(2):
            assert "part_of" not in mapped(src, place("Lyon (France)"))["data"]
    assert caplog.text.count("no rule_tables artifact in the configuration") == 1


def test_no_mapper_reads_the_old_file(tmp_path):
    """parenthetical_places.json in data_dir is read by nothing: the LCNAF
    and library mappers' own lookups are gone."""
    root = install(tmp_path)
    cfgs = make_configs(root, sources=SOURCES)
    Path(cfgs.data_dir, "parenthetical_places.json").write_text(json.dumps({"France": FRANCE}))
    src = make_configs(root, instantiate=True, sources=SOURCES).external["lcnaf"]
    assert not hasattr(src["mapper"], "parenthetical_places")
    assert "part_of" not in mapped(src, place("Lyon (France)"))["data"]
    pkg = Path(__file__).parent.parent / "lux_pipeline" / "sources"
    assert not [p for p in pkg.rglob("*.py") if "parenthetical_places.json" in p.read_text()]


# --- the sheet's tab -----------------------------------------------------------------------------


SHEET = {"name": "google_sheets", "type": "artifact",
         "generatorClass": "lux_pipeline.artifacts.sheets.SheetArtifact",
         "files": list(sheets.SHEET_FILES.values())}


def tabs_dir(path, places):
    path.mkdir()
    for name, rows in {"Same As": [], "Different From": [], sheets.PLACES_SHEET: places}.items():
        with open(path / f"{name}.csv", "w", newline="") as fh:
            csv.writer(fh).writerows([["A", "B", "C"], *rows])
    return path


def test_parse_places_keeps_the_good_rows_and_says_why_not(tmp_path):
    imp = sheets.CsvSheetImport(make_configs(install(tmp_path)), str(tmp_path))
    rows, bad = imp.parse_places([[" France ", f" {FRANCE} ", "a note"], [], ["", FRANCE],
                                  ["Atlantis", "nowhere"]])
    assert rows == [{"key": "France", "value": FRANCE, "row": 2}]
    assert bad == [(4, "nothing in A"), (5, "'nowhere' in B is not a URI")]


def test_the_tab_is_the_places_table(tmp_path):
    root = install(tmp_path, SHEET, rule_record(), store_record(["google_sheets"]))
    cfgs = make_configs(root, sources=SOURCES)
    counts = sheets_cli.make_artifact(cfgs, str(tabs_dir(tmp_path / "t", [
        ["France", FRANCE, "country"], ["Atlantis", "nowhere"]])))
    assert counts["places"] == 1
    cache = cfgs.artifacts_cache
    assert cache.entry("google_sheets")["left_out"] == [
        {"origin": "Parenthetical Places row 3", "problem": "'nowhere' in B is not a URI"}]
    # lux sheets made the store after the sheet (make_order)
    s = TableStore(cache.path("rule_tables"))
    assert s.get(f"{PLACES}:France") == {"value": FRANCE,
                                         "origin": {"artifact": "google_sheets", "row": 2}}
    s.close()


def test_no_tab_keeps_the_previous_file(tmp_path):
    root = install(tmp_path, SHEET)
    cfgs = make_configs(root, sources=SOURCES)
    sheets_cli.make_artifact(cfgs, str(tabs_dir(tmp_path / "first", [["France", FRANCE]])))
    path = cfgs.artifacts_cache.path("google_sheets", "parenthetical_places.json")
    before = Path(path).read_text()
    second = tmp_path / "second"
    tabs_dir(second, [])
    (second / f"{sheets.PLACES_SHEET}.csv").unlink()
    # the rows of the file kept
    assert sheets_cli.make_artifact(cfgs, str(second))["places"] == 1
    assert Path(cfgs.artifacts_cache.path("google_sheets", "parenthetical_places.json")
                ).read_text() == before


# --- the records and their checks ----------------------------------------------------------------


def problems(tmp_path, data, *others, key=PLACES):
    root = install(tmp_path, *others)
    cfgs = make_configs(root, sources=SOURCES)
    return config_store.rule_problems(key, data, cfgs)


def test_rule_records_are_filed_and_the_class_resolves(tmp_path):
    root = install(tmp_path, rule_record())
    cfgs = make_configs(root, instantiate=True, sources=SOURCES)
    assert set(cfgs.rules) == {PLACES}
    assert rule_class(cfgs.rules[PLACES]) == (ParentheticalPlace, None)
    assert table_rules(cfgs) == {PLACES: ParentheticalPlace}
    assert rule_class({"ruleClass": "lux_pipeline.rules.base.MODES"})[1].endswith("is not a Rule "
                                                                                 "(lux_pipeline.rules.base)")


def test_a_good_rule_record_has_no_problems(tmp_path):
    assert problems(tmp_path, rule_record(), store_record([])) == []


@pytest.mark.parametrize("change, problem", [
    ({"name": "other"}, "name is 'other': a rule's name must be its key"),
    ({"sources": "lcnaf"}, "sources should be a list of source names"),
    ({"sources": ["lcnaf", "nope"]}, "warning: sources nope not configured"),
    ({"classes": ["Nothing"]}, "classes: Nothing is not a Linked Art class"),
    ({"mode": "append"}, "mode should be one of replace, add_if_none, not 'append'"),
    ({"table": ""}, "table should be a table name"),
    ({"ruleClass": "lux_pipeline.rules.base.table_rules"}, "ruleClass: lux_pipeline.rules.base."
                                                          "table_rules is not a Rule"),
])
def test_rule_record_problems(tmp_path, change, problem):
    found = problems(tmp_path, {**rule_record(), **change}, store_record([]))
    assert any(p.startswith(problem) for p in found), found


def test_no_store_and_two_classes_for_one_table_are_warnings(tmp_path):
    class Other(Rule):
        pass
    sys.modules[__name__].Other = Other
    found = problems(tmp_path, rule_record(),
                     rule_record("other", ruleClass=f"{__name__}.Other"))
    assert "warning: no rule_tables artifact in the configuration" in found[0]
    assert found[1].startswith("warning: rule other reads table parenthetical_places too, as a "
                               "Other")


def test_lux_config_check_reads_rule_records(tmp_path):
    root = install(tmp_path, rule_record(mode="sometimes"), store_record([]))
    cfgs = make_configs(root, sources=SOURCES)
    found = config_store.find(cfgs, PLACES).validate(PLACES, dict(cfgs.rules[PLACES]))
    assert any("mode should be one of" in p for p in found), found
