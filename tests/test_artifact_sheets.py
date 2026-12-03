"""The curators' spreadsheet as the ``google_sheets`` artifact
(docs/artifacts.md, item 4): `artifacts/sheets.SheetArtifact`, `lux sheets`
making it from the Google Sheet or ``--file``, the manifest's ``from``, a
tab missing keeping the previous file, the shrink check, `lux sheets`
making the stores it is a member of (its pairs are read through the
``pairs`` store, tests/test_pairs.py; its fixes through ``record_fixes``,
tests/test_record_fixes.py) and `lux build`'s artifact check. On the W00 installation; no database, no network (the Sheets API is
stubbed)."""

import csv
import json
import logging
import sys
from argparse import Namespace
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline import config_store
from lux_pipeline.artifacts import cache as artifact_cache
from lux_pipeline.artifacts.base import ArtifactError
from lux_pipeline.cli import build as build_cli
from lux_pipeline.cli import sheets as sheets_cli
from lux_pipeline.process import sheets
from webui_fixtures import make_configs, make_installation

AAT = "http://vocab.getty.edu/aat/"
OTHER = AAT + "900"  # a second AAT id: the W00 installation has no ULAN
FILES = ["sameAs/google.csv", "differentFrom/google.csv", "xpath_fixes.json",
         "replacements.json", "parenthetical_places.json"]
RECORD = {"name": "google_sheets", "type": "artifact",
          "generatorClass": "lux_pipeline.artifacts.sheets.SheetArtifact",
          "files": FILES, "maxAgeDays": 30}
TABS = {
    "Same As": [[AAT + "1", OTHER + "1"], [AAT + "2", OTHER + "2"]],
    "Different From": [[AAT + "3", OTHER + "3"]],
    "Fixes": [["ycba", "obj/1", "HumanMadeObject", "", "/_label", "UPDATE", "fixed"]],
}


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.setattr(artifact_cache, "_warned", set())
    monkeypatch.delenv(artifact_cache.WARNINGS_ENV, raising=False)


def install(tmp_path, record=RECORD):
    root = make_installation(tmp_path)
    if record is not None:
        (root / "config_cache" / "google_sheets.json").write_text(json.dumps(record))
    return root


def tabs_dir(where, tabs=TABS):
    """A directory of ``<tab name>.csv``, each with a header row."""
    where.mkdir(parents=True, exist_ok=True)
    for name, rows in tabs.items():
        with open(where / f"{name}.csv", "w", newline="") as fh:
            csv.writer(fh).writerows([["A", "B"], *rows])
    return where


def read_csv(path):
    with open(path) as fh:
        return list(csv.reader(fh))


class Sheet:
    """The Sheets API's ``spreadsheets()`` over {tab: rows from row 2}."""

    def __init__(self, tabs, sheet_id="SHEET-ID"):
        self.tabs, self.sheet_id = tabs, sheet_id

    def values(self):
        return self

    def get(self, spreadsheetId, range):
        assert spreadsheetId == self.sheet_id
        name, cells = range.split("!")
        first, last = cells.split(":")
        start, end = int(first[1:]), int(last[1:])
        rows = self.tabs.get(name, [])[start - 2:end - 1]
        return Namespace(execute=lambda: {"values": rows} if rows else {})


def google(monkeypatch, tabs=TABS, sheet_id="SHEET-ID", env=True):
    """The Sheets API stubbed; with `env`, LUX_GOOGLE_SHEET_ID names the
    sheet (set before the configuration is read)."""
    monkeypatch.setattr(sheets.GoogleSheetImport, "client", lambda self: Sheet(tabs, sheet_id))
    if env:
        monkeypatch.setenv("LUX_GOOGLE_SHEET_ID", sheet_id)


# --- making it ---------------------------------------------------------------------------------


def test_made_from_the_google_sheet_the_env_names(tmp_path, monkeypatch):
    google(monkeypatch)
    cfgs = make_configs(install(tmp_path))
    counts = sheets_cli.make_artifact(cfgs)
    assert counts == {"equivs": 2, "diffs": 1, "fixes": 1, "judgments": 0, "places": 0}
    cache = cfgs.artifacts_cache
    # each pair with its row in the sheet: the pairs store's origin
    assert read_csv(cache.path("google_sheets", "sameAs/google.csv")) == [
        [AAT + "1", OTHER + "1", "2"], [AAT + "2", OTHER + "2", "3"]]
    fixes = json.loads(Path(cache.path("google_sheets", "xpath_fixes.json")).read_text())
    assert fixes[0]["operation"] == "UPDATE" and fixes[0]["argument"] == "fixed"
    entry = cache.entry("google_sheets")
    assert entry["from"] == {"sheet": "SHEET-ID"}
    assert entry["generator"] == RECORD["generatorClass"]
    # nothing in data_dir
    assert not Path(cfgs.data_dir, "sameAs", "google.csv").exists()
    assert cache.stale("google_sheets") is None


def test_the_env_wins_over_an_id_file_left_in_data_dir(tmp_path, monkeypatch):
    google(monkeypatch)
    cfgs = make_configs(install(tmp_path))
    Path(cfgs.data_dir, "google_sheet_id.txt").write_text("OLD\n")
    assert cfgs.google_sheet_id == "SHEET-ID"
    sheets_cli.make_artifact(cfgs)
    assert cfgs.artifacts_cache.entry("google_sheets")["from"] == {"sheet": "SHEET-ID"}


def test_without_the_env_the_id_file_is_read_with_a_warning(tmp_path, monkeypatch, caplog):
    google(monkeypatch, sheet_id="FROM-FILE", env=False)
    cfgs = make_configs(install(tmp_path))
    Path(cfgs.data_dir, "google_sheet_id.txt").write_text("FROM-FILE\n")
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        sheets_cli.make_artifact(cfgs)
    assert cfgs.artifacts_cache.entry("google_sheets")["from"] == {"sheet": "FROM-FILE"}
    assert "put it in the .env as LUX_GOOGLE_SHEET_ID" in caplog.text


def test_no_sheet_id_anywhere_says_where_to_put_it(tmp_path):
    cfgs = make_configs(install(tmp_path))
    with pytest.raises(RuntimeError, match="set LUX_GOOGLE_SHEET_ID in the .env"):
        sheets_cli.make_artifact(cfgs)


def test_a_file_makes_the_same_artifact_and_says_so(tmp_path, monkeypatch):
    google(monkeypatch)
    cfgs = make_configs(install(tmp_path))
    exported = tabs_dir(tmp_path / "exported")
    sheets_cli.make_artifact(cfgs, str(exported))
    entry = cfgs.artifacts_cache.entry("google_sheets")
    assert entry["from"]["directory"] == str(exported)
    assert set(entry["from"]["md5"]) == {"Same As.csv", "Different From.csv", "Fixes.csv"}
    # made from the sheet again, it replaces the file's
    google(monkeypatch, {**TABS, "Same As": [[AAT + "9", OTHER + "9"]] * 2})
    sheets_cli.make_artifact(cfgs)
    entry = cfgs.artifacts_cache.entry("google_sheets")
    assert entry["from"] == {"sheet": "SHEET-ID"}
    assert read_csv(cfgs.artifacts_cache.path("google_sheets", "sameAs/google.csv"))[0][:2] == \
        [AAT + "9", OTHER + "9"]


def test_a_workbook_records_its_path_and_md5(tmp_path, monkeypatch):
    book = tmp_path / "curation.xlsx"
    book.write_bytes(b"not really a workbook")
    imp = sheets.sheet_import(make_configs(install(tmp_path / "i")), str(book))
    assert imp.made_from() == {"file": str(book), "md5": sheets.md5_of(book)}


def test_a_missing_tab_keeps_the_previous_file(tmp_path, monkeypatch):
    cfgs = make_configs(install(tmp_path))
    sheets_cli.make_artifact(cfgs, str(tabs_dir(tmp_path / "full")))
    before = Path(cfgs.artifacts_cache.path("google_sheets", "xpath_fixes.json")).read_text()
    # no Fixes tab, and an empty Same As
    sheets_cli.make_artifact(cfgs, str(tabs_dir(tmp_path / "part", {
        "Same As": [], "Different From": [[AAT + "4", OTHER + "4"]]})), force=True)
    cache = cfgs.artifacts_cache
    assert Path(cache.path("google_sheets", "xpath_fixes.json")).read_text() == before
    assert len(read_csv(cache.path("google_sheets", "sameAs/google.csv"))) == 2
    assert read_csv(cache.path("google_sheets", "differentFrom/google.csv")) == [
        [AAT + "4", OTHER + "4", "2"]]


def test_a_first_make_keeps_what_data_dir_had_or_writes_empty(tmp_path):
    cfgs = make_configs(install(tmp_path))
    Path(cfgs.data_dir, "xpath_fixes.json").write_text('[{"source": "old"}]')
    sheets_cli.make_artifact(cfgs, str(tabs_dir(tmp_path / "t", {"Same As": TABS["Same As"]})))
    cache = cfgs.artifacts_cache
    assert json.loads(Path(cache.path("google_sheets", "xpath_fixes.json")).read_text()) == \
        [{"source": "old"}]
    assert Path(cache.path("google_sheets", "differentFrom/google.csv")).read_text() == ""


def test_a_sheet_that_shrank_is_refused_without_force(tmp_path):
    cfgs = make_configs(install(tmp_path))
    many = {**TABS, "Same As": [[AAT + str(n), OTHER + str(n)] for n in range(10)]}
    sheets_cli.make_artifact(cfgs, str(tabs_dir(tmp_path / "many", many)))
    with pytest.raises(ArtifactError, match="maxShrink"):
        sheets_cli.make_artifact(cfgs, str(tabs_dir(tmp_path / "few")))
    assert len(read_csv(cfgs.artifacts_cache.path("google_sheets", "sameAs/google.csv"))) == 10
    sheets_cli.make_artifact(cfgs, str(tabs_dir(tmp_path / "few")), force=True)
    assert len(read_csv(cfgs.artifacts_cache.path("google_sheets", "sameAs/google.csv"))) == 2


def test_the_record_lists_only_files_the_sheet_writes(tmp_path):
    cfgs = make_configs(install(tmp_path, {**RECORD, "files": ["sameAs/google.csv", "x.csv"]}))
    with pytest.raises(ArtifactError, match="SheetArtifact writes sameAs/google.csv, "
                                            "differentFrom/google.csv, xpath_fixes.json, "
                                            "replacements.json, parenthetical_places.json, not "):
        sheets_cli.make_artifact(cfgs, str(tabs_dir(tmp_path / "t")))


def test_a_record_listing_some_files_keeps_only_those_tabs(tmp_path, caplog):
    # the configuration before it lists parenthetical_places.json
    cfgs = make_configs(install(tmp_path, {**RECORD, "files": FILES[:4]}))
    counts = sheets_cli.make_artifact(cfgs, str(tabs_dir(tmp_path / "t")))
    assert counts["places"] is None and counts["equivs"] == 2
    assert "does not list parenthetical_places.json" in caplog.text
    assert [f["path"] for f in cfgs.artifacts_cache.entry("google_sheets")["files"]] == FILES[:4]


def test_the_record_checks_clean(tmp_path):
    cfgs = make_configs(install(tmp_path))
    problems = config_store.find(cfgs, "google_sheets").validate(
        "google_sheets", dict(cfgs.artifacts["google_sheets"]))
    assert config_store.errors_only(problems) == [], problems


# --- the command -------------------------------------------------------------------------------


def run_sheets(cfgs, *opts):
    return sheets_cli.CommandHandler(cfgs).process(Namespace(command="sheets"), list(opts))


STORES = {"record_fixes": "lux_pipeline.artifacts.stores.RecordFixes",
          "pairs": "lux_pipeline.artifacts.stores.Pairs"}


def test_lux_sheets_makes_the_artifact_then_its_stores(tmp_path, capsys):
    root = install(tmp_path)
    for name, cls in STORES.items():
        (root / "config_cache" / f"{name}.json").write_text(json.dumps(
            {"name": name, "type": "artifact", "generatorClass": cls,
             "files": [f"{name}.lmdb"], "artifacts": ["google_sheets"]}))
    cfgs = make_configs(root)
    # an old copy of the sheet's pairs in data_dir is not read
    old = Path(cfgs.data_dir, "sameAs", "google.csv")
    old.parent.mkdir(parents=True)
    old.write_text(f"{AAT}6,{OTHER}6\n")
    counts = run_sheets(cfgs, "--file", str(tabs_dir(tmp_path / "t")))
    assert counts == {"equivs": 2, "diffs": 1, "fixes": 1, "judgments": 0, "places": 0}
    cache = cfgs.artifacts_cache
    assert set(cache.entries()) == {"google_sheets", "record_fixes", "pairs"}
    from lux_pipeline.artifacts.stores import PairsStore
    store = PairsStore(cache.path("pairs"))
    canon = cfgs.canonicalize
    assert store.partners("equivs", [canon(AAT + "1"), canon(AAT + "6")]) == {
        canon(AAT + "1"): [canon(OTHER + "1")]}
    assert store.origins("diffs", canon(AAT + "3"), canon(OTHER + "3")) == [
        {"artifact": "google_sheets", "row": 2}]
    out = capsys.readouterr().out
    assert "artifact google_sheets in" in out and "made again: pairs, record_fixes" in out


def test_without_the_record_there_is_no_sheet(tmp_path, monkeypatch, caplog):
    """A new installation without the curators' sheet, or access to it:
    nothing is fetched (not even a google_sheet_id.txt left in data_dir is
    tried), and nothing made."""
    monkeypatch.setattr(sheets.GoogleSheetImport, "client",
                        lambda self: pytest.fail("the sheet was asked for"))
    cfgs = make_configs(install(tmp_path, record=None))
    Path(cfgs.data_dir, "google_sheet_id.txt").write_text("SHEET-ID\n")
    assert run_sheets(cfgs) is None
    assert not Path(cfgs.artifacts_dir).exists()
    with pytest.raises(SystemExit, match="no google_sheets record"):
        run_sheets(cfgs, "--file", str(tabs_dir(tmp_path / "t")))


# --- the readers -------------------------------------------------------------------------------


# --- lux build -----------------------------------------------------------------------------------


def test_a_build_with_the_sheets_phase_does_not_need_it_made_first(tmp_path):
    cfgs = make_configs(install(tmp_path))
    made = build_cli.made_by_phases(cfgs, ["sheets", "reconcile"])
    assert made == ["google_sheets"]
    build_cli.check_artifacts(cfgs, made_here=made)
    # a build without that phase reads what is there: never made is an error
    assert build_cli.made_by_phases(cfgs, ["reconcile", "merge"]) == []
    with pytest.raises(ValueError, match="google_sheets"):
        build_cli.check_artifacts(cfgs)


def test_without_the_record_no_phase_makes_it(tmp_path):
    cfgs = make_configs(install(tmp_path, record=None))
    assert build_cli.made_by_phases(cfgs, ["sheets"]) == []


# --- the Replacements tab: entity judgments -----------------------------------------------------

from lux_pipeline.artifacts.stores import JudgmentStore

YCBA = "https://ycba-lux.s3.amazonaws.com/v3/"
REPLACEMENTS = [
    [AAT + "10", YCBA + "obj/1", "HumanMadeObject", "a note"],   # replaced, a class
    [AAT + "11", YCBA + "obj/2"],                                # replaced
    [AAT + "12", "", "Place"],                                   # a class only
    [AAT + "13", "None"],                                        # no record
    ["", "", "", ""],                                            # blank
    ["aat 14", YCBA + "obj/3"],                                  # not a URI
    [AAT + "15"],                                                # nothing to say
    [AAT + "16", "elsewhere"],                                   # B neither
    [AAT + "17", "", "Nothing"],                                 # no such class
    [AAT + "18", "https://unknown.example.org/1"],               # not canonical
]


def test_parse_replacements_keeps_the_good_rows_and_says_why_not(tmp_path, caplog):
    cfgs = make_configs(install(tmp_path))
    good, bad = sheets.SheetImport(cfgs).parse_replacements(REPLACEMENTS)
    assert good == [
        {"uri": AAT + "10", "id": YCBA + "obj/1", "type": "HumanMadeObject", "row": 2},
        {"uri": AAT + "11", "id": YCBA + "obj/2", "row": 3},
        {"uri": AAT + "12", "type": "Place", "row": 4},
        {"uri": AAT + "13", "id": None, "row": 5},
    ]
    assert [n for n, _ in bad] == [7, 8, 9, 10, 11]
    assert "'aat 14' in A is not a URI" in bad[0][1]
    assert bad[1][1] == "neither a replacement (B) nor a class (C)"
    assert "'elsewhere' in B is not a URI, nor none" in bad[2][1]
    assert "Nothing is not a Linked Art class" in bad[3][1]
    assert bad[4][1] == "https://unknown.example.org/1 cannot be made canonical"
    assert "Replacements row 11:" in caplog.text


def test_the_replacements_tab_is_an_entity_judgments_member(tmp_path):
    store = {"name": "entity_judgments", "type": "artifact",
             "generatorClass": "lux_pipeline.artifacts.stores.EntityJudgments",
             "files": ["entity_judgments.lmdb"], "artifacts": ["google_sheets"]}
    root = install(tmp_path)
    (root / "config_cache" / "entity_judgments.json").write_text(json.dumps(store))
    cfgs = make_configs(root)
    d = tabs_dir(tmp_path / "export", {**TABS, "Replacements": REPLACEMENTS})
    counts = sheets_cli.make_artifact(cfgs, str(d))
    assert counts["judgments"] == 4
    cache = cfgs.artifacts_cache
    entry = cache.entry("google_sheets")
    assert [b["origin"] for b in entry["left_out"]] == [
        f"Replacements row {n}" for n in (7, 8, 9, 10, 11)]
    level, why = cache.stale("google_sheets")
    assert level == "warning" and why.startswith("5 left out when it was made")
    s = JudgmentStore(cache.path("entity_judgments"))
    assert s.get(AAT + "10") == {"id": YCBA + "obj/1", "type": "HumanMadeObject",
                                 "origin": [{"artifact": "google_sheets", "row": 2}]}
    assert s.get(AAT + "12") == {"type": "Place",
                                 "origin": [{"artifact": "google_sheets", "row": 4}]}
    assert s.get(AAT + "13")["id"] is None


def test_no_replacements_tab_keeps_the_previous_file(tmp_path):
    cfgs = make_configs(install(tmp_path))
    d = tabs_dir(tmp_path / "first", {**TABS, "Replacements": REPLACEMENTS[:2]})
    sheets_cli.make_artifact(cfgs, str(d))
    path = cfgs.artifacts_cache.path("google_sheets", "replacements.json")
    before = Path(path).read_text()
    assert len(json.loads(before)) == 2
    sheets_cli.make_artifact(cfgs, str(tabs_dir(tmp_path / "second")))
    assert Path(cfgs.artifacts_cache.path("google_sheets", "replacements.json")).read_text() == before
