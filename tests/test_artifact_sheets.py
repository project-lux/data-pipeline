"""The curators' spreadsheet as the ``google_sheets`` artifact
(docs/artifacts.md, item 4): `artifacts/sheets.SheetArtifact`, ``lux
artifact --type google_sheets`` making it from the Google Sheet or
``--read``, the manifest's ``from``, a tab missing keeping the previous
file, the shrink check, making the stores it is a member of (its pairs are read through the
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

from lux_pipeline.config_store import ConfigRecords, errors_only
from lux_pipeline.artifacts.artifact import Artifact
from lux_pipeline.artifacts.base import ArtifactError, GrowthError
from lux_pipeline.cli import build as build_cli
from lux_pipeline.cli import _entry as entry
from lux_pipeline.process import sheets
from webui_fixtures import make_configs, make_installation, use_installation
from sheet_fixtures import make_sheet  # noqa: E402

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


def sheet_of(entry):
    """The manifest entry's ``from`` but its per-tab ``diff``: where the rows came from."""
    return {k: v for k, v in entry["from"].items() if k != "diff"}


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
    counts = make_sheet(cfgs)
    assert counts == {"equivs": 2, "diffs": 1, "fixes": 1, "judgments": 0, "places": 0}
    cache = cfgs.artifacts_cache
    # each pair with its row in the sheet: the pairs store's origin
    assert read_csv(cache.artifact("google_sheets").path("sameAs/google.csv")) == [
        [AAT + "1", OTHER + "1", "2"], [AAT + "2", OTHER + "2", "3"]]
    fixes = json.loads(Path(cache.artifact("google_sheets").path("xpath_fixes.json")).read_text())
    assert fixes[0]["operation"] == "UPDATE" and fixes[0]["argument"] == "fixed"
    entry = cache.artifact("google_sheets").entry
    assert sheet_of(entry) == {"sheet": "SHEET-ID"}
    assert entry["generator"] == RECORD["generatorClass"]
    # nothing in data_dir
    assert not Path(cfgs.data_dir, "sameAs", "google.csv").exists()
    assert cache.artifact("google_sheets").stale() is None


def test_the_env_wins_over_an_id_file_left_in_data_dir(tmp_path, monkeypatch):
    google(monkeypatch)
    cfgs = make_configs(install(tmp_path))
    Path(cfgs.data_dir, "google_sheet_id.txt").write_text("OLD\n")
    assert cfgs.google_sheet_id == "SHEET-ID"
    make_sheet(cfgs)
    assert sheet_of(cfgs.artifacts_cache.artifact("google_sheets").entry) == {"sheet": "SHEET-ID"}


def test_without_the_env_the_id_file_is_read_with_a_warning(tmp_path, monkeypatch, caplog):
    google(monkeypatch, sheet_id="FROM-FILE", env=False)
    cfgs = make_configs(install(tmp_path))
    Path(cfgs.data_dir, "google_sheet_id.txt").write_text("FROM-FILE\n")
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        make_sheet(cfgs)
    assert sheet_of(cfgs.artifacts_cache.artifact("google_sheets").entry) == {"sheet": "FROM-FILE"}
    assert "put it in the .env as LUX_GOOGLE_SHEET_ID" in caplog.text


def test_no_sheet_id_anywhere_says_where_to_put_it(tmp_path):
    cfgs = make_configs(install(tmp_path))
    with pytest.raises(RuntimeError, match="set LUX_GOOGLE_SHEET_ID in the .env"):
        make_sheet(cfgs)


def test_a_file_makes_the_same_artifact_and_says_so(tmp_path, monkeypatch):
    google(monkeypatch)
    cfgs = make_configs(install(tmp_path))
    exported = tabs_dir(tmp_path / "exported")
    make_sheet(cfgs, str(exported))
    entry = cfgs.artifacts_cache.artifact("google_sheets").entry
    assert entry["from"]["directory"] == str(exported)
    assert set(entry["from"]["md5"]) == {"Same As.csv", "Different From.csv", "Fixes.csv"}
    # made from the sheet again, it replaces the file's
    google(monkeypatch, {**TABS, "Same As": [[AAT + "9", OTHER + "9"]] * 2})
    make_sheet(cfgs)
    entry = cfgs.artifacts_cache.artifact("google_sheets").entry
    assert sheet_of(entry) == {"sheet": "SHEET-ID"}
    sheet = cfgs.artifacts_cache.artifact("google_sheets")
    assert read_csv(sheet.path("sameAs/google.csv"))[0][:2] == \
        [AAT + "9", OTHER + "9"]


def test_a_workbook_records_its_path_and_md5(tmp_path, monkeypatch):
    book = tmp_path / "curation.xlsx"
    book.write_bytes(b"not really a workbook")
    imp = sheets.sheet_import(make_configs(install(tmp_path / "i")), str(book))
    assert imp.made_from() == {"file": str(book), "md5": sheets.md5_file(book)}


def test_a_missing_tab_keeps_the_previous_file(tmp_path, monkeypatch):
    cfgs = make_configs(install(tmp_path))
    make_sheet(cfgs, str(tabs_dir(tmp_path / "full")))
    sheet = cfgs.artifacts_cache.artifact("google_sheets")
    before = Path(sheet.path("xpath_fixes.json")).read_text()
    # no Fixes tab, and an empty Same As
    make_sheet(cfgs, str(tabs_dir(tmp_path / "part", {
        "Same As": [], "Different From": [[AAT + "4", OTHER + "4"]]})), force=True)
    cache = cfgs.artifacts_cache
    assert Path(cache.artifact("google_sheets").path("xpath_fixes.json")).read_text() == before
    assert len(read_csv(cache.artifact("google_sheets").path("sameAs/google.csv"))) == 2
    assert read_csv(cache.artifact("google_sheets").path("differentFrom/google.csv")) == [
        [AAT + "4", OTHER + "4", "2"]]


def test_a_first_make_keeps_what_data_dir_had_or_writes_empty(tmp_path):
    cfgs = make_configs(install(tmp_path))
    Path(cfgs.data_dir, "xpath_fixes.json").write_text('[{"source": "old"}]')
    make_sheet(cfgs, str(tabs_dir(tmp_path / "t", {"Same As": TABS["Same As"]})))
    cache = cfgs.artifacts_cache
    sheet = cache.artifact("google_sheets")
    assert json.loads(Path(sheet.path("xpath_fixes.json")).read_text()) == \
        [{"source": "old"}]
    assert Path(cache.artifact("google_sheets").path("differentFrom/google.csv")).read_text() == ""


def test_a_sheet_that_shrank_is_refused_without_force(tmp_path):
    cfgs = make_configs(install(tmp_path))
    many = {**TABS, "Same As": [[AAT + str(n), OTHER + str(n)] for n in range(10)]}
    make_sheet(cfgs, str(tabs_dir(tmp_path / "many", many)))
    with pytest.raises(ArtifactError, match="maxShrink"):
        make_sheet(cfgs, str(tabs_dir(tmp_path / "few")))
    sheet = cfgs.artifacts_cache.artifact("google_sheets")
    assert len(read_csv(sheet.path("sameAs/google.csv"))) == 10
    make_sheet(cfgs, str(tabs_dir(tmp_path / "few")), force=True)
    assert len(read_csv(sheet.path("sameAs/google.csv"))) == 2


def same_as(n, start=0):
    return {**TABS, "Same As": [[AAT + str(i), OTHER + str(i)] for i in range(start, start + n)]}


@pytest.mark.parametrize("after, refused", [(151, True), (150, False)])
def test_a_sheet_that_grew_past_its_max_growth_is_refused_without_force(tmp_path, after, refused):
    cfgs = make_configs(install(tmp_path, {**RECORD, "maxGrowth": 0.5}))
    make_sheet(cfgs, str(tabs_dir(tmp_path / "before", same_as(100))))
    sheet = cfgs.artifacts_cache.artifact("google_sheets")
    if refused:
        with pytest.raises(GrowthError, match="151 rows, up from 100, more than its maxGrowth "
                                              "of 50%; --force"):
            make_sheet(cfgs, str(tabs_dir(tmp_path / "after", same_as(after))))
        assert len(read_csv(sheet.path("sameAs/google.csv"))) == 100
        make_sheet(cfgs, str(tabs_dir(tmp_path / "after", same_as(after))), force=True)
    else:
        make_sheet(cfgs, str(tabs_dir(tmp_path / "after", same_as(after))))
    assert len(read_csv(sheet.path("sameAs/google.csv"))) == after


def test_without_max_growth_a_sheet_may_grow_as_it_likes(tmp_path):
    cfgs = make_configs(install(tmp_path))
    make_sheet(cfgs, str(tabs_dir(tmp_path / "before", same_as(100))))
    assert make_sheet(cfgs, str(tabs_dir(tmp_path / "after", same_as(10000))))["equivs"] == 10000


def test_a_first_make_is_not_growth(tmp_path):
    cfgs = make_configs(install(tmp_path, {**RECORD, "maxGrowth": 0}))
    assert make_sheet(cfgs, str(tabs_dir(tmp_path / "t", same_as(50))))["equivs"] == 50


def fixes(n):
    return {**TABS, "Fixes": [["ycba", f"obj/{i}", "HumanMadeObject", "", "/_label", "UPDATE",
                               "fixed"] for i in range(n)]}


def test_a_json_tab_that_grew_past_its_max_growth_is_refused(tmp_path):
    cfgs = make_configs(install(tmp_path, {**RECORD, "maxGrowth": 0.25}))
    make_sheet(cfgs, str(tabs_dir(tmp_path / "before", fixes(4))))
    make_sheet(cfgs, str(tabs_dir(tmp_path / "five", fixes(5))))
    with pytest.raises(GrowthError, match="xpath_fixes.json has 7 rows, up from 5"):
        make_sheet(cfgs, str(tabs_dir(tmp_path / "seven", fixes(7))))


@pytest.mark.parametrize("after, refused", [(1, False), (2, True), (500, True)])
def test_growth_from_an_empty_tab_is_judged_as_from_one_row(tmp_path, after, refused):
    cfgs = make_configs(install(tmp_path, {**RECORD, "maxGrowth": 0.25}))
    make_sheet(cfgs, str(tabs_dir(tmp_path / "empty", fixes(0))))
    sheet = cfgs.artifacts_cache.artifact("google_sheets")
    assert json.loads(Path(sheet.path("xpath_fixes.json")).read_text()) == []
    assert {f["path"]: f["rows"] for f in sheet.entry["files"]}["xpath_fixes.json"] == 0
    grown = str(tabs_dir(tmp_path / "grown", fixes(after)))
    if refused:
        with pytest.raises(GrowthError, match=f"xpath_fixes.json has {after:,} rows, up from 0"):
            make_sheet(cfgs, grown)
        assert json.loads(Path(sheet.path("xpath_fixes.json")).read_text()) == []
        make_sheet(cfgs, grown, force=True)
    else:
        make_sheet(cfgs, grown)
    assert len(json.loads(Path(sheet.path("xpath_fixes.json")).read_text())) == after


def test_each_tab_is_compared_with_the_published_file(tmp_path, caplog):
    cfgs = make_configs(install(tmp_path))
    make_sheet(cfgs, str(tabs_dir(tmp_path / "before", same_as(3))))
    first = cfgs.artifacts_cache.artifact("google_sheets").entry["from"]["diff"]
    assert first["sameAs/google.csv"] == {"added": 3, "removed": 0}
    # rows 1 and 2 kept, in other rows of the sheet; 0 gone; 3 and 4 new
    tabs = {**TABS, "Same As": [[AAT + "4", OTHER + "4"], [AAT + "3", OTHER + "3"],
                                [AAT + "2", OTHER + "2"], [AAT + "1", OTHER + "1"]]}
    with caplog.at_level(logging.INFO, "lux_pipeline"):
        make_sheet(cfgs, str(tabs_dir(tmp_path / "after", tabs)))
    diff = cfgs.artifacts_cache.artifact("google_sheets").entry["from"]["diff"]
    assert diff["sameAs/google.csv"] == {"added": 2, "removed": 1}
    assert diff["differentFrom/google.csv"] == {"added": 0, "removed": 0}
    assert diff["xpath_fixes.json"] == {"added": 0, "removed": 0}
    assert "google_sheets: Same As (sameAs/google.csv): 2 added, 1 removed" in caplog.text
    assert "Different From (" not in caplog.text


def test_the_record_lists_only_files_the_sheet_writes(tmp_path):
    cfgs = make_configs(install(tmp_path, {**RECORD, "files": ["sameAs/google.csv", "x.csv"]}))
    with pytest.raises(ArtifactError, match="SheetArtifact writes sameAs/google.csv, "
                                            "differentFrom/google.csv, xpath_fixes.json, "
                                            "replacements.json, parenthetical_places.json, not "):
        make_sheet(cfgs, str(tabs_dir(tmp_path / "t")))


def test_a_record_listing_some_files_keeps_only_those_tabs(tmp_path, caplog):
    # the configuration before it lists parenthetical_places.json
    cfgs = make_configs(install(tmp_path, {**RECORD, "files": FILES[:4]}))
    counts = make_sheet(cfgs, str(tabs_dir(tmp_path / "t")))
    assert counts["places"] is None and counts["equivs"] == 2
    assert "does not list parenthetical_places.json" in caplog.text
    entry_ = cfgs.artifacts_cache.artifact("google_sheets").entry
    assert [f["path"] for f in entry_["files"]] == FILES[:4]


def test_the_record_checks_clean(tmp_path):
    cfgs = make_configs(install(tmp_path))
    problems = ConfigRecords(cfgs).find("google_sheets").validate(
        "google_sheets", dict(cfgs.artifacts["google_sheets"]))
    assert errors_only(problems) == [], problems


# --- the command: lux artifact --type google_sheets [--read PATH] -----------------------------


def run_artifact(monkeypatch, root, *opts):
    use_installation(monkeypatch, root)
    return entry.run(["artifact", "--no-ui", *opts])


STORES = {"record_fixes": "lux_pipeline.artifacts.stores.record_fixes.RecordFixes",
          "pairs": "lux_pipeline.artifacts.stores.pairs.Pairs"}


def test_lux_artifact_reads_a_file_then_makes_the_stores(tmp_path, monkeypatch, caplog):
    """``--read``: the sheet's generator reads an export instead of the
    sheet; what it makes is the artifact, not a stand-in, and the stores
    compiled from it are made again."""
    monkeypatch.setattr(sheets.GoogleSheetImport, "client",
                        lambda self: pytest.fail("the sheet was asked for"))
    root = install(tmp_path)
    for name, cls in STORES.items():
        (root / "config_cache" / f"{name}.json").write_text(json.dumps(
            {"name": name, "type": "artifact", "generatorClass": cls,
             "files": [f"{name}.lmdb"], "artifacts": ["google_sheets"]}))
    exported = tabs_dir(tmp_path / "t")
    with caplog.at_level(logging.INFO, logger="lux_pipeline"):
        assert run_artifact(monkeypatch, root, "--type", "google_sheets",
                            "--read", str(exported)) == 0
    cfgs = make_configs(root)
    cache = cfgs.artifacts_cache
    assert set(cache.entries()) == {"google_sheets", "record_fixes", "pairs"}
    entry_ = cache.artifact("google_sheets").entry
    assert entry_["from"]["directory"] == str(exported) and not entry_.get("stand_in")
    assert [f["rows"] for f in entry_["files"]][:3] == [2, 1, 1]
    from lux_pipeline.artifacts.stores.pairs import PairsStore
    store = PairsStore(cache.artifact("pairs").path())
    canon = cfgs.canonicalize
    assert store.partners("equivs", [canon(AAT + "1")]) == {canon(AAT + "1"): [canon(OTHER + "1")]}
    assert store.origins("diffs", canon(AAT + "3"), canon(OTHER + "3")) == [
        {"artifact": "google_sheets", "row": 2}]
    assert "Also making pairs, record_fixes" in caplog.text


@pytest.mark.parametrize("opts,why", [
    (["--read", "{t}"], "--read needs --type naming the one artifact"),
    (["--type", "google_sheets,other", "--read", "{t}"], "--read needs --type naming the one"),
    (["--type", "other", "--read", "{t}"], "artifact other's generator reads no file"),
    (["--type", "google_sheets", "--read", "{t}/nothing"], "no such file or directory"),
    (["--type", "google_sheets", "--read", "{t}", "--from-file", "{t}"], "give one"),
    (["--stale", "--type", "google_sheets", "--read", "{t}"], "not --stale"),
    (["--stale", "--type", "google_sheets", "--from-file", "{t}"], "not --stale"),
    (["--all", "--type", "google_sheets"], "--type goes with --stale, not with --all"),
])
def test_read_is_refused_where_it_does_not_apply(tmp_path, monkeypatch, capsys, opts, why):
    root = install(tmp_path)
    (root / "config_cache" / "other.json").write_text(json.dumps(
        {"name": "other", "type": "artifact", "files": ["other.json"],
         "generatorClass": "lux_pipeline.artifacts.getty.ReplacementUris"}))
    t = str(tabs_dir(tmp_path / "t"))
    assert run_artifact(monkeypatch, root, *[o.format(t=t) for o in opts]) == 1
    assert why in capsys.readouterr().err
    assert not make_configs(root).artifacts_cache.entries()


def test_stale_and_type_make_both_and_each_store_once(tmp_path, monkeypatch):
    """``--stale --type google_sheets`` (lux build's artifacts phase): every
    stale artifact and the sheet, whether or not it is stale, in one make
    order, so a store compiled from the sheet is compiled once."""
    google(monkeypatch)
    root = install(tmp_path)
    for name, cls in STORES.items():
        (root / "config_cache" / f"{name}.json").write_text(json.dumps(
            {"name": name, "type": "artifact", "generatorClass": cls,
             "files": [f"{name}.lmdb"], "artifacts": ["google_sheets"]}))
    made = []
    real = Artifact.make
    monkeypatch.setattr(Artifact, "make",
                        lambda self, **kw: made.append(self.name) or real(self, **kw))
    # never made: all three are stale, and the sheet is named too
    assert run_artifact(monkeypatch, root, "--stale", "--type", "google_sheets") == 0
    assert sorted(made) == ["google_sheets", "pairs", "record_fixes"]
    assert made[0] == "google_sheets"
    # all current: the sheet is made again anyway, and the stores after it
    made.clear()
    assert run_artifact(monkeypatch, root, "--stale") == 0
    assert made == []
    assert run_artifact(monkeypatch, root, "--stale", "--type", "google_sheets") == 0
    assert sorted(made) == ["google_sheets", "pairs", "record_fixes"]


def test_without_the_record_there_is_no_sheet(tmp_path, monkeypatch, capsys):
    """A new installation without the curators' sheet, or access to it:
    nothing is fetched (not even a google_sheet_id.txt left in data_dir is
    tried), nothing made, and a build's artifacts phase does not ask for it."""
    monkeypatch.setattr(sheets.GoogleSheetImport, "client",
                        lambda self: pytest.fail("the sheet was asked for"))
    root = install(tmp_path, record=None)
    cfgs = make_configs(root)
    Path(cfgs.data_dir, "google_sheet_id.txt").write_text("SHEET-ID\n")
    assert run_artifact(monkeypatch, root, "--type", "google_sheets") == 1
    assert "no artifact record google_sheets" in capsys.readouterr().err
    assert run_artifact(monkeypatch, root, "--type", "google_sheets",
                        "--read", str(tabs_dir(tmp_path / "t"))) == 1
    assert not Path(cfgs.artifacts_dir).exists()
    hdlr = build_cli.CommandHandler(cfgs)
    assert not hdlr.sheet_configured()


# --- the readers -------------------------------------------------------------------------------


# --- lux build -----------------------------------------------------------------------------------


def test_a_build_with_the_artifacts_phase_does_not_need_it_made_first(tmp_path):
    cfgs = make_configs(install(tmp_path))
    made = build_cli.made_by_phases(cfgs, ["artifacts", "reconcile"])
    assert made == ["google_sheets"]
    build_cli.check_artifacts(cfgs, made_here=made)
    # a build without that phase reads what is there: never made is an error
    assert build_cli.made_by_phases(cfgs, ["reconcile", "merge"]) == []
    with pytest.raises(ValueError, match="google_sheets"):
        build_cli.check_artifacts(cfgs)


def test_without_the_record_no_phase_makes_it(tmp_path):
    cfgs = make_configs(install(tmp_path, record=None))
    assert build_cli.made_by_phases(cfgs, ["artifacts"]) == []


# --- the Replacements tab: entity judgments -----------------------------------------------------

from lux_pipeline.artifacts.stores.entity_judgments import JudgmentStore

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
             "generatorClass": "lux_pipeline.artifacts.stores.entity_judgments.EntityJudgments",
             "files": ["entity_judgments.lmdb"], "artifacts": ["google_sheets"]}
    root = install(tmp_path)
    (root / "config_cache" / "entity_judgments.json").write_text(json.dumps(store))
    cfgs = make_configs(root)
    d = tabs_dir(tmp_path / "export", {**TABS, "Replacements": REPLACEMENTS})
    counts = make_sheet(cfgs, str(d))
    assert counts["judgments"] == 4
    cache = cfgs.artifacts_cache
    entry = cache.artifact("google_sheets").entry
    assert [b["origin"] for b in entry["left_out"]] == [
        f"Replacements row {n}" for n in (7, 8, 9, 10, 11)]
    level, why = cache.artifact("google_sheets").stale()
    assert level == "warning" and why.startswith("5 left out when it was made")
    s = JudgmentStore(cache.artifact("entity_judgments").path())
    assert s.get(AAT + "10") == {"id": YCBA + "obj/1", "type": "HumanMadeObject",
                                 "origin": [{"artifact": "google_sheets", "row": 2}]}
    assert s.get(AAT + "12") == {"type": "Place",
                                 "origin": [{"artifact": "google_sheets", "row": 4}]}
    assert s.get(AAT + "13")["id"] is None


def test_no_replacements_tab_keeps_the_previous_file(tmp_path):
    cfgs = make_configs(install(tmp_path))
    d = tabs_dir(tmp_path / "first", {**TABS, "Replacements": REPLACEMENTS[:2]})
    make_sheet(cfgs, str(d))
    path = cfgs.artifacts_cache.artifact("google_sheets").path("replacements.json")
    before = Path(path).read_text()
    assert len(json.loads(before)) == 2
    make_sheet(cfgs, str(tabs_dir(tmp_path / "second")))
    sheet = cfgs.artifacts_cache.artifact("google_sheets")
    assert Path(sheet.path("replacements.json")).read_text() == before
