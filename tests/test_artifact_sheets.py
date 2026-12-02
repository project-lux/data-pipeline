"""The curators' spreadsheet as the ``google_sheets`` artifact
(docs/artifacts.md, item 4): `artifacts/sheets.SheetArtifact`, `lux sheets`
making it from the Google Sheet or ``--file``, the manifest's ``from``, a
tab missing keeping the previous file, the shrink check, the readers (the
merged indexes' load, every mapper's fixes) and `lux build`'s artifact
check. On the W00 installation; no database, no network (the Sheets API is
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
FILES = ["sameAs/google.csv", "differentFrom/google.csv", "xpath_fixes.json"]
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
    assert counts == {"equivs": 2, "diffs": 1, "fixes": 1}
    cache = cfgs.artifacts_cache
    assert read_csv(cache.path("google_sheets", "sameAs/google.csv")) == [
        [AAT + "1", OTHER + "1"], [AAT + "2", OTHER + "2"]]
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
    assert read_csv(cfgs.artifacts_cache.path("google_sheets", "sameAs/google.csv"))[0] == \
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
    assert read_csv(cache.path("google_sheets", "differentFrom/google.csv")) == [[AAT + "4", OTHER + "4"]]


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


def test_the_record_must_list_the_three_files(tmp_path):
    cfgs = make_configs(install(tmp_path, {**RECORD, "files": ["sameAs/google.csv"]}))
    with pytest.raises(ArtifactError, match="SheetArtifact writes sameAs/google.csv, "
                                            "differentFrom/google.csv, xpath_fixes.json"):
        sheets_cli.make_artifact(cfgs, str(tabs_dir(tmp_path / "t")))


def test_the_record_checks_clean(tmp_path):
    cfgs = make_configs(install(tmp_path))
    problems = config_store.find(cfgs, "google_sheets").validate(
        "google_sheets", dict(cfgs.artifacts["google_sheets"]))
    assert config_store.errors_only(problems) == [], problems


# --- the command -------------------------------------------------------------------------------


class Loader:
    def __init__(self):
        self.loaded = []

    def load(self, fn, which):
        self.loaded.append((which, fn))

    def clear(self, which):
        pass


def run_sheets(cfgs, *opts):
    return sheets_cli.CommandHandler(cfgs).process(Namespace(command="sheets"), list(opts))


def test_lux_sheets_makes_the_artifact_then_loads_it(tmp_path, capsys):
    cfgs = make_configs(install(tmp_path))
    loader = cfgs.results["merged"]["indexLoader"] = Loader()
    other = Path(cfgs.data_dir, "differentFrom", "wikidata.csv")
    other.parent.mkdir(parents=True)
    other.write_text(f"{AAT}5,{OTHER}5\n")
    # an old copy of the sheet's pairs in data_dir is not loaded
    old = Path(cfgs.data_dir, "sameAs", "google.csv")
    old.parent.mkdir(parents=True)
    old.write_text(f"{AAT}6,{OTHER}6\n")
    counts, loaded = run_sheets(cfgs, "--file", str(tabs_dir(tmp_path / "t")))
    assert counts == {"equivs": 2, "diffs": 1, "fixes": 1}
    cache = cfgs.artifacts_cache
    assert loader.loaded == [("equivs", cache.path("google_sheets", "sameAs/google.csv")),
                             ("diffs", cache.path("google_sheets", "differentFrom/google.csv")),
                             ("diffs", str(other))]
    assert "artifact google_sheets in" in capsys.readouterr().out


def test_load_before_the_artifact_is_made_reads_data_dir(tmp_path, caplog):
    cfgs = make_configs(install(tmp_path))
    loader = cfgs.results["merged"]["indexLoader"] = Loader()
    old = Path(cfgs.data_dir, "sameAs", "google.csv")
    old.parent.mkdir(parents=True)
    old.write_text(f"{AAT}6,{OTHER}6\n")
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        run_sheets(cfgs, "--load-only")
    assert loader.loaded == [("equivs", str(old))]
    assert "artifact google_sheets has not been made: reading" in caplog.text


def test_without_the_record_there_is_no_sheet(tmp_path, monkeypatch, caplog):
    """A new installation without the curators' sheet, or access to it:
    nothing is fetched (not even a google_sheet_id.txt left in data_dir is
    tried), no sheet file is read, the other pairs still load."""
    monkeypatch.setattr(sheets.GoogleSheetImport, "client",
                        lambda self: pytest.fail("the sheet was asked for"))
    cfgs = make_configs(install(tmp_path, record=None))
    loader = cfgs.results["merged"]["indexLoader"] = Loader()
    Path(cfgs.data_dir, "google_sheet_id.txt").write_text("SHEET-ID\n")
    Path(cfgs.data_dir, "xpath_fixes.json").write_text("[]")
    other = Path(cfgs.data_dir, "sameAs", "matches.csv")
    other.parent.mkdir(parents=True)
    other.write_text(f"{AAT}5,{OTHER}5\n")
    Path(cfgs.data_dir, "sameAs", "google.csv").write_text(f"{AAT}6,{OTHER}6\n")
    run_sheets(cfgs)
    assert loader.loaded == [("equivs", str(other))]
    assert sheets.sheet_file(cfgs, "fixes") is None
    assert not Path(cfgs.artifacts_dir).exists()
    with pytest.raises(SystemExit, match="no google_sheets record"):
        run_sheets(cfgs, "--file", str(tabs_dir(tmp_path / "t")))


def test_without_the_record_no_mapper_reads_fixes(tmp_path):
    root = install(tmp_path, record=None)
    Path(root, "data", "files", "xpath_fixes.json").write_text(json.dumps(
        [dict(zip(sheets.FIX_FIELDS, TABS["Fixes"][0]))]))
    cfgs = make_configs(root, instantiate=True)
    assert cfgs.internal["ycba"]["mapper"].xpath_fixes == {}


# --- the readers -------------------------------------------------------------------------------


def test_every_mapper_reads_the_fixes_from_the_artifact(tmp_path):
    root = install(tmp_path)
    sheets_cli.make_artifact(make_configs(root), str(tabs_dir(tmp_path / "t")))
    # and not a stale copy left in data_dir
    Path(root, "data", "files", "xpath_fixes.json").write_text("[]")
    cfgs = make_configs(root, instantiate=True)
    fixes = cfgs.internal["ycba"]["mapper"].xpath_fixes
    assert list(fixes) == ["obj/1"] and fixes["obj/1"][0]["argument"] == "fixed"
    assert cfgs.external["aat"]["mapper"].xpath_fixes == {}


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
