"""The curators' spreadsheet process (`process.sheets`, google-sames-diffs.py's
reading; the command is ``lux artifact --type google_sheets``,
tests/test_artifact_sheets.py) and `lux portal` (post-build-portal.py).
Nothing is loaded any more: the sheet's pairs are a member of the pairs
store, tests/test_pairs.py. The spreadsheet process against an
in-memory format, then each format: Google through a stub of the Sheets
API, xlsx through a stub of openpyxl, and a real CSV directory. The caches
are dicts and the process pools run in this process, so nothing is
fetched, started or written outside tmp_path."""

import csv
import json
import os
import sys
from argparse import Namespace
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT))

from lux_pipeline.cli import portal as portal_cli
from lux_pipeline.process import sheets
from lux_pipeline.process.phases import portal
from lux_pipeline.progress import Runs
from lux_pipeline.storage.cache.abstract import AbstractCache

# --- the spreadsheet process ------------------------------------------------

TABS = {
    "Same As": [["http://a/1", "http://b/1"], [], ["http://bad/2", "http://b/2"], ["only-one"]],
    "Different From": [["http://a/3", " http://b/3 "]],
    "Fixes": [["ycba", "obj/1", "HumanMadeObject", "", "$.x", "delete"],
              ["ypm", "obj/2", "Place", "eq", "$.y", "set", " val "],
              ["short", "row"]],
}


class Cfgs:
    """A configuration with the google_sheets record (`sheet` False: none),
    the artifact not made: the sheet's files are data_dir's."""

    def __init__(self, tmp_path, sheet=True):
        self.artifacts = {sheets.ARTIFACT: {"name": sheets.ARTIFACT}} if sheet else {}
        self.data_dir = str(tmp_path / "data")
        os.makedirs(self.data_dir)
        Path(self.data_dir, "google_sheet_id.txt").write_text("SHEET-ID\n")
        self.log_dir = str(tmp_path / "logs")

    def canonicalize(self, uri):
        return None if "bad" in uri else uri.replace("http:", "https:")


class Memory(sheets.SheetImport):
    """The smallest format: tabs held in a dict."""

    def __init__(self, cfgs, tabs):
        super().__init__(cfgs)
        self.tabs = tabs
        self.events = []

    def open(self):
        self.events.append("open")

    def close(self):
        self.events.append("close")

    def read_rows(self, name, last_col):
        self.events.append(name)
        rows = self.tabs.get(name)
        return None if rows is None else [r[:sheets.width(last_col)] for r in rows]


def read_csv(path):
    with open(path) as fh:
        return list(csv.reader(fh))


def data(cfgs, *parts):
    return Path(cfgs.data_dir, *parts)


def assert_written(cfgs):
    # each pair with its sheet row: the pairs store's origin
    assert read_csv(data(cfgs, "sameAs", "google.csv")) == [["https://a/1", "https://b/1", "2"]]
    assert read_csv(data(cfgs, "differentFrom", "google.csv")) == [["https://a/3", "https://b/3",
                                                                   "2"]]
    fixes = json.loads(data(cfgs, "xpath_fixes.json").read_text())
    assert fixes[0]["argument"] == "" and fixes[0]["operation"] == "delete"
    assert fixes[1] == {"source": "ypm", "identifier": "obj/2", "class": "Place",
                        "equivalent": "eq", "path": "$.y", "operation": "set", "argument": "val",
                        "row": fixes[1]["row"]}
    # each fix keeps its sheet row: the record_fixes rows' origin
    assert fixes[1]["row"] == fixes[0]["row"] + 1


def test_the_process_writes_the_three_files(tmp_path):
    cfgs = Cfgs(tmp_path)
    imp = Memory(cfgs, TABS)
    assert imp.fetch(cfgs.data_dir) == {"equivs": 1, "diffs": 1, "fixes": 2, "judgments": None, "places": None}
    assert_written(cfgs)
    assert imp.events == ["open", "Different From", "Same As", "Fixes", "Replacements",
                          "Parenthetical Places", "close"]


def test_a_read_error_writes_nothing_and_closes(tmp_path):
    cfgs = Cfgs(tmp_path)

    class Failing(Memory):
        def read_rows(self, name, last_col):
            if name == "Fixes":
                raise RuntimeError("HttpError 503")
            return super().read_rows(name, last_col)

    imp = Failing(cfgs, TABS)
    with pytest.raises(RuntimeError, match="503"):
        imp.fetch(cfgs.data_dir)
    assert imp.events[-1] == "close"
    assert sorted(os.listdir(cfgs.data_dir)) == ["google_sheet_id.txt"]


def test_empty_or_missing_tabs_keep_previous_files(tmp_path):
    cfgs = Cfgs(tmp_path)
    data(cfgs, "sameAs").mkdir()
    data(cfgs, "sameAs", "google.csv").write_text("https://old,https://older\n")
    data(cfgs, "xpath_fixes.json").write_text("[1]")
    counts = Memory(cfgs, {"Same As": [], "Different From": []}).fetch(cfgs.data_dir)
    assert counts == {"equivs": 0, "diffs": 0, "fixes": None, "judgments": None, "places": None}
    assert read_csv(data(cfgs, "sameAs", "google.csv")) == [["https://old", "https://older"]]
    assert data(cfgs, "xpath_fixes.json").read_text() == "[1]"
    # an empty Fixes tab is an empty list of fixes, as the script wrote
    Memory(cfgs, {"Fixes": []}).fetch(cfgs.data_dir)
    assert data(cfgs, "xpath_fixes.json").read_text() == "[]"


def test_the_base_class_needs_a_format(tmp_path):
    with pytest.raises(NotImplementedError):
        sheets.SheetImport(Cfgs(tmp_path)).fetch(str(tmp_path / "data"))


@pytest.mark.parametrize("cells,last_col,row", [
    (["a", "b", "c"], "B", ["a", "b"]),
    ([None, "x", None, None], "G", ["", "x"]),
    ([12.0, 1.5, 7, "s"], "G", ["12", "1.5", "7", "s"]),
    ((), "B", []),
])
def test_tidy_row(cells, last_col, row):
    assert sheets.tidy_row(cells, last_col) == row


# --- Google ------------------------------------------------------------------


class Sheet:
    """`spreadsheets()`: ``values().get(spreadsheetId, range).execute()``
    over {tab name: rows from row 2}, recording the ranges asked for."""

    def __init__(self, tabs):
        self.tabs = tabs
        self.ranges = []

    def values(self):
        return self

    def get(self, spreadsheetId, range):
        assert spreadsheetId == "SHEET-ID"
        self.ranges.append(range)
        name, cells = range.split("!")
        first, last = cells.split(":")
        start, end = int(first[1:]), int(last[1:])
        rows = self.tabs.get(name, [])[start - 2:end - 1]
        return Namespace(execute=lambda: {"values": rows} if rows else {})


def test_google(tmp_path):
    cfgs = Cfgs(tmp_path)
    imp = sheets.GoogleSheetImport(cfgs, Sheet(TABS))
    # (the fake answers a tab it does not have with no rows)
    assert imp.fetch(cfgs.data_dir) == {"equivs": 1, "diffs": 1, "fixes": 2, "judgments": 0, "places": 0}
    assert_written(cfgs)
    assert imp.describe() == "Google Sheet SHEET-ID"


def test_google_pages_do_not_overlap(tmp_path):
    sheet = Sheet({"Same As": [[f"http://a/{n}", f"http://b/{n}"] for n in range(1200)]})
    assert sheets.GoogleSheetImport(Cfgs(tmp_path), sheet).fetch(str(tmp_path / "data"))["equivs"] == 1200
    assert [r for r in sheet.ranges if r.startswith("Same As")] == [
        "Same As!A2:B501", "Same As!A502:B1001", "Same As!A1002:B1501", "Same As!A1502:B2001"]


def test_google_without_its_libraries_says_how_to_install(tmp_path, monkeypatch):
    monkeypatch.setitem(sys.modules, "googleapiclient.discovery", None)
    with pytest.raises(RuntimeError, match=r"\.\[google\]"):
        sheets.GoogleSheetImport(Cfgs(tmp_path)).fetch(str(tmp_path / "data"))


def fake_google(monkeypatch, sheet, key_seen, oauth=None):
    """The Google client libraries, enough for `GoogleSheetImport.client`:
    `build` hands back `sheet`; a service account's key file is recorded in
    `key_seen`; the OAuth token path fails the test unless `oauth` (a list)
    is given, which records ``("token", path)`` and ``("flow", path)``."""
    import types

    def module(name, **attrs):
        mod = types.ModuleType(name)
        mod.__dict__.update(attrs)
        monkeypatch.setitem(sys.modules, name, mod)
        return mod

    class Creds:
        service_account_email = "lux-sheets@project.iam.gserviceaccount.com"

        @classmethod
        def from_service_account_file(cls, path, scopes):
            key_seen.append((path, scopes))
            return cls()

    def no_token(*a, **kw):
        pytest.fail("the OAuth token was used")

    class Token:
        valid = True

        def to_json(self):
            return '{"token": "t"}'

    def token_file(path, scopes):
        oauth.append(("token", path))
        return Token()

    def flow_file(path, scopes):
        oauth.append(("flow", path))
        return Namespace(run_local_server=lambda port: Token())

    if oauth is not None:
        no_token = None

    module("google")
    sa = module("google.oauth2.service_account", Credentials=Creds)
    module("google.oauth2", service_account=sa)
    module("google.oauth2.credentials",
           Credentials=Namespace(from_authorized_user_file=no_token or token_file))
    module("google.auth")
    module("google.auth.transport")
    module("google.auth.transport.requests", Request=object)
    module("google_auth_oauthlib")
    module("google_auth_oauthlib.flow",
           InstalledAppFlow=Namespace(from_client_secrets_file=no_token or flow_file))
    module("googleapiclient")
    module("googleapiclient.discovery",
           build=lambda api, version, credentials: Namespace(spreadsheets=lambda: sheet))


def test_google_as_a_service_account(tmp_path, monkeypatch, caplog):
    import logging
    cfgs = Cfgs(tmp_path)
    key = tmp_path / "key.json"
    key.write_text("{}")
    key.chmod(0o600)
    cfgs.google_service_account = str(key)
    seen = []
    fake_google(monkeypatch, Sheet(TABS), seen)
    with caplog.at_level(logging.INFO, logger="lux_pipeline"):
        assert sheets.GoogleSheetImport(cfgs).fetch(cfgs.data_dir)["fixes"] == 2
    assert seen == [(str(key), sheets.GoogleSheetImport.SCOPES)]
    assert "as service account lux-sheets@project.iam.gserviceaccount.com" in caplog.text
    assert "can be read by other users" not in caplog.text
    assert not Path(cfgs.data_dir, "token.json").exists()


def test_a_service_account_key_readable_by_others_is_refused(tmp_path, monkeypatch):
    cfgs = Cfgs(tmp_path)
    key = Path(cfgs.data_dir, "sa.json")
    key.write_text("{}")
    key.chmod(0o644)
    cfgs.google_service_account = "sa.json"
    assert sheets.service_account_path(cfgs) == str(key)
    seen = []
    fake_google(monkeypatch, Sheet(TABS), seen)
    with pytest.raises(RuntimeError, match=f"{key} can be read by others: chmod 600 {key}"):
        sheets.GoogleSheetImport(cfgs).fetch(cfgs.data_dir)
    assert seen == []
    key.chmod(0o600)
    sheets.GoogleSheetImport(cfgs).fetch(cfgs.data_dir)
    assert seen[0][0] == str(key)


def test_a_missing_key_file_or_an_unshared_sheet_says_what_to_do(tmp_path, monkeypatch):
    cfgs = Cfgs(tmp_path)
    cfgs.google_service_account = str(tmp_path / "nowhere.json")
    fake_google(monkeypatch, Sheet(TABS), [])
    with pytest.raises(RuntimeError, match="nowhere.json, which is not a file"):
        sheets.GoogleSheetImport(cfgs).fetch(cfgs.data_dir)

    class Refused(Exception):
        resp = Namespace(status=403)

    class Unshared(Sheet):
        def get(self, spreadsheetId, range):
            def execute():
                raise Refused("forbidden")
            return Namespace(execute=execute)

    key = tmp_path / "key.json"
    key.write_text("{}")
    key.chmod(0o600)
    cfgs.google_service_account = str(key)
    fake_google(monkeypatch, Unshared(TABS), [])
    with pytest.raises(RuntimeError, match=r"share the sheet with lux-sheets@project\.iam\."
                                           r"gserviceaccount\.com \(Viewer\)"):
        sheets.GoogleSheetImport(cfgs).fetch(cfgs.data_dir)


def test_without_a_service_account_the_token_is_used(tmp_path):
    cfgs = Cfgs(tmp_path)
    assert sheets.service_account_path(cfgs) is None
    cfgs.google_service_account = "~/k.json"
    assert sheets.service_account_path(cfgs) == os.path.expanduser("~/k.json")


@pytest.fixture
def lux_home(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    return home / ".lux"


def test_a_persons_google_files_are_in_lux_home_only(tmp_path, lux_home, monkeypatch):
    """The old token.json / credentials.json in data_dir are not read (SEC36)."""
    home_token, home_creds = str(lux_home / sheets.TOKEN), str(lux_home / sheets.CREDENTIALS)
    assert sheets.oauth_paths() == (home_token, home_creds)
    cfgs = Cfgs(tmp_path)
    Path(cfgs.data_dir, "token.json").write_text("{}")
    Path(cfgs.data_dir, "credentials.json").write_text("{}")
    assert sheets.oauth_paths() == (home_token, home_creds)
    oauth = []
    fake_google(monkeypatch, Sheet(TABS), [], oauth)
    with pytest.raises(RuntimeError, match="no valid Google token and no OAuth client"):
        sheets.GoogleSheetImport(cfgs).fetch(cfgs.data_dir)
    assert oauth == []


def test_a_new_token_is_written_to_lux_home_privately(tmp_path, lux_home, monkeypatch):
    cfgs = Cfgs(tmp_path)
    lux_home.mkdir(mode=0o700)
    (lux_home / sheets.CREDENTIALS).write_text("{}")
    (lux_home / sheets.CREDENTIALS).chmod(0o600)
    oauth = []
    fake_google(monkeypatch, Sheet(TABS), [], oauth)
    sheets.GoogleSheetImport(cfgs).fetch(cfgs.data_dir)
    assert oauth == [("flow", str(lux_home / sheets.CREDENTIALS))]
    token = lux_home / sheets.TOKEN
    assert token.read_text() == '{"token": "t"}' and token.stat().st_mode & 0o777 == 0o600
    # next time the token is read from there
    oauth.clear()
    sheets.GoogleSheetImport(cfgs).fetch(cfgs.data_dir)
    assert oauth == [("token", str(token))]


@pytest.mark.parametrize("name", [sheets.TOKEN, sheets.CREDENTIALS])
def test_a_token_or_client_file_others_can_read_is_refused(tmp_path, lux_home, monkeypatch, name):
    cfgs = Cfgs(tmp_path)
    lux_home.mkdir(mode=0o700)
    (lux_home / sheets.CREDENTIALS).write_text("{}")
    (lux_home / sheets.CREDENTIALS).chmod(0o600)
    if name == sheets.TOKEN:
        (lux_home / sheets.TOKEN).write_text("{}")
    path = lux_home / name
    path.chmod(0o644)
    oauth = []
    fake_google(monkeypatch, Sheet(TABS), [], oauth)
    with pytest.raises(RuntimeError, match=f"{path} can be read by others: chmod 600 {path}"):
        sheets.GoogleSheetImport(cfgs).fetch(cfgs.data_dir)
    assert oauth == []
    path.chmod(0o600)
    sheets.GoogleSheetImport(cfgs).fetch(cfgs.data_dir)
    assert oauth and oauth[0][1] == str(path)


def test_no_google_credentials_says_where_to_put_them(tmp_path, lux_home, monkeypatch):
    fake_google(monkeypatch, Sheet(TABS), [], [])
    with pytest.raises(RuntimeError, match=r"put the client's JSON in .*/\.lux/google-credentials"
                                           r"\.json \(or set LUX_GOOGLE_SERVICE_ACCOUNT"):
        sheets.GoogleSheetImport(Cfgs(tmp_path)).fetch(str(tmp_path / "data"))


# --- CSV directory -----------------------------------------------------------


def write_tab(path, rows, header=("A", "B")):
    with open(path, "w", newline="", encoding="utf-8-sig") as fh:
        csv.writer(fh).writerows([list(header), *rows])


def test_csv_directory(tmp_path):
    cfgs = Cfgs(tmp_path)
    d = tmp_path / "export"
    d.mkdir()
    for name, rows in TABS.items():
        write_tab(d / f"{name}.csv", rows)
    imp = sheets.sheet_import(cfgs, str(d))
    assert isinstance(imp, sheets.CsvSheetImport)
    assert imp.fetch(cfgs.data_dir) == {"equivs": 1, "diffs": 1, "fixes": 2, "judgments": None, "places": None}
    assert_written(cfgs)


def test_csv_directory_without_a_tab(tmp_path):
    cfgs = Cfgs(tmp_path)
    d = tmp_path / "export"
    d.mkdir()
    write_tab(d / "Same As.csv", TABS["Same As"])
    assert sheets.CsvSheetImport(cfgs, str(d)).fetch(cfgs.data_dir) == {"equivs": 1, "diffs": None,
                                                          "fixes": None, "judgments": None, "places": None}


# --- xlsx --------------------------------------------------------------------


class FakeWorkbook:
    """What `openpyxl.load_workbook(read_only=True, data_only=True)` gives:
    sheetnames, worksheets whose iter_rows yields value tuples."""

    def __init__(self, tabs):
        self.tabs = tabs
        self.sheetnames = list(tabs)
        self.closed = False

    def __getitem__(self, name):
        rows = [("header", "row")] + [tuple(r) for r in self.tabs[name]]

        def iter_rows(min_row, max_col, values_only):
            assert values_only
            for r in rows[min_row - 1:]:
                yield tuple(r[:max_col]) + (None,) * (max_col - len(r[:max_col]))

        return Namespace(iter_rows=iter_rows)

    def close(self):
        self.closed = True


def test_xlsx(tmp_path, monkeypatch):
    cfgs = Cfgs(tmp_path)
    book = tmp_path / "curation.xlsx"
    book.write_text("")
    wb = FakeWorkbook({**TABS, "Fixes": [r + [None] * (7 - len(r)) for r in TABS["Fixes"]]})
    opened = []
    monkeypatch.setitem(sys.modules, "openpyxl", Namespace(
        load_workbook=lambda path, read_only, data_only: opened.append(path) or wb))
    imp = sheets.sheet_import(cfgs, str(book))
    assert isinstance(imp, sheets.XlsxSheetImport)
    assert imp.fetch(cfgs.data_dir) == {"equivs": 1, "diffs": 1, "fixes": 2, "judgments": None, "places": None}
    assert_written(cfgs)
    assert opened == [str(book)] and wb.closed


def test_xlsx_without_openpyxl_says_how_to_install(tmp_path, monkeypatch):
    book = tmp_path / "c.xlsx"
    book.write_text("")
    monkeypatch.setitem(sys.modules, "openpyxl", None)
    with pytest.raises(RuntimeError, match=r"\.\[xlsx\]"):
        sheets.XlsxSheetImport(Cfgs(tmp_path), str(book)).fetch(str(tmp_path / "data"))


@pytest.mark.parametrize("name,match", [("missing.xlsx", "does not exist"),
                                        ("notes.ods", "an .xlsx workbook or a directory")])
def test_sheet_import_rejects(tmp_path, name, match):
    with pytest.raises(ValueError, match=match):
        sheets.sheet_import(Cfgs(tmp_path), str(tmp_path / name))


def test_sheet_import_defaults_to_google(tmp_path):
    assert isinstance(sheets.sheet_import(Cfgs(tmp_path)), sheets.GoogleSheetImport)


# --- portal ------------------------------------------------------------------


class Merged(dict):
    def __init__(self, recs):
        super().__init__(recs)
        self.meta = {}

    def set_metadata(self, key, field, value):
        if key == "unsettable":
            raise ValueError("no")
        self.meta[key] = (field, value)


class Records:
    """A portal source's recordcache: its records' identifiers and types,
    read through the cache API's `iter_keys_with_type` (the default, over
    these rows), never whole."""

    key = "identifier"
    iter_keys_with_type = AbstractCache.iter_keys_with_type

    def __init__(self, idents, typ="Type"):
        self.rows = [{"identifier": i, "data": {"type": typ}} for i in idents]

    def iter_records(self, raw=False):
        return iter(self.rows)

    def iter_records_slice(self, my_slice, max_slice, raw=False):
        return iter(self.rows[my_slice::max_slice])


class Idmap:
    """Every record has the YUID named for its identifier, but `unplaced`."""

    def get_multi(self, keys):
        found = {}
        for k in keys:
            ident = k.split("##qua")[0].rsplit("/", 1)[-1]
            if ident != "unplaced":
                found[k] = f"https://lux/data/x/{ident}"
        return found


def source(ids, **more):
    return {"namespace": "https://src/", "recordcache": Records(ids), **more}


def ref(yuid, **more):
    return {"id": f"https://lux/data/x/{yuid}", **more}


def chain(merged, start, length):
    """start -> start1 -> start2 ... a reference chain of `length` hops."""
    prev = start
    for n in range(1, length + 1):
        merged[prev] = {"data": {"id": f"https://lux/data/x/{prev}", "about": ref(f"{start}{n}")}}
        prev = f"{start}{n}"
    merged[prev] = {"data": {"id": f"https://lux/data/x/{prev}"}}


@pytest.fixture
def pool(monkeypatch):
    """The process pools as plain loops, the workers' merged cache a dict."""
    merged = Merged({})
    monkeypatch.setattr(portal.runtime, "get_configs", lambda: merged.cfgs)
    monkeypatch.setattr(portal.PortalTagger, "parallel",
                        lambda self, fn, slices, *extra: (fn(s, *extra) for s in slices if s))
    return merged


def test_walk_skips_equivalents_and_blank_nodes():
    rec = {"id": "https://lux/data/x/top", "equivalent": [ref("eq")],
           "member_of": [ref("set1"), {"id": "_:b1", "part": ref("inner")}],
           "access_point": [ref("ap")], "conforms_to": [ref("ct")]}
    distances, added = {}, {}
    portal.PortalTagger.walk(rec, 1, distances, added, top=True)
    assert distances == {"set1": 1, "inner": 1}
    assert added == distances


def test_walk_keeps_the_shortest_distance():
    distances, added = {"near": 1}, {}
    portal.PortalTagger.walk({"a": ref("near"), "b": ref("new")}, 3, distances, added, top=True)
    assert distances == {"near": 1, "new": 3}
    assert added == {"new": 3}


def test_tagger_workers_default_to_two_thirds_of_the_cpus(monkeypatch):
    monkeypatch.setattr(portal.multiprocessing, "cpu_count", lambda: 12)
    assert portal.PortalTagger(Namespace()).workers == 8
    assert portal.PortalTagger(Namespace(), workers=3).workers == 3
    monkeypatch.setattr(portal.multiprocessing, "cpu_count", lambda: 1)
    assert portal.PortalTagger(Namespace(), workers=0).workers == 1


def test_chunks_cover_everything():
    assert portal.chunks(list(range(7)), 3) == [[0, 1], [2, 3], [4, 5, 6]]
    assert portal.chunks([1], 4) == [[], [], [], [1]]


def portal_cfgs(pool, **internal):
    cfgs = Namespace(internal=internal, external={}, results={"merged": {"recordcache": pool}},
                     ok_record_types={"Type"}, get_idmap=Idmap,
                     make_qua=lambda uri, typ: f"{uri}##qua{typ}")
    pool.cfgs = cfgs        # what each worker's runtime.get_configs() would be
    return cfgs


def test_tag_portal(pool, caplog):
    chain(pool, "p", 8)
    pool["q"] = None  # a portal record with no merged record
    pool["unsettable"] = {"data": {}}
    cfgs = portal_cfgs(pool, ypm=source(["p", "q", "missing", "unsettable", "unplaced"],
                                        portal=True),
                       ycba=source(["z"]))
    cfgs.internal["ypm"]["recordcache"].rows.append({"identifier": "untyped", "data": {}})
    with caplog.at_level("WARNING", logger="lux_pipeline"):
        reached, tagged = portal.PortalTagger(cfgs, workers=2).run()
    # its records are found through the idmap, as merge finds them
    assert "ypm: 2 record(s) with no YUID are not portal records" in caplog.text
    # p is 0, p1 is 1 ...; references are followed from records up to
    # distance 4, so p5 is the last one reached
    assert set(pool.meta) == {"p", "p1", "p2", "p3", "p4", "p5", "q", "missing"}
    assert all(v == ("change", "ypm") for v in pool.meta.values())
    assert (reached, tagged) == (9, 8)


def test_portal_sources_from_configuration(caplog):
    cfgs = Namespace(
        internal={"peabody": {"portal": "ypm"}, "ycba": {"portal": True}, "yuag": {},
                  "ils": {"portal": False}, "pmc": {"portal": 1}},
        external={"wikidata": {"portal": True}},
        results={"merged": {}})
    with caplog.at_level("WARNING", logger="lux_pipeline"):
        assert portal.PortalTagger.sources(cfgs) == {"peabody": "ypm", "ycba": "ycba", "pmc": "pmc"}
    assert "wikidata" in caplog.text and "pmc" in caplog.text
    assert portal.PortalTagger.tags(cfgs) == {"ypm", "ycba", "pmc"}


def test_roots_read_only_identifiers_and_types(pool):
    """Reading the records whole was most of the step's time; the key needs
    the identifier and the type alone."""
    class KeysOnly:
        def __init__(self):
            self.asked = []

        def iter_keys_with_type(self, my_slice=-1, max_slice=-1):
            self.asked.append((my_slice, max_slice))
            return iter([("p", "Type"), ("untyped", None), ("z", "Type")])

        def iter_records(self, raw=False):
            raise AssertionError("not the whole records")

        iter_records_slice = iter_records

    rc = KeysOnly()
    cfgs = portal_cfgs(pool, ypm={"namespace": "https://src/", "recordcache": rc})
    assert portal.PortalTagger(cfgs).roots("ypm", 1, 3) == ({"p", "z"}, 1)
    assert portal.PortalTagger(cfgs).roots("ypm") == ({"p", "z"}, 1)
    assert rc.asked == [(1, 3), (-1, -1)]


def test_tag_portal_renamed_source_keeps_its_tag(pool):
    chain(pool, "p", 1)
    cfgs = portal_cfgs(pool, peabody=source(["p"], portal="ypm"))
    assert portal.PortalTagger(cfgs, workers=1).run() == (2, 2)
    assert pool.meta == {"p": ("change", "ypm"), "p1": ("change", "ypm")}


def test_tag_portal_joins_the_tags_of_several_portals(pool):
    chain(pool, "a", 1)
    chain(pool, "b", 1)
    pool["a"]["data"]["shared"] = ref("b1")
    cfgs = portal_cfgs(pool, ypm=source(["a"], portal=True),
                       ycba=source(["b"], portal=True))
    assert portal.PortalTagger(cfgs, workers=2).run() == (4, 4)
    assert pool.meta == {"a": ("change", "ypm"), "a1": ("change", "ypm"),
                         "b": ("change", "ycba"), "b1": ("change", "ycba|ypm")}


def test_tag_portal_with_no_portal_source(pool, caplog):
    cfgs = portal_cfgs(pool, ypm=source(["p"]))
    with caplog.at_level("WARNING", logger="lux_pipeline"):
        assert portal.PortalTagger(cfgs, workers=2).run() == (0, 0)
    assert "nothing to tag" in caplog.text and pool.meta == {}


def test_portal_command(monkeypatch, capsys):
    calls = []

    class Tagger(portal.PortalTagger):
        def __init__(self, cfgs, workers=None):
            super().__init__(cfgs, workers)
            self.asked = workers

        def run(self, sources=None):
            calls.append((self.asked, sources))
            return 5, 4

    monkeypatch.setattr(portal_cli, "PortalTagger", Tagger)
    monkeypatch.setattr(Runs, "refuse_while_building", lambda *a: calls.append("guard"))
    cfgs = Namespace(internal={"peabody": {"portal": "ypm"}}, external={}, results={})
    hdlr = portal_cli.CommandHandler(cfgs)
    assert hdlr.process(Namespace(command="portal", max_workers=0), []) == (5, 4)
    hdlr.process(Namespace(command="portal", max_workers=6), [])
    assert calls == ["guard", (None, {"peabody": "ypm"}), "guard", (6, {"peabody": "ypm"})]
    assert "peabody -> ypm" in capsys.readouterr().out


def test_portal_command_with_no_portal_source(monkeypatch, capsys):
    monkeypatch.setattr(portal.PortalTagger, "run", lambda *a: pytest.fail("ran"))
    monkeypatch.setattr(Runs, "refuse_while_building", lambda *a: None)
    hdlr = portal_cli.CommandHandler(Namespace(internal={"ypm": {}}, external={}, results={}))
    assert hdlr.process(Namespace(command="portal", max_workers=0), []) == (0, 0)
    assert "nothing to tag" in capsys.readouterr().out
