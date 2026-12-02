"""The curators' spreadsheet: same-as / different-from pairs and record fixes.

The spreadsheet has three tabs, each with a header row:

    Same As          A: URI, B: URI
    Different From   A: URI, B: URI
    Fixes            A-G: source, identifier, class, equivalent, path, operation, argument

`SheetImport` is the process, whatever the spreadsheet is kept in: `fetch`
reads the tabs and writes `SHEET_FILES`, ``sameAs/google.csv``,
``differentFrom/google.csv`` and ``xpath_fixes.json`` (read by every
mapper), into a directory; `load` adds the sheet's two CSVs and every other
CSV in ``<data_dir>/sameAs`` and ``<data_dir>/differentFrom`` (Wikidata's
from `lux build-differents`, curated lists) to the merged source's
equivalent / different indexes. A subclass only says how to read a tab's
rows (`read_rows`) and where they came from (`made_from`):

    GoogleSheetImport   the Google Sheet: LUX_GOOGLE_SHEET_ID (cfgs.google_sheet_id),
                        else the id in <data_dir>/google_sheet_id.txt
    XlsxSheetImport     an Excel workbook (.xlsx)
    CsvSheetImport      a directory with one <tab name>.csv per tab

`sheet_import` picks one. The three files are the artifact `ARTIFACT`
(docs/artifacts.md): `lux_pipeline.artifacts.sheets.SheetArtifact` runs
`fetch` into the artifact's temporary directory, and `ArtifactCache` puts
them in ``artifacts_dir`` with a manifest entry saying which spreadsheet
they came from; readers find them with `sheet_file`. A configuration with
no ``google_sheets`` record has no sheet: nothing is fetched and none of
the three files is read, so a new installation without the curators'
sheet, or access to it, never tries to read one. The file names keep ``google.csv`` whatever the format: a file import
replaces the sheet's pairs rather than adding a second set.
"""

import csv
import hashlib
import json
import logging
import os
import shutil

logger = logging.getLogger("lux_pipeline")

SAME_SHEET = "Same As"
DIFFERENT_SHEET = "Different From"
FIXES_SHEET = "Fixes"
FIX_FIELDS = ("source", "identifier", "class", "equivalent", "path", "operation", "argument")
FIRST_ROW = 2  # row 1 is the header

# the artifact the three files are, and its files (relative to
# artifacts_dir, as they were to data_dir)
ARTIFACT = "google_sheets"
SHEET_FILES = {"equivs": "sameAs/google.csv", "diffs": "differentFrom/google.csv",
               "fixes": "xpath_fixes.json"}
# what an empty file of each is
EMPTY = {"equivs": "", "diffs": "", "fixes": "[]"}


# the merged indexes each directory of <data_dir> is loaded into
CSV_DIRS = (("equivs", "sameAs"), ("diffs", "differentFrom"))

# CSVs of pairs once kept elsewhere in data_dir and read by a mapper;
# `load` says to move them into sameAs/ or differentFrom/
MOVED_CSVS = {"yul-wiki-recon.csv": "sameAs"}


def csv_files(data_dir):
    """``[(which, path)]``: every ``.csv`` in sameAs/ (``equivs``), then in
    differentFrom/ (``diffs``), each directory in name order."""
    out = []
    for which, sub in CSV_DIRS:
        d = os.path.join(data_dir, sub)
        if os.path.isdir(d):
            out.extend((which, os.path.join(d, fn)) for fn in sorted(os.listdir(d))
                       if fn.endswith(".csv") and os.path.isfile(os.path.join(d, fn)))
    return out


def csv_paths(data_dir):
    """``{"equivs": same-as CSV, "diffs": different-from CSV}`` under
    `data_dir` (where they were before the artifact)."""
    return {k: os.path.join(data_dir, SHEET_FILES[k]) for k in ("equivs", "diffs")}


def has_artifact(cfgs):
    """Whether the configuration has the ``google_sheets`` record."""
    return ARTIFACT in (getattr(cfgs, "artifacts", None) or {})


def sheet_file(cfgs, which):
    """The path of the sheet's file `which` (``equivs``, ``diffs``,
    ``fixes``) for a reader, or None when there is none: no
    ``google_sheets`` record (no sheet), or the record but nothing made
    nor left in ``data_dir``. The made artifact, else (with a warning)
    ``data_dir``'s (`Config.artifact_path`)."""
    if not has_artifact(cfgs):
        return None
    rel = SHEET_FILES[which]
    if callable(getattr(cfgs, "artifact_path", None)):
        return cfgs.artifact_path(ARTIFACT, rel)
    path = os.path.join(cfgs.data_dir, rel)
    return path if os.path.isfile(path) else None


def configured_sheet_id(cfgs):
    """The sheet's id from ``LUX_GOOGLE_SHEET_ID`` (`Config.google_sheet_id`,
    set from the environment or the ``.env``), or None."""
    return getattr(cfgs, "google_sheet_id", None) or None


def md5_of(path):
    h = hashlib.md5()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def pair_files(cfgs):
    """``[(which, path)]``, what `SheetImport.load` loads: the sheet's two
    CSVs where `sheet_file` finds them, then every other CSV in
    ``<data_dir>/sameAs`` and ``<data_dir>/differentFrom``. A
    ``google.csv`` there that is not the sheet's (the artifact is made, or
    there is no ``google_sheets`` record) is not loaded, with a warning."""
    out = []
    sheet = {}
    for which in ("equivs", "diffs"):
        path = sheet_file(cfgs, which)
        if path:
            out.append((which, path))
            sheet[which] = os.path.realpath(path)
    for which, path in csv_files(cfgs.data_dir):
        real = os.path.realpath(path)
        if real == sheet.get(which):
            continue
        if os.path.basename(path) == "google.csv":
            why = (f"the sheet is the {ARTIFACT} artifact now" if has_artifact(cfgs)
                   else f"the configuration has no {ARTIFACT} record, so no sheet")
            logger.warning(f"{path} is an old copy of the sheet's pairs, not loaded: {why}; "
                           f"delete it")
            continue
        out.append((which, path))
    return out


def width(last_col):
    """Columns from A to `last_col` (a single letter)."""
    return ord(last_col.upper()) - ord("A") + 1


def cell_text(value):
    """A cell as text: ``None`` is empty, a whole float is an integer."""
    if value is None:
        return ""
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def tidy_row(cells, last_col):
    """`cells` as text, cut to A..`last_col`, trailing empty cells dropped
    (as the Sheets API returns rows)."""
    row = [cell_text(c) for c in list(cells)[:width(last_col)]]
    while row and not row[-1].strip():
        row.pop()
    return row


class SheetImport:
    """Read the curators' spreadsheet and load it. Subclasses implement
    `read_rows`, and `describe` for the log; `open` and `close` bracket
    the reads."""

    def __init__(self, cfgs):
        self.configs = cfgs
        self.data_dir = cfgs.data_dir

    # --- what a format supplies --------------------------------------------

    def describe(self):
        return type(self).__name__

    def open(self):
        """Connect to or open the spreadsheet, before the first read."""
        return None

    def close(self):
        return None

    def read_rows(self, name, last_col):
        """The rows of tab `name` after its header, columns A to
        `last_col`, each a list of strings (trailing empty cells may be
        missing); ``None`` when the spreadsheet has no such tab."""
        raise NotImplementedError

    def made_from(self):
        """Where the rows came from, for the artifact's manifest entry: a
        dict that says which spreadsheet (and, for a file, its md5)."""
        return {"format": type(self).__name__}

    # --- the process -------------------------------------------------------

    def canonical_pairs(self, rows, name):
        """``[[a, b]]`` canonicalized; rows that are not two URIs, or that
        do not canonicalize, are logged and dropped."""
        canonicalize = self.configs.canonicalize
        out = []
        for n, row in enumerate(rows, FIRST_ROW):
            if len(row) < 2 or not row[0].strip() or not row[1].strip():
                if any(c.strip() for c in row):
                    logger.warning(f"{name} row {n}: not two URIs: {row}")
                continue
            a, b = row[0].strip(), row[1].strip()
            af, bf = canonicalize(a), canonicalize(b)
            if not af:
                logger.warning(f"{name} row {n}: failed to canonicalize {a}")
            elif not bf:
                logger.warning(f"{name} row {n}: failed to canonicalize {b}")
            else:
                out.append([af, bf])
        return out

    def parse_fixes(self, rows):
        """The Fixes tab as dicts of `FIX_FIELDS` and the sheet's ``row``
        number (the record_fixes rows' origin); rows with fewer than six
        cells are logged and dropped, the seventh (argument) may be empty."""
        out = []
        for n, row in enumerate(rows, FIRST_ROW):
            if len(row) < 6:
                if any(c.strip() for c in row):
                    logger.warning(f"{FIXES_SHEET} row {n}: needs at least six cells: {row}")
                continue
            cells = [c.strip() for c in row[:7]] + [""] * (7 - len(row[:7]))
            out.append({**dict(zip(FIX_FIELDS, cells)), "row": n})
        return out

    def write_pairs(self, path, pairs):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", newline="") as fh:
            csv.writer(fh).writerows(pairs)

    def keep(self, which, path, keep):
        """A tab missing (or a pairs tab empty): keep the previous file.
        With `keep` (``{which: path}``, making the artifact) the previous
        file is copied to `path`, and with none an empty one is written,
        since an artifact has all its files; without, the file at `path` is
        left as it is. Returns what was done, for the log."""
        if keep is None:
            return f"{path} left as it was"
        prev = keep.get(which)
        if prev and os.path.isfile(prev):
            if os.path.realpath(prev) != os.path.realpath(path):
                os.makedirs(os.path.dirname(path), exist_ok=True)
                shutil.copyfile(prev, path)
            return f"the previous {SHEET_FILES[which]} kept ({prev})"
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as fh:
            fh.write(EMPTY[which])
        return f"no previous {SHEET_FILES[which]}: written empty"

    def fetch(self, out_dir=None, keep=None):
        """Read every tab, then write the two CSVs and ``xpath_fixes.json``
        (`SHEET_FILES`) under `out_dir` (default ``data_dir``). Returns
        ``{"equivs": n, "diffs": n, "fixes": n}``, ``None`` for a tab the
        spreadsheet does not have. An empty or missing tab keeps the
        previous file (`keep`; an empty Fixes tab still writes an empty
        list, as the script did). Read errors propagate before anything is
        written, so a half-read spreadsheet never overwrites a file."""
        logger.info(f"reading {self.describe()}")
        self.open()
        try:
            tabs = {name: self.read_rows(name, last_col)
                    for name, last_col in ((DIFFERENT_SHEET, "B"), (SAME_SHEET, "B"),
                                           (FIXES_SHEET, "G"))}
        finally:
            self.close()

        out_dir = out_dir or self.data_dir
        paths = {which: os.path.join(out_dir, rel) for which, rel in SHEET_FILES.items()}
        counts = {}
        for which, name in (("diffs", DIFFERENT_SHEET), ("equivs", SAME_SHEET)):
            if tabs[name] is None:
                logger.warning(f"no {name} tab; {self.keep(which, paths[which], keep)}")
                counts[which] = None
                continue
            pairs = self.canonical_pairs(tabs[name], name)
            counts[which] = len(pairs)
            if pairs:
                self.write_pairs(paths[which], pairs)
                logger.info(f"{name}: {len(pairs)} pairs written to {paths[which]}")
            else:
                logger.warning(f"{name}: no rows; {self.keep(which, paths[which], keep)}")

        fixfn = paths["fixes"]
        if tabs[FIXES_SHEET] is None:
            logger.warning(f"no {FIXES_SHEET} tab; {self.keep('fixes', fixfn, keep)}")
            counts["fixes"] = None
        else:
            fixes = self.parse_fixes(tabs[FIXES_SHEET])
            os.makedirs(os.path.dirname(fixfn), exist_ok=True)
            with open(fixfn, "w") as fh:
                fh.write(json.dumps(fixes))
            counts["fixes"] = len(fixes)
            logger.info(f"{FIXES_SHEET}: {len(fixes)} fixes written to {fixfn}")
        return counts

    def load(self, clear=False):
        """Add the sheet's CSVs and every other CSV in sameAs/ and
        differentFrom/ (`pair_files`) to the merged source's indexes (adds
        to what they hold: a URI's pairs from every file are kept). With
        `clear`, empty both indexes first, so they hold exactly what the
        files do (a pair taken out of a file is otherwise still in the
        index). Returns the paths loaded."""
        loader = self.configs.results["merged"].get("indexLoader")
        if loader is None:
            raise RuntimeError("the merged source has no indexLoader to load the sheet into")
        for fn, sub in MOVED_CSVS.items():
            if os.path.exists(os.path.join(self.data_dir, fn)):
                logger.warning(f"{os.path.join(self.data_dir, fn)} is no longer read where it is: "
                               f"move it into {os.path.join(self.data_dir, sub)}/ to load it")
        files = pair_files(self.configs)
        if clear:
            for which, _ in CSV_DIRS:
                logger.info(f"clearing the merged {which} index")
                loader.clear(which)
        for which, sub in CSV_DIRS:
            if not any(w == which for w, _ in files):
                logger.warning(f"no {sub} CSV, of the sheet or in {os.path.join(self.data_dir, sub)}; "
                               f"nothing to load into {which}")
        loaded = []
        for which, path in files:
            logger.info(f"loading {path} into {which}")
            loader.load(path, which)
            loaded.append(path)
        return loaded

class GoogleSheetImport(SheetImport):
    """The Google Sheet `sheet_id` (``LUX_GOOGLE_SHEET_ID``), else the one
    whose id is in ``<data_dir>/google_sheet_id.txt`` (with a warning to
    move it to the ``.env``). Needs the optional Google client libraries (``pip install -e
    '.[google]'``), imported only when the sheet is opened. OAuth
    credentials are ``<data_dir>/credentials.json``; the token minted from
    them is kept in ``<data_dir>/token.json``."""

    SCOPES = ["https://www.googleapis.com/auth/spreadsheets.readonly"]
    PAGE = 500

    def __init__(self, cfgs, sheet=None, sheet_id=None):
        super().__init__(cfgs)
        # the Sheets API `spreadsheets()` resource; built by `open` unless given
        self.sheet = sheet
        self.sheet_id = sheet_id

    def describe(self):
        return f"Google Sheet {self.sheet_id or '(id in google_sheet_id.txt)'}"

    def made_from(self):
        return {"sheet": self.sheet_id}

    def open(self):
        if not self.sheet_id:
            fn = os.path.join(self.data_dir, "google_sheet_id.txt")
            if not os.path.exists(fn):
                raise RuntimeError(f"which Google Sheet? set LUX_GOOGLE_SHEET_ID in the .env "
                                   f"(env.template)")
            with open(fn) as fh:
                self.sheet_id = fh.read().strip()
            logger.warning(f"the sheet's id read from {fn}: put it in the .env as "
                           f"LUX_GOOGLE_SHEET_ID instead, and delete the file")
        if self.sheet is None:
            self.sheet = self.client()

    def client(self):
        """The Sheets API ``spreadsheets()`` resource, authorised from the
        token, refreshing it or running the browser flow on
        ``credentials.json`` when it is missing or expired."""
        try:
            from google.auth.transport.requests import Request
            from google.oauth2.credentials import Credentials
            from google_auth_oauthlib.flow import InstalledAppFlow
            from googleapiclient.discovery import build
        except ImportError as e:
            raise RuntimeError(f"the Google client libraries are not installed ({e}); "
                               f"pip install -e '.[google]'") from e

        tokfn = os.path.join(self.data_dir, "token.json")
        credfn = os.path.join(self.data_dir, "credentials.json")
        creds = (Credentials.from_authorized_user_file(tokfn, self.SCOPES)
                 if os.path.exists(tokfn) else None)
        if not creds or not creds.valid:
            if creds and creds.expired and creds.refresh_token:
                creds.refresh(Request())
            else:
                if not os.path.exists(credfn):
                    raise RuntimeError(f"no valid token in {tokfn} and no {credfn} "
                                       f"to authorise with")
                creds = InstalledAppFlow.from_client_secrets_file(
                    credfn, self.SCOPES).run_local_server(port=0)
            with open(tokfn, "w") as fh:
                fh.write(creds.to_json())
        return build("sheets", "v4", credentials=creds).spreadsheets()

    def read_rows(self, name, last_col):
        """A page of rows at a time until a page comes back empty."""
        rows = []
        start = FIRST_ROW
        while True:
            rng = f"{name}!A{start}:{last_col}{start + self.PAGE - 1}"
            values = (self.sheet.values().get(spreadsheetId=self.sheet_id, range=rng)
                      .execute().get("values", []))
            if not values:
                return rows
            rows.extend(values)
            start += self.PAGE


class XlsxSheetImport(SheetImport):
    """An Excel workbook with the three tabs. Needs openpyxl (``pip install
    -e '.[xlsx]'``), imported only when the workbook is opened."""

    def __init__(self, cfgs, path):
        super().__init__(cfgs)
        self.path = path
        self.workbook = None

    def describe(self):
        return f"workbook {self.path}"

    def made_from(self):
        return {"file": os.path.abspath(self.path), "md5": md5_of(self.path)}

    def open(self):
        try:
            import openpyxl
        except ImportError as e:
            raise RuntimeError(f"openpyxl is not installed ({e}); pip install -e '.[xlsx]'") from e
        self.workbook = openpyxl.load_workbook(self.path, read_only=True, data_only=True)

    def close(self):
        if self.workbook is not None:
            self.workbook.close()
            self.workbook = None

    def read_rows(self, name, last_col):
        if name not in self.workbook.sheetnames:
            return None
        ws = self.workbook[name]
        return [tidy_row(r, last_col)
                for r in ws.iter_rows(min_row=FIRST_ROW, max_col=width(last_col), values_only=True)]


class CsvSheetImport(SheetImport):
    """A directory with one CSV per tab, named after it (``Same As.csv``,
    ``Different From.csv``, ``Fixes.csv``), each with its header row: what
    a spreadsheet program's export of each tab gives."""

    def __init__(self, cfgs, path):
        super().__init__(cfgs)
        self.path = path

    def describe(self):
        return f"CSV directory {self.path}"

    def made_from(self):
        tabs = {}
        for name in (SAME_SHEET, DIFFERENT_SHEET, FIXES_SHEET):
            fn = os.path.join(self.path, f"{name}.csv")
            if os.path.exists(fn):
                tabs[f"{name}.csv"] = md5_of(fn)
        return {"directory": os.path.abspath(self.path), "md5": tabs}

    def read_rows(self, name, last_col):
        fn = os.path.join(self.path, f"{name}.csv")
        if not os.path.exists(fn):
            return None
        with open(fn, newline="", encoding="utf-8-sig") as fh:
            rows = list(csv.reader(fh))
        return [tidy_row(r, last_col) for r in rows[FIRST_ROW - 1:]]


def sheet_import(cfgs, path=None, sheet_id=None):
    """The `SheetImport` for `path`: the Google Sheet (`sheet_id`, else
    ``LUX_GOOGLE_SHEET_ID``, else ``google_sheet_id.txt``) when there is
    none, an `.xlsx` workbook, or a directory of CSVs."""
    if not path:
        return GoogleSheetImport(cfgs, sheet_id=sheet_id or configured_sheet_id(cfgs))
    if os.path.isdir(path):
        return CsvSheetImport(cfgs, path)
    if path.lower().endswith(".xlsx"):
        if not os.path.exists(path):
            raise ValueError(f"{path} does not exist")
        return XlsxSheetImport(cfgs, path)
    raise ValueError(f"{path}: give an .xlsx workbook or a directory of <tab name>.csv files")
