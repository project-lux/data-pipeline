"""The curators' spreadsheet: same-as / different-from pairs, record fixes,
replacements and parenthetical places.

The spreadsheet has five tabs, each with a header row:

    Same As               A: URI, B: URI
    Different From        A: URI, B: URI
    Fixes                 A-G: source, identifier, class, equivalent, path, operation, argument
    Replacements          A: URI, B: replace with (a URI, none, or blank), C: class, D: note
    Parenthetical Places  A: the text in a place name's parentheses, B: the place's URI,
                          C: note

A Replacements row is an entity judgment (docs/artifacts.md, "Entity
judgments") on the URI in A: replaced by B (references and equivalents
renamed, its own record dropped), or no record at all when B is ``none``
(references unlinked), and of class C (references retyped; with B blank,
the record itself retyped). B or C must be given; D is the curators'.

A Parenthetical Places row is a row of the ``parenthetical_places`` table
the `ParentheticalPlace` rule reads (docs/artifacts.md, "Record rules"):
a Place named ``Name (A)`` is part of the place B. The rule's class checks
and canonicalizes B when the ``rule_tables`` store is compiled.

`SheetImport` is the process, whatever the spreadsheet is kept in: `fetch`
reads the tabs and writes `SHEET_FILES`, ``sameAs/google.csv``,
``differentFrom/google.csv`` (each pair with its sheet row),
``xpath_fixes.json``, ``replacements.json`` and
``parenthetical_places.json``, into a directory. Nothing loads them: they
are members of the ``pairs``, ``record_fixes``, ``entity_judgments`` and
``rule_tables`` stores (docs/artifacts.md),
which every reader reads. A subclass only says how to read a tab's rows
(`read_rows`) and where they came from (`made_from`):

    GoogleSheetImport   the Google Sheet: LUX_GOOGLE_SHEET_ID (cfgs.google_sheet_id),
                        else the id in <data_dir>/google_sheet_id.txt
    XlsxSheetImport     an Excel workbook (.xlsx)
    CsvSheetImport      a directory with one <tab name>.csv per tab

`sheet_import` picks one. The five files are the artifact `ARTIFACT`
(docs/artifacts.md): `lux_pipeline.artifacts.sheets.SheetArtifact` runs
`fetch` into the artifact's temporary directory, and `ArtifactCache` puts
them in ``artifacts_dir`` with a manifest entry saying which spreadsheet
they came from; the stores read them as members. A configuration with
no ``google_sheets`` record has no sheet: nothing is fetched and none of
the five files is read, so a new installation without the curators'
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
REPLACEMENTS_SHEET = "Replacements"
PLACES_SHEET = "Parenthetical Places"
# the rule table the Parenthetical Places tab is (a rule record's "table")
PLACES_TABLE = "parenthetical_places"
NO_RECORD = "none"  # Replacements column B: no record at all
FIX_FIELDS = ("source", "identifier", "class", "equivalent", "path", "operation", "argument")
FIRST_ROW = 2  # row 1 is the header

# the artifact the five files are, and its files (relative to
# artifacts_dir, as they were to data_dir)
ARTIFACT = "google_sheets"
SHEET_FILES = {"equivs": "sameAs/google.csv", "diffs": "differentFrom/google.csv",
               "fixes": "xpath_fixes.json", "judgments": "replacements.json",
               "places": "parenthetical_places.json"}
# what an empty file of each is
EMPTY = {"equivs": "", "diffs": "", "fixes": "[]", "judgments": "[]", "places": "[]"}


def has_artifact(cfgs):
    """Whether the configuration has the ``google_sheets`` record."""
    return ARTIFACT in (getattr(cfgs, "artifacts", None) or {})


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
    """Read the curators' spreadsheet and write its tabs as files.
    Subclasses implement
    `read_rows`, and `describe` for the log; `open` and `close` bracket
    the reads."""

    def __init__(self, cfgs):
        self.configs = cfgs
        self.data_dir = cfgs.data_dir
        # the rows `fetch` left out: [(tab, row, problem)]
        self.bad = []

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
        """``[[a, b, row]]`` canonicalized, `row` the pair's row in the
        sheet (the ``pairs`` store's origin); rows that are not two URIs,
        or that do not canonicalize, are logged and dropped."""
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
                out.append([af, bf, n])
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

    def parse_replacements(self, rows):
        """``(judgments, bad)``: the Replacements tab's rows as
        ``{"uri", "id" (a canonical URI, or None for no record), "type",
        "row"}`` (``id`` / ``type`` only where given), and
        ``[(row, problem)]`` for the rows left out: a first cell that is no
        URI, a replacement neither a URI nor `NO_RECORD`, a class that is
        not a Linked Art class, neither given, a URI the configuration
        cannot make canonical. Each left out is logged; the rest are
        kept: one bad row never stops the others."""
        from lux_pipeline.artifacts.stores.base import class_problem
        canonicalize = self.configs.canonicalize
        out, bad = [], []
        for n, row in enumerate(rows, FIRST_ROW):
            cells = [c.strip() for c in row[:3]] + [""] * (3 - len(row[:3]))
            uri, repl, cls = cells
            if not any(cells):
                continue
            problem = None
            judgment = {}
            if not uri.startswith("http"):
                problem = f"{uri!r} in A is not a URI"
            elif not repl and not cls:
                problem = "neither a replacement (B) nor a class (C)"
            elif repl and repl.lower() != NO_RECORD and not repl.startswith("http"):
                problem = f"{repl!r} in B is not a URI, nor {NO_RECORD}"
            elif cls and class_problem(cls):
                problem = class_problem(cls)
            else:
                key = canonicalize(uri)
                if key is None:
                    problem = f"{uri} cannot be made canonical"
                elif repl.lower() == NO_RECORD:
                    judgment["id"] = None
                elif repl:
                    judgment["id"] = canonicalize(repl)
                    if judgment["id"] is None:
                        problem = f"{repl} cannot be made canonical"
            if problem:
                logger.warning(f"{REPLACEMENTS_SHEET} row {n}: {problem}; left out")
                bad.append((n, problem))
                continue
            if cls:
                judgment["type"] = cls
            out.append({"uri": key, **judgment, "row": n})
        return out, bad

    def parse_places(self, rows):
        """``(rows, bad)``: the Parenthetical Places tab as ``{"key",
        "value", "row"}`` (A, B stripped) and ``[(row, problem)]`` for the
        rows left out: A empty, B not a URI. The URI is checked and made
        canonical by the rule's class when the store is compiled."""
        out, bad = [], []
        for n, row in enumerate(rows, FIRST_ROW):
            cells = [c.strip() for c in row[:2]] + [""] * (2 - len(row[:2]))
            key, uri = cells
            if not any(cells):
                continue
            if not key:
                problem = "nothing in A"
            elif not uri.startswith("http"):
                problem = f"{uri!r} in B is not a URI"
            else:
                out.append({"key": key, "value": uri, "row": n})
                continue
            logger.warning(f"{PLACES_SHEET} row {n}: {problem}; left out")
            bad.append((n, problem))
        return out, bad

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
        """Read every tab, then write the five files (`SHEET_FILES`) under
        `out_dir` (default ``data_dir``). Returns
        ``{"equivs", "diffs", "fixes", "judgments", "places"}`` counts, ``None`` for a tab the
        spreadsheet does not have. An empty or missing tab keeps the
        previous file (`keep`; an empty Fixes tab still writes an empty
        list, as the script did). Read errors propagate before anything is
        written, so a half-read spreadsheet never overwrites a file."""
        logger.info(f"reading {self.describe()}")
        self.open()
        try:
            tabs = {name: self.read_rows(name, last_col)
                    for name, last_col in ((DIFFERENT_SHEET, "B"), (SAME_SHEET, "B"),
                                           (FIXES_SHEET, "G"), (REPLACEMENTS_SHEET, "C"),
                                           (PLACES_SHEET, "B"))}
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

        # Replacements and Parenthetical Places: a tab missing keeps the
        # previous file; an empty one writes an empty list, as Fixes does.
        # Rows left out are `self.bad`.
        self.bad = []
        for which, name, parse in (("judgments", REPLACEMENTS_SHEET, self.parse_replacements),
                                   ("places", PLACES_SHEET, self.parse_places)):
            fn = paths[which]
            if tabs[name] is None:
                logger.warning(f"no {name} tab; {self.keep(which, fn, keep)}")
                counts[which] = None
                continue
            rows, bad = parse(tabs[name])
            self.bad.extend((name, n, why) for n, why in bad)
            os.makedirs(os.path.dirname(fn), exist_ok=True)
            with open(fn, "w") as fh:
                fh.write(json.dumps(rows))
            counts[which] = len(rows)
            logger.info(f"{name}: {len(rows)} written to {fn}"
                        + (f", {len(bad)} rows left out" if bad else ""))
        return counts


class GoogleSheetImport(SheetImport):
    """The Google Sheet `sheet_id` (``LUX_GOOGLE_SHEET_ID``), else the one
    whose id is in ``<data_dir>/google_sheet_id.txt`` (with a warning to
    move it to the ``.env``). Needs the optional Google client libraries (``pip install -e
    '.[google]'``), imported only when the sheet is opened.

    Read as a service account when ``LUX_GOOGLE_SERVICE_ACCOUNT`` names its
    key file (`service_account_path`; the sheet shared with the account's
    email, as a viewer): nothing is minted, stored or refreshed, and no
    browser is needed, so it suits a build machine. Otherwise as a person:
    the OAuth client is ``~/.lux/google-credentials.json`` and the token
    minted from it is kept in ``~/.lux/google-token.json`` (`oauth_paths`;
    the old ``credentials.json`` / ``token.json`` in ``data_dir`` are read
    when ``~/.lux`` has none, with a warning to move them)."""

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
        """The Sheets API ``spreadsheets()`` resource, authorised as the
        service account `service_account_path` names, else from the token,
        refreshing it or running the browser flow on the OAuth client
        (`oauth_paths`) when it is missing or expired."""
        try:
            from google.auth.transport.requests import Request
            from google.oauth2.credentials import Credentials
            from google_auth_oauthlib.flow import InstalledAppFlow
            from googleapiclient.discovery import build
        except ImportError as e:
            raise RuntimeError(f"the Google client libraries are not installed ({e}); "
                               f"pip install -e '.[google]'") from e

        key = service_account_path(self.configs)
        if key:
            return build("sheets", "v4", credentials=self.service_account(key)).spreadsheets()

        tokfn, credfn = oauth_paths(self.data_dir)
        creds = (Credentials.from_authorized_user_file(tokfn, self.SCOPES)
                 if os.path.exists(tokfn) else None)
        if not creds or not creds.valid:
            if creds and creds.expired and creds.refresh_token:
                creds.refresh(Request())
            else:
                if not os.path.exists(credfn):
                    raise RuntimeError(
                        f"no valid Google token and no OAuth client to authorise with: put the "
                        f"client's JSON in {lux_home_file(CREDENTIALS)} (or set "
                        f"LUX_GOOGLE_SERVICE_ACCOUNT to a service account's key file)")
                creds = InstalledAppFlow.from_client_secrets_file(
                    credfn, self.SCOPES).run_local_server(port=0)
            # always kept in ~/.lux, the token's own, never data_dir
            write_secret(lux_home_file(TOKEN), creds.to_json())
        return build("sheets", "v4", credentials=creds).spreadsheets()

    def service_account(self, key):
        """Credentials for the service account whose key file is `key`. A
        key file other users can read is a warning (chmod 600)."""
        from google.oauth2 import service_account
        if not os.path.isfile(key):
            raise RuntimeError(f"LUX_GOOGLE_SERVICE_ACCOUNT names {key}, which is not a file")
        if os.stat(key).st_mode & 0o077:
            logger.warning(f"{key}, a service account's private key, can be read by other "
                           f"users: chmod 600 {key}")
        creds = service_account.Credentials.from_service_account_file(key, scopes=self.SCOPES)
        self.account = creds.service_account_email
        logger.info(f"reading the sheet as service account {self.account}")
        return creds

    def read_rows(self, name, last_col):
        """A page of rows at a time until a page comes back empty."""
        rows = []
        start = FIRST_ROW
        while True:
            rng = f"{name}!A{start}:{last_col}{start + self.PAGE - 1}"
            try:
                values = (self.sheet.values().get(spreadsheetId=self.sheet_id, range=rng)
                          .execute().get("values", []))
            except Exception as e:
                account = getattr(self, "account", None)
                status = getattr(getattr(e, "resp", None), "status", None)
                if account and status in (403, 404):
                    raise RuntimeError(f"the sheet {self.sheet_id} answered {status} to service "
                                       f"account {account}: share the sheet with {account} "
                                       f"(Viewer)") from e
                raise
            if not values:
                return rows
            rows.extend(values)
            start += self.PAGE


# the OAuth client and the token minted from it, in ~/.lux (`oauth_paths`),
# and their old names in data_dir
TOKEN, CREDENTIALS = "google-token.json", "google-credentials.json"
OLD_NAMES = {TOKEN: "token.json", CREDENTIALS: "credentials.json"}
_moved_warned = set()


def lux_home_file(name):
    """``~/.lux/<name>``: where a person's Google credentials live, beside
    the ``.env`` (runtime.dotenv_paths), never in a data directory that is
    copied and backed up."""
    return os.path.join(os.path.expanduser("~"), ".lux", name)


def oauth_paths(data_dir):
    """``(token, credentials)``: each the file in ``~/.lux`` (`TOKEN`,
    `CREDENTIALS`) when it is there, else its old name in `data_dir` when
    that is there (a warning, once, to move it), else the ``~/.lux`` one."""
    out = []
    for name in (TOKEN, CREDENTIALS):
        home = lux_home_file(name)
        old = os.path.join(data_dir, OLD_NAMES[name])
        if not os.path.exists(home) and os.path.exists(old):
            if old not in _moved_warned:
                _moved_warned.add(old)
                logger.warning(f"{old}: Google credentials belong in ~/.lux, not data_dir: "
                               f"mv {old} {home} && chmod 600 {home}")
            out.append(old)
        else:
            out.append(home)
    return tuple(out)


def write_secret(path, text):
    """Write `text` to `path`, its owner's alone (0600), its directory
    created 0700 when it is not there."""
    os.makedirs(os.path.dirname(path), mode=0o700, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.fchmod(fd, 0o600)
    except BaseException:
        os.close(fd)
        raise
    with os.fdopen(fd, "w") as fh:
        fh.write(text)


def service_account_path(cfgs):
    """The service account key file ``LUX_GOOGLE_SERVICE_ACCOUNT`` names
    (`Config.google_service_account`): ``~`` expanded, a relative path under
    ``data_dir``. None when it is not set: the OAuth token is used."""
    path = getattr(cfgs, "google_service_account", None)
    if not path:
        return None
    path = os.path.expanduser(str(path))
    return path if os.path.isabs(path) else os.path.join(cfgs.data_dir, path)


class XlsxSheetImport(SheetImport):
    """An Excel workbook with the five tabs. Needs openpyxl (``pip install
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
    ``Different From.csv``, ``Fixes.csv``, ``Replacements.csv``,
    ``Parenthetical Places.csv``), each with its header row: what
    a spreadsheet program's export of each tab gives."""

    def __init__(self, cfgs, path):
        super().__init__(cfgs)
        self.path = path

    def describe(self):
        return f"CSV directory {self.path}"

    def made_from(self):
        tabs = {}
        for name in (SAME_SHEET, DIFFERENT_SHEET, FIXES_SHEET, REPLACEMENTS_SHEET, PLACES_SHEET):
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
