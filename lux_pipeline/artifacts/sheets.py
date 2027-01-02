"""The curators' spreadsheet as an artifact (docs/artifacts.md, item 4).

`SheetArtifact` makes the ``google_sheets`` artifact: the Same As and
Different From tabs as ``sameAs/google.csv`` and ``differentFrom/google.csv``,
the Fixes tab as ``xpath_fixes.json``, the Replacements tab as
``replacements.json`` and the Parenthetical Places tab as
``parenthetical_places.json`` (`process.sheets.SHEET_FILES`), through
`process.sheets.SheetImport`. The record::

    {"name": "google_sheets", "type": "artifact",
     "generatorClass": "lux_pipeline.artifacts.sheets.SheetArtifact",
     "files": ["sameAs/google.csv", "differentFrom/google.csv", "xpath_fixes.json",
               "replacements.json", "parenthetical_places.json"]}

A record listing only some of them keeps only those tabs (a tab added to
the code before the configuration lists its file).

The sheet is this machine's ``LUX_GOOGLE_SHEET_ID`` (``.env``,
env.template), never the record's: the configuration is public. Without it,
``<data_dir>/google_sheet_id.txt`` is read, with a warning to move it. It
is read as the service account whose key file ``LUX_GOOGLE_SERVICE_ACCOUNT``
names, else as a person with ``~/.lux/google-token.json`` /
``google-credentials.json`` (the old copies in ``data_dir`` only when
``~/.lux`` has none, with a warning). Secrets are not configuration. No
record, no sheet: nothing is fetched.

``lux artifact --type google_sheets`` makes it from the sheet, then the
stores compiled from it; ``lux build``'s artifacts phase makes it every
build (``lux artifact --stale --type google_sheets``), stale or not, since
the curators change the sheet between builds.
``--read PATH`` (an ``.xlsx`` workbook or a directory of
``<tab name>.csv``) makes the same artifact from the file instead
(`params` ``{"file": path}``: `reads_file`). The manifest entry's ``from`` says which: the
sheet id, or the file's path and md5. Made from the sheet again later, it
replaces it. A tab the spreadsheet lacks (or a pairs tab with no rows) keeps
the artifact's previous file.

It is a member of the ``record_fixes`` store (`fix_rows`: the Fixes tab's
rows, each with its sheet row as its origin), and is applied only through
it: no mapper reads ``xpath_fixes.json``. It is a member of the ``pairs``
store too (`pairs`: the two CSVs, each pair with its sheet row, the CSVs'
third column), and nothing else reads its CSVs; and of the
``entity_judgments`` store (`judgments`: the Replacements tab's rows). A
Replacements row the sheet import left out (not a URI, no Linked Art
class, a URI that cannot be made canonical) is in the manifest entry's
``left_out``, a warning until it is corrected. And of the ``rule_tables``
store (`table_rows`: the Parenthetical Places tab's rows as the
``parenthetical_places`` table), its bad rows in ``left_out`` too.
"""

import csv
import json
import logging
import os

from lux_pipeline.process import sheets

from .base import ArtifactError, ArtifactGenerator, file_rows

logger = logging.getLogger("lux_pipeline")

# the tabs whose rows the import may leave out, and their file (SHEET_FILES)
TAB_FILES = {sheets.REPLACEMENTS_SHEET: "judgments", sheets.PLACES_SHEET: "places"}
# each file's tab (SHEET_FILES), for the per-tab diff
TAB_NAMES = {"equivs": sheets.SAME_SHEET, "diffs": sheets.DIFFERENT_SHEET,
             "fixes": sheets.FIXES_SHEET, "judgments": sheets.REPLACEMENTS_SHEET,
             "places": sheets.PLACES_SHEET}


class SheetArtifact(ArtifactGenerator):
    reads_file = "an .xlsx workbook or a directory of <tab name>.csv files, instead of the sheet"

    def __init__(self, *args, **kw):
        super().__init__(*args, **kw)
        # where the rows came from, for the manifest entry (`Artifact.make`)
        self.made_from = None

    def importer(self):
        """The `SheetImport`: the file `params` names, else the Google Sheet."""
        return sheets.sheet_import(self.configs, self.params.get("file"))

    def previous(self):
        """``{which: path}`` of the files the artifact has now, to keep for a
        tab the spreadsheet lacks: the made ones, else those left in
        ``data_dir`` before the artifact existed."""
        cache = self.configs.artifacts_cache
        listed = set(self.config.get("files") or [])
        out = {}
        for which, rel in sheets.SHEET_FILES.items():
            if rel not in listed:
                continue
            path = cache.artifact(self.name).path(rel)
            if path is None:
                legacy = os.path.join(self.configs.data_dir, rel)
                path = legacy if os.path.isfile(legacy) else None
            out[which] = path
        return out

    def generate(self, out_dir):
        files = list(self.config.get("files") or [])
        want = list(sheets.SHEET_FILES.values())
        unknown = [f for f in files if f not in want]
        if unknown or not files:
            raise ArtifactError(f"{self.name}: SheetArtifact writes {', '.join(want)}, "
                                f"not {', '.join(files) or 'nothing'}")
        unlisted = [f for f in want if f not in files]
        if unlisted:
            logger.warning(f"{self.name}: its record does not list {', '.join(unlisted)}: "
                           f"those tabs are not kept")
        importer = self.importer()
        counts = importer.fetch(out_dir, keep=self.previous())
        self.made_from = importer.made_from()
        diff = self.diff(out_dir, files)
        if diff:
            self.made_from["diff"] = diff
        self.left_out = [{"origin": f"{tab} row {n}", "problem": why}
                         for tab, n, why in getattr(importer, "bad", None) or []
                         if sheets.SHEET_FILES[TAB_FILES[tab]] in files]
        logger.info(f"{self.name}: from {importer.describe()}: "
                    + ", ".join(f"{k} {'no tab' if v is None else v}" for k, v in counts.items()))
        return {rel: file_rows(os.path.join(out_dir, rel)) for rel in files}

    @staticmethod
    def row_set(path):
        """The rows of a file the sheet import writes, each as a string that
        is the same for the same row wherever it is in the sheet: a CSV
        pair without its row number, a JSON entry without its ``row``. A
        set: a row entered twice is one (the file's row count, which
        ``maxGrowth`` judges, counts both), and a pair is ordered, so (b, a)
        after (a, b) is one added and one removed."""
        if path.endswith(".csv"):
            with open(path, newline="", encoding="utf-8") as fh:
                return {"\t".join(r[:2]) for r in csv.reader(fh) if r}
        with open(path, encoding="utf-8") as fh:
            data = json.load(fh)
        entries = data.items() if isinstance(data, dict) else data if isinstance(data, list) else ()
        return {json.dumps({k: v for k, v in e.items() if k != "row"} if isinstance(e, dict)
                           else e, sort_keys=True) for e in entries}

    def diff(self, out_dir, files):
        """``{file: {"added": n, "removed": m}}``: each tab's rows against
        the artifact's published file (none published: all added), logged a
        line a tab with a change; for the manifest entry's ``from``, so a
        change to identity made in the sheet can be read after."""
        cache = self.configs.artifacts_cache
        out = {}
        for which, rel in sheets.SHEET_FILES.items():
            new = os.path.join(out_dir, rel)
            if rel not in files or not os.path.isfile(new):
                continue
            published = cache.artifact(self.name).path(rel)
            try:
                before = self.row_set(published) if published else set()
                after = self.row_set(new)
            except (OSError, ValueError) as e:
                logger.warning(f"{self.name}: {rel} not compared with the published file: "
                               f"{type(e).__name__}: {e}")
                continue
            added, removed = len(after - before), len(before - after)
            out[rel] = {"added": added, "removed": removed}
            if added or removed:
                logger.info(f"{self.name}: {TAB_NAMES[which]} ({rel}): {added:,} added, "
                            f"{removed:,} removed")
        return out

    def pairs(self, files):
        """The Same As (``equivs``) and Different From (``diffs``) tabs'
        pairs for the ``pairs`` store, each with ``origin`` ``{"row": n}``,
        its row in the sheet (the CSV's third cell; a CSV made before rows
        were kept: ``{"line": n}``)."""
        from .pairs import csv_pairs
        for which in ("equivs", "diffs"):
            path = files.get(sheets.SHEET_FILES[which])
            if not path:
                continue
            for n, a, b, rest in csv_pairs(path):
                row = rest[0].strip() if rest else ""
                yield which, a, b, ({"row": int(row)} if row.isdigit() else {"line": n})

    def fix_rows(self, files):
        """The Fixes tab's rows for ``record_fixes``, in the sheet's order,
        each with ``origin`` ``{"row": n}`` (a file made before rows were
        numbered: ``{"entry": n}``, its place in the file)."""
        path = files.get(sheets.SHEET_FILES["fixes"])
        if not path:
            return
        with open(path, encoding="utf-8") as fh:
            rows = json.load(fh)
        for n, row in enumerate(rows, 1):
            row = dict(row)
            where = {"row": row.pop("row")} if "row" in row else {"entry": n}
            yield {**row, "origin": where}

    def judgments(self, files):
        """The Replacements tab's rows for ``entity_judgments``: ``(uri,
        {"id", "type", "origin": {"row": n}})``, ``id`` and ``type`` only
        where the row gives them."""
        path = files.get(sheets.SHEET_FILES["judgments"])
        if not path:
            return
        with open(path, encoding="utf-8") as fh:
            rows = json.load(fh)
        for row in rows:
            judgment = {k: row[k] for k in ("id", "type") if k in row}
            yield row["uri"], {**judgment, "origin": {"row": row["row"]}}

    def table_rows(self, files):
        """The Parenthetical Places tab's rows for ``rule_tables``: ``(
        "parenthetical_places", text, URI, {"row": n})``."""
        path = files.get(sheets.SHEET_FILES["places"])
        if not path:
            return
        with open(path, encoding="utf-8") as fh:
            rows = json.load(fh)
        for row in rows:
            yield sheets.PLACES_TABLE, row["key"], row["value"], {"row": row["row"]}
