"""Read the curators' spreadsheet and load its same-as / different-from pairs.

    lux sheets                          # the Google Sheet: fetch, then load into the merged indexes
    lux sheets --fetch-only             # write the CSVs and xpath_fixes.json, load nothing
    lux sheets --load-only              # load the CSVs already in data_dir
    lux sheets --load-only --clear      # empty the indexes first: they hold exactly the CSVs
    lux sheets --file curation.xlsx     # the same tabs from an Excel workbook
    lux sheets --file exported/         # or from a directory of <tab name>.csv files

Replaces `google-sames-diffs.py` and the two `load-csv-map2.py --same /
--different .../google.csv` calls of `run-all.sh`; `lux build` runs it as
its `sheets` phase. Makes the ``google_sheets`` artifact (docs/artifacts.md):
``sameAs/google.csv``, ``differentFrom/google.csv`` and
``xpath_fixes.json`` in ``artifacts_dir``, with a manifest entry saying
which spreadsheet they came from (the sheet id, or ``--file``'s path and
md5; made from the sheet again, it replaces a file's), and any compiled
store it is a member of; then loads the sheet's two CSVs and every other
CSV in ``<data_dir>/sameAs/`` and ``<data_dir>/differentFrom/`` (what
``load-csv-map2.py --all`` did; ``--clear`` is its ``--clear``). The sheet
is ``LUX_GOOGLE_SHEET_ID`` (the ``.env``), else the id in
``<data_dir>/google_sheet_id.txt`` (a warning).
A configuration with no ``google_sheets`` record has no sheet: nothing is
fetched (``--file`` refuses), and only the other CSVs are loaded. See `lux_pipeline.process.sheets` for the tabs and
the formats. The Google Sheet needs ``pip install -e '.[google]'``, a
workbook ``.[xlsx]``.

Refuses while a ``lux`` build is running, and to replace a file whose rows
drop by more than the record's ``maxShrink``; ``--force`` overrides both.
Reconcile and merge read the indexes it loads, and every mapper the fixes
file.
"""

import logging

from lux_pipeline.process import sheets

from ._handler import BaseHandler, refuse_while_building

logger = logging.getLogger("lux_pipeline")


def make_artifact(cfgs, path=None, force=False):
    """Make the ``google_sheets`` artifact (from `path` instead of the
    sheet when given), then every compiled store it is a member of.
    Returns ``{"equivs", "diffs", "fixes"}``: the rows of each file made."""
    cache = cfgs.artifacts_cache
    entry = None
    for name in cache.make_order([sheets.ARTIFACT]):
        made = cache.make(name, force=force,
                          params={"file": path} if path and name == sheets.ARTIFACT else None)
        if name == sheets.ARTIFACT:
            entry = made
    rows = {f["path"]: f.get("rows") for f in entry["files"]}
    return {which: rows.get(rel) for which, rel in sheets.SHEET_FILES.items()}


class CommandHandler(BaseHandler):
    def add_args(self, ap):
        ap.add_argument("--file", help="Read an .xlsx workbook or a directory of <tab name>.csv "
                                       "files instead of the Google Sheet")
        only = ap.add_mutually_exclusive_group()
        only.add_argument("--fetch-only", "--fetch_only", dest="fetch_only", action="store_true",
                          help="Read the spreadsheet and write the files; load nothing")
        only.add_argument("--load-only", "--load_only", dest="load_only", action="store_true",
                          help="Load the CSVs already in data_dir; do not read the spreadsheet")
        ap.add_argument("--clear", action="store_true",
                        help="Empty the merged same-as and different-from indexes before loading, "
                             "so they hold exactly the CSVs in sameAs/ and differentFrom/")
        ap.add_argument("--force", action="store_true",
                        help="Run even though a build looks to be running, and replace a file "
                             "whose rows dropped by more than the record's maxShrink")

    def process(self, args, rest):
        super().process(args, rest)
        if args.clear and args.fetch_only:
            raise SystemExit("lux sheets: --clear empties the indexes before loading; --fetch-only loads nothing")
        has_sheet = sheets.has_artifact(self.configs)
        if args.file and not has_sheet:
            raise SystemExit(f"lux sheets: --file makes the {sheets.ARTIFACT} artifact, and the "
                             f"configuration has no {sheets.ARTIFACT} record (pipeline-configs "
                             f"subs/artifacts_cache/{sheets.ARTIFACT}.json)")
        importer = sheets.sheet_import(self.configs, args.file) if has_sheet else None
        refuse_while_building(self.configs, "sheets", args.force)
        counts = loaded = None
        if not args.load_only:
            if has_sheet:
                counts = make_artifact(self.configs, args.file, args.force)
                shown = {k: "no tab" if v is None else v for k, v in counts.items()}
                print(f"{importer.describe()}: {shown['equivs']} same-as, "
                      f"{shown['diffs']} different-from, {shown['fixes']} fixes (artifact "
                      f"{sheets.ARTIFACT} in {self.configs.artifacts_cache.directory})")
            else:
                logger.info(f"no {sheets.ARTIFACT} record in the configuration: no sheet to fetch")
                print(f"No sheet: the configuration has no {sheets.ARTIFACT} record")
        if not args.fetch_only:
            loaded = sheets.SheetImport(self.configs).load(clear=args.clear)
            print(f"Loaded {len(loaded)} file(s) into the merged indexes")
        return counts, loaded
