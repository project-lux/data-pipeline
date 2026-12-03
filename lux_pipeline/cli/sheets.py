"""Read the curators' spreadsheet: make the ``google_sheets`` artifact and
the stores built from it.

    lux sheets                          # the Google Sheet, then its stores
    lux sheets --file curation.xlsx     # the same tabs from an Excel workbook
    lux sheets --file exported/         # or from a directory of <tab name>.csv files

Replaces `google-sames-diffs.py` and the two `load-csv-map2.py --same /
--different .../google.csv` calls of `run-all.sh`; `lux build` runs it as
its `sheets` phase. Makes the ``google_sheets`` artifact (docs/artifacts.md):
``sameAs/google.csv``, ``differentFrom/google.csv`` (each pair with its
sheet row), ``xpath_fixes.json``, ``replacements.json`` and ``parenthetical_places.json``
in ``artifacts_dir``, with a manifest
entry saying which spreadsheet they came from (the sheet id, or
``--file``'s path and md5; made from the sheet again, it replaces a
file's), then every compiled store it is a member of (``record_fixes``,
``pairs``, ``entity_judgments``, ``rule_tables``), which is what the pipeline reads: nothing is loaded into an
index. The sheet is ``LUX_GOOGLE_SHEET_ID`` (the ``.env``), else the id in
``<data_dir>/google_sheet_id.txt`` (a warning). A configuration with no
``google_sheets`` record has no sheet: nothing is fetched (``--file``
refuses). See `lux_pipeline.process.sheets` for the tabs and the formats.
The Google Sheet needs ``pip install -e '.[google]'``, a workbook
``.[xlsx]``.

Refuses while a ``lux`` build is running, and to replace a file whose rows
drop by more than the record's ``maxShrink``; ``--force`` overrides both.
"""

import logging

from lux_pipeline.process import sheets

from ._handler import BaseHandler, refuse_while_building

logger = logging.getLogger("lux_pipeline")


def make_artifact(cfgs, path=None, force=False):
    """Make the ``google_sheets`` artifact (from `path` instead of the
    sheet when given), then every compiled store it is a member of.
    Returns ``{"equivs", "diffs", "fixes", "judgments", "places"}``: the rows of each file
    made (None: a tab the record does not list)."""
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
        ap.add_argument("--force", action="store_true",
                        help="Run even though a build looks to be running, and replace a file "
                             "whose rows dropped by more than the record's maxShrink")

    def process(self, args, rest):
        super().process(args, rest)
        has_sheet = sheets.has_artifact(self.configs)
        if not has_sheet:
            if args.file:
                raise SystemExit(f"lux sheets: --file makes the {sheets.ARTIFACT} artifact, and "
                                 f"the configuration has no {sheets.ARTIFACT} record "
                                 f"(pipeline-configs subs/artifacts_cache/{sheets.ARTIFACT}.json)")
            logger.info(f"no {sheets.ARTIFACT} record in the configuration: no sheet to fetch")
            print(f"No sheet: the configuration has no {sheets.ARTIFACT} record")
            return None
        importer = sheets.sheet_import(self.configs, args.file)
        refuse_while_building(self.configs, "sheets", args.force)
        counts = make_artifact(self.configs, args.file, args.force)
        shown = {k: "no tab" if v is None else v for k, v in counts.items()}
        stores = self.configs.artifacts_cache.make_order([sheets.ARTIFACT])[1:]
        print(f"{importer.describe()}: {shown['equivs']} same-as, {shown['diffs']} "
              f"different-from, {shown['fixes']} fixes, {shown.get('judgments', 'no tab')} "
              f"replacements, {shown.get('places', 'no tab')} parenthetical places "
              f"(artifact {sheets.ARTIFACT} in "
              f"{self.configs.artifacts_cache.directory})"
              + (f"; made again: {', '.join(stores)}" if stores else ""))
        return counts
