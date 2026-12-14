"""Making the curators' sheet in tests: `make_sheet`."""

from lux_pipeline.process import sheets


def make_sheet(cfgs, path=None, force=False):
    """Make the ``google_sheets`` artifact (from `path`, a workbook or a
    directory of CSVs, instead of the sheet), then every store compiled
    from it, as ``lux artifact --type google_sheets [--read PATH]`` does,
    but raising what making one raises. Returns ``{which: rows}`` for each
    of `process.sheets.SHEET_FILES` (None: a file the record does not
    list)."""
    cache = cfgs.artifacts_cache
    entry = None
    for name in cache.make_order([sheets.ARTIFACT]):
        made = cache.make(name, force=force,
                          params={"file": path} if path and name == sheets.ARTIFACT else None)
        if name == sheets.ARTIFACT:
            entry = made
    rows = {f["path"]: f.get("rows") for f in entry["files"]}
    return {which: rows.get(rel) for which, rel in sheets.SHEET_FILES.items()}
