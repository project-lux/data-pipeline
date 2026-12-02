"""Record fixes applied as a record is mapped (docs/artifacts.md, "Record
edits: `record_fixes`").

The ``record_fixes`` artifact (`lux_pipeline.artifacts.stores.RecordFixes`)
holds rows keyed ``<source>:<identifier>`` and ``uri:<canonical URI>``.
`Mapper.apply_record_fixes`, the last step of `post_mapping`, looks up the
record's own key and the ``uri:`` keys of its id and its equivalents in one
transaction (`lookup_keys`), keeps the rows for this source (or ``*``) and
the record's class (`rows_for`), and applies them in the store's order
(`apply`). The merged mapper does the same for the merged record, keyed by
its YUID's UUID, and resolves an ``UNLINK`` target to the YUID its
references use (`Cleaner.resolve_yuid`).
"""

import copy
import logging

from lux_pipeline.artifacts.stores import (ANY_SOURCE, WHOLE_RECORD, FixesStore,
                                           opened_store)
from lux_pipeline.process.utils.xpath_ops import process_operation

logger = logging.getLogger("lux_pipeline")

STORE = "record_fixes"
STORE_FILE = "record_fixes.lmdb"

# {(pid, path): (mtime, FixesStore)}: one reader per process and file
_stores = {}


def fixes_store(configs):
    """The record fixes store `configs` has made, opened on first use in this
    process, or None (`stores.opened_store`): no ``record_fixes`` record
    is a warning once per process, and no fixes."""
    return opened_store(configs, STORE, STORE_FILE, FixesStore, _stores,
                        f"no {STORE} artifact in the configuration: the curators' fixes "
                        f"(the sheet's Fixes tab) are not applied (docs/artifacts.md)")


def bare(identifier):
    """`identifier` without its ``##qua<Class>``."""
    return identifier.split("##qua", 1)[0] if isinstance(identifier, str) else identifier


def lookup_keys(source, identifier, data):
    """The store's keys for a record of `source`: its identifier's, then
    the ``uri:`` keys of its own id and each equivalent's."""
    keys = [f"{source}:{bare(identifier)}"] if identifier else []
    ids = [data.get("id")]
    equivs = data.get("equivalent") or []
    if isinstance(equivs, dict):
        equivs = [equivs]
    ids += [e.get("id") for e in equivs if isinstance(e, dict)]
    keys += [f"uri:{u}" for u in ids if isinstance(u, str) and u]
    return list(dict.fromkeys(keys))


def rows_for(store, source, identifier, data):
    """The rows the store has for this record of `source`, in the order
    they are applied: each once, whichever keys found it, and only those
    whose ``source`` is `source` or ``*`` and whose ``class``, if any, is
    the record's."""
    found = store.get_many(lookup_keys(source, identifier, data))
    rows = {}
    for key_rows in found.values():
        for row in key_rows:
            if row["source"] not in (source, ANY_SOURCE):
                continue
            if row.get("class") and row["class"] != data.get("type"):
                continue
            rows[row["n"]] = row
    return [rows[n] for n in sorted(rows)]


def apply(data, rows, resolve=None):
    """Apply `rows` to the record's `data` in order. None when one is
    ``DELETE /``: the record is dropped. `resolve` is for ``UNLINK`` on the
    merged record (`xpath_ops.unlink`)."""
    for row in rows:
        op, path = row["operation"], row["path"]
        if op == "DELETE" and path == WHOLE_RECORD:
            return None
        process_operation(data, path, op, copy.deepcopy(row.get("argument")), resolve)
    return data


def describe(row):
    """A row as one line: where it came from and what it does."""
    from lux_pipeline.artifacts.stores import where
    arg = row.get("argument")
    return (f"{where(row.get('origin') or {})}: {row['operation']} {row['path']}"
            + ("" if arg is None else f" {arg if isinstance(arg, str) else repr(arg)}"))
