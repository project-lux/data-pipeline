"""The ``record_fixes`` store (docs/artifacts.md, "Record edits:
`record_fixes`"): compiled, read and applied.

`RecordFixes` compiles its members' edits to one record each, keyed
``<source>:<identifier>`` and ``uri:<canonical URI>``, each key's rows in
the order they are applied; `FixesStore` reads it, and `fixes_store` opens
it once per process.

`Mapper.apply_record_fixes`, the last step of `post_mapping`, looks up the
record's own key and the ``uri:`` keys of its id and its equivalents in one
transaction (`lookup_keys`), keeps the rows for this source (or ``*``) and
the record's class (`rows_for`), and applies them in the store's order
(`apply`). The merged mapper does the same for the merged record, keyed by
its YUID's UUID, and resolves an ``UNLINK`` target to the YUID its
references use (`Cleaner.resolve_yuid`).
"""

import copy
import datetime
import json
import logging

from lux_pipeline.config_schema import SOURCE_TYPES
from lux_pipeline.process.utils.xpath_ops import process_operation, split_last_step

from ..base import ArtifactError
from .base import CompiledStore, StoreReader, class_problem, opened_store, where, write_store

logger = logging.getLogger("lux_pipeline")

FIX_OPERATIONS = ("DELETE", "UPDATE", "APPEND", "UNLINK")
# operations that need an argument
FIX_NEEDS_ARGUMENT = ("UPDATE", "APPEND", "UNLINK")
# the fields a member's row may have (`ArtifactGenerator.fix_rows`)
FIX_FIELDS = ("source", "identifier", "class", "equivalent", "path", "operation", "argument",
              "origin")
# the source of a row every mapper applies (matched by an equivalent)
ANY_SOURCE = "*"
# the path of the record itself: ``DELETE /`` drops the record
WHOLE_RECORD = "/"


def _text(value):
    return value.strip() if isinstance(value, str) else ("" if value is None else value)


def typed_argument(argument, path):
    """A row's argument as the value it sets: a sheet's text converted as
    `Mapper.process_xpath_fixes` did, ``{...}`` parsed as JSON (a
    ``ValueError`` when it is not), ``"..."`` unquoted, a number on a path
    ending ``/value`` a float; ``""`` is no argument (None). A value that
    is not text is kept as it is."""
    if not isinstance(argument, str):
        return argument
    if argument == "":
        return None
    if argument.startswith("{") and argument.endswith("}"):
        return json.loads(argument)
    if len(argument) >= 2 and argument.startswith('"') and argument.endswith('"'):
        return argument[1:-1]
    if path.endswith("/value") and argument.replace(".", "", 1).isdigit():
        return float(argument)
    return argument


def path_problem(path):
    """Why `path` is not an XPath a fix can use on a record, or None."""
    from lux_pipeline.process.utils import safe_xml
    if not isinstance(path, str) or not path.startswith("/"):
        return f"path {path!r} does not start with /"
    try:
        safe_xml.XML("<record/>").xpath("/record" + path)
    except Exception as e:
        return f"path {path!r} does not parse: {e}"
    return None


def fix_row_problem(row):
    """Why `row` (a member's, its fields already trimmed, its operation
    upper case) is not a fix, or None."""
    extra = sorted(set(row) - set(FIX_FIELDS))
    if extra:
        return f"unknown fields {', '.join(extra)}"
    if not row.get("source"):
        return "no source"
    op = row.get("operation")
    if op not in FIX_OPERATIONS:
        return f"operation {op!r} is not one of {', '.join(FIX_OPERATIONS)}"
    if not row.get("identifier") and not row.get("equivalent"):
        return "neither identifier nor equivalent"
    if row["source"] == ANY_SOURCE and (row.get("identifier") or not row.get("equivalent")):
        return f"source {ANY_SOURCE} rows are found by their equivalent, and have no identifier"
    path = row.get("path")
    if path == WHOLE_RECORD:
        if op != "DELETE":
            return f"{op} {WHOLE_RECORD}: only DELETE takes the whole record"
    else:
        problem = path_problem(path)
        if problem:
            return problem
    if op in FIX_NEEDS_ARGUMENT and row.get("argument") in (None, ""):
        return f"{op} needs an argument"
    if op in ("APPEND", "UNLINK") and split_last_step(path) is None:
        return f"{op} path {path!r} must end in a property name"
    if op == "UNLINK" and not isinstance(row.get("argument"), str):
        return "UNLINK's argument is the URI of the link to remove"
    if row.get("class"):
        problem = class_problem(row["class"])
        if problem:
            return f"class: {problem}"
    if "origin" in row and not isinstance(row["origin"], dict):
        return f"origin {row['origin']!r} is not a dict"
    return None


def fix_keys(row):
    """The store's keys a compiled row is filed under: its identifier's
    (``<source>:<identifier>``), else one ``uri:`` key per equivalent."""
    if row.get("identifier"):
        return [f"{row['source']}:{row['identifier']}"]
    return [f"uri:{u}" for u in row["equivalent"]]


class RecordFixes(CompiledStore):
    """``{"files": ["record_fixes.lmdb"], "artifacts": [members]}``: every
    member's rows (docs/artifacts.md, "Record edits"), keyed
    ``<source>:<identifier>`` for a row with an identifier and
    ``uri:<canonical URI>`` for each of a row's equivalents. Each key's
    value is its rows in the order they are applied: member order, then row
    order (``n``, numbered across the store). A row is stored as::

        {"n", "source", "class"?, "identifier"? | "equivalent"?, "path",
         "operation", "argument"? (typed: `typed_argument`),
         "origin": {"artifact": member, ...}}

    Checked once, here. A row left out is logged and listed in the
    generator's `left_out` (the manifest entry's ``left_out``, a warning in
    ``lux artifact --stale`` and ``lux build`` until the store is made
    without any), and the store is made with the rest: one mistake in a
    sheet curated by hand does not hold back every other fix. Left out:

    * a bad row (`fix_row_problem`; an error in the log, naming its origin);
    * a row for a source the configuration does not have;
    * a row none of whose equivalents (or whose UNLINK target) the
      configuration can make canonical; a row with some keeps those.

    Only when rows were bad and none was good is nothing made (an
    `ArtifactError`); so is a member giving something that is not a row
    (its generator is wrong). Two members changing the same path of the
    same record is a warning."""

    compiles = "fix_rows"
    db_name = b"fixes"

    def known_source(self, name):
        cfgs = self.configs
        return name == ANY_SOURCE or any(
            name in (getattr(cfgs, g, None) or {}) for g in SOURCE_TYPES)

    def check(self, member, item):
        """``(row, None)``: the member's `item` as a compiled row (without
        ``n``); or ``(None, (where, problem))`` for a bad one. An item that
        is not a dict is an `ArtifactError`."""
        if not isinstance(item, dict):
            raise ArtifactError(f"{self.name}: member {member} gave {item!r}, not a row")
        row = {k: _text(v) for k, v in item.items() if k not in ("argument", "origin")}
        row["operation"] = row.get("operation", "").upper() if isinstance(
            row.get("operation"), str) else row.get("operation")
        origin = {"artifact": member, **(item.get("origin") or {})} \
            if isinstance(item.get("origin", {}), dict) else item.get("origin")
        here = where(origin) if isinstance(origin, dict) else member
        try:
            path = row.get("path")
            row["argument"] = typed_argument(item.get("argument"), path if isinstance(path, str) else "")
        except ValueError as e:
            return None, (here, f"argument is not JSON: {e}")
        row["origin"] = origin
        problem = fix_row_problem(row)
        if problem:
            return None, (here, problem)
        out = {k: row[k] for k in ("source", "class", "identifier", "path", "operation",
                                   "argument") if row.get(k) not in (None, "")}
        if not row.get("identifier"):
            eq = row["equivalent"]
            out["equivalent"] = eq.split() if isinstance(eq, str) else list(eq)
        out["origin"] = origin
        return out, None

    def compile(self):
        """``(entries, counts)``."""
        canon = self.configs.canonicalize
        entries = {}
        counts = {m: {"rows": 0, "bad": 0, "source not configured": 0, "not canonical": 0}
                  for m in self.members}
        skipped = {"source not configured": [], "not canonical": []}
        self.left_out = []
        first_bad = None
        changes = {}   # (key, path) -> the first member changing it
        conflicts = 0
        n = 0
        for member, item in self.member_items():
            row, bad = self.check(member, item)
            c = counts[member]
            if bad is not None:
                first_bad = first_bad or bad
                c["bad"] += 1
                logger.error(f"{self.name}: {bad[0]} left out: {bad[1]}")
                self.left_out.append({"origin": bad[0], "problem": bad[1]})
                continue
            if not self.known_source(row["source"]):
                c["source not configured"] += 1
                skipped["source not configured"].append(where(row["origin"]))
                self.left_out.append({"origin": where(row["origin"]),
                                      "problem": f"source {row['source']} is not configured"})
                continue
            if "equivalent" in row:
                uris = [canon(u) for u in row["equivalent"]]
                if None in uris:
                    c["not canonical"] += 1
                    skipped["not canonical"].append(where(row["origin"]))
                    uris = [u for u in uris if u is not None]
                    if not uris:
                        self.left_out.append({"origin": where(row["origin"]),
                                              "problem": "no equivalent the configuration can "
                                                         "make canonical"})
                        continue
                row["equivalent"] = list(dict.fromkeys(uris))
            if row["operation"] == "UNLINK":
                target = canon(row["argument"])
                if target is None:
                    c["not canonical"] += 1
                    skipped["not canonical"].append(where(row["origin"]))
                    self.left_out.append({"origin": where(row["origin"]),
                                          "problem": f"UNLINK target {row['argument']} is not "
                                                     f"canonical"})
                    continue
                row["argument"] = target
            row = {"n": n, **row}
            n += 1
            for key in fix_keys(row):
                entries.setdefault(key, []).append(row)
                first = changes.setdefault((key, row["path"]), member)
                if first != member:
                    conflicts += 1
                    logger.debug(f"{self.name}: {key} {row['path']}: changed by {first} "
                                 f"and {member}")
            c["rows"] += 1
        bad = sum(c["bad"] for c in counts.values())
        if bad and not n:
            raise ArtifactError(f"{self.name}: no good row; {bad:,} bad, the first "
                                f"{first_bad[0]}: {first_bad[1]}")
        if bad:
            logger.warning(f"{self.name}: {bad:,} bad rows left out, made with the other {n:,}; "
                           f"correct them in the member")
        for why, origins in skipped.items():
            if origins:
                logger.warning(f"{self.name}: {len(origins):,} rows left out, "
                               + ("their source is not configured" if why == "source not configured"
                                  else "a URI the configuration cannot make canonical")
                               + ": " + ", ".join(origins[:10])
                               + (", ..." if len(origins) > 10 else ""))
        if conflicts:
            logger.warning(f"{self.name}: {conflicts:,} paths of a record changed by two members; "
                           f"both are applied, in member order")
        return entries, {"members": counts, "conflicts": conflicts, "rows": n,
                         "left out": len(self.left_out)}

    def generate(self, out_dir):
        rel = self.one_file()
        entries, counts = self.compile()
        meta = {"store": self.name, "kind": "record fixes",
                "built_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
                **counts}
        written = write_store(self.out_path(out_dir, rel), self.db_name, entries, meta)
        logger.info(f"{self.name}: {counts['rows']:,} rows under {written['entries']:,} keys; "
                    + "; ".join(f"{m} " + ", ".join(f"{k} {v:,}" for k, v in c.items() if v)
                                for m, c in counts["members"].items())
                    + (f"; {written['too long']:,} keys too long for LMDB left out"
                       if written["too long"] else ""))
        return {rel: counts["rows"]}


class FixesStore(StoreReader):
    """The record fixes store's file (`RecordFixes`), read: ``get`` /
    ``get_many`` give a key's rows."""

    db_name = RecordFixes.db_name


# --- applied as a record is mapped --------------------------------------------------------------

STORE = "record_fixes"
STORE_FILE = "record_fixes.lmdb"

# {(pid, path): (mtime, FixesStore)}: one reader per process and file
_stores = {}


def fixes_store(configs):
    """The record fixes store `configs` has made, opened on first use in this
    process, or None (`stores.base.opened_store`): no ``record_fixes`` record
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
    arg = row.get("argument")
    return (f"{where(row.get('origin') or {})}: {row['operation']} {row['path']}"
            + ("" if arg is None else f" {arg if isinstance(arg, str) else repr(arg)}"))
