"""The compiled stores (docs/artifacts.md, "Applied changes").

A store is an artifact made from other artifacts, its members, which its
record lists in order in ``artifacts``. Each member's generator says how its
files become the store's entries (`ArtifactGenerator.judgments`,
`fix_rows`, `table_rows`, `pairs`); the store's generator, a
`CompiledStore`, only compiles and checks them, and writes one LMDB file
(under ``indexes_dir``: `ArtifactCache.home`). Every entry keeps its ``origin``: the member and, where
the member says, the place in it (a sheet's row).

`ArtifactCache.generator` refuses to build a store whose member is not
configured, never made or an error, and a member made again since the store
was makes the store stale (a warning); ``lux artifact`` makes a member's
stores again after it.

`EntityJudgments` is the first store: ``{canonical URI: judgment}``, the
judgment ``{"id": replacement or None, "type": class, "replaces": class,
"via": [the URIs a chain of replacements passed through],
"origin": [{"artifact": member, ...}]}``. `JudgmentStore` reads it.

`RecordFixes` is the second: edits to one record each, keyed
``<source>:<identifier>`` and ``uri:<canonical URI>``, each key's rows in
the order they are applied. `FixesStore` reads it.

`Pairs` is the third: same-as and different-from pairs of canonical URIs,
each URI to its partners in ``equivs`` and ``diffs`` and each pair's
origins in ``origins``. `PairsStore` reads it.

`RuleTables` is the fourth: the tables the record rules read
(`lux_pipeline.artifacts.rules`), keyed ``<table>:<key>``. `TableStore` reads it.
"""

import datetime
import json
import logging
import os

import lmdb

from .base import ArtifactError, ArtifactGenerator

logger = logging.getLogger("lux_pipeline")

# the named databases of a store's file: the entries, and b"store" -> JSON
# describing it (`StoreReader.meta`)
META_DB = b"meta"
META_KEY = b"store"


def _dumps(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, sort_keys=True).encode("utf-8")


def write_store(path, db_name, entries, meta, more=None):
    """Write ``{key: JSON value}`` `entries` and `meta` to a new LMDB file
    at `path` (one file, no lock file): the entries in database `db_name`
    in key order, `meta` under ``b"store"`` in ``b"meta"``; `more`,
    ``{db name: entries}``, are further databases written the same way. A
    key LMDB cannot hold (over its 511 bytes) is left out and counted.
    Returns ``{"entries", "too long"}`` (of `db_name`'s) and, with `more`,
    ``"databases"``: ``{db name: {"entries", "too long"}}`` of each."""
    dbs = {db_name: entries, **(more or {})}
    rows = {name: sorted((k.encode("utf-8"), _dumps(v)) for k, v in ents.items())
            for name, ents in dbs.items()}
    size = sum(len(k) + len(v) for r in rows.values() for k, v in r) + len(_dumps(meta))
    map_size = max(1 << 20, 4 * size)
    for _ in range(8):
        if os.path.exists(path):
            os.remove(path)
        env = lmdb.open(path, subdir=False, lock=False, map_size=map_size, max_dbs=len(dbs) + 1,
                        metasync=False, sync=False)
        try:
            limit = env.max_key_size()
            counts = {}
            with env.begin(write=True) as txn:
                for name, r in rows.items():
                    kept = [(k, v) for k, v in r if len(k) <= limit]
                    with txn.cursor(env.open_db(name, txn=txn)) as cur:
                        cur.putmulti(kept, append=True)
                    counts[name] = {"entries": len(kept), "too long": len(r) - len(kept)}
                txn.put(META_KEY, _dumps({**meta, **counts[db_name]}),
                        db=env.open_db(META_DB, txn=txn))
            env.sync(True)
            out = dict(counts[db_name])
            if more:
                out["databases"] = {n.decode("ascii"): c for n, c in counts.items()}
            return out
        except lmdb.MapFullError:
            map_size *= 2
        finally:
            env.close()
    raise ArtifactError(f"{path}: {sum(len(r) for r in rows.values()):,} entries did not fit in "
                        f"{map_size:,} bytes")


class StoreReader:
    """A compiled store's file, read only. Opened on first use (so a worker
    process opens its own); ``get`` one key, ``get_many`` several in one
    transaction."""

    db_name = None
    # the store's other databases (`write_store`'s `more`), read with `db`
    other_dbs = ()

    def __init__(self, path):
        self.path = path
        self.env = None
        self.db = None
        self.dbs = {}

    def open(self):
        if self.env is None:
            if not os.path.isfile(self.path):
                raise ArtifactError(f"{self.path} does not exist")
            self.env = lmdb.open(self.path, subdir=False, readonly=True, lock=False,
                                 readahead=False, max_dbs=2 + len(self.other_dbs))
            self.db = self.env.open_db(self.db_name, create=False)
            self.dbs = {self.db_name: self.db}
            for name in self.other_dbs:
                self.dbs[name] = self.env.open_db(name, create=False)
        return self

    def close(self):
        if self.env is not None:
            self.env.close()
            self.env = self.db = None
            self.dbs = {}

    def get_from(self, db_name, key):
        """The value at `key` in database `db_name`, or None (a key too
        long for LMDB is never there: `write_store` left it out)."""
        self.open()
        k = key.encode("utf-8")
        if len(k) > self.env.max_key_size():
            return None
        with self.env.begin(db=self.dbs[db_name]) as txn:
            value = txn.get(k)
        return None if value is None else json.loads(value)

    def get_many_from(self, db_name, keys):
        """``{key: value}`` for those of `keys` database `db_name` has, in
        one transaction."""
        self.open()
        limit = self.env.max_key_size()
        wanted = sorted({k for k in (k.encode("utf-8") for k in keys) if len(k) <= limit})
        with self.env.begin(db=self.dbs[db_name]) as txn, txn.cursor() as cur:
            return {k.decode("utf-8"): json.loads(v) for k, v in cur.getmulti(wanted)}

    def items_from(self, db_name):
        """Every ``(key, value)`` of database `db_name`, in key order: one
        cursor scan."""
        self.open()
        with self.env.begin(db=self.dbs[db_name]) as txn, txn.cursor() as cur:
            for k, v in cur:
                yield k.decode("utf-8"), json.loads(v)

    def get(self, key):
        """The value at `key`, or None."""
        return self.get_from(self.db_name, key)

    def get_many(self, keys):
        """``{key: value}`` for those of `keys` the store has."""
        return self.get_many_from(self.db_name, keys)

    def meta(self):
        """What the store says of itself: its members, counts, when it was
        built."""
        self.open()
        meta_db = self.env.open_db(META_DB, create=False)
        with self.env.begin(db=meta_db) as txn:
            value = txn.get(META_KEY)
        return json.loads(value) if value else {}

    def __len__(self):
        self.open()
        with self.env.begin() as txn:
            return txn.stat(self.db)["entries"]


class CompiledStore(ArtifactGenerator):
    """An artifact compiled from its members (the record's ``artifacts``).
    `compiles` names the member method it reads; a member whose generator
    does not implement it is a ``lux config check`` problem."""

    compiles = None
    required_keys = ("artifacts",)

    def member_items(self):
        """Yield ``(member, item)`` for each item each member gives, the
        members in the record's order."""
        for member, (gen, files) in self.members.items():
            yield from ((member, item) for item in getattr(gen, self.compiles)(files))

    def one_file(self):
        files = self.config.get("files") or []
        if len(files) != 1:
            raise ArtifactError(f"{self.name}: {type(self).__name__} writes one file, not {len(files)}")
        return files[0]


# --- entity judgments -------------------------------------------------------------------------

JUDGMENT_FIELDS = ("id", "type", "replaces")


def class_problem(name):
    """Why `name` is not a Linked Art class (cromulent's model), or None."""
    from cromulent import model
    if not isinstance(name, str) or not name:
        return f"{name!r} is not a class name"
    if not isinstance(getattr(model, name, None), type):
        return f"{name} is not a Linked Art class"
    return None


def judgment_problem(judgment):
    """Why `judgment` (from a member) is not one, or None."""
    if not isinstance(judgment, dict):
        return f"{judgment!r} is not a dict"
    extra = sorted(set(judgment) - set(JUDGMENT_FIELDS) - {"origin"})
    if extra:
        return f"unknown keys {', '.join(extra)}"
    if "id" not in judgment and "type" not in judgment:
        return "neither id nor type"
    if "id" in judgment and judgment["id"] is not None and \
            not (isinstance(judgment["id"], str) and judgment["id"]):
        return f"id {judgment['id']!r} is not a URI or null"
    if "replaces" in judgment and "type" not in judgment:
        return "replaces without type"
    for k in ("type", "replaces"):
        if k in judgment:
            problem = class_problem(judgment[k])
            if problem:
                return f"{k}: {problem}"
    if "origin" in judgment and not isinstance(judgment["origin"], dict):
        return f"origin {judgment['origin']!r} is not a dict"
    return None


def resolve_chains(judgments):
    """`judgments` with every chain of replacements followed to its end:
    ``a`` replaced by ``b`` and ``b`` by ``c`` gives ``a`` replaced by
    ``c``, and a ``null`` anywhere on the way ends it in ``null``. A
    judgment with no class of its own takes the first one on its chain
    (``replaces`` with it). Returns ``(judgments, chains)``; a cycle is an
    `ArtifactError` naming it."""
    out = {}
    chains = 0
    for key, j in judgments.items():
        if j.get("id") is None:
            out[key] = j
            continue
        path = [key]
        target = j["id"]
        typed = j if "type" in j else None
        while target is not None and target in judgments and "id" in judgments[target]:
            if target in path:
                raise ArtifactError("a cycle of replacements: " + " -> ".join(path + [target]))
            path.append(target)
            nxt = judgments[target]
            if typed is None and "type" in nxt:
                typed = nxt
            target = nxt["id"]
        if typed is None and target is not None and "type" in judgments.get(target, {}):
            typed = judgments[target]
        j = dict(j, id=target)
        if len(path) > 1:
            chains += 1
            j["via"] = path[1:]
        if typed is not None and "type" not in j:
            j["type"] = typed["type"]
            if "replaces" in typed:
                j["replaces"] = typed["replaces"]
        out[key] = j
    return out, chains


class EntityJudgments(CompiledStore):
    """``{"files": ["entity_judgments.lmdb"], "artifacts": [members]}``:
    every member's judgments, keyed by canonical URI (docs/artifacts.md,
    "Entity judgments"). A later member's ``id`` or ``type`` (with its
    ``replaces``) wins over an earlier one's, with a warning when they
    differ; a URI, or a replacement, the configuration cannot make
    canonical is left out and counted, as ``fix_links`` would drop it
    anyway; a judgment replacing a URI by itself keeps only its class.
    Chains are followed (`resolve_chains`)."""

    compiles = "judgments"
    db_name = b"judgments"

    def compile(self):
        """``(judgments, counts)``."""
        canon = self.configs.canonicalize
        judgments = {}
        counts = {m: {"judgments": 0, "not canonical": 0, "replacement not canonical": 0,
                      "itself": 0} for m in self.members}
        conflicts = 0
        for member, item in self.member_items():
            try:
                uri, judgment = item
            except (TypeError, ValueError):
                raise ArtifactError(f"{self.name}: member {member} gave {item!r}, not (uri, judgment)")
            problem = judgment_problem(judgment)
            if problem:
                raise ArtifactError(f"{self.name}: member {member}: {uri}: {problem}")
            c = counts[member]
            key = canon(uri) if isinstance(uri, str) else None
            if key is None:
                c["not canonical"] += 1
                continue
            j = {k: judgment[k] for k in JUDGMENT_FIELDS if k in judgment}
            if j.get("id") is not None:
                target = canon(j["id"])
                if target is None:
                    c["replacement not canonical"] += 1
                    continue
                j["id"] = target
                if target == key:
                    del j["id"]
                    if "type" not in j:
                        c["itself"] += 1
                        continue
            origin = {"artifact": member, **(judgment.get("origin") or {})}
            have = judgments.get(key)
            if have is None:
                judgments[key] = {**j, "origin": [origin]}
            else:
                differs = [k for k in ("id", "type") if k in j and k in have and have[k] != j[k]]
                if differs:
                    conflicts += 1
                    logger.debug(f"{self.name}: {key}: {member} says "
                                 + ", ".join(f"{k} {j[k]}, not {have[k]}" for k in differs))
                if "id" in j:
                    have["id"] = j["id"]
                if "type" in j:
                    have.pop("replaces", None)
                    have.update({k: j[k] for k in ("type", "replaces") if k in j})
                have["origin"].append(origin)
            c["judgments"] += 1
        if conflicts:
            logger.warning(f"{self.name}: {conflicts:,} URIs judged differently by two members; "
                           f"the later member's judgment is kept")
        judgments, chains = resolve_chains(judgments)
        return judgments, {"members": counts, "conflicts": conflicts, "chains": chains}

    def generate(self, out_dir):
        rel = self.one_file()
        judgments, counts = self.compile()
        meta = {"store": self.name, "kind": "entity judgments",
                "built_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
                **counts}
        written = write_store(self.out_path(out_dir, rel), self.db_name, judgments, meta)
        logger.info(f"{self.name}: {written['entries']:,} judgments; "
                    + "; ".join(f"{m} " + ", ".join(f"{k} {v:,}" for k, v in c.items() if v)
                                for m, c in counts["members"].items())
                    + (f"; {counts['chains']:,} chains followed" if counts["chains"] else "")
                    + (f"; {written['too long']:,} URIs too long for LMDB left out"
                       if written["too long"] else ""))
        return {rel: written["entries"]}


class JudgmentStore(StoreReader):
    """The entity judgments store's file (`EntityJudgments`), read."""

    db_name = EntityJudgments.db_name


# --- record fixes ------------------------------------------------------------------------------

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
    from lux_pipeline.process.utils.xpath_ops import split_last_step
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


def where(origin):
    """A row's origin as text: ``google_sheets row 12``."""
    return " ".join(str(v) if k == "artifact" else f"{k} {v}" for k, v in origin.items())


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
            name in (getattr(cfgs, g, None) or {}) for g in ("internal", "external", "results"))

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


# --- rule tables --------------------------------------------------------------------------------


class RuleTables(CompiledStore):
    """``{"files": ["rule_tables.lmdb"], "artifacts": [members]}``: the
    tables the record rules read (docs/artifacts.md, "Record rules"), from
    each member's ``(table, key, value[, origin])`` rows
    (`ArtifactGenerator.table_rows`), keyed ``<table>:<key>``, each value
    ``{"value", "origin": {"artifact": member, ...}}``.

    A row is checked by the class of the rule reading its table
    (`Rule.table_row`: a URI made canonical, say) and left out, logged and
    listed in `left_out` when it fails, the store made with the rest. Rows
    of a table no configured rule reads are not compiled (a warning: a rule
    not configured yet, or a misspelt table). A key given twice keeps the
    later row (member order, then row order), a warning when the values
    differ. Only when rows were bad and none was good is nothing made."""

    compiles = "table_rows"
    db_name = b"tables"

    def compile(self):
        """``(entries, counts)``."""
        from lux_pipeline.artifacts.rules.base import table_rules
        rules = table_rules(self.configs)
        entries = {}
        counts = {m: {"rows": 0, "bad": 0, "no rule": 0} for m in self.members}
        tables = {}
        unread = {}
        self.left_out = []
        first_bad = None
        conflicts = 0
        for member, item in self.member_items():
            try:
                table, key, value, *rest = item
            except (TypeError, ValueError):
                raise ArtifactError(f"{self.name}: member {member} gave {item!r}, not "
                                    f"(table, key, value[, origin])")
            extra = rest[0] if rest and isinstance(rest[0], dict) else {}
            origin = {"artifact": member, **extra}
            c = counts[member]
            cls = rules.get(table)
            if cls is None:
                c["no rule"] += 1
                unread[table] = unread.get(table, 0) + 1
                continue
            try:
                key, value = cls.table_row(key, value, self.configs)
            except ValueError as e:
                here = f"{where(origin)} ({table})"
                first_bad = first_bad or (here, str(e))
                c["bad"] += 1
                logger.error(f"{self.name}: {here} left out: {e}")
                self.left_out.append({"origin": here, "problem": str(e)})
                continue
            k = f"{table}:{key}"
            have = entries.get(k)
            if have is not None and have["value"] != value:
                conflicts += 1
                logger.debug(f"{self.name}: {k}: {where(origin)} gives {value}, not "
                             f"{have['value']} ({where(have['origin'])})")
            if have is None:
                tables[table] = tables.get(table, 0) + 1
            entries[k] = {"value": value, "origin": origin}
            c["rows"] += 1
        bad = sum(c["bad"] for c in counts.values())
        if bad and not entries:
            raise ArtifactError(f"{self.name}: no good row; {bad:,} bad, the first "
                                f"{first_bad[0]}: {first_bad[1]}")
        if bad:
            logger.warning(f"{self.name}: {bad:,} bad rows left out, made with the other "
                           f"{len(entries):,}; correct them in the member")
        if unread:
            logger.warning(f"{self.name}: no configured rule reads "
                           + ", ".join(f"{t} ({n:,} rows)" for t, n in sorted(unread.items()))
                           + ": not compiled")
        if conflicts:
            logger.warning(f"{self.name}: {conflicts:,} keys given twice with different values; "
                           f"the later is kept")
        return entries, {"members": counts, "tables": tables, "conflicts": conflicts,
                         "left out": len(self.left_out)}

    def generate(self, out_dir):
        rel = self.one_file()
        entries, counts = self.compile()
        meta = {"store": self.name, "kind": "rule tables",
                "built_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
                **counts}
        written = write_store(self.out_path(out_dir, rel), self.db_name, entries, meta)
        logger.info(f"{self.name}: "
                    + (", ".join(f"{t} {n:,}" for t, n in sorted(counts["tables"].items()))
                       or "no rows")
                    + (f"; {written['too long']:,} keys too long for LMDB left out"
                       if written["too long"] else ""))
        return {rel: written["entries"]}


class TableStore(StoreReader):
    """The rule tables store's file (`RuleTables`), read."""

    db_name = RuleTables.db_name

    def lookup(self, wanted):
        """``{(table, key): value}`` for those of `wanted`, ``[(table,
        key)]``, the store has: one transaction."""
        keys = {f"{t}:{k}": (t, k) for t, k in wanted}
        return {keys[k]: v["value"] for k, v in self.get_many(list(keys)).items()}


# --- pairs --------------------------------------------------------------------------------------

# a member's `pairs` say ``equivs`` (same as) or ``diffs`` (different from)
PAIR_KINDS = ("equivs", "diffs")
# the relation each is, as a curator says it (a PairFile record's ``relation``)
RELATIONS = {"sameAs": "equivs", "differentFrom": "diffs"}
KIND_NAMES = {v: k for k, v in RELATIONS.items()}
# bad pairs logged one by one; the rest are counted
LOGGED_BAD = 20


def pair_key(which, a, b):
    """The ``origins`` key of a pair: ``<which>\\t<a>\\t<b>``, the two URIs in
    order, so either way round finds it."""
    a, b = sorted((a, b))
    return f"{which}\t{a}\t{b}"


def uri_problem(uri, internal):
    """Why `uri` cannot be one side of a pair before it is made canonical,
    or None."""
    if not isinstance(uri, str) or not uri.strip():
        return f"{uri!r} is not a URI"
    if not uri.startswith("http"):
        return f"{uri!r} is not an http(s) URI"
    if internal and uri.startswith(internal):
        return f"{uri} is a LUX URI: pairs join or separate the sources' records"
    return None


class Pairs(CompiledStore):
    """``{"files": ["pairs.lmdb"], "artifacts": [members]}``: every
    member's same-as and different-from pairs (docs/artifacts.md, "Pairs"),
    as the merged source's reconciler, identify and every mapper's
    `trash_different_from` read them. Databases:

    * ``equivs``, ``diffs``: canonical URI -> the canonical URIs it is the
      same as, or different from, in the order first given (both ways);
    * ``origins``: `pair_key` -> ``[{"artifact": member, ...}]``, where the
      pair came from (a sheet's row, a file's line), each member once per
      place.

    Checked here. A bad pair (not two URIs, a LUX URI, a URI the
    configuration cannot make canonical) is left out, logged (the first
    `LOGGED_BAD` one by one) and listed in the generator's `left_out`; the
    store is made with the rest. A pair whose two URIs are the same record
    once canonical says nothing and is counted. A pair both same-as and
    different-from is a warning: both are kept, and different-from wins
    (`trash_different_from` removes the equivalent, identify refuses the
    assertion). Only when there were pairs and none was good is nothing
    made; a member giving something that is not ``(which, a, b[, origin])``
    is an `ArtifactError`."""

    compiles = "pairs"
    db_name = b"equivs"
    other_dbs = (b"diffs", b"origins")

    def check(self, member, item):
        """``(which, a, b, origin)`` from a member's item, its URIs not yet
        canonical; an item of the wrong shape is an `ArtifactError`."""
        if not isinstance(item, (tuple, list)) or len(item) not in (3, 4):
            raise ArtifactError(f"{self.name}: member {member} gave {item!r}, not "
                                f"(which, a, b[, origin])")
        which, a, b = item[:3]
        origin = item[3] if len(item) == 4 else None
        if which not in PAIR_KINDS:
            raise ArtifactError(f"{self.name}: member {member} gave {which!r}, not "
                                f"{' or '.join(PAIR_KINDS)}")
        if origin is not None and not isinstance(origin, dict):
            raise ArtifactError(f"{self.name}: member {member} gave the origin {origin!r}, "
                                f"not a dict")
        a = a.strip() if isinstance(a, str) else a
        b = b.strip() if isinstance(b, str) else b
        return which, a, b, {"artifact": member, **(origin or {})}

    def compile(self):
        """``(partners, origins, counts)``: ``{which: {uri: [uri, ...]}}``,
        ``{pair_key: [origin, ...]}``."""
        canon = self.configs.canonicalize
        internal = getattr(self.configs, "internal_uri", None) or None
        partners = {w: {} for w in PAIR_KINDS}
        origins = {}
        counts = {m: {"equivs": 0, "diffs": 0, "bad": 0, "itself": 0} for m in self.members}
        self.left_out = []
        first_bad = None
        given = 0
        for member, item in self.member_items():
            which, a, b, origin = self.check(member, item)
            c = counts[member]
            given += 1
            problem = uri_problem(a, internal) or uri_problem(b, internal)
            if problem is None:
                ca, cb = canon(a), canon(b)
                if ca is None or cb is None:
                    problem = f"{a if ca is None else b} cannot be made canonical"
            if problem:
                here = where(origin)
                first_bad = first_bad or (here, problem)
                c["bad"] += 1
                if c["bad"] <= LOGGED_BAD:
                    logger.error(f"{self.name}: {here} left out: {problem}")
                self.left_out.append({"origin": here, "problem": problem})
                continue
            if ca == cb:
                c["itself"] += 1
                continue
            key = pair_key(which, ca, cb)
            have = origins.get(key)
            if have is None:
                # a new pair: neither URI has the other as a partner yet
                origins[key] = [origin]
                for x, y in ((ca, cb), (cb, ca)):
                    partners[which].setdefault(x, []).append(y)
            elif origin not in have:
                have.append(origin)
            c[which] += 1
        stored = len(origins)
        bad = sum(c["bad"] for c in counts.values())
        if bad and not stored:
            raise ArtifactError(f"{self.name}: no good pair; {bad:,} bad, the first "
                                f"{first_bad[0]}: {first_bad[1]}")
        if bad:
            logger.warning(f"{self.name}: {bad:,} bad pairs left out, made with the other "
                           f"{stored:,}; correct them in the member"
                           + (f" (the first {LOGGED_BAD} of each member logged)"
                              if bad > LOGGED_BAD else ""))
        both = [k for k in origins if k.startswith("equivs\t")
                and pair_key("diffs", *k.split("\t")[1:]) in origins]
        for k in both[:LOGGED_BAD]:
            _, a, b = k.split("\t")
            logger.warning(f"{self.name}: {a} and {b} are both the same and different "
                           f"({', '.join(where(o) for o in origins[k])}; "
                           f"{', '.join(where(o) for o in origins[pair_key('diffs', a, b)])}): "
                           f"different-from wins")
        if len(both) > LOGGED_BAD:
            logger.warning(f"{self.name}: {len(both):,} pairs both the same and different in all")
        return partners, origins, {"members": counts, "pairs": stored,
                                   "equivs": sum(1 for k in origins if k.startswith("equivs\t")),
                                   "diffs": sum(1 for k in origins if k.startswith("diffs\t")),
                                   "both": len(both), "given": given,
                                   "left out": len(self.left_out)}

    def generate(self, out_dir):
        rel = self.one_file()
        partners, origins, counts = self.compile()
        meta = {"store": self.name, "kind": "pairs",
                "built_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
                **counts}
        written = write_store(self.out_path(out_dir, rel), self.db_name, partners["equivs"], meta,
                              more={b"diffs": partners["diffs"], b"origins": origins})
        too_long = sum(d["too long"] for d in written["databases"].values())
        logger.info(f"{self.name}: {counts['equivs']:,} same-as and {counts['diffs']:,} "
                    f"different-from pairs; "
                    + "; ".join(f"{m} " + ", ".join(f"{k} {v:,}" for k, v in c.items() if v)
                                for m, c in counts["members"].items())
                    + (f"; {too_long:,} keys too long for LMDB left out" if too_long else ""))
        return {rel: counts["pairs"]}


class PairsStore(StoreReader):
    """The pairs store's file (`Pairs`), read: a URI's partners in
    ``equivs`` or ``diffs``, and a pair's origins."""

    db_name = Pairs.db_name
    other_dbs = Pairs.other_dbs

    def partners(self, which, uris):
        """``{uri: [partner, ...]}`` in `which` (``equivs`` / ``diffs``)
        for those of `uris` that have any, in one transaction."""
        return self.get_many_from(which.encode("ascii"), uris)

    def origins(self, which, a, b):
        """Where the pair came from: ``[{"artifact", ...}]``, ``[]`` for a
        pair the store does not have."""
        return self.get_from(b"origins", pair_key(which, a, b)) or []

    def items(self, which):
        """Every ``(uri, [partner, ...])`` in `which`, in URI order."""
        return self.items_from(which.encode("ascii"))


# --- reading a store in a worker ---------------------------------------------------------------


# a store's path is resolved again after this many seconds:
# `Config.artifact_path` reads the manifest to say whether the store is
# stale, and a reader asked once per record (reconcile asks the pairs store
# for every record) need not
PATH_SECONDS = 60


def store_path(configs, name, rel):
    """`Config.artifact_path` of store `name`'s file `rel`, remembered on
    `configs` (``_store_paths``: {(pid, name, rel): (path, when)}) for
    `PATH_SECONDS` once there is one."""
    import time
    paths = getattr(configs, "_store_paths", None)
    if paths is None:
        paths = {}
        try:
            configs._store_paths = paths
        except AttributeError:
            pass
    key = (os.getpid(), name, rel)
    hit = paths.get(key)
    now = time.monotonic()
    if hit is not None and now - hit[1] < PATH_SECONDS:
        return hit[0]
    path = configs.artifact_path(name, rel)
    if path:
        paths[key] = (path, now)
    return path


def opened_store(configs, name, rel, reader, opened, missing):
    """The store `configs` has made as artifact `name` (its file `rel`),
    a `reader` opened on first use in this process and again when the file
    changes, kept in `opened` (``{(pid, path): (mtime, reader)}``); or
    None: no `name` record (`missing`, logged once per process as a
    catch-up warning), not made (`Config.artifact_path` warns), or a
    configuration with no artifacts (a test's stub)."""
    if not callable(getattr(configs, "artifact_path", None)):
        return None
    if name not in (getattr(configs, "artifacts", None) or {}):
        from .cache import warn_once
        warn_once(missing)
        return None
    path = store_path(configs, name, rel)
    if not path or not path.endswith(".lmdb") or not os.path.isfile(path):
        return None
    key = (os.getpid(), path)
    mtime = os.path.getmtime(path)
    hit = opened.get(key)
    if hit is not None and hit[0] == mtime:
        return hit[1]
    if hit is not None:
        hit[1].close()
    store = reader(path)
    opened[key] = (mtime, store)
    return store
