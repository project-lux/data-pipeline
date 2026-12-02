"""The compiled stores (docs/artifacts.md, "Applied changes").

A store is an artifact made from other artifacts, its members, which its
record lists in order in ``artifacts``. Each member's generator says how its
files become the store's entries (`ArtifactGenerator.judgments`,
`fix_rows`, `table_rows`, `pairs`); the store's generator, a
`CompiledStore`, only compiles and checks them, and writes one LMDB file in
``artifacts_dir``. Every entry keeps its ``origin``: the member and, where
the member says, the place in it (a sheet's row).

`ArtifactCache.generator` refuses to build a store whose member is not
configured, never made or an error, and a member made again since the store
was makes the store stale (a warning); ``lux artifact`` makes a member's
stores again after it.

`EntityJudgments` is the first store: ``{canonical URI: judgment}``, the
judgment ``{"id": replacement or None, "type": class, "replaces": class,
"origin": [{"artifact": member, ...}]}``. `JudgmentStore` reads it.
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


def write_store(path, db_name, entries, meta):
    """Write ``{key: JSON value}`` `entries` and `meta` to a new LMDB file
    at `path` (one file, no lock file): the entries in database `db_name`
    in key order, `meta` under ``b"store"`` in ``b"meta"``. A key LMDB
    cannot hold (over its 511 bytes) is left out and counted. Returns
    ``{"entries", "too long"}``."""
    rows = sorted((k.encode("utf-8"), _dumps(v)) for k, v in entries.items())
    size = sum(len(k) + len(v) for k, v in rows) + len(_dumps(meta))
    map_size = max(1 << 20, 4 * size)
    for _ in range(8):
        if os.path.exists(path):
            os.remove(path)
        env = lmdb.open(path, subdir=False, lock=False, map_size=map_size, max_dbs=2,
                        metasync=False, sync=False)
        try:
            limit = env.max_key_size()
            kept = [(k, v) for k, v in rows if len(k) <= limit]
            db = env.open_db(db_name)
            meta_db = env.open_db(META_DB)
            with env.begin(write=True) as txn:
                with txn.cursor(db) as cur:
                    cur.putmulti(kept, append=True)
                txn.put(META_KEY, _dumps({**meta, "entries": len(kept),
                                          "too long": len(rows) - len(kept)}), db=meta_db)
            env.sync(True)
            return {"entries": len(kept), "too long": len(rows) - len(kept)}
        except lmdb.MapFullError:
            map_size *= 2
        finally:
            env.close()
    raise ArtifactError(f"{path}: {len(rows):,} entries did not fit in {map_size:,} bytes")


class StoreReader:
    """A compiled store's file, read only. Opened on first use (so a worker
    process opens its own); ``get`` one key, ``get_many`` several in one
    transaction."""

    db_name = None

    def __init__(self, path):
        self.path = path
        self.env = None
        self.db = None

    def open(self):
        if self.env is None:
            if not os.path.isfile(self.path):
                raise ArtifactError(f"{self.path} does not exist")
            self.env = lmdb.open(self.path, subdir=False, readonly=True, lock=False,
                                 readahead=False, max_dbs=2)
            self.db = self.env.open_db(self.db_name, create=False)
        return self

    def close(self):
        if self.env is not None:
            self.env.close()
            self.env = self.db = None

    def get(self, key):
        """The value at `key`, or None."""
        self.open()
        with self.env.begin(db=self.db) as txn:
            value = txn.get(key.encode("utf-8"))
        return None if value is None else json.loads(value)

    def get_many(self, keys):
        """``{key: value}`` for those of `keys` the store has."""
        self.open()
        wanted = sorted({k.encode("utf-8") for k in keys})
        with self.env.begin(db=self.db) as txn, txn.cursor() as cur:
            return {k.decode("utf-8"): json.loads(v) for k, v in cur.getmulti(wanted)}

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
