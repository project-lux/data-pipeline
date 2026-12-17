"""The compiled stores (docs/artifacts.md, "Applied changes"): what they
share.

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

Each kind of store is a module of this package, holding how it is
compiled, how it is read and how it is applied as a record is mapped:

* `entity_judgments`: ``{canonical URI: judgment}`` (`EntityJudgments`,
  `JudgmentStore`, applied by `Mapper.apply_judgments`);
* `record_fixes`: edits to one record each (`RecordFixes`, `FixesStore`,
  applied by `Mapper.apply_record_fixes`);
* `rule_tables`: the tables the record rules read (`RuleTables`,
  `TableStore`, `RuleSet`; the rules are `lux_pipeline.artifacts.rules`);
* `pairs`: same-as and different-from pairs of canonical URIs (`Pairs`,
  `PairsStore`, read by reconcile and identify).

This module has what they share: `write_store`, `StoreReader`,
`CompiledStore`, `opened_store` (one reader per process), `class_problem`
and `where`.
"""

import hashlib
import json
import logging
import os

import lmdb

from ..base import ArtifactError, ArtifactGenerator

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


def content_digest(path):
    """The SHA-256 of a store's entries: every database but ``meta`` (which
    has the time it was compiled), each database's name and its keys and
    values in key order. Two compilations of the same entries have the
    same digest; the file's md5 differs every time."""
    h = hashlib.sha256()
    env = lmdb.open(path, subdir=False, readonly=True, lock=False, max_dbs=64)
    try:
        with env.begin() as txn:
            names = sorted(k for k, _ in txn.cursor() if k != META_DB)
        for name in names:
            db = env.open_db(name, create=False)
            h.update(b"db\0%d\0%s" % (len(name), name))
            with env.begin(db=db) as txn:
                for k, v in txn.cursor():
                    h.update(b"%d\0%d\0" % (len(k), len(v)))
                    h.update(k)
                    h.update(v)
    finally:
        env.close()
    return h.hexdigest()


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


def class_problem(name):
    """Why `name` is not a Linked Art class (cromulent's model), or None."""
    from cromulent import model
    if not isinstance(name, str) or not name:
        return f"{name!r} is not a class name"
    if not isinstance(getattr(model, name, None), type):
        return f"{name} is not a Linked Art class"
    return None


def where(origin):
    """A row's origin as text: ``google_sheets row 12``."""
    return " ".join(str(v) if k == "artifact" else f"{k} {v}" for k, v in origin.items())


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
        from ..cache import warn_once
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
