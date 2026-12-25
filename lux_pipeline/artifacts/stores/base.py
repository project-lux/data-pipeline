"""The compiled stores (docs/artifacts.md, "Applied changes"): what they
share.

A store is an artifact made from other artifacts, its members, which its
record lists in order in ``artifacts``. Each member's generator says how its
files become the store's entries (`ArtifactGenerator.judgments`,
`fix_rows`, `table_rows`, `pairs`); the store's generator, a
`CompiledStore`, only compiles and checks them, and writes one LMDB file
(under ``indexes_dir``: `ArtifactCache.home`). Every entry keeps its ``origin``: the member and, where
the member says, the place in it (a sheet's row).

`Artifact.build_generator` refuses to build a store whose member is not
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
`CompiledStore`, `OpenStores` (one reader per process), `class_problem`
and `where`. Code that reads a store asks its reader class for it,
``PairsStore.opened(configs)``.
"""

import datetime
import hashlib
import json
import logging
import os
import time

from lux_pipeline.log import warn_once
from lux_pipeline.storage.lmdb.base import LmdbFile, LmdbWriter

from ..base import ArtifactError, ArtifactGenerator

logger = logging.getLogger("lux_pipeline")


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
    counts = {}
    with LmdbWriter(path, max(1 << 20, 4 * size), databases=tuple(dbs)) as w:
        for name, r in rows.items():
            kept = [(k, v) for k, v in r if len(k) <= LmdbFile.max_key]
            counts[name] = {"entries": w.append(kept, name), "too long": len(r) - len(kept)}
        w.put_meta({**meta, **counts[db_name]})
    out = dict(counts[db_name])
    if more:
        out["databases"] = {n.decode("ascii"): c for n, c in counts.items()}
    return out


def content_digest(path):
    """The SHA-256 of a store's entries: every database but ``meta`` (which
    has the time it was compiled), each database's name and its keys and
    values in key order. Two compilations of the same entries have the
    same digest; the file's md5 differs every time."""
    h = hashlib.sha256()
    with LmdbFile(path) as f:
        names = [n for n in f.names() if n != LmdbFile.meta_db]
    f = LmdbFile(path)
    f.databases = names
    with f:
        for name in names:
            h.update(b"db\0%d\0%s" % (len(name), name))
            with f.env.begin(db=f.dbs[name]) as txn:
                for k, v in txn.cursor():
                    h.update(b"%d\0%d\0" % (len(k), len(v)))
                    h.update(k)
                    h.update(v)
    return h.hexdigest()


class StoreReader(LmdbFile):
    """A compiled store's file, read only: ``get`` one key, ``get_many``
    several in one transaction. ``meta`` is what the store says of itself:
    its members, counts, when it was built."""

    # the artifact the store is, its file, and what having no record of it
    # means, for the log
    artifact = None
    file = None
    without = None
    db_name = None
    # the store's other databases (`write_store`'s `more`), read with
    # `get_from` and the like
    other_dbs = ()
    missing_error = ArtifactError
    load = staticmethod(json.loads)

    @classmethod
    def configured(cls, configs):
        """Whether the configuration has the store's artifact record."""
        return cls.artifact in (getattr(configs, "artifacts", None) or {})

    @classmethod
    def opened(cls, configs):
        """The store `configs` has made, opened on first use in this
        process (`OpenStores`), or None: no record of it (a warning once
        per process), not made, or a configuration with no artifacts (a
        test's stub)."""
        stores = getattr(configs, "open_stores", None)
        if stores is None:
            return None
        return stores.get(cls.artifact, cls.file, cls,
                          f"no {cls.artifact} artifact in the configuration: {cls.without}")

    @property
    def databases(self):
        return (self.db_name, *self.other_dbs)

    def get(self, key):
        """The value at `key`, or None."""
        return self.get_from(self.db_name, key)

    def get_many(self, keys):
        """``{key: value}`` for those of `keys` the store has."""
        return self.get_many_from(self.db_name, keys)

    def __len__(self):
        return self.count(self.db_name)


class CompiledStore(ArtifactGenerator):
    """An artifact compiled from its members (the record's ``artifacts``).
    `compiles` names the member method it reads; a member whose generator
    does not implement it is a ``lux config check`` problem."""

    compiles = None
    # what the store's ``meta`` says it holds
    kind = None
    required_keys = ("artifacts",)

    def member_items(self):
        """Yield ``(member, item)`` for each item each member gives, the
        members in the record's order."""
        for member, (gen, files) in self.members.items():
            yield from ((member, item) for item in getattr(gen, self.compiles)(files))

    def meta(self, counts):
        """What the store says of itself, with `counts` of what it was
        compiled from."""
        return {"store": self.name, "kind": self.kind,
                "built_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
                **counts}

    @staticmethod
    def member_counts(counts):
        """The members' counts as text, those that are 0 left out."""
        return "; ".join(f"{m} " + ", ".join(f"{k} {v:,}" for k, v in c.items() if v)
                         for m, c in counts["members"].items())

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


class OpenStores:
    """The compiled stores a configuration's code reads
    (`Config.open_stores`): where each is, and its reader, opened on first
    use in this process and again when the file changes.

    The readers are the process's, not one configuration's: LMDB refuses to
    open a file twice in one process, and a process may have two
    configurations (the web UI's, built again after an edit, while a
    request still reads with the last)."""

    # a store's path is resolved again after this many seconds:
    # `Config.artifact_path` reads the manifest to say whether the store is
    # stale, and a reader asked once per record (reconcile asks the pairs
    # store for every record) need not
    path_seconds = 60

    # {(pid, path): (mtime, reader)}; the pid, as a forked worker must not
    # read with what its parent opened
    readers = {}

    def __init__(self, configs):
        self.configs = configs
        # {(name, rel): (path, when)}
        self.paths = {}

    def path(self, name, rel):
        """`Config.artifact_path` of store `name`'s file `rel`, remembered
        for `path_seconds` once there is one."""
        hit = self.paths.get((name, rel))
        now = time.monotonic()
        if hit is not None and now - hit[1] < self.path_seconds:
            return hit[0]
        path = self.configs.artifact_path(name, rel)
        if path:
            self.paths[(name, rel)] = (path, now)
        return path

    def get(self, name, rel, reader, missing):
        """The `reader` (a `StoreReader` class) of artifact `name`'s file
        `rel`, or None: no `name` record (`missing`, logged once per
        process as a catch-up warning), or not made (`Config.artifact_path`
        warns)."""
        if name not in self.configs.artifacts:
            warn_once(missing)
            return None
        path = self.path(name, rel)
        if not path or not path.endswith(".lmdb") or not os.path.isfile(path):
            return None
        key = (os.getpid(), path)
        mtime = os.path.getmtime(path)
        hit = self.readers.get(key)
        if hit is not None and hit[0] == mtime:
            return hit[1]
        if hit is not None:
            hit[1].close()
        store = reader(path)
        self.readers[key] = (mtime, store)
        return store
