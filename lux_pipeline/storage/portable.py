"""A store's contents as gzipped JSON Lines, in a form any store of the same
kind can load: what `storage/backup` writes for a store with no native copy
of its own, and for every store with ``--portable``.

* ``jsonl``: one ``{"k": key, "v": value}`` per key, the value as the store
  hands it back (a string, a list for a set-valued map, the record with its
  metadata for a cache). A cache's ``insert_time`` becomes the time of the
  restore.
* ``idmap-jsonl``: the identity map, which is more than its keys -- two
  files, the members (``{"k": uri, "v": yuid}``) and the YUID registry
  (``{"yuid", "token", "minted"[, "missing_since"]}``), so the update tokens
  and minted YUIDs without members survive. A map supports it by having
  ``iter_members()``, ``iter_yuid_registry()`` and ``load_portable()``.

One class a kind of store: `PortableMap`, `PortableCache`, `PortableIndex`
and `PortableIdMap`; `PortableCopy.of` picks. Everything streams: nothing
collects a store in memory. A restore is not one transaction: a failure part
way leaves the store part-loaded (restore again), except an idmap's, which
its ``load_portable`` may do in one (Postgres).
"""

import datetime
import gzip
import inspect
import json
import os
import random
import uuid

from lux_pipeline.process.utils.batches import in_batches
from lux_pipeline.process.utils.io import BACKUP_GZIP_LEVEL, count_gzip_lines
from lux_pipeline.progress import null_progress

# The formats a manifest entry names (storage/backup)
JSONL = "jsonl"
IDMAP_JSONL = "idmap-jsonl"

# Keys per chunk: one progress call, and for a restore one write batch.
CHUNK = 10_000


def _jsonable(obj):
    if isinstance(obj, (set, frozenset)):
        return sorted(obj)
    if isinstance(obj, (datetime.datetime, datetime.date)):
        return obj.isoformat()
    if isinstance(obj, uuid.UUID):
        return str(obj)
    if isinstance(obj, bytes):
        return obj.decode("utf-8")
    raise TypeError(f"Cannot write {type(obj).__name__} in a backup")


def dumps(obj):
    return json.dumps(obj, default=_jsonable, ensure_ascii=False, separators=(",", ":"))


def write_jsonl(path, rows, progress=null_progress):
    """`rows` (dicts) as lines of the gzipped file `path`; how many."""
    n = 0
    with gzip.open(path, "wt", compresslevel=BACKUP_GZIP_LEVEL, encoding="utf-8") as fh:
        for chunk in in_batches(rows, CHUNK):
            for row in chunk:
                fh.write(dumps(row))
                fh.write("\n")
            n += len(chunk)
            progress(advance=len(chunk))
    return n


def read_jsonl(path):
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        for line in fh:
            yield json.loads(line)


class PortableCopy:
    """One store written to, and loaded from, a ``jsonl`` file. A subclass
    says how a chunk of rows goes into its kind of store (`put`)."""

    @staticmethod
    def of(store, kind, fmt=None):
        """The copy for `store`, a cache, map or index: to read `fmt`, a
        manifest entry's format, or, with none, to write what it supports."""
        if fmt == IDMAP_JSONL or (fmt is None and kind == "map" and PortableIdMap.supports(store)):
            return PortableIdMap(store)
        return BY_KIND[kind](store)

    def __init__(self, store):
        self.store = store

    # --- writing ---

    def items(self):
        """``(key, value)`` for every key in the store, streamed: the
        store's own ``iter_items()`` when it has one, LMDB's ``items()``,
        else each key of ``iter_keys()`` looked up."""
        store = self.store
        fn = getattr(store, "iter_items", None)
        if fn is not None:
            yield from fn()
            return
        if hasattr(store, "env") and hasattr(store, "items"):
            yield from store.items()
            return
        for k in store.iter_keys():
            yield k, store.get(k)

    def backup(self, dest_dir, stem, progress=null_progress):
        """Write the store under `dest_dir`; the manifest entry's fields."""
        fn = f"{stem}.jsonl.gz"
        n = write_jsonl(os.path.join(dest_dir, fn), ({"k": k, "v": v} for k, v in self.items()),
                        progress)
        return {"format": JSONL, "files": [fn], "rows": n, "extra": {}}

    # --- reading back ---

    def restore(self, src_dir, entry, progress=null_progress):
        """Empty the store and load `entry` into it, a chunk at a time; the
        rows loaded."""
        self.store.clear()
        self.begin()
        n = 0
        for chunk in in_batches(read_jsonl(os.path.join(src_dir, entry["files"][0])), CHUNK):
            self.put(chunk)
            n += len(chunk)
            progress(advance=len(chunk))
        self.end()
        return n

    def begin(self):
        """Before the first chunk."""

    def put(self, chunk):
        """Write a chunk of rows, ``{"k", "v"}`` each."""
        raise NotImplementedError()

    def end(self):
        """After the last."""

    # --- checking ---

    @staticmethod
    def check_files(src_dir, entry):
        """The problems with `entry`'s files: rows not as many as it says."""
        f = entry["files"][0]
        n = count_gzip_lines(os.path.join(src_dir, f))
        return [] if n == entry["rows"] else [f"{f}: {n:,} rows, manifest says {entry['rows']:,}"]

    def check_sample(self, src_dir, entry, sample, rng=None):
        """Compare up to `sample` of the rows of `entry`'s first file with
        what the store has now; the problems."""
        rng = rng or random.Random()
        n = entry["rows"]
        if n == 0 or sample <= 0:
            return []
        picks = set(rng.sample(range(n), min(sample, n)))
        problems = []
        for i, r in enumerate(read_jsonl(os.path.join(src_dir, entry["files"][0]))):
            if i in picks and not self.same(self.store.get(r["k"]), r["v"]):
                problems.append(f"{r['k']}: the store no longer matches the backup")
        return problems

    def same(self, got, value):
        """Whether `got`, from the store, is the backup's `value`."""
        return json.loads(dumps(got)) == value


class PortableMap(PortableCopy):
    """A map: a value a key, or a set of them."""

    def put(self, chunk):
        for r in chunk:
            if isinstance(r["v"], list):
                # a set-valued map: one member at a time, as the map is built
                for member in r["v"]:
                    self.store.set(r["k"], member)
            else:
                self.store.set(r["k"], r["v"])
        checkpoint = getattr(self.store, "checkpoint", None)
        if checkpoint is not None:
            checkpoint()


class PortableCache(PortableCopy):
    """A record cache: a value is the record's data and its metadata."""

    # Of the reader's fields, what the format carries: not `source`, which
    # is not stored
    FIELDS = ("identifier", "yuid", "format", "valid", "change",
              "insert_time", "record_time", "refresh_time")
    # and what a restore gives the cache's set()
    SET_FIELDS = tuple(f for f in FIELDS if f != "insert_time")

    def items(self):
        for k, rec in super().items():
            if rec is not None:
                yield str(k), {"data": rec["data"],
                               **{f: rec[f] for f in self.FIELDS if rec.get(f) not in (None, "")}}

    def begin(self):
        try:
            self.accepted = set(inspect.signature(self.store.set).parameters)
        except (TypeError, ValueError):
            self.accepted = set()
        self.deferring = hasattr(self.store, "defer_commits")
        if self.deferring:
            self.store.defer_commits(every=CHUNK)

    def put(self, chunk):
        for r in chunk:
            v = r["v"]
            kw = {f: v[f] for f in self.SET_FIELDS if f in v and f in self.accepted}
            if "identifier" not in kw and "yuid" not in kw:
                kw[getattr(self.store, "key", "identifier")] = r["k"]
            self.store.set(v["data"], **kw)
        checkpoint = getattr(self.store, "checkpoint", None)
        if checkpoint is not None:
            checkpoint()

    def end(self):
        if self.deferring:
            self.store.flush()
            self.store.resume_commits()

    def same(self, got, value):
        return got is not None and super().same(got["data"], value["data"])


class PortableIndex(PortableCopy):
    """An index: a value is one value, a list included, never a set."""

    def put(self, chunk):
        if hasattr(self.store, "update"):
            self.store.update({r["k"]: r["v"] for r in chunk})
        else:
            for r in chunk:
                self.store[r["k"]] = r["v"]

    def end(self):
        sync = getattr(self.store, "sync", None)
        if sync is not None:
            sync()


class PortableIdMap(PortableCopy):
    """The identity map: its members, and its registry of YUIDs."""

    @staticmethod
    def supports(store):
        return all(hasattr(store, m) for m in ("iter_members", "iter_yuid_registry",
                                               "load_portable"))

    def registry(self):
        """The registry's rows as written. ``missing_since`` is the Postgres
        registry's; absent from the other backends' rows and from a current
        YUID's."""
        for yuid, token, minted, *rest in self.store.iter_yuid_registry():
            row = {"yuid": yuid, "token": token, "minted": minted}
            if rest and rest[0] is not None:
                row["missing_since"] = rest[0]
            yield row

    def backup(self, dest_dir, stem, progress=null_progress):
        members, yuids = f"{stem}.members.jsonl.gz", f"{stem}.yuids.jsonl.gz"
        n = write_jsonl(os.path.join(dest_dir, members),
                        ({"k": k, "v": v} for k, v in self.store.iter_members()), progress)
        m = write_jsonl(os.path.join(dest_dir, yuids), self.registry(), progress)
        return {"format": IDMAP_JSONL, "files": [members, yuids], "rows": n,
                "extra": {"members": n, "yuids": m}}

    def restore(self, src_dir, entry, progress=null_progress):
        members, yuids = (read_jsonl(os.path.join(src_dir, f)) for f in entry["files"])
        return self.store.load_portable(
            ((r["k"], r["v"]) for r in members),
            ((r["yuid"], r.get("token"), r.get("minted"), r.get("missing_since")) for r in yuids),
            progress=progress)

    @staticmethod
    def check_files(src_dir, entry):
        problems = []
        for f, want in zip(entry["files"], (entry["extra"]["members"], entry["extra"]["yuids"])):
            n = count_gzip_lines(os.path.join(src_dir, f))
            if n != want:
                problems.append(f"{f}: {n:,} rows, manifest says {want:,}")
        return problems


BY_KIND = {"cache": PortableCache, "map": PortableMap, "index": PortableIndex}
