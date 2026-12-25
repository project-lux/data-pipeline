"""One backup: a directory with the files of the stores in it and a manifest.

`Backup` is what `lux backup`, `lux restore` and the idmap's upload
(`process/base/uploader.IdmapBackupUploader`) share::

    backup = Backup.new(directory, label)
    backup.check_space(stores)
    backup.add(store, "map", "idmap")         # each store: a manifest entry
    backup.finish()                           # manifest.json, last

    backup = Backup.open(directory)
    for entry in backup.entries:
        backup.restore(store, entry)

A store is a cache, a map or an index, on whichever backend. How one is
written to files and read back is the store's, in ``storage/``: its class
has an exact copy of its own by defining ``backup(dest_dir, stem,
progress)`` and ``restore(src_dir, entry, progress)`` (every Postgres store
from `storage/postgres/base.PostgresStorage`, ``pg-copy``; LMDB, ``lmdb-copy``).
Any other, and every cache and map when ``portable=True``, is written as
gzipped JSON Lines by `storage/portable.PortableCopy` (``jsonl``,
``idmap-jsonl``); an index is always copied as the file it is. The
class of a format also checks its files (``check_files``, for `verify`).

A store that cannot be backed up says why through ``backup_refused()`` (the
subsidiary idmap, a partial view of its master); `BackupRefused` carries
the reason. Native entries restore only into the class that wrote them,
which the manifest records.

A backup is a snapshot only per Postgres store (each one is a single
transaction; the idmap's two tables are copied in one); a filesystem
store is not a snapshot, so take a backup when no phase
is running. Everything streams: nothing collects a store in memory.

No ``print`` and no ``rich`` here: ``progress`` (lux_pipeline.progress) is
called once per chunk and the commands report.
"""

import datetime
import json
import os
import shutil
import socket
import time

from lux_pipeline.process.utils.checkout import code_version
from lux_pipeline.process.utils.io import write_json
from lux_pipeline.progress import null_progress
from lux_pipeline.storage.lmdb.base import LMDB_COPY, Lmdb
from lux_pipeline.storage.portable import (BY_KIND, IDMAP_JSONL, JSONL, PortableCopy,
                                           PortableIdMap)
from lux_pipeline.storage.postgres.base import PG_COPY, PostgresStorage

MANIFEST = "manifest.json"
MANIFEST_VERSION = 1

NATIVE_FORMATS = (PG_COPY, LMDB_COPY)
# what reads each format's files
FORMATS = {PG_COPY: PostgresStorage, LMDB_COPY: Lmdb, JSONL: PortableCopy,
           IDMAP_JSONL: PortableIdMap}

KINDS = (*BY_KIND, "index")


class BackupRefused(RuntimeError):
    """This store cannot be backed up or restored; the message says why."""


class Backup:
    """The backup in `directory`, described by `manifest` (a dict, written
    as ``manifest.json``): see the module. `new` starts one, `open` reads a
    finished one."""

    def __init__(self, directory, manifest):
        self.directory = directory
        self.manifest = manifest

    @classmethod
    def new(cls, directory, label=None):
        """A backup to be made in `directory`, which must not hold a
        finished one; `label` (default the directory's name) goes in its
        manifest. Makes nothing yet."""
        if cls.is_finished(directory):
            raise ValueError(f"{directory} already holds a backup; give another --label")
        return cls(directory, {
            "version": MANIFEST_VERSION,
            "created": datetime.datetime.now().isoformat(timespec="seconds"),
            "host": socket.gethostname(), "git": code_version()["commit"],
            "label": label or os.path.basename(os.path.abspath(directory)), "entries": []})

    @classmethod
    def open(cls, directory):
        """The backup in `directory`; ``ValueError`` when it has no manifest
        (it did not finish) or one of a version this code does not know."""
        path = os.path.join(directory, MANIFEST)
        if not os.path.exists(path):
            raise ValueError(f"No {MANIFEST} in {directory}: not a backup, or one that did "
                             f"not finish")
        with open(path) as fh:
            manifest = json.load(fh)
        if manifest.get("version") != MANIFEST_VERSION:
            raise ValueError(f"{path} is manifest version {manifest.get('version')}, "
                             f"not {MANIFEST_VERSION}")
        return cls(directory, manifest)

    @staticmethod
    def is_finished(directory):
        """Whether `directory` holds a backup that finished."""
        return os.path.isfile(os.path.join(directory, MANIFEST))

    @property
    def entries(self):
        return self.manifest["entries"]

    def path(self, name):
        return os.path.join(self.directory, name)

    # --- what a store is ---

    @staticmethod
    def refused(store):
        """Why `store` cannot be backed up or restored into, or None."""
        # a probe: only a store that can refuse has it (the subsidiary idmap)
        fn = getattr(store, "backup_refused", None)
        return fn() if fn is not None else None

    @staticmethod
    def class_path(store):
        """The class as the configuration names it:
        ``storage.cache.postgres.DataCache``."""
        mod = type(store).__module__
        if mod.startswith("lux_pipeline."):
            mod = mod[len("lux_pipeline."):]
        return f"{mod}.{type(store).__qualname__}"

    @staticmethod
    def describe(entry):
        """An entry in words: ``cache aat datacache``, ``map idmap``."""
        extra = entry.get("cache") or entry.get("index")
        return f"{entry['kind']} {entry['name']}" + (f" {extra}" if extra else "")

    # --- making one ---

    def check_space(self, stores):
        """Refuse, before anything is written, when the `stores` that can
        say how big they are need more than the disk has free."""
        # a probe: only a store with a native copy can say its size
        need = sum(s.backup_size() or 0 for s in stores if hasattr(s, "backup_size"))
        probe = os.path.abspath(self.directory)
        while not os.path.exists(probe):
            probe = os.path.dirname(probe)
        free = shutil.disk_usage(probe).free
        if need > free:
            raise RuntimeError(f"the stores need about {need / 1e9:.1f} GB and {probe} has "
                               f"{free / 1e9:.1f} GB free")

    def add(self, store, kind, name, stem=None, portable=False, progress=null_progress, **labels):
        """Back up `store` into the directory; its manifest entry.

        `kind` is cache, map or index and `name` the source or map name, as
        the commands take them; `labels` (``cache=``, ``index=``) go into
        the entry as they are. `stem` prefixes every file (default `name`).
        The store's own ``backup()`` unless it has none, or `portable` and
        its kind has a portable form (`storage.portable.BY_KIND`)."""
        if kind not in KINDS:
            raise ValueError(f"kind is one of {', '.join(KINDS)}, not {kind}")
        why = self.refused(store)
        if why:
            raise BackupRefused(why)
        os.makedirs(self.directory, exist_ok=True)
        copy = store
        # a probe: a store with no backup() has no native copy, by design
        if (portable and kind in BY_KIND) or getattr(store, "backup", None) is None:
            copy = PortableCopy.of(store, kind)
        start = time.monotonic()
        got = copy.backup(self.directory, stem or name, progress=progress)
        entry = {"name": name, "kind": kind, **labels, "store_class": self.class_path(store), **got}
        entry["bytes"] = sum(self._size(f) for f in entry["files"])
        entry["seconds"] = round(time.monotonic() - start, 3)
        self.entries.append(entry)
        progress(done=True)
        return entry

    def _size(self, name):
        path = self.path(name)
        if os.path.isdir(path):
            return sum(os.path.getsize(os.path.join(path, f)) for f in os.listdir(path))
        return os.path.getsize(path)

    def finish(self, **more):
        """Write the manifest, with `more` in it: the last thing a backup
        does, and in one step, so one that did not finish has none."""
        self.manifest.update(more)
        path = self.path(MANIFEST)
        write_json(path, self.manifest, newline=True, indent=2)

    # --- reading one back ---

    def check_restorable(self, store, entry):
        """Raise unless `entry` can be restored into `store`: not refused,
        a native entry only into the class that wrote it, and an index only
        from a copy of its file."""
        why = self.refused(store)
        if why:
            raise BackupRefused(why)
        if entry["kind"] not in BY_KIND and (entry["format"] not in NATIVE_FORMATS
                                             or entry.get("store_class") != self.class_path(store)):
            raise BackupRefused(
                f"this backup is not a copy of the index's file ({entry['format']} from "
                f"{entry.get('store_class')}); make the index again: lux artifact --type "
                f"{entry['name']}.{entry.get('index')}")
        if entry["format"] in NATIVE_FORMATS:
            if entry.get("store_class") != self.class_path(store):
                raise BackupRefused(
                    f"{entry['name']} was backed up natively ({entry['format']}) from "
                    f"{entry.get('store_class')}, and is configured as {self.class_path(store)}: "
                    f"restore it from a portable backup (lux backup --portable)")
            # a probe: a store with no restore() has no native copy, by design
            if getattr(store, "restore", None) is None:
                raise BackupRefused(f"{self.class_path(store)} cannot restore {entry['format']}")
        elif entry["format"] == IDMAP_JSONL and not store.portable_registry:
            raise BackupRefused(f"{self.class_path(store)} cannot load a portable idmap backup")

    def restore(self, store, entry, progress=null_progress):
        """Replace what `store` holds with `entry`; the rows loaded."""
        self.check_restorable(store, entry)
        copy = store
        if entry["format"] not in NATIVE_FORMATS:
            copy = PortableCopy.of(store, entry["kind"], entry["format"])
        n = copy.restore(self.directory, entry, progress=progress)
        progress(done=True)
        return n

    def verify(self, entry, store=None, sample=100, rng=None):
        """Check an entry against its files and its store. Returns a list of
        problems, empty when it is sound.

        The files: every one there, and their rows (lines; for an LMDB copy,
        the entries of the copied environment) equal to the manifest's. The
        store, when given: up to `sample` keys from the portable files
        looked up and compared (native files are not parsed back, so only
        their counts are checked). Nothing here counts the live store: on a
        large Postgres table that is a full scan, and the manifest's rows
        came from the copy itself."""
        missing = [f"{f} is missing" for f in entry["files"] if not os.path.exists(self.path(f))]
        if missing:
            return missing
        fmt = entry["format"]
        problems = FORMATS[fmt].check_files(self.directory, entry)
        if store is not None and not problems and fmt not in NATIVE_FORMATS:
            problems = PortableCopy.of(store, entry["kind"], fmt).check_sample(
                self.directory, entry, sample, rng)
        return problems
