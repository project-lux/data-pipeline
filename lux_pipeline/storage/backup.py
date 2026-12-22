"""Back up and restore any store the configuration names: caches, maps and
the LMDB indexes, on whichever backend they live.

`backup(store, kind, name, dest_dir)` writes one store under `dest_dir` and
returns its manifest entry; `restore(store, src_dir, entry)` loads an entry
back into a store, replacing what it holds. A store class offers its own
exact copy by defining ``backup(dest_dir, stem, progress)`` and
``restore(src_dir, entry, progress)``: every Postgres cache and map has them
from `storage/postgres.PostgresStorage`, which copies its tables with COPY
(``pg-copy``), and LMDB copies its environment (``lmdb-copy``). Everything
else, and everything when ``portable=True``, is written as gzipped JSON
Lines by `storage/portable.PortableCopy` (``jsonl``, ``idmap-jsonl``). The
class of a format also checks its files (``check_files``, for `verify`).

A store that cannot be backed up says why through ``backup_refused()``
(the subsidiary idmap, a partial view of its master). `BackupRefused` carries the reason.

Native entries restore only into the class that wrote them; the manifest
records it. A backup is a snapshot only per Postgres store (each one is a
single transaction; the idmap's two tables are copied in one);
filesystem and LMDB-portable iteration are not snapshots, so take a backup
when no phase is running. Everything streams: nothing collects a store in
memory.

`write_manifest` / `read_manifest` keep ``manifest.json``, written last so
a backup that did not finish has none. `verify` re-reads an entry's files
and checks their row counts against the manifest, and samples keys against
the store.

No ``print`` and no ``rich`` here: ``progress`` (lux_pipeline.progress) is
called once per chunk and the commands report.
"""

import datetime
import json
import logging
import os
import socket
import subprocess
import time

from lux_pipeline.progress import null_progress
from lux_pipeline.storage.idmap.lmdb import LMDB_COPY, Lmdb
from lux_pipeline.storage.portable import (BY_KIND, IDMAP_JSONL, JSONL, PortableCopy,
                                           PortableIdMap)
from lux_pipeline.storage.postgres import PG_COPY, PostgresStorage

logger = logging.getLogger("lux_pipeline")

MANIFEST = "manifest.json"
MANIFEST_VERSION = 1

NATIVE_FORMATS = (PG_COPY, LMDB_COPY)
# what reads each format's files
FORMATS = {PG_COPY: PostgresStorage, LMDB_COPY: Lmdb, JSONL: PortableCopy,
           IDMAP_JSONL: PortableIdMap}

KINDS = tuple(BY_KIND)


class BackupRefused(RuntimeError):
    """This store cannot be backed up or restored; the message says why."""


# --------------------------------------------------------------- helpers


def class_path(store):
    """The class as the configuration names it: ``storage.cache.postgres.DataCache``."""
    mod = type(store).__module__
    if mod.startswith("lux_pipeline."):
        mod = mod[len("lux_pipeline."):]
    return f"{mod}.{type(store).__qualname__}"


def refused(store):
    """Why `store` cannot be backed up, or None."""
    fn = getattr(store, "backup_refused", None)
    return fn() if fn is not None else None


# --------------------------------------------------------------- protocol


def backup(store, kind, name, dest_dir, stem=None, portable=False, progress=null_progress,
           **labels):
    """Back up `store` under `dest_dir` and return its manifest entry.

    `kind` is cache, map or index and `name` the source or map name, as
    the commands take them; `labels` (``cache=``, ``index=``) go into the
    entry as they are. `stem` prefixes every file (default `name`). The
    store's own ``backup()`` unless `portable` or it has none.
    """
    if kind not in KINDS:
        raise ValueError(f"kind is one of {', '.join(KINDS)}, not {kind}")
    why = refused(store)
    if why:
        raise BackupRefused(why)
    os.makedirs(dest_dir, exist_ok=True)
    stem = stem or name
    start = time.monotonic()
    native = None if portable else getattr(store, "backup", None)
    if native is not None:
        got = native(dest_dir, stem, progress=progress)
    else:
        got = PortableCopy.of(store, kind).backup(dest_dir, stem, progress)
    entry = {"name": name, "kind": kind, **labels, "store_class": class_path(store)}
    entry.update(got)
    entry["bytes"] = sum(_size(os.path.join(dest_dir, f)) for f in entry["files"])
    entry["seconds"] = round(time.monotonic() - start, 3)
    progress(done=True)
    return entry


def _size(path):
    if os.path.isdir(path):
        return sum(os.path.getsize(os.path.join(path, f)) for f in os.listdir(path))
    return os.path.getsize(path)


def check_restorable(store, entry):
    """Raise unless `entry` can be restored into `store`: not refused, and
    a native entry only into the class that wrote it."""
    why = refused(store)
    if why:
        raise BackupRefused(why)
    if entry["format"] in NATIVE_FORMATS:
        if entry.get("store_class") != class_path(store):
            raise BackupRefused(
                f"{entry['name']} was backed up natively ({entry['format']}) from "
                f"{entry.get('store_class')}, and is configured as {class_path(store)}: "
                f"restore it from a portable backup (lux backup --portable)")
        if getattr(store, "restore", None) is None:
            raise BackupRefused(f"{class_path(store)} cannot restore {entry['format']}")
    elif entry["format"] == IDMAP_JSONL and not PortableIdMap.supports(store):
        raise BackupRefused(f"{class_path(store)} cannot load a portable idmap backup")


def restore(store, src_dir, entry, progress=null_progress):
    """Replace what `store` holds with `entry` from the backup in
    `src_dir`; the rows loaded."""
    check_restorable(store, entry)
    if entry["format"] in NATIVE_FORMATS:
        n = store.restore(src_dir, entry, progress=progress)
    else:
        n = PortableCopy.of(store, entry["kind"], entry["format"]).restore(src_dir, entry, progress)
    progress(done=True)
    return n


# --------------------------------------------------------------- manifest


def _git_sha():
    try:
        here = os.path.dirname(os.path.abspath(__file__))
        return subprocess.run(["git", "rev-parse", "HEAD"], cwd=here, capture_output=True,
                              text=True, timeout=5).stdout.strip() or None
    except Exception:
        return None


def new_manifest(label):
    return {"version": MANIFEST_VERSION,
            "created": datetime.datetime.now().isoformat(timespec="seconds"),
            "host": socket.gethostname(), "git": _git_sha(), "label": label, "entries": []}


def write_manifest(backup_dir, manifest):
    """Write ``manifest.json`` atomically; the last thing a backup does."""
    path = os.path.join(backup_dir, MANIFEST)
    tmp = path + ".tmp"
    with open(tmp, "w") as fh:
        json.dump(manifest, fh, indent=2)
        fh.write("\n")
    os.replace(tmp, path)
    return path


def read_manifest(backup_dir):
    """The manifest of the backup in `backup_dir`; ``ValueError`` when it
    has none (the backup did not finish) or a version this code does not
    know."""
    path = os.path.join(backup_dir, MANIFEST)
    if not os.path.exists(path):
        raise ValueError(f"No {MANIFEST} in {backup_dir}: not a backup, or one that did not finish")
    with open(path) as fh:
        manifest = json.load(fh)
    if manifest.get("version") != MANIFEST_VERSION:
        raise ValueError(f"{path} is manifest version {manifest.get('version')}, "
                         f"not {MANIFEST_VERSION}")
    return manifest


# --------------------------------------------------------------- verify


def verify(store, src_dir, entry, sample=100, rng=None):
    """Check an entry against its files and its store. Returns a list of
    problems, empty when it is sound.

    The files: every one there, and their rows (lines; for an LMDB copy,
    the entries of the copied environment) equal to the manifest's. The
    store: up to `sample` keys from the portable files looked up and
    compared (native files are not parsed back, so only their counts are
    checked). Nothing here counts the live store: on a large Postgres table
    that is a full scan, and the manifest's rows came from the copy itself.
    """
    problems = []
    for f in entry["files"]:
        if not os.path.exists(os.path.join(src_dir, f)):
            problems.append(f"{f} is missing")
    if problems:
        return problems
    fmt = entry["format"]
    problems = FORMATS[fmt].check_files(src_dir, entry)
    if store is not None and not problems and fmt not in NATIVE_FORMATS:
        problems = PortableCopy.of(store, entry["kind"], fmt).check_sample(src_dir, entry, sample, rng)
    return problems
