"""Building a reconciliation index from sorted runs, so many workers can
share one index build (docs/artifacts.md, "Source indexes").

An index (`TabLmdb`: key -> ``recid\\ttype``) has one writer, but reading
and extracting its rows need not be in one process. A build is two steps,
as a distribution store's is (`lux_pipeline.storage.distribution`):

1. Each worker reads its slice of the source and writes its rows with an
   `IndexRunWriter`: up to `RUN_ROWS` rows held in memory, sorted by key
   then recid (`recid_rank`), and written to ``<runs dir>/w<worker>-<n>.run``; when the
   slice is done, ``w<worker>.done``, so a merge can tell a finished slice
   from one that failed or never ran.
2. `merge_index` reads every run at once in key order and writes the index
   in that order (LMDB's append, the fast way to fill one) as one file, a
   single-file LMDB (`subdir=False`), and returns its md5, read straight
   after it is written, in the merging process, so the artifact cache does
   not read it again (`ArtifactCache.set`).

Where several records give the same key, the smallest recid wins: the
runs are sorted by key and then recid, so the first row of a key is that
one whatever the slicing. Recids are compared by their number, not as
text (Rob, 2026-12-11): ``Q9`` before ``Q10``, ``n79021164`` before
``n2001012345`` (`recid_rank`: the letters before the number, the number,
what follows it).

A row with no class (``type`` empty) is written as the recid alone: the
wikidata and VIAF identifier indexes hold a bare id, which their
reconcilers read as it is.

**Rows from a load.** A loader that reads its dump once for the datacache
and the index (wikidata, VIAF) writes the index's rows while it loads, into
a directory of their own per load run, ``<rows root>/<run>/``, beside the
`ROWS_FILE` that says which load wrote them (`write_rows_record`: the run,
its prefix, when it started, how many slices). They are complete when
every slice has its done marker (`rows_complete`); `latest_rows` is the
newest complete set, which an index is merged from (``remove_runs=False``:
the rows stay, so the index can be made again without reading the dump),
and `prune_rows` removes the sets before it once a newer one is complete.

An index is read with `open_index`: read only, without a lock file (the
file is never written again once made; a new one replaces it).
"""

import hashlib
import heapq
import json
import logging
import os
import re
import shutil
import struct

import lmdb

from lux_pipeline.storage.distribution import (done_marker, missing_workers, read_buffer,
                                               worker_runs)

logger = logging.getLogger("lux_pipeline")

# rows a worker holds per index before writing them out as a run
RUN_ROWS = 2_000_000
# pairs per write transaction in the merge
WRITE_CHUNK = 100_000
# doublings of the map size to try when the index outgrows it
GROW_ATTEMPTS = 12
# key length, recid length, type length
_FRAME = struct.Struct(">HII")
# what a load's rows directory says of the load that wrote it
ROWS_FILE = "rows.json"
# a recid's letters, its number and what follows: n79021164, Q42, 300033618
_RECID = re.compile(rb"^(\D*)(\d+)(.*)$", re.S)


def recid_rank(recid):
    """How recid `recid` (bytes) sorts among a key's rows, the smallest
    first: by its letters, then its number as an integer, then what follows
    the number; a recid with no number after those that have one with the
    same letters. The recid itself last, so the order is total."""
    m = _RECID.match(recid)
    if m is None:
        return (recid, 1, 0, b"", recid)
    return (m.group(1), 0, int(m.group(2)), m.group(3), recid)


class IndexRunWriter:
    """One worker's rows for one index, written as sorted runs. Removes this
    worker's runs from an earlier attempt when it starts, so running a slice
    again never merges it twice. `close` writes the done marker; a writer
    that is never closed (the slice failed) leaves none."""

    def __init__(self, directory, worker, run_rows=None):
        self.directory = directory
        self.worker = worker
        self.run_rows = run_rows or RUN_ROWS
        os.makedirs(directory, exist_ok=True)
        for f in worker_runs(directory, worker):
            os.remove(os.path.join(directory, f))
        marker = done_marker(directory, worker)
        if os.path.exists(marker):
            os.remove(marker)
        self.pending = []
        self.runs = 0
        self.rows = 0

    def add(self, key, recid, typ):
        """One row: the index key, and the record and class it points to.
        A tab in the recid or class is refused, as `TabLmdb` refuses it."""
        if "\t" in recid or "\t" in typ:
            raise ValueError(f"TabLmdb member contains a tab: {recid!r}, {typ!r}")
        self.pending.append((key.encode("utf-8"), recid.encode("utf-8"), typ.encode("utf-8")))
        self.rows += 1
        if len(self.pending) >= self.run_rows:
            self.spill()

    def spill(self):
        if not self.pending:
            return
        self.pending.sort(key=lambda row: (row[0], recid_rank(row[1])))
        fn = os.path.join(self.directory, f"w{self.worker:04d}-{self.runs:05d}.run")
        tmp = fn + ".tmp"
        last = None
        with open(tmp, "wb") as fh:
            for key, recid, typ in self.pending:
                if key == last:
                    # a later row of the same key: a larger recid, never kept
                    continue
                last = key
                fh.write(_FRAME.pack(len(key), len(recid), len(typ)))
                fh.write(key)
                fh.write(recid)
                fh.write(typ)
        os.replace(tmp, fn)
        self.runs += 1
        self.pending = []

    def close(self):
        self.spill()
        with open(done_marker(self.directory, self.worker), "w") as fh:
            fh.write(f"{self.rows}\n")
        return {"rows": self.rows, "runs": self.runs}


def read_run(path, buffering=-1):
    """``(key, rank, recid, type)`` from a run file, in its sorted order
    (`recid_rank`)."""
    with open(path, "rb", buffering=buffering) as fh:
        while True:
            head = fh.read(_FRAME.size)
            if not head:
                return
            kl, rl, tl = _FRAME.unpack(head)
            body = fh.read(kl + rl + tl)
            recid = body[kl:kl + rl]
            yield body[:kl], recid_rank(recid), recid, body[kl + rl:]


def _put(env, chunk):
    """Append `chunk` (keys ascending) in one transaction, growing the map
    when it is full."""
    for _ in range(GROW_ATTEMPTS):
        try:
            with env.begin(write=True) as txn, txn.cursor() as cur:
                _, added = cur.putmulti(chunk, append=True)
            if added != len(chunk):
                raise RuntimeError(f"index merge: {len(chunk) - added} keys out of order")
            return
        except lmdb.MapFullError:
            env.set_mapsize(env.info()["map_size"] * 2)
    raise RuntimeError(f"index merge: the map did not grow enough after {GROW_ATTEMPTS} doublings")


def open_index(path, cls=None):
    """The single-file index at `path` (a `TabLmdb` unless `cls`), read only
    and without a lock: nothing writes an index once it is made."""
    if cls is None:
        from lux_pipeline.storage.idmap.lmdb import TabLmdb as cls
    return cls.open(path, "r", subdir=False, lock=False, readahead=False)


def index_entries(path):
    """The number of entries of the single-file LMDB at `path`."""
    env = lmdb.open(path, readonly=True, lock=False, subdir=False, max_dbs=1)
    try:
        return env.stat()["entries"]
    finally:
        env.close()


def md5_file(path):
    h = hashlib.md5()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def merge_index(path, directory, workers, map_size=2**30, remove_runs=True):
    """Merge the runs `workers` workers left in `directory` into a new
    single-file index at `path` (written as ``<path>.tmp-<pid>`` and
    renamed, so a failed merge leaves no file there). Returns
    ``{"entries", "runs", "md5"}``; raises when a worker has not finished
    its runs."""
    missing = missing_workers(directory, workers)
    if missing:
        shown = ", ".join(map(str, missing[:10])) + (" ..." if len(missing) > 10 else "")
        raise RuntimeError(f"{path}: worker(s) {shown} of {workers} have not finished their "
                           f"index runs in {directory}")
    runs = sorted(os.path.join(directory, f) for f in os.listdir(directory) if f.endswith(".run"))
    buffering = read_buffer(len(runs))
    streams = [read_run(r, buffering) for r in runs]
    run_bytes = sum(os.path.getsize(r) for r in runs)
    size = max(map_size, 2 * run_bytes)

    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    tmp = f"{path}.tmp-{os.getpid()}"
    if os.path.exists(tmp):
        os.remove(tmp)
    env = lmdb.open(tmp, map_size=size, max_dbs=1, subdir=False, lock=False, metasync=False,
                    sync=False)
    entries = 0
    try:
        chunk = []
        last = None
        for key, _rank, recid, typ in heapq.merge(*streams):
            if key == last:
                continue
            last = key
            chunk.append((key, recid + b"\t" + typ if typ else recid))
            if len(chunk) >= WRITE_CHUNK:
                _put(env, chunk)
                entries += len(chunk)
                chunk = []
        if chunk:
            _put(env, chunk)
            entries += len(chunk)
        env.sync(True)
        env.close()
        # read back at once, while the file is still in the page cache
        digest = md5_file(tmp)
    except BaseException:
        env.close()
        if os.path.exists(tmp):
            os.remove(tmp)
        raise
    os.replace(tmp, path)
    if remove_runs:
        shutil.rmtree(directory, ignore_errors=True)
    return {"entries": entries, "runs": len(runs), "md5": digest}


# --- rows written by a load ----------------------------------------------------------


def write_rows_record(directory, record):
    """Write `record` (``{"run", "prefix", "started", "slices", ...}``) as
    `ROWS_FILE` in `directory`, replacing it whole: every slice of a load
    writes the same one."""
    os.makedirs(directory, exist_ok=True)
    path = os.path.join(directory, ROWS_FILE)
    tmp = f"{path}.tmp-{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(record, fh, indent=2, sort_keys=True)
        fh.write("\n")
    os.replace(tmp, path)


def read_rows_record(directory):
    """`directory`'s `ROWS_FILE`, or None when it has none or it cannot be
    read."""
    try:
        with open(os.path.join(directory, ROWS_FILE), encoding="utf-8") as fh:
            record = json.load(fh)
    except (OSError, ValueError):
        return None
    return record if isinstance(record, dict) else None


def rows_complete(directory, record=None):
    """Whether every slice of the load that wrote `directory` finished its
    rows."""
    record = record or read_rows_record(directory)
    slices = (record or {}).get("slices")
    return isinstance(slices, int) and slices > 0 and not missing_workers(directory, slices)


def rows_sets(root):
    """``[(directory, record)]`` of the load runs' rows under `root`, oldest
    first (by when the load started, then the run's name)."""
    try:
        names = os.listdir(root)
    except FileNotFoundError:
        return []
    out = []
    for name in names:
        directory = os.path.join(root, name)
        record = read_rows_record(directory) if os.path.isdir(directory) else None
        if record is not None:
            out.append((directory, record))
    return sorted(out, key=lambda dr: (str(dr[1].get("started") or ""), os.path.basename(dr[0])))


def latest_rows(root):
    """``(directory, record)`` of the newest complete set of rows under
    `root`, or None."""
    for directory, record in reversed(rows_sets(root)):
        if rows_complete(directory, record):
            return directory, record
    return None


def rows_size(directory):
    """The bytes of the rows in `directory`."""
    total = 0
    for name in os.listdir(directory):
        if name.endswith(".run"):
            total += os.path.getsize(os.path.join(directory, name))
    return total


def prune_rows(root, keep):
    """Remove every set of rows under `root` older than the one in `keep`
    (a newer one, still being written, stays). Returns the directories
    removed."""
    removed = []
    for directory, _ in rows_sets(root):
        if os.path.abspath(directory) == os.path.abspath(keep):
            break
        shutil.rmtree(directory, ignore_errors=True)
        removed.append(directory)
    return removed
