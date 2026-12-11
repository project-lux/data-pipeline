"""Building a reconciliation index from sorted runs, so many workers can
share one index build (docs/artifacts.md, "Source indexes", PR 1).

An index (`TabLmdb`: key -> ``recid\\ttype``) has one writer, but reading
and extracting its rows need not be in one process. A build is two steps,
as a distribution store's is (`lux_pipeline.storage.distribution`):

1. Each worker reads its slice of the source and writes its rows with an
   `IndexRunWriter`: up to `RUN_ROWS` rows held in memory, sorted by key
   then recid, and written to ``<runs_dir>/w<worker>-<n>.run``; when the
   slice is done, ``w<worker>.done``, so a merge can tell a finished slice
   from one that failed or never ran.
2. `merge_index` reads every run at once in key order and writes the index
   in that order (LMDB's append, the fast way to fill one) to
   ``<path>.tmp-<pid>``, then moves it into place: a failed build never
   leaves a half-written index where reconcile opens it.

Where several records give the same key, the smallest recid wins, as
`IndexLoader` has always kept it: the runs are sorted by key and then
recid, so the first row of a key is that one whatever the slicing. Without
`overwrite`, the existing index's entries are merged in under the new ones
(a key in both keeps the new row), as ``lux load-index --no-overwrite``
has always done.
"""

import heapq
import logging
import os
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


def runs_dir(path):
    """Where the runs of the index at `path` are written."""
    return f"{path.rstrip('/')}.runs"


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
        self.pending.sort()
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
    """``(key, 0, recid, type)`` from a run file, in its sorted order; the 0
    puts a new row before an existing entry of the same key (`merge_index`)."""
    with open(path, "rb", buffering=buffering) as fh:
        while True:
            head = fh.read(_FRAME.size)
            if not head:
                return
            kl, rl, tl = _FRAME.unpack(head)
            body = fh.read(kl + rl + tl)
            yield body[:kl], 0, body[kl:kl + rl], body[kl + rl:]


def existing_entries(path):
    """``(key, 1, value, b"")`` for every entry of the index at `path`, in
    key order (opened read only, without a lock: nothing writes it)."""
    env = lmdb.open(path, readonly=True, lock=False, max_dbs=1)
    try:
        with env.begin() as txn, txn.cursor() as cur:
            for key, value in cur:
                yield bytes(key), 1, bytes(value), b""
    finally:
        env.close()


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


def _replace(tmp, path):
    """Move the new index directory `tmp` to `path`, removing the old one."""
    old = None
    if os.path.lexists(path):
        old = f"{path.rstrip('/')}.old-{os.getpid()}"
        os.replace(path, old)
    os.replace(tmp, path)
    if old:
        if os.path.isdir(old):
            shutil.rmtree(old, ignore_errors=True)
        else:
            os.remove(old)


def merge_index(path, directory, workers, overwrite=True, map_size=2**30, remove_runs=True):
    """Merge the runs `workers` workers left in `directory` into the index
    at `path` (an LMDB directory, replaced only once the new one is
    complete). Without `overwrite`, the existing entries are kept under the
    new ones. Returns ``{"entries", "runs"}``; raises when a worker has not
    finished its runs."""
    missing = missing_workers(directory, workers)
    if missing:
        shown = ", ".join(map(str, missing[:10])) + (" ..." if len(missing) > 10 else "")
        raise RuntimeError(f"{path}: worker(s) {shown} of {workers} have not finished their "
                           f"index runs in {directory}")
    runs = sorted(os.path.join(directory, f) for f in os.listdir(directory) if f.endswith(".run"))
    buffering = read_buffer(len(runs))
    streams = [read_run(r, buffering) for r in runs]
    existing = 0
    if not overwrite and os.path.isdir(path):
        streams.append(existing_entries(path))
        existing = sum(os.path.getsize(os.path.join(path, f)) for f in os.listdir(path))
    run_bytes = sum(os.path.getsize(r) for r in runs)
    size = max(map_size, 2 * (run_bytes + existing))

    parent = os.path.dirname(path.rstrip("/"))
    if parent:
        os.makedirs(parent, exist_ok=True)
    tmp = f"{path.rstrip('/')}.tmp-{os.getpid()}"
    shutil.rmtree(tmp, ignore_errors=True)
    env = lmdb.open(tmp, map_size=size, max_dbs=1, metasync=False, sync=False)
    entries = 0
    try:
        chunk = []
        last = None
        for key, rank, a, b in heapq.merge(*streams):
            if key == last:
                continue
            last = key
            chunk.append((key, a if rank else a + b"\t" + b))
            if len(chunk) >= WRITE_CHUNK:
                _put(env, chunk)
                entries += len(chunk)
                chunk = []
        if chunk:
            _put(env, chunk)
            entries += len(chunk)
        env.sync(True)
    except BaseException:
        env.close()
        shutil.rmtree(tmp, ignore_errors=True)
        raise
    env.close()
    _replace(tmp, path)
    if remove_runs:
        shutil.rmtree(directory, ignore_errors=True)
    return {"entries": entries, "runs": len(runs)}
