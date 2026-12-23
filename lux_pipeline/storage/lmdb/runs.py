"""Sorted runs: how many workers build one LMDB file.

LMDB loads quickly only in key order: an insert anywhere else splits and
rewrites B-tree pages, and a file built that way is both slow to build and
larger. The rows do not come in key order (each worker reads a slice of a
source), so a file is built in two steps:

1. Each worker writes its rows with a `RunWriter`: held in memory up to a
   limit, sorted, and written to ``<directory>/w<worker>-<n>.run``. When it
   has written them all it leaves ``w<worker>.done`` (its statistics), so a
   merge can tell a finished slice from one that failed or never ran
   (`SortedRuns.missing`).
2. The driver reads every run at once, in order (`SortedRuns.merged`), and
   appends the rows to the file.

A row is three byte strings, the first its key. What the other two are,
and what is built from them, is a subclass's: a reconciliation index
(`lux_pipeline.storage.lmdb.index`) and a distribution store
(`lux_pipeline.storage.lmdb.distribution`).

Every run is open at once and the merge takes a few rows from each in
turn, so each is read through a large buffer (`SortedRuns.read_buffer`):
with Python's default buffer (8 kB before 3.14, 128 kB from it), a merge
of a few hundred runs is a stream of small scattered reads, and a disk
limited in operations per second, not bytes, caps it at half the speed it
manages from memory (measured with 8 kB).
"""

import heapq
import json
import os
import shutil
import struct

from lux_pipeline.process.utils.io import Replacing

# the merge's read buffers, all runs together (LUX_LMDB_READ_MB), shared out
# between the runs, each between these two
READ_MB = 1024
MIN_READ_BUFFER = 1024 * 1024
MAX_READ_BUFFER = 16 * 1024 * 1024


class SortedRuns:
    """The runs in `directory`, which need not exist yet."""

    # the lengths of a row's three parts. A load's index rows are kept
    # between builds, so a subclass's frame must not change
    frame = struct.Struct(">HII")
    # of the rows with one key in a run, write only the first
    unique = False

    def __init__(self, directory):
        self.directory = str(directory)

    @staticmethod
    def sort_key(row):
        """What a row is sorted and merged by: its key, unless a subclass
        orders the rows of one key too."""
        return row[0]

    # --- the files ---

    def _names(self):
        try:
            return sorted(os.listdir(self.directory))
        except FileNotFoundError:
            return []

    def path(self, name):
        return os.path.join(self.directory, name)

    def files(self):
        """The path of every run, in name order."""
        return [self.path(f) for f in self._names() if f.endswith(".run")]

    def size(self):
        """The bytes of the runs."""
        return sum(os.path.getsize(f) for f in self.files())

    def of_worker(self, worker):
        """The names of `worker`'s files, half-written ones too."""
        return [f for f in self._names() if f.startswith(f"w{worker:04d}-")]

    def done_marker(self, worker):
        return self.path(f"w{worker:04d}.done")

    def missing(self, workers):
        """The workers of ``range(workers)`` that have not finished their
        runs."""
        return [n for n in range(workers) if not os.path.exists(self.done_marker(n))]

    def remove(self):
        shutil.rmtree(self.directory, ignore_errors=True)

    # --- reading ---

    @staticmethod
    def read_buffer(runs):
        """The read buffer for each of `runs` run files merged at once: the
        budget (``LUX_LMDB_READ_MB``, else `READ_MB`) shared between them,
        no less than `MIN_READ_BUFFER` and no more than `MAX_READ_BUFFER`."""
        total = int(float(os.getenv("LUX_LMDB_READ_MB") or READ_MB) * 1024 * 1024)
        return max(MIN_READ_BUFFER, min(MAX_READ_BUFFER, total // max(runs, 1)))

    def read(self, path, buffering=-1):
        """The rows of the run at `path`, in its order. `buffering` is the
        read buffer in bytes (-1: Python's default)."""
        unpack, size = self.frame.unpack, self.frame.size
        with open(path, "rb", buffering=buffering) as fh:
            if hasattr(os, "posix_fadvise"):
                # Linux: a larger read-ahead window for a file read start to end
                try:
                    os.posix_fadvise(fh.fileno(), 0, 0, os.POSIX_FADV_SEQUENTIAL)
                except OSError:
                    pass
            read = fh.read
            while True:
                head = read(size)
                if not head:
                    return
                a, b, c = unpack(head)
                body = read(a + b + c)
                yield body[:a], body[a:a + b], body[a + b:]

    def merged(self):
        """Every run's rows, in order (`sort_key`)."""
        files = self.files()
        buffering = self.read_buffer(len(files))
        return heapq.merge(*(self.read(f, buffering) for f in files), key=self.sort_key)


class RunWriter:
    """One worker's rows, written to `runs` (a `SortedRuns`) as sorted runs.
    Removes this worker's runs from an earlier attempt when it starts, so
    running a slice again never merges it twice.

    A subclass's ``add`` appends to ``pending`` and calls `spill` at its own
    limit. `close` writes the done marker; a writer never closed, because
    its slice failed, leaves none. As a context manager it is closed unless
    there was an exception."""

    def __init__(self, runs, worker):
        self.sorted = runs
        self.worker = worker
        os.makedirs(runs.directory, exist_ok=True)
        for f in runs.of_worker(worker):
            os.remove(runs.path(f))
        if os.path.exists(runs.done_marker(worker)):
            os.remove(runs.done_marker(worker))
        self.pending = []
        self.stats = {"runs": 0}

    def spill(self):
        """Write the rows held as a run, and forget them."""
        if not self.pending:
            return
        runs = self.sorted
        self.pending.sort(key=runs.sort_key)
        path = runs.path(f"w{self.worker:04d}-{self.stats['runs']:05d}.run")
        pack, unique, last = runs.frame.pack, runs.unique, None
        with Replacing(path, "wb") as fh:
            for a, b, c in self.pending:
                if unique:
                    if a == last:
                        continue
                    last = a
                fh.write(pack(len(a), len(b), len(c)))
                fh.write(a)
                fh.write(b)
                fh.write(c)
        self.stats["runs"] += 1
        self.pending = []

    def close(self):
        """The slice is done: its last run and its done marker. Its
        statistics."""
        self.spill()
        with open(self.sorted.done_marker(self.worker), "w") as fh:
            json.dump(self.stats, fh)
        return self.stats

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        if exc[0] is None:
            self.close()
