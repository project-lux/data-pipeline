"""Building a reconciliation index from sorted runs, so many workers can
share one index build (docs/artifacts.md, "Source indexes").

An index (`TabLmdb`: key -> ``recid\\ttype``) has one writer, but reading
and extracting its rows need not be in one process, so it is built from
sorted runs (`lux_pipeline.storage.lmdb.runs`):

1. Each worker reads its slice of the source and writes its rows with an
   `IndexRunWriter` (`IndexRuns`; a row is the key, the recid and the
   class), up to `RUN_ROWS` rows to a run.
2. `merge_index` writes the index in key order (LMDB's append, the fast way
   to fill one) as one file, a single-file LMDB (`subdir=False`), and
   returns its md5, read straight after it is written, in the merging
   process, so the artifact cache does not read it again
   (`ArtifactCache.set`).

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
`ROWS_FILE` that says which load wrote them (`LoadedRows`: the run, its
prefix, when it started, how many slices). They are complete when every
slice has its done marker; `LoadedRowSets.latest` is the newest complete
set, which an index is merged from (`LoadedRows.merge`: the rows stay, so
the index can be made again without reading the dump), and
`LoadedRowSets.prune` removes the sets before it once a newer one is
complete.

An index is read with `open_index`: read only, without a lock file (the
file is never written again once made; a new one replaces it).
"""

import json
import logging
import os
import re
import shutil

from lux_pipeline.process.utils.io import md5_file
from lux_pipeline.storage.lmdb.base import LmdbFile, LmdbWriter, TabLmdb
from lux_pipeline.storage.lmdb.runs import RunWriter, SortedRuns

logger = logging.getLogger("lux_pipeline")

# rows a worker holds per index before writing them out as a run
RUN_ROWS = 2_000_000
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


class IndexRuns(SortedRuns):
    """An index's runs: ``(key, recid, class or b"")``, the rows of one key
    by recid (`recid_rank`), so the first is the one the index keeps."""

    unique = True

    @staticmethod
    def sort_key(row):
        return row[0], recid_rank(row[1]), row[2]


class IndexRunWriter(RunWriter):
    """One worker's rows for one index, as sorted runs in `directory`."""

    def __init__(self, directory, worker, run_rows=None):
        super().__init__(IndexRuns(directory), worker)
        self.run_rows = run_rows or RUN_ROWS
        self.stats["rows"] = 0

    def add(self, key, recid, typ):
        """One row: the index key, and the record and class it points to.
        A tab in the recid or class is refused, as `TabLmdb` refuses it."""
        if "\t" in recid or "\t" in typ:
            raise ValueError(f"TabLmdb member contains a tab: {recid!r}, {typ!r}")
        self.pending.append((key.encode("utf-8"), recid.encode("utf-8"), typ.encode("utf-8")))
        self.stats["rows"] += 1
        if len(self.pending) >= self.run_rows:
            self.spill()


def open_index(path, cls=TabLmdb):
    """The single-file index at `path` (a `TabLmdb` unless `cls`), read only
    and without a lock: nothing writes an index once it is made."""
    return cls.open(path, "r", subdir=False, lock=False, readahead=False)


def index_entries(path):
    """The number of entries of the single-file LMDB at `path`."""
    with LmdbFile(path) as f:
        return f.count()


def _entries(rows):
    """The index's entries from its merged rows: each key once, with the
    first row's recid and class."""
    last = None
    for key, recid, typ in rows:
        if key != last:
            last = key
            yield key, recid + b"\t" + typ if typ else recid


def merge_index(path, directory, workers, map_size=2**30, remove_runs=True):
    """Merge the runs `workers` workers left in `directory` into a new
    single-file index at `path` (`LmdbWriter`: a failed merge leaves no
    file there). Returns ``{"entries", "runs", "md5"}``; raises when a
    worker has not finished its runs."""
    runs = IndexRuns(directory)
    missing = runs.missing(workers)
    if missing:
        shown = ", ".join(map(str, missing[:10])) + (" ..." if len(missing) > 10 else "")
        raise RuntimeError(f"{path}: worker(s) {shown} of {workers} have not finished their "
                           f"index runs in {directory}")
    count = len(runs.files())
    with LmdbWriter(path, max(map_size, 2 * runs.size())) as w:
        entries = w.append(_entries(runs.merged()))
    # read back at once, while the file is still in the page cache
    digest = md5_file(path)
    if remove_runs:
        runs.remove()
    return {"entries": entries, "runs": count, "md5": digest}


# --- rows written by a load ----------------------------------------------------------


class LoadedRows:
    """The rows of one index a load wrote, in `directory`: its runs, and the
    `ROWS_FILE` that says which load (`record`: ``{"run", "prefix",
    "started", "slices", ...}``, None when it has none or it cannot be
    read)."""

    def __init__(self, directory):
        self.directory = directory
        self.runs = IndexRuns(directory)
        try:
            with open(os.path.join(directory, ROWS_FILE), encoding="utf-8") as fh:
                record = json.load(fh)
        except (OSError, ValueError):
            record = None
        self.record = record if isinstance(record, dict) else None

    @classmethod
    def start(cls, directory, record):
        """`directory` with `record` as its `ROWS_FILE`, replaced whole:
        every slice of a load writes the same one."""
        os.makedirs(directory, exist_ok=True)
        path = os.path.join(directory, ROWS_FILE)
        tmp = f"{path}.tmp-{os.getpid()}"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(record, fh, indent=2, sort_keys=True)
            fh.write("\n")
        os.replace(tmp, path)
        return cls(directory)

    @property
    def run(self):
        return self.record.get("run")

    @property
    def slices(self):
        return self.record.get("slices")

    @property
    def size(self):
        """The bytes of the rows."""
        return self.runs.size()

    def complete(self):
        """Whether every slice of the load finished its rows."""
        slices = (self.record or {}).get("slices")
        return isinstance(slices, int) and slices > 0 and not self.runs.missing(slices)

    @property
    def made_from(self):
        """What an index merged from them says it was made from (its manifest
        entry's ``from``): the load run, its prefix, when it started, its
        slices."""
        out = {"rows": self.run, "load": self.record.get("prefix"),
               "loaded": self.record.get("started"), "slices": self.slices}
        if self.record.get("max_records") is not None:
            out["max_records"] = self.record["max_records"]
        return out

    def merge(self, path, map_size):
        """The index at `path` merged from them (`merge_index`); they stay."""
        return merge_index(path, self.directory, self.slices, map_size=map_size, remove_runs=False)


class LoadedRowSets:
    """The rows of one index every load kept, a directory per load run
    under `root`."""

    def __init__(self, root):
        self.root = root

    def directory(self, run):
        return os.path.join(self.root, run)

    def all(self):
        """The `LoadedRows` there, oldest first (by when the load started,
        then the run's name)."""
        try:
            names = os.listdir(self.root)
        except FileNotFoundError:
            return []
        sets = [LoadedRows(d) for d in map(self.directory, names) if os.path.isdir(d)]
        return sorted((s for s in sets if s.record is not None),
                      key=lambda s: (str(s.record.get("started") or ""), os.path.basename(s.directory)))

    def latest(self):
        """The newest complete `LoadedRows`, or None."""
        return next((s for s in reversed(self.all()) if s.complete()), None)

    def prune(self, keep):
        """Remove every set older than the one in directory `keep` (a newer
        one, still being written, stays). Returns the directories removed."""
        removed = []
        for rows in self.all():
            if os.path.abspath(rows.directory) == os.path.abspath(keep):
                break
            shutil.rmtree(rows.directory, ignore_errors=True)
            removed.append(rows.directory)
        return removed
