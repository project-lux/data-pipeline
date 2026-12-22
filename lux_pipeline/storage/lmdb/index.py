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
`ROWS_FILE` that says which load wrote them (`write_rows_record`: the run,
its prefix, when it started, how many slices). They are complete when
every slice has its done marker (`rows_complete`); `latest_rows` is the
newest complete set, which an index is merged from (``remove_runs=False``:
the rows stay, so the index can be made again without reading the dump),
and `prune_rows` removes the sets before it once a newer one is complete.

An index is read with `open_index`: read only, without a lock file (the
file is never written again once made; a new one replaces it).
"""

import json
import logging
import os
import re
import shutil

import lmdb

from lux_pipeline.process.utils.io import md5_file
from lux_pipeline.storage.lmdb.base import Lmdb, TabLmdb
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


def _put(env, chunk):
    """Append `chunk` (keys ascending) in one transaction, growing the map
    when it is full."""
    for _ in range(Lmdb.GROW_ATTEMPTS):
        try:
            with env.begin(write=True) as txn, txn.cursor() as cur:
                _, added = cur.putmulti(chunk, append=True)
            if added != len(chunk):
                raise RuntimeError(f"index merge: {len(chunk) - added} keys out of order")
            return
        except lmdb.MapFullError:
            env.set_mapsize(env.info()["map_size"] * 2)
    raise RuntimeError(f"index merge: the map did not grow enough after {Lmdb.GROW_ATTEMPTS} doublings")


def open_index(path, cls=TabLmdb):
    """The single-file index at `path` (a `TabLmdb` unless `cls`), read only
    and without a lock: nothing writes an index once it is made."""
    return cls.open(path, "r", subdir=False, lock=False, readahead=False)


def index_entries(path):
    """The number of entries of the single-file LMDB at `path`."""
    env = lmdb.open(path, readonly=True, lock=False, subdir=False, max_dbs=1)
    try:
        return env.stat()["entries"]
    finally:
        env.close()


def merge_index(path, directory, workers, map_size=2**30, remove_runs=True):
    """Merge the runs `workers` workers left in `directory` into a new
    single-file index at `path` (written as ``<path>.tmp-<pid>`` and
    renamed, so a failed merge leaves no file there). Returns
    ``{"entries", "runs", "md5"}``; raises when a worker has not finished
    its runs."""
    runs = IndexRuns(directory)
    missing = runs.missing(workers)
    if missing:
        shown = ", ".join(map(str, missing[:10])) + (" ..." if len(missing) > 10 else "")
        raise RuntimeError(f"{path}: worker(s) {shown} of {workers} have not finished their "
                           f"index runs in {directory}")
    count = len(runs.files())
    size = max(map_size, 2 * runs.size())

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
        for key, recid, typ in runs.merged():
            if key == last:
                continue
            last = key
            chunk.append((key, recid + b"\t" + typ if typ else recid))
            if len(chunk) >= Lmdb.WRITE_CHUNK:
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
        runs.remove()
    return {"entries": entries, "runs": count, "md5": digest}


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
    return isinstance(slices, int) and slices > 0 and not IndexRuns(directory).missing(slices)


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
    return IndexRuns(directory).size()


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
