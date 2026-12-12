"""Build a source's reconciliation indexes from its datacache.

`IndexLoader` walks every record of the source's datacache, acquires each
(mapper applied, nothing stored), and collects two tables: lower-cased
names to ``[recid, type]`` for the name index (``reconcileDbPath``) and
equivalent URIs to ``[recid, type]`` for the inverse-equivalents index
(``inverseEquivDbPath``). The paths come from the source's named
``indexes`` block (``reconcile_label`` / ``reconcile_id``) when it has
one, else from those legacy keys. Collisions keep the smallest ``recid`` so the
index is the same whatever order the records arrive in. Names longer than
`MAX_KEY_BYTES` bytes are dropped (LMDB keys are limited to 511 bytes).

It is a `Sliced` component, reporting the datacache's size and each
record through ``self.progress``. `rows` is the extraction, one
``(which, key, recid, type)`` per name or URI of each record of the slice
``prepare(my_slice, max_slice, ...)`` chose, and both ways of building use
it:

* ``process()`` builds in this process: every row collected in memory and
  written to the storage `get_storage()` gives (refused for a slice of
  more than one: the storage has one writer).
* `LmdbIndexLoader` builds from sorted runs instead
  (`lux_pipeline.storage.index_build`): `write_runs` writes the rows of
  its slice, and `merge_runs` merges every slice's runs into a new index
  moved into place. The index load manager (process/tasks/index_load_task.py)
  has each worker write one slice of every such source, then merges each
  index once all have finished; ``process()`` is the same with one slice.

``load()`` is the legacy entry point: ``lux load-index`` runs it, whole and
in one worker, for the subclasses that override it (`ViafIndexLoader`,
`WdFileIndexLoader`, ...).
"""

import csv
import logging
import os
import time

from lux_pipeline.config import index_path
from lux_pipeline.progress import Sliced
from lux_pipeline.storage.idmap.lmdb import TabLmdb
from lux_pipeline.storage.index_build import IndexRunWriter, merge_index, runs_dir

logger = logging.getLogger("lux_pipeline")

# LMDB keys are limited to 511 bytes; names at or above this are dropped
MAX_KEY_BYTES = 499
LOG_EVERY = 100000


class IndexLoader(Sliced):
    def __init__(self, config):
        self.config = config
        self.configs = config.get("all_configs")
        self.name = config.get("name", "")
        self.in_cache = config.get("datacache")
        self.namespace = config.get("namespace", "")
        self.in_path = config.get("reconcileDumpPath", None)
        # the named `indexes` block first, then the legacy path keys
        self.out_path = index_path(config, "reconcile_label")
        self.inverse_path = index_path(config, "reconcile_id")
        self.reconciler = config.get("reconciler", None)
        self.acquirer = config.get("acquirer", None)
        self.mapper = config.get("mapper", None)
        self.overwrite = True
        self.records = 0

    # --- storage ---------------------------------------------------------------

    def get_storage(self):
        """``(name_index, equivalents_index)``, either ``None`` when not
        configured. Storage subclasses implement this."""
        raise NotImplementedError(f"{type(self).__name__}.get_storage")

    def open_index_readonly(self, path):
        """An index at `path` opened for reading, for `export`."""
        raise NotImplementedError(f"{type(self).__name__}.open_index_readonly")

    # --- per-record hooks (subclasses override) --------------------------------

    def extract_names(self, rec):
        return self.reconciler.extract_names(rec)

    def extract_uris(self, rec):
        return self.reconciler.extract_uris(rec)

    def acquire_record(self, rec):
        recid = rec["identifier"]
        res = self.acquirer.acquire(recid, store=False)
        return res

    # --- managed component API -------------------------------------------------

    def sliced(self):
        """Whether `prepare` chose one slice of several."""
        return self.max_slice is not None and self.max_slice > 1

    def resolve_components(self):
        """The reconciler, mapper and acquirer, from the config when they
        were not given (a worker's config has them by the time it runs)."""
        if self.reconciler is None:
            self.reconciler = self.config["reconciler"]
        if self.mapper is None:
            self.mapper = self.config["mapper"]
        if self.acquirer is None:
            self.acquirer = self.config["acquirer"]

    def rows(self, want_names=True, want_uris=True):
        """Walk the datacache (this loader's slice of it, after `prepare`);
        ``("names"|"uris", key, recid, type)`` for each name (lower-cased;
        too long ones dropped) and each equivalent URI of each record that
        acquires and has a type. ``self.records`` counts the records read."""
        ttl = self.in_cache.len_estimate() if hasattr(self.in_cache, "len_estimate") else -1
        if self.sliced():
            if ttl and ttl > 0:
                ttl = -(-ttl // self.max_slice)
            records = self.in_cache.iter_records_slice(self.my_slice, self.max_slice)
        else:
            records = self.in_cache.iter_records()
        self.progress(total=ttl if ttl and ttl > 0 else None, completed=0,
                      description=f"{self.name} index")
        n = 0
        self.records = 0
        start = time.time()
        logger.info(f"{self.name}: starting to build indexes")
        for rec in records:
            n += 1
            self.records = n
            self.progress(advance=1)
            res = self.acquire_record(rec)
            if res is None:
                # Mapper might kill it, might not exist, etc
                continue
            recid = rec["identifier"]
            try:
                typ = res["data"]["type"]
            except Exception:
                typ = self.mapper.guess_type(res["data"])
            if not (recid and typ):
                continue
            if want_names:
                for nm in self.extract_names(res["data"]).keys():
                    if not nm:
                        continue
                    if len(nm.encode("utf-8")) < MAX_KEY_BYTES:
                        yield "names", nm.lower(), recid, typ
                    else:
                        logger.warning(f"Dropping name as too long ({len(nm)}>500):\n\t{nm}")
            if want_uris:
                for eq in self.extract_uris(res["data"]):
                    if eq:
                        yield "uris", eq, recid, typ
            if not n % LOG_EVERY:
                durn = time.time() - start
                rate = n / durn if durn else 0
                eta = ttl / rate if rate and ttl > 0 else 0
                logger.info(f"{n} of {ttl} in {int(durn)} = {rate:.0f}/sec -> {eta:.0f} secs")

    def index_records(self, want_names=True, want_uris=True):
        """``(all_names, all_uris)`` from `rows`, as dicts of
        ``key -> [recid, type]``. Collisions (two records sharing a name or
        claiming the same equivalent) keep the smallest recid, so the index
        does not depend on the order the records arrive in."""
        tables = {"names": {}, "uris": {}}
        for which, key, recid, typ in self.rows(want_names, want_uris):
            table = tables[which]
            prev = table.get(key)
            if prev is None or str(recid) < str(prev[0]):
                table[key] = [recid, typ]
        return tables["names"], tables["uris"]

    def process(self, overwrite=True):
        """Build and write the configured indexes. With ``overwrite`` the
        existing entries are cleared first; without it the new entries are
        merged over them. Returns ``{"records", "names", "uris"}`` or
        ``None`` when the source has no index configured."""
        if self.sliced():
            raise ValueError(f"{self.name}: process() builds in one process (the storage has a "
                             f"single writer); got max_slice={self.max_slice}")
        self.overwrite = overwrite
        index, eqindex = self.get_storage()
        if index is None and eqindex is None:
            logger.warning(f"{self.name} has no indexes configured")
            return None
        self.resolve_components()

        if overwrite:
            logger.info(f"{self.name}: clearing existing indexes")
            if index is not None:
                index.clear()
            if eqindex is not None:
                eqindex.clear()

        all_names, all_uris = self.index_records(index is not None, eqindex is not None)

        if index is not None and all_names:
            start = time.time()
            index.update(all_names)
            durn = time.time() - start
            logger.info(f"names insert time: {int(durn)} = {len(all_names) / durn if durn else 0:.0f}/sec")
        if eqindex is not None and all_uris:
            start = time.time()
            eqindex.update(all_uris)
            durn = time.time() - start
            logger.info(f"uris insert time: {int(durn)} = {len(all_uris) / durn if durn else 0:.0f}/sec")
        for idx in (index, eqindex):
            self.close_index(idx)
        records = getattr(self.in_cache, "len_estimate", lambda: -1)()
        return {"records": records, "names": len(all_names), "uris": len(all_uris)}

    @staticmethod
    def close_index(idx):
        """Commit (a store that needs it) and close an index so
        the file is complete and another opener in this process can use
        it."""
        if idx is None:
            return
        for method in ("commit", "close"):
            fn = getattr(idx, method, None)
            if callable(fn):
                try:
                    fn()
                except Exception as e:
                    logger.warning(f"{method}() on index failed: {e}")

    def load(self):
        """Legacy entry point: build the indexes in this process."""
        self.prepare()
        return self.process()

    # --- export ----------------------------------------------------------------

    def export(self):
        """Write each configured index to ``<data_dir>/<name>.csv`` for sharing."""
        for path in (self.out_path, self.inverse_path):
            if not path:
                continue
            idx = self.open_index_readonly(path)
            csvfn = path.rstrip("/").rsplit("/", 1)[-1]
            csvfn = csvfn.replace("lmdb", "csv").replace("sqlite", "csv")
            if not csvfn.endswith(".csv"):
                csvfn += ".csv"
            outfn = os.path.join(self.configs.data_dir, csvfn)
            self.write_csv(idx, outfn)
            self.close_index(idx)

    def write_csv(self, idx, outfn):
        with open(outfn, "w") as csvh:
            writer = csv.writer(csvh, delimiter=",")
            for k, v in idx.items():
                if type(v) == list:
                    writer.writerow([k, "\t".join(v)])
                else:
                    writer.writerow([k, v])


class LmdbIndexLoader(IndexLoader):
    """Indexes in `TabLmdb` files, built from sorted runs
    (`lux_pipeline.storage.index_build`): each slice's rows are written by
    `write_runs`, and `merge_runs` writes each index anew and moves it into
    place, so a failed build leaves the old index as it was."""

    # the index load manager splits this source across its workers
    builds_in_runs = True

    def index_paths(self):
        """``{"names": path, "uris": path}`` for the configured indexes."""
        return {w: p for w, p in (("names", self.out_path), ("uris", self.inverse_path)) if p}

    def write_runs(self, worker=0):
        """Write the rows of this loader's slice as sorted runs beside each
        configured index (`storage.index_build.runs_dir`), as worker
        `worker`. Returns ``{"records", "names", "uris"}`` (rows written),
        or None when no index is configured."""
        paths = self.index_paths()
        if not paths:
            logger.warning(f"{self.name} has no indexes configured")
            return None
        self.resolve_components()
        writers = {w: IndexRunWriter(runs_dir(p), worker) for w, p in paths.items()}
        for which, key, recid, typ in self.rows("names" in writers, "uris" in writers):
            writers[which].add(key, recid, typ)
        out = {"records": self.records, "names": 0, "uris": 0}
        for which, writer in writers.items():
            out[which] = writer.close()["rows"]
        return out

    def merge_runs(self, workers=1, overwrite=True):
        """Merge the runs `workers` workers wrote into each configured
        index (`storage.index_build.merge_index`); ``{"names", "uris"}``
        entries."""
        exp = self.config.get("mapSizeExponent", 30)
        out = {"names": 0, "uris": 0}
        for which, path in self.index_paths().items():
            out[which] = merge_index(path, runs_dir(path), workers, overwrite=overwrite,
                                     map_size=2**exp)["entries"]
        return out

    def process(self, overwrite=True):
        """Build the configured indexes in this process: this loader's rows
        written as runs, then merged into new indexes moved into place. With
        ``overwrite`` the new indexes hold only the new entries; without it
        the existing entries are kept under them. Returns ``{"records",
        "names", "uris"}`` or ``None`` when the source has no index
        configured."""
        if self.sliced():
            raise ValueError(f"{self.name}: process() builds every slice; a slice of "
                             f"{self.max_slice} is write_runs, then merge_runs")
        self.overwrite = overwrite
        written = self.write_runs(worker=0)
        if written is None:
            return None
        merged = self.merge_runs(1, overwrite)
        records = getattr(self.in_cache, "len_estimate", lambda: -1)()
        return {"records": records, **merged}

    def get_storage(self):
        mapExp = self.config.get("mapSizeExponent", 30)
        if self.out_path:
            index = TabLmdb.open(self.out_path, "c", map_size=2**mapExp, readahead=False, writemap=True)
        else:
            index = None
        if self.inverse_path:
            eqindex = TabLmdb.open(
                self.inverse_path,
                "c",
                map_size=2**mapExp,
                readahead=False,
                writemap=True,
            )
        else:
            eqindex = None
        return (index, eqindex)

    def open_index_readonly(self, path):
        return TabLmdb.open(path, "r", readahead=False, writemap=True)

