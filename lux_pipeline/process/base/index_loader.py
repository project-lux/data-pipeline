"""Make a source's reconciliation indexes (docs/artifacts.md, "Source
indexes").

An index is an artifact derived from the source's ``indexes`` block
(`Config.derive_index_artifacts`): ``reconcile_label``, lower-cased names to
``recid\ttype``, and ``reconcile_id``, equivalent URIs to the same. Its
generator, `lux_pipeline.artifacts.indexes.SourceIndex`, drives the source's
index loader, an `IndexLoader` (``indexLoaderClass``).

`IndexLoader` walks the source's datacache (its slice of it, after
``prepare(my_slice, max_slice, ...)``), acquires each record (mapper
applied, nothing stored) and gives ``(which, key, recid, type)`` for each
name and equivalent URI (`rows`): the per-record hooks `acquire_record`,
`extract_names` and `extract_uris` are what a source overrides. `write_runs`
writes them as sorted runs (`lux_pipeline.storage.lmdb.index`), so every
worker writes its slice and the index is merged from them; where several
records give the same key, the smallest recid wins, whatever the order
(compared by its number: `storage.lmdb.index.recid_rank`).
Names longer than `MAX_KEY_BYTES` bytes (`storage/lmdb/base.py`) are
dropped (LMDB keys are limited to 511 bytes).
"""

import logging
import time

from lux_pipeline.progress import Sliced
from lux_pipeline.storage.lmdb.base import MAX_KEY_BYTES
from lux_pipeline.storage.lmdb.index import IndexRunWriter

logger = logging.getLogger("lux_pipeline")

LOG_EVERY = 100000
# what `rows` calls each index's rows
WHICH = {"reconcile_label": "names", "reconcile_id": "uris"}


class IndexLoader(Sliced):
    def __init__(self, config):
        self.config = config
        self.configs = config.get("all_configs")
        self.name = config.get("name", "")
        self.in_cache = config.get("datacache")
        self.namespace = config.get("namespace", "")
        self.reconciler = config.get("reconciler", None)
        self.acquirer = config.get("acquirer", None)
        self.mapper = config.get("mapper", None)
        self.records = 0

    # --- per-record hooks (subclasses override) --------------------------------

    def extract_names(self, rec):
        return self.reconciler.extract_names(rec)

    def extract_uris(self, rec):
        return self.reconciler.extract_uris(rec)

    def acquire_record(self, rec):
        recid = rec["identifier"]
        res = self.acquirer.acquire(recid, store=False)
        return res

    # --- building ----------------------------------------------------------------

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
                    if len(nm.encode("utf-8")) <= MAX_KEY_BYTES:
                        yield "names", nm.lower(), recid, typ
                    else:
                        logger.warning(f"Dropping name as too long "
                                       f"({len(nm.encode('utf-8'))} bytes > {MAX_KEY_BYTES}):\n\t{nm}")
            if want_uris:
                for eq in self.extract_uris(res["data"]):
                    if eq:
                        yield "uris", eq, recid, typ
            if not n % LOG_EVERY:
                durn = time.time() - start
                rate = n / durn if durn else 0
                eta = ttl / rate if rate and ttl > 0 else 0
                logger.info(f"{n} of {ttl} in {int(durn)} = {rate:.0f}/sec -> {eta:.0f} secs")

    def write_runs(self, dirs, worker=0):
        """Write the rows of this loader's slice as sorted runs, those of
        each index into ``dirs[index]`` (``{index name: directory}``), as
        worker `worker`. Returns ``{"records", index: rows written}``."""
        writers = {WHICH[index]: (index, IndexRunWriter(d, worker)) for index, d in dirs.items()}
        if not writers:
            return {"records": 0}
        self.resolve_components()
        for which, key, recid, typ in self.rows("names" in writers, "uris" in writers):
            writers[which][1].add(key, recid, typ)
        out = {"records": self.records}
        for index, writer in writers.values():
            out[index] = writer.close()["rows"]
        return out
