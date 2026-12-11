"""`IndexLoadManager`: build each selected source's reconciliation indexes.
The manager behind `lux load-index`; replaces `manage-data.py
--load-index`.

Two kinds of source:

* **Sliced**: an index loader that builds from sorted runs
  (`LmdbIndexLoader`, `builds_in_runs`, not overriding ``load()``). Every
  worker reads its slice of every such source's datacache and writes runs
  (``prepare(n, max_workers, ...)``, then `write_runs`); when the workers
  have finished, the driver merges each index from its runs into a new
  file moved into place, several indexes at once (`merge_all`). LMDB has
  one writer per file, but only the merge writes.
* **Whole**: any other loader, including one overriding the legacy
  ``load()`` with no arguments (viaf, wikidata: they read the files their
  ``lux load`` left), built in one worker: worker `n` takes every
  ``max_workers``-th whole source, ``prepare(0, 1, ...)`` then
  ``process(overwrite)`` or ``load()``.

With only whole sources, ``max_workers`` is capped at their number. A
source that fails is logged and counted and the rest carry on; a sliced
source whose slice failed is not merged (its runs are incomplete), and is
counted once, at the merge. `--my-worker` (or the null engine with more
than one worker) writes one slice's runs and merges nothing; when every
slice is done, the same command with ``--merge-only`` merges them.
"""

import inspect
import logging
import os
import shutil
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context

from lux_pipeline.process.base.index_loader import IndexLoader
from lux_pipeline.storage.index_build import merge_index, runs_dir
from ._task_manager import TaskManager

logger = logging.getLogger("lux_pipeline")


def overrides_load(ldr):
    """True when the loader's class replaces the base ``load()``."""
    return getattr(type(ldr), "load", None) is not IndexLoader.load


def takes_no_arguments(fn):
    try:
        params = inspect.signature(fn).parameters.values()
    except (TypeError, ValueError):
        return False
    return all(p.default is not p.empty or p.kind in (p.VAR_POSITIONAL, p.VAR_KEYWORD)
               for p in params)


def builds_in_runs(ldr):
    """True when the loader builds from sorted runs, so its source is split
    across the workers."""
    return bool(getattr(ldr, "builds_in_runs", False)) and not overrides_load(ldr)


def _merge(job):
    """One index's merge, in a process of the driver's pool."""
    source, which, path, workers, overwrite, map_size = job
    return source, which, merge_index(path, runs_dir(path), workers, overwrite=overwrite,
                                      map_size=map_size)


class IndexLoadManager(TaskManager):
    """Options, read from `args` in ``__init__``: ``overwrite``
    (``--no-overwrite`` clears it; existing index entries are then kept
    under the new ones) and ``merge_only`` (merge the runs earlier
    ``--my-worker`` runs wrote)."""

    hide_idle_workers = True

    def __init__(self, configs, max_workers=0, args=None):
        super().__init__(configs, max_workers, args)
        self.overwrite = True
        self.merge_only = False
        self.results = None
        self.merged = None
        # (sliced, whole), split on the driver: workers have no configs
        # until they run, and read it from the pickled manager
        self._split = None
        if args is not None:
            self.overwrite = bool(getattr(args, "overwrite", True))
            self.merge_only = bool(getattr(args, "merge_only", False))

    # ----------------------------------------------------------- sources

    def maybe_add(self, which, cfg):
        ldr = cfg.get("indexLoader")
        if isinstance(ldr, IndexLoader) and (which, cfg["name"]) not in self.sources:
            self.sources.append((which, cfg["name"]))

    def loader(self, which, name, cfgs=None):
        return getattr(cfgs or self.configs, which)[name]["indexLoader"]

    def split_sources(self):
        """``(sliced, whole)``: the sources whose loaders build from runs,
        and the rest. Set on the driver before the workers start."""
        sliced, whole = [], []
        for which, name in self.sources:
            (sliced if builds_in_runs(self.loader(which, name)) else whole).append((which, name))
        return sliced, whole

    def my_sources(self, n):
        """Worker `n`'s whole sources."""
        return self.whole[n::self.max_workers]

    def idle_workers(self):
        if self.sliced:
            return range(0)
        return range(len(self.whole), self.max_workers)

    @property
    def sliced(self):
        if self._split is None:
            self._split = self.split_sources()
        return self._split[0]

    @property
    def whole(self):
        if self._split is None:
            self._split = self.split_sources()
        return self._split[1]

    # ----------------------------------------------------------- driver

    def runs_dirs(self):
        """``[(source, which, path)]`` of every index of the sliced sources."""
        out = []
        for group, name in self.sliced:
            for which, path in self.loader(group, name).index_paths().items():
                out.append((name, which, path))
        return out

    def clear_runs(self):
        """Before a run over every slice: the runs an earlier attempt left
        (with more workers, its higher slices would be merged in)."""
        removed = 0
        for _, _, path in self.runs_dirs():
            if os.path.isdir(runs_dir(path)):
                shutil.rmtree(runs_dir(path))
                removed += 1
        if removed:
            logger.info(f"removed the runs of {removed} earlier, unmerged index build(s)")
        return removed

    def merge_all(self):
        """The driver tail: merge each sliced source's indexes from the runs
        every worker wrote, several at once. A source with an index that
        cannot be merged (a slice failed) is counted as failed."""
        jobs = []
        for group, name in self.sliced:
            ldr = self.loader(group, name)
            exp = ldr.config.get("mapSizeExponent", 30)
            for which, path in ldr.index_paths().items():
                jobs.append((name, which, path, self.max_workers, self.overwrite, 2**exp))
        merged = {name: {"names": 0, "uris": 0, "failed": False} for _, name in self.sliced}
        if not jobs:
            self.merged = merged
            return merged

        def record(job, result=None, error=None):
            name, which = job[0], job[1]
            if error is not None:
                logger.error(f"{name}: merging its {which} index failed: "
                             f"{type(error).__name__}: {error}")
                merged[name]["failed"] = True
                return
            merged[name][which] = result["entries"]
            logger.info(f"{name}: {which} index merged from {result['runs']} runs, "
                        f"{result['entries']:,} entries")

        pool_size = min(len(jobs), max(self.max_workers, 1))
        logger.info(f"merging {len(jobs)} index(es), {pool_size} at a time")
        if pool_size == 1:
            for job in jobs:
                try:
                    record(job, _merge(job)[2])
                except Exception as e:
                    record(job, error=e)
        else:
            with ProcessPoolExecutor(pool_size, mp_context=get_context("spawn")) as pool:
                futures = [(job, pool.submit(_merge, job)) for job in jobs]
                for job, fut in futures:
                    try:
                        record(job, fut.result()[2])
                    except Exception as e:
                        record(job, error=e)
        self.merged = merged
        return merged

    def process(self, engine="mp", prefix=None, view=None):
        if not self.sources:
            raise RuntimeError("nothing to index: none of the selected sources has an indexLoader")
        self._split = self.split_sources()
        if self.merge_only:
            self.results = []
            self.merge_all()
            return self.results
        if not self.sliced and self.max_workers > len(self.whole):
            logger.info(f"{len(self.whole)} source(s) to index: using "
                        f"{len(self.whole)} of {self.max_workers} workers")
            self.max_workers = len(self.whole)
        one_slice = self.my_slice > -1 or (engine == "null" and self.max_workers > 1)
        if not one_slice:
            self.clear_runs()
        self.results = super().process(engine, prefix, view)
        if self.sliced:
            if one_slice:
                logger.info(f"worker {max(self.my_slice, 0)} of {self.max_workers}: index runs "
                            f"written; when every slice is done, merge them with the same "
                            f"command and --merge-only")
            else:
                self.merge_all()
        return self.results

    def summary(self):
        out = {"sources": 0, "names": 0, "uris": 0, "failed": 0}
        for r in self.results or []:
            if isinstance(r, dict):
                for k in out:
                    out[k] += r.get(k, 0)
        for counts in (self.merged or {}).values():
            if counts["failed"]:
                out["failed"] += 1
            else:
                out["sources"] += 1
                out["names"] += counts["names"]
                out["uris"] += counts["uris"]
        return out

    # ----------------------------------------------------------- workers

    def _build_one(self, ldr, progress):
        """Build one whole source's indexes; the loader's result dict, or None."""
        # the loader is the only writer of its files whatever worker runs it
        ldr.prepare(0, 1, progress=progress)
        if overrides_load(ldr):
            if not takes_no_arguments(ldr.load):
                raise TypeError(f"{type(ldr).__name__}.load() needs arguments; "
                                "it is not a managed index build")
            return ldr.load()
        return ldr.process(overwrite=self.overwrite)

    def _distributed(self, n, cfgs, progress):
        counts = {"sources": 0, "names": 0, "uris": 0, "failed": 0}
        for which, src in self.sliced:
            ldr = self.loader(which, src, cfgs)
            progress(phase="index", description=src)
            try:
                ldr.prepare(n, self.max_workers, progress=progress)
                written = ldr.write_runs(worker=n)
            except Exception as e:
                # counted at the merge, which finds this slice unfinished
                logger.error(f"{src}: index slice {n} failed: {type(e).__name__}: {e}",
                             exc_info=True)
                continue
            if written:
                logger.info(f"{src}: slice {n} of {self.max_workers}: {written['records']:,} "
                            f"records, {written['names']:,} name and {written['uris']:,} uri rows")
        mine = self.my_sources(n)
        if not mine and not self.sliced:
            logger.debug(f"worker {n}: nothing to index")
            return counts
        for which, src in mine:
            ldr = self.loader(which, src, cfgs)
            progress(phase="index", description=src)
            try:
                result = self._build_one(ldr, progress)
            except Exception as e:
                logger.error(f"{src}: index build failed in worker {n}: "
                             f"{type(e).__name__}: {e}", exc_info=True)
                counts["failed"] += 1
                continue
            counts["sources"] += 1
            if isinstance(result, dict):
                counts["names"] += result.get("names", 0) or 0
                counts["uris"] += result.get("uris", 0) or 0
            logger.info(f"{src}: indexes built in worker {n}")
        return counts
