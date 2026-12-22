"""`IndexManager`: make source index artifacts across every worker
(docs/artifacts.md, "Source indexes", "Making them in parallel").

``lux artifact`` hands it the index artifacts it is asked to make
(``<source>.<index>``). The driver plans each: its source, which index, a
temporary directory beside where its file goes (``.tmp-<name>-*`` under
``<indexes_dir>/artifacts``) and whether its loader builds in runs.

* **In runs** (the loader reads the datacache: `IndexLoader.builds_in_runs`):
  every worker reads its slice of the source's datacache once and writes
  sorted runs for each of that source's indexes being made
  (`artifacts.indexes.write_slice`). When the workers have finished, the
  driver merges each index from its runs into one file, several indexes at
  once in a process pool (`merge_slices`, which also takes the file's md5).
* **Whole** (an index loader that reads files of its own,
  ``builds_in_runs = False``): worker `n` takes every ``max_workers``-th
  such source and writes its indexes whole (`build_whole`).
* **From a load's rows** (an index the source's loader writes as it loads:
  wikidata's and VIAF's ``reconcile_id``, `artifacts.indexes.load_fed`): no
  worker; the driver merges the newest complete set of rows with the
  others (`merge_rows`; the rows stay), and the entry's ``from`` names the
  load.

Each index made is then published with `ArtifactCache.set` (its rows
checked against its ``maxShrink``, the file moved into place, its manifest
entry written); one that fails leaves the index there was as it was. The
temporary directories go, whatever happens. The null engine runs one
worker, so it makes everything in one process.
"""

import logging
import os
import shutil
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context

from lux_pipeline.artifacts.base import ArtifactError
from lux_pipeline.artifacts.cache import source_group
from lux_pipeline.artifacts.indexes import (build_whole, builds_in_runs, latest_load_rows,
                                            load_fed, loader_class, rows_made_from, runs_dir,
                                            source_loader, write_slice)
from lux_pipeline.storage.lmdb.index_build import merge_index
from ._task_manager import TaskManager, WorkerFailed

logger = logging.getLogger("lux_pipeline")


def _merge(job):
    """One index's merge, in a process of the driver's pool: from the
    workers' runs, which go, or a load's rows, which stay."""
    name, path, directory, workers, map_size, remove = job
    return name, merge_index(path, directory, workers, map_size=map_size, remove_runs=remove)


class IndexManager(TaskManager):
    """`names` are the index artifacts to make; `force` passes
    ``maxShrink`` (`ArtifactCache.set`)."""

    def __init__(self, configs, max_workers=0, args=None, names=(), force=False):
        super().__init__(configs, max_workers, args)
        self.names = list(names)
        self.force = force
        # {name: {"source", "index", "tmp", "rel", "map_size", "how", "rows"}}
        # (how: "runs", "whole" or "rows"): set on the driver, read by the
        # workers from the pickled manager
        self.plans = {}
        self.made = []
        self.failed = {}

    # ----------------------------------------------------------- planning

    def plan(self, cache):
        """Plan each of `names`, or count it failed (a source not configured
        or not loaded, no index loader, no complete rows from a load)."""
        for name in self.names:
            rows = None
            try:
                gen = cache.generator(name)
                rec = cache.record(name)
                source = rec["derived_from"]
                cfg = getattr(self.configs, source_group(self.configs, source))[source]
                if load_fed(cfg, rec["index"]):
                    rows = latest_load_rows(self.configs, source, rec["index"])
                    if rows is None:
                        raise ArtifactError(gen.blockers()[0])
                    how = "rows"
                else:
                    how = "runs" if builds_in_runs(loader_class(cfg)) else "whole"
            except (ArtifactError, KeyError, TypeError) as e:
                self.fail(name, e)
                continue
            rel = cache.files(name)[0]
            os.makedirs(cache.lmdb_directory, exist_ok=True)
            tmp = tempfile.mkdtemp(prefix=f".tmp-{name}-{os.getpid()}-", dir=cache.lmdb_directory)
            self.plans[name] = {"source": source, "index": rec["index"], "tmp": tmp, "rel": rel,
                                "map_size": 2 ** int(rec.get("mapExponent") or 30),
                                "how": how, "rows": rows}
        return self.plans

    def fail(self, name, error):
        logger.error(f"index {name} not made: {type(error).__name__}: {error}")
        self.failed[name] = f"{type(error).__name__}: {error}"

    def out_path(self, plan):
        return os.path.join(plan["tmp"], plan["rel"])

    def by_source(self, how):
        """``[(source, [name])]`` of the plans made `how` (``runs``,
        ``whole``), in the order they were asked for."""
        out = {}
        for name, plan in self.plans.items():
            if plan["how"] == how:
                out.setdefault(plan["source"], []).append(name)
        return list(out.items())

    # ----------------------------------------------------------- workers

    def _distributed(self, n, cfgs, progress):
        """Worker `n`: its slice of every source built in runs, then its share
        of the whole ones. ``{"made": {name: {"entries", "md5"}}, "failed":
        {name: why}}`` for the whole ones; a slice that fails leaves no done
        marker, so its index fails at the merge."""
        out = {"made": {}, "failed": {}}
        for source, names in self.by_source("runs"):
            progress(phase="index", description=source)
            try:
                ldr = source_loader(cfgs, source)
                dirs = {self.plans[nm]["index"]: runs_dir(self.plans[nm]["tmp"]) for nm in names}
                written = write_slice(ldr, dirs, n, self.max_workers, progress)
            except Exception as e:
                logger.error(f"{source}: index slice {n} failed: {type(e).__name__}: {e}",
                             exc_info=True)
                continue
            logger.info(f"{source}: slice {n} of {self.max_workers}: "
                        f"{written.get('records', 0):,} records, " + ", ".join(
                            f"{written.get(self.plans[nm]['index'], 0):,} "
                            f"{self.plans[nm]['index']} rows" for nm in names))
        for source, names in self.by_source("whole")[n::self.max_workers]:
            progress(phase="index", description=source)
            try:
                ldr = source_loader(cfgs, source)
                plans = {self.plans[nm]["index"]: nm for nm in names}
                paths = {idx: self.out_path(self.plans[nm]) for idx, nm in plans.items()}
                built = build_whole(ldr, paths, self.plans[names[0]]["map_size"], progress)
            except Exception as e:
                logger.error(f"{source}: indexes not built in worker {n}: "
                             f"{type(e).__name__}: {e}", exc_info=True)
                out["failed"].update({nm: f"{type(e).__name__}: {e}" for nm in names})
                continue
            out["made"].update({plans[idx]: result for idx, result in built.items()})
        return out

    # ----------------------------------------------------------- driver

    def merge_all(self):
        """Merge each index built in runs or from a load's rows, several at
        once; ``{name: {"entries", "md5"}}`` of those merged, the rest
        counted failed."""
        jobs = []
        for name, plan in self.plans.items():
            if plan["how"] == "runs":
                jobs.append((name, self.out_path(plan), runs_dir(plan["tmp"]), self.max_workers,
                             plan["map_size"], True))
            elif plan["how"] == "rows":
                directory, record = plan["rows"]
                jobs.append((name, self.out_path(plan), directory, record["slices"],
                             plan["map_size"], False))
        merged = {}
        if not jobs:
            return merged
        pool_size = min(len(jobs), max(self.max_workers, 1))
        logger.info(f"merging {len(jobs)} index(es), {pool_size} at a time")
        if pool_size == 1:
            outcomes = []
            for job in jobs:
                try:
                    outcomes.append((job, _merge(job)[1], None))
                except Exception as e:
                    outcomes.append((job, None, e))
        else:
            with ProcessPoolExecutor(pool_size, mp_context=get_context("spawn")) as pool:
                futures = [(job, pool.submit(_merge, job)) for job in jobs]
                outcomes = []
                for job, fut in futures:
                    try:
                        outcomes.append((job, fut.result()[1], None))
                    except Exception as e:
                        outcomes.append((job, None, e))
        for job, result, error in outcomes:
            if error is not None:
                self.fail(job[0], error)
            else:
                merged[job[0]] = result
                logger.info(f"index {job[0]}: merged from {result['runs']} runs, "
                            f"{result['entries']:,} entries")
        return merged

    def publish(self, cache, built, seconds):
        """`ArtifactCache.set` each index built."""
        for name, result in built.items():
            plan = self.plans[name]
            try:
                cache.set(name, {plan["rel"]: (self.out_path(plan), result["entries"])},
                          seconds=seconds, force=self.force, md5s={plan["rel"]: result["md5"]},
                          made_from=rows_made_from(plan["rows"]) if plan["rows"] else None)
            except Exception as e:
                self.fail(name, e)
                continue
            self.made.append(name)

    def process(self, cache, engine="mp", prefix=None, view=None):
        """Make every index of `names`; returns ``{"made", "failed"}``."""
        if self.my_slice > -1:
            raise ValueError("index artifacts are made over every worker at once; "
                             "--my-worker does not apply")
        start = time.time()
        try:
            self.plan(cache)
            if not self.plans:
                return self.summary()
            whole = self.by_source("whole")
            if engine == "null":
                # the null engine runs worker 0 only
                self.max_workers = 1
            elif not self.by_source("runs"):
                self.max_workers = max(1, min(self.max_workers, len(whole)))
            logger.info(f"making {len(self.plans)} index(es): {', '.join(self.plans)}")
            results = []
            if whole or self.by_source("runs"):
                logger.info(f"over {self.max_workers} worker(s)")
                try:
                    results = super().process(engine, prefix, view) or []
                except WorkerFailed as e:
                    logger.error(f"index workers failed: {e}")
            built = {}
            for r in results:
                if isinstance(r, dict):
                    built.update(r.get("made", {}))
                    for name, why in r.get("failed", {}).items():
                        self.failed[name] = why
            for name, plan in self.plans.items():
                if plan["how"] == "whole" and name not in built and name not in self.failed:
                    self.failed[name] = "its worker did not finish"
            built.update(self.merge_all())
            self.publish(cache, built, time.time() - start)
        finally:
            for plan in self.plans.values():
                shutil.rmtree(plan["tmp"], ignore_errors=True)
        return self.summary()

    def summary(self):
        return {"made": list(self.made), "failed": dict(self.failed)}
