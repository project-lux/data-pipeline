"""`ReconcileManager`: reconcile each selected source's records, one slice
per worker, then the references they lead to, and finish the phase in the
driver. The manager behind `lux reconcile`; replaces `run-reconcile.py`
and `reconcile_parallel.sh`, and the three steps `run-all.sh` runs after
them.

Each worker calls `reconcile_slice` (lux_pipeline.process.phases.reconcile)
with its worker number and the worker count, so every record of every
selected datacache is processed by exactly one worker -- the cache's slice
predicate hashes the key, and every worker sees the same source list --
and the references are claimed from the shared queue. The manager never
touches a record. A run over chosen records (``--recid``) or the baseline
terms (``--baseline``) is one worker, unsliced, as the script ran it: the
phase processes an explicit list in full wherever it is given.

The driver tail, unless skipped, is what `run-all.sh` does between
reconcile and merge, in its order:

1. `IdentityResolver.resolve_identity()`, then `idmap.optimize()`
   (`run-identify.py`), then the map's read-only snapshot
   (`phases/identify.make_snapshot`);
2. `ReferenceManager.merge_metatypes()` (`merge-metatypes.py` and the
   ``mv`` into the data directory);
3. `ReferenceManager.write_done_refs()` and clearing the done-refs queue
   (`manage-data.py --write-refs`).

The same three steps are the commands `lux identify`, `lux metatypes` and
`lux write-refs`, for a run that skipped them.

While the workers run, the driver holds the LMDB files every worker reads
at random in memory (`reconcile_files`, `storage/pinned`): the stores
applied as each record is mapped, the pairs store and the reconcilers'
indexes. Read in once at the start, they were evicted part way through the
phase and their lookups became random disk reads (about 600 major page
faults a second on databox_dev). Released before the tail.

The tail runs only when every worker succeeded, and not at all after a run that
cannot have reconciled everything: ``--no-finish``, ``--my-worker`` (one
slice of many), ``--recid`` or ``--baseline``. Identity resolved from a
fraction of the assertions would rewrite the identity map from a fraction
of the evidence, and delete the YUIDs it no longer saw.

An update's reconcile (``--work-dir DIR``, run by `lux update`) reconciles
the changed records ``DIR/changes.json`` lists, each source's list whole
in one worker (a worker per source, up to the worker count), every one
mapped again from its datacache row (``fresh``: the recordcache's copy is
the old one), then the references they lead to, as a build does; the
assertion logs and metatypes slices go to ``DIR``, never ``temp_dir``, and
the tail never runs (the update's own identify step replaces it). Before
the workers start it lets go of every claim and empties both reference
queues (`clear_reference_queues`), so a rerun after a failed attempt
reconciles the references again rather than finding them done.
"""

import json
import logging
import os

from lux_pipeline.process.base.reconciler import (index_unusable, reconciler_indexes,
                                                   unusable_indexes)
from lux_pipeline.process.identity_resolver import assertions_pattern
from lux_pipeline.process.phases.identify import (make_snapshot, report_lines, resolve_identity,
                                                  vacuum_idmap)
from lux_pipeline.storage.idmap import snapshot
from lux_pipeline.process.phases.reconcile import (new_update_token, reconcile_slice, select_sources,
                                                   write_refs)
from lux_pipeline.process.reference_manager import ReferenceManager, metatypes_pattern
from lux_pipeline.progress import distance_log_path
from lux_pipeline.storage.pinned import pinned
from ._task_manager import TaskManager, remove_stale

logger = logging.getLogger("lux_pipeline")

# The stores read as records are mapped and reconciled: the three applied in
# `Mapper.post_mapping` (entity judgments, rule tables, record fixes) and
# the pairs `GlobalReconciler` reads. Held first, before the indexes: every
# record reads them.
RECONCILE_STORES = ("entity_judgments", "rule_tables", "record_fixes", "pairs")


def reconcile_files(cfgs):
    """The LMDB files a reconcile worker reads at random, in the order to
    hold them in memory (`storage/pinned`): the `RECONCILE_STORES` that
    are configured, then every usable index the reconcilers open
    (`reconciler_indexes`; one missing or out of date is skipped, as the
    workers skip it). Only files that are there."""
    cache = cfgs.artifacts_cache
    out = []
    for name in RECONCILE_STORES:
        if name in (cfgs.artifacts or {}):
            out.extend(cache.file_path(rel) for rel in cache.files(name)
                       if rel.endswith(".lmdb"))
    for source, _which, index, name in reconciler_indexes(cfgs):
        if not index_unusable(cache, name):
            out.append(cfgs.index_path(source, index))
    seen = set()
    return [p for p in out if p and os.path.isfile(p) and not (p in seen or seen.add(p))]


# --baseline only writes assertions; the global terms have no YUIDs until
# identify reads them, and the next reconcile over every slice removes them
# (`clear_stale`). Without them every reference to primary name, alternate
# name, ... is left without an id and merge's final mapper fails.
BASELINE_NEXT = ("--baseline wrote the global terms' assertions but they have no YUIDs yet: "
                 "run `lux identify` now, before any other reconcile or `lux build` "
                 "(which removes assertion files left by an earlier run)")


# what an update's changes step writes in its work directory: the changed
# records reconcile reads (process/update/changes.py)
CHANGES_FILE = "changes.json"


def changed_records(work_dir):
    """``{source: [identifier, ...]}``: the changed records an update's
    ``<work_dir>/changes.json`` lists (``changed``), sources with none
    left out."""
    with open(os.path.join(work_dir, CHANGES_FILE)) as fh:
        data = json.load(fh)
    return {src: list(ids) for src, ids in (data.get("changed") or {}).items() if ids}


class ReconcileManager(TaskManager):
    """Options, read from `args` in ``__init__``: ``recid`` (comma-separated
    identifiers, from one source), ``no_refs``, ``new_token``, ``baseline``,
    ``no_finish`` and ``work_dir`` (an update's, `lux update`)."""

    # an update's work directory (None: not an update's reconcile), and the
    # changed records its changes.json lists, by source
    work_dir = None
    recids_by_source = {}

    def __init__(self, configs, max_workers=0, args=None):
        super().__init__(configs, max_workers, args)
        self.recids = []
        self.no_refs = False
        self.new_token = False
        self.baseline = False
        self.no_finish = False
        self.skip_missing_indexes = False
        self.fresh = False
        self.results = None
        self.finish_stats = None
        # an update's work directory, and the records it lists by source
        self.work_dir = None
        self.recids_by_source = {}
        if args is not None:
            recid = getattr(args, "recid", None)
            if recid:
                self.recids = [r.strip() for r in recid.split(",") if r.strip()]
            self.no_refs = bool(getattr(args, "no_refs", False))
            self.new_token = bool(getattr(args, "new_token", False))
            self.baseline = bool(getattr(args, "baseline", False))
            self.no_finish = bool(getattr(args, "no_finish", False))
            self.skip_missing_indexes = bool(getattr(args, "skip_missing_indexes", False))
            self.fresh = bool(getattr(args, "fresh", False))
            if getattr(args, "work_dir", None):
                self.work_dir = args.work_dir
                self.recids_by_source = changed_records(self.work_dir)
                # the changed records' recordcache rows are the old versions
                self.fresh = True
                self.no_finish = True
                # a worker per source with changed records: each list whole
                # in one worker (the null engine runs worker 0 alone)
                n = max(1, len(self.recids_by_source))
                if getattr(args, "engine", None) == "null":
                    n = 1
                self.max_workers = max(1, min(int(self.max_workers), n))
        if self.unsliced and self.max_workers != 1:
            logger.info(f"one worker for {'--baseline' if self.baseline else '--recid'}, "
                        f"not {self.max_workers}: an explicit record list is not sliced")
            self.max_workers = 1

    @property
    def unsliced(self):
        """True for a run over an explicit record list, which one worker
        does whole: `reconcile_slice` iterates the list wherever it is
        given, so sharing it out would reconcile every record once per
        worker."""
        return bool(self.recids) or self.baseline

    @property
    def hide_idle_workers(self):
        return self.unsliced

    # ----------------------------------------------------------- sources

    def maybe_add(self, which, cfg):
        """An internal or external source; the results group has no
        datacache to reconcile."""
        if which not in ("internal", "external"):
            raise ValueError(f"reconcile applies to internal and external sources, "
                             f"not {cfg['name']}")
        if self.work_dir is not None and cfg["name"] not in self.recids_by_source:
            # an update reconciles only the sources with changed records
            return
        if (which, cfg["name"]) not in self.sources:
            self.sources.append((which, cfg["name"]))

    @property
    def names(self):
        return [name for _, name in self.sources]

    def check(self):
        """What `select_sources` would reject, and reconciliation indexes
        that are not built yet, raised in the driver before any worker
        starts."""
        self.check_indexes()
        if self.baseline:
            return
        if self.work_dir is not None:
            if self.my_slice > -1:
                raise ValueError("--work-dir runs every source's records itself; "
                                 "--my-worker does not apply")
            if self.new_token or self.recids:
                raise ValueError("--work-dir reconciles an update's changed records: "
                                 "not with --new-token or --recid")
            return
        if not self.sources:
            raise ValueError("No source selected")
        if self.recids and len(self.sources) != 1:
            raise ValueError("Can only build individual records from a single source")

    def check_indexes(self):
        """Every reconciler's indexes must be made and up to date
        (`unusable_indexes`): a missing one used to fail every worker on its
        first record, and an old one matched against last year's records.
        With ``--skip-missing-indexes`` the run goes on without them, said
        once here and by each worker."""
        unusable = unusable_indexes(self.configs)
        if not unusable:
            return
        lines = [f"  {name}: {why} (lux artifact --type {name})"
                 for _source, _which, name, why in unusable]
        if self.skip_missing_indexes:
            logger.warning("reconciling without the indexes missing or out of date "
                           "(--skip-missing-indexes):\n" + "\n".join(lines))
            return
        names = ",".join(name for _s, _w, name, _why in unusable)
        raise ValueError(
            "reconciliation indexes missing or out of date:\n" + "\n".join(lines) + "\n"
            f"Make them (after downloading and loading those sources) with "
            f"lux artifact --type {names}, or rerun with --skip-missing-indexes "
            f"to reconcile without them (fewer matches: a partial build)")

    # ----------------------------------------------------------- workers

    def slice_for(self, n):
        """``(my_slice, max_slice)`` for worker `n`: its share of every
        datacache, or ``(-1, -1)`` -- unsliced, as the script ran them --
        for a record list or the baseline."""
        if self.unsliced:
            return -1, -1
        return n, self.max_workers

    def _distributed(self, n, cfgs, progress):
        """Worker `n`'s slice of every selected source, then its share of
        the references. Returns the phase's ``{"records", "references"}``
        summaries."""
        idmap = cfgs.get_idmap()
        networkmap = cfgs.instantiate_map("networkmap")["store"]
        to_do = select_sources(cfgs, names=self.names, baseline=self.baseline, recids=self.recids)
        my_slice, max_slice = self.slice_for(n)
        distance_log = distance_log_path(self.prefix, n) if self.prefix else None
        in_work_dir = {}
        if self.work_dir is not None:
            # this worker's sources, each with its changed records whole: a
            # list per source is select_sources' one-source --recid form
            # once per source (the phase walks a list wherever it is given)
            mine = self.names[n::self.max_workers]
            to_do = []
            for name in mine:
                to_do.extend(select_sources(cfgs, names=[name],
                                            recids=self.recids_by_source[name]))
            in_work_dir = {"work_dir": self.work_dir}
        return reconcile_slice(cfgs, idmap, networkmap, to_do, my_slice=my_slice, max_slice=max_slice,
                               do_references=not self.no_refs, progress=progress,
                               distance_log=distance_log,
                               skip_missing_indexes=self.skip_missing_indexes,
                               fresh=self.fresh, **in_work_dir)

    # ----------------------------------------------------------- driver

    def why_not_finish(self):
        """Why the finishing steps are skipped after this run, or ``None``
        when they should run."""
        if self.work_dir is not None:
            return "an update's reconcile (--work-dir): lux update's identify step follows"
        if self.no_finish:
            return "--no-finish"
        if self.my_slice > -1:
            return f"--my-worker {self.my_slice} is one slice of {self.max_workers}"
        if self.recids:
            return "--recid reconciles chosen records only"
        if self.baseline:
            return "--baseline only pre-populates the global terms"
        return None

    def clear_stale(self):
        """Before a run over every slice: the ``metatypes-*.json`` slice
        files under ``temp_dir``, which the finish (or ``lux metatypes``)
        would merge into this build's, the ``assertions-*.tsv`` an identify
        that failed kept (a slice this run does not have would otherwise be
        read with this run's). A single slice, ``--recid`` or ``--baseline``
        run leaves them: they may be another run's."""
        if self.work_dir is not None:
            # an earlier attempt at this update's reconcile; never temp_dir's
            return remove_stale(metatypes_pattern(self.configs, self.work_dir),
                                assertions_pattern(self.configs, self.work_dir))
        if self.my_slice > -1 or self.recids or self.baseline:
            return 0
        return remove_stale(metatypes_pattern(self.configs), assertions_pattern(self.configs))

    def release_claims(self):
        """Before a run over every slice: let go of references a worker of
        an earlier run claimed and never finished (it stopped), which would
        otherwise stay claimed and never be done. Not for one slice: the
        others may be running. Returns how many."""
        if self.my_slice > -1 or self.recids or self.baseline or self.no_refs:
            return 0
        try:
            store = self.configs.instantiate_map("all_refs")["store"]
        except Exception as e:
            logger.warning(f"Could not open all_refs to let go of old claims: {e}")
            return 0
        release = getattr(store, "release_claims", None)
        n = release() if callable(release) else 0
        if n:
            logger.warning(f"all_refs: {n} references an earlier run claimed and never "
                           f"finished are back in the queue")
        return n

    def clear_reference_queues(self):
        """Let go of every claim (`release_claims`, as a full run does) and
        empty both reference queues, ``all_refs`` and ``done_refs`` (as
        ``lux clear --refs``): what an update does before its reconcile, so
        every reference its changed records lead to is queued and done
        again, and none a build left behind is. Returns how many claims
        were let go of."""
        n = self.release_claims()
        for name in ("all_refs", "done_refs"):
            store = self.configs.instantiate_map(name)["store"]
            store.clear()
            logger.info(f"{name} emptied")
        return n

    def process(self, engine="mp", prefix=None, view=None):
        """Check the selection, mint the token if asked, clear what an
        earlier run left, run every worker, then finish the phase unless
        this run cannot have reconciled everything. Returns the workers'
        results."""
        if self.work_dir is not None:
            if not self.sources:
                logger.info(f"no changed records in {self.work_dir}: nothing to reconcile")
                self.results = []
                return self.results
            self.check()
            self.clear_stale()
            self.clear_reference_queues()
            logger.info(f"reconciling {sum(len(v) for v in self.recids_by_source.values())} "
                        f"changed record(s) of {len(self.sources)} source(s) over "
                        f"{self.max_workers} worker(s); files in {self.work_dir}")
            self.results = super().process(engine, prefix, view)
            logger.info(f"Not finishing the phase ({self.why_not_finish()})")
            return self.results
        self.check()
        self.clear_stale()
        self.release_claims()
        if self.new_token:
            new_update_token(self.configs, self.configs.get_idmap())
        # not for a few chosen records: reading gigabytes in is the slow part
        files = [] if self.recids else reconcile_files(self.configs)
        with pinned(files, "reconcile: stores and indexes"):
            self.results = super().process(engine, prefix, view)
        skip = self.why_not_finish()
        if skip:
            logger.info(f"Not finishing the phase ({skip}): identify, metatypes and "
                        f"write-refs are left to run separately")
            if self.baseline:
                logger.warning(BASELINE_NEXT)
        else:
            self.finish()
        return self.results

    def finish(self):
        """The driver tail, in `run-all.sh`'s order: resolve identity,
        vacuum the map and make its snapshot, merge the metatypes, write the referenced URIs and
        clear the queue. Returns ``{"identify": <resolver stats>,
        "metatypes": <keys>}``, also kept as ``finish_stats``."""
        cfgs = self.configs
        idmap = cfgs.get_idmap()

        logger.info("Resolving the identity map from the assertions")
        stats = resolve_identity(cfgs, idmap)
        for line in report_lines(stats):
            logger.info(line)
        # The map has just been rewritten member by member and nothing else
        # vacuums it; merge is the phase that pays for the litter
        if hasattr(idmap, "optimize"):
            logger.info("Vacuuming the identity map")
        vacuum_idmap(idmap)
        logger.info("Making the idmap snapshot")
        make_snapshot(cfgs, idmap)

        # write-refs only reads the map: the snapshot just made, else live
        ref_mgr = ReferenceManager(cfgs, snapshot.reader(cfgs, idmap, "write-refs", quiet=True))
        logger.info("Merging metatypes")
        metatypes = ref_mgr.merge_metatypes()
        logger.info("Writing the referenced URIs")
        path = write_refs(cfgs, idmap, ref_mgr)
        logger.info(f"Wrote {path}")
        logger.info("Done, ready to merge")

        self.finish_stats = {"identify": stats, "metatypes": len(metatypes)}
        return self.finish_stats
