"""`MergeManager`: merge each selected source's records, one slice per
worker, then rebuild the clusters the references pass owns. The manager
behind `lux merge`; replaces `run-merge.py` and `merge_parallel.sh`.

Each worker calls `merge_slice` (lux_pipeline.process.phases.merge) with
its worker number and the worker count, and runs the real `select_sources`
against its own configuration, so every worker sees the same source list.
Both of the phase's loops depend on that: the records loop takes the
records whose key hashes to its slice, and the references loop takes every
``max_workers``-th line of ``reference_uris.txt`` and leaves a cluster to
the records loop when a selected source owns it (`claim_member`). So every
record, and every referenced cluster, is built by exactly one worker. The
manager never touches a record.

A run over chosen records (``--recid``) is one worker, unsliced, as the
script ran it -- the phase processes an explicit list in full wherever it
is given -- and skips the references pass, which would otherwise rebuild
every referenced cluster in the file in that one process.

Before any worker starts, the driver checks what every worker would
otherwise find missing only on its own: the update token, and
``<temp_dir>/reference_uris.txt`` when the references pass runs (``lux
write-refs`` writes it). A missing ``<data_dir>/metatypes.json`` is only
warned about: the final mapper carries on without metatypes.

Then it makes sure the workers can read the idmap's snapshot
(`prepare_snapshot`, `lux_pipeline.storage.idmap.snapshot`): identify
normally made it; when it is missing or stale (the map written since, a new
token) the driver makes it, about 9 minutes on the 52M-row map against the
hours of Postgres reads it saves. While the workers run the driver holds the
file in memory (`storage/lmdb/pinned`: read in once, then locked), or the
lookups that land on pages the kernel evicted are random disk reads again:
611 us against 1.7 us, measured. ``--live-idmap`` reads Postgres instead. Not for ``--recid`` or
one ``--my-worker`` slice, which use a snapshot that is there and never make
one. A worker that cannot open it reads the live map, with a warning.

There is no driver tail: tagging the portals is ``lux portal`` (``lux
build``'s portal phase).

An update's merge (``--work-dir DIR``, run by `lux update`) builds the
clusters the update affected (`lux_pipeline.process.update.merge`): the
driver works them out from what the update's earlier steps left in
``DIR`` and the live idmap, and writes ``DIR/to_merge.txt`` and the
references pass's ``DIR/reference_uris.txt``; ``temp_dir``'s is neither
read nor written. Each worker then calls `merge_slice` as a build's
workers do, through its two loops' own inputs: for each source with
internally based clusters, its share of that source's record list (worker
n records n, n + workers, ...; the ``--recid`` path, one source a call),
then the references pass over its share of ``DIR/reference_uris.txt``
(`merge_slice(work_dir=)`), in the last of those calls. Always the live
idmap (identify has just written it; there is no snapshot of it).
"""

import logging
import os

from lux_pipeline.process.phases.merge import merge_slice, read_update_token, select_sources
from lux_pipeline.process.reference_manager import references_path
from lux_pipeline.storage.idmap import snapshot
from lux_pipeline.storage.lmdb.pinned import pinned
from ._task_manager import TaskManager

logger = logging.getLogger("lux_pipeline")


class MergeManager(TaskManager):
    """Options, read from `args` in ``__init__``: ``recid`` (comma-separated
    identifiers, from one source), ``no_refs``, ``only_refs``, ``resume``,
    ``live_idmap`` and ``work_dir`` (an update's, `lux update`)."""

    # an update's work directory (None: not an update's merge), and the
    # internal records to build from, by source, set by `plan`
    work_dir = None
    recids_by_source = {}
    plan_result = None

    def __init__(self, configs, max_workers=0, args=None):
        super().__init__(configs, max_workers, args)
        self.recids = []
        self.no_refs = False
        self.only_refs = False
        self.resume = False
        self.live_idmap = False
        # one --my-worker slice of a larger run: never makes the snapshot,
        # since every slice would make it at once
        self.my_worker = -1
        self.results = None
        self.work_dir = None
        self.recids_by_source = {}
        self.plan_result = None
        if args is not None:
            recid = getattr(args, "recid", None)
            if recid:
                self.recids = [r.strip() for r in recid.split(",") if r.strip()]
            self.no_refs = bool(getattr(args, "no_refs", False))
            self.only_refs = bool(getattr(args, "only_refs", False))
            self.resume = bool(getattr(args, "resume", False))
            self.live_idmap = bool(getattr(args, "live_idmap", False))
            my_worker = getattr(args, "my_worker", -1)
            self.my_worker = my_worker if isinstance(my_worker, int) else -1
            if getattr(args, "work_dir", None):
                self.work_dir = args.work_dir
                # identify has just written the map: never a snapshot
                self.live_idmap = True
                # the null engine runs worker 0 alone, so one
                if getattr(args, "engine", None) == "null":
                    self.max_workers = 1
        if self.recids and self.max_workers != 1:
            logger.info(f"one worker for --recid, not {self.max_workers}: an explicit "
                        f"record list is not sliced")
            self.max_workers = 1

    @property
    def unsliced(self):
        """True for a run over an explicit record list, which one worker
        does whole: `merge_slice` iterates the list wherever it is given,
        so sharing it out would merge every record once per worker."""
        return bool(self.recids)

    @property
    def hide_idle_workers(self):
        return self.unsliced

    @property
    def do_references(self):
        """Whether the references pass runs: not for ``--no-refs``, and not
        for ``--recid``, where it would be the whole file in one process."""
        return not (self.no_refs or self.recids)

    # ----------------------------------------------------------- sources

    def maybe_add(self, which, cfg):
        """An internal or external source; the results group has no
        recordcache to merge. An update's merge takes internal sources
        only (its list says which records)."""
        if which not in ("internal", "external"):
            raise ValueError(f"merge applies to internal and external sources, "
                             f"not {cfg['name']}")
        if self.work_dir is not None and which != "internal":
            return
        if (which, cfg["name"]) not in self.sources:
            self.sources.append((which, cfg["name"]))

    @property
    def names(self):
        return [name for _, name in self.sources]

    def check(self):
        """What the workers would find wrong, raised in the driver before
        any starts: the selection `select_sources` would reject, an
        unreadable update token, and no ``reference_uris.txt`` for the
        references pass. A missing ``metatypes.json`` is a warning. An
        update's merge (`work_dir`): `check_work_dir`."""
        if self.work_dir is not None:
            return self.check_work_dir()
        if self.only_refs:
            if self.recids:
                raise ValueError("--recid and --only-refs together merge nothing")
            if self.no_refs:
                raise ValueError("--no-refs and --only-refs together merge nothing")
        else:
            if not self.sources:
                raise ValueError("No source selected")
            if self.recids and len(self.sources) != 1:
                raise ValueError("Can only build individual records from a single source")
        cfgs = self.configs
        try:
            read_update_token(cfgs)
        except OSError as e:
            raise ValueError(f"No update token ({e}); 'lux new-token' writes one") from e
        refs = references_path(cfgs)
        if self.do_references and not os.path.exists(refs):
            raise ValueError(f"No {refs} for the references pass: run 'lux write-refs' first "
                             f"(or 'lux reconcile' without --no-finish), or pass --no-refs")
        metatypes = os.path.join(cfgs.data_dir, "metatypes.json")
        if not os.path.exists(metatypes):
            logger.warning(f"No {metatypes}: the merged records will have no metatypes "
                           f"('lux metatypes' writes it after reconcile)")
        if self.recids and not self.no_refs:
            logger.info("Not running the references pass for --recid")

    def check_work_dir(self):
        """`check` for an update's merge: the options that choose records
        refused (its list chooses them), the update token, and, once `plan`
        has written it, the work directory's ``reference_uris.txt``."""
        if self.my_worker > -1:
            raise ValueError("--work-dir runs every slice itself; --my-worker does not apply")
        if self.recids or self.only_refs or self.no_refs or self.resume:
            raise ValueError("--work-dir merges the clusters an update affected: not with "
                             "--recid, --only-refs, --no-refs or --resume")
        cfgs = self.configs
        try:
            read_update_token(cfgs)
        except OSError as e:
            raise ValueError(f"No update token ({e}); 'lux new-token' writes one") from e
        refs = references_path(cfgs, self.work_dir)
        if self.plan_result is not None and not os.path.exists(refs):
            raise ValueError(f"No {refs} for the references pass")

    def plan(self):
        """An update's merge: work out the clusters to build from the work
        directory (`plan_merge`, which writes ``to_merge.txt`` and
        ``reference_uris.txt`` there) and note each source's records to
        build from (`recids_by_source`). Returns the plan."""
        from lux_pipeline.process.update.merge import plan_merge
        cfgs = self.configs
        self.plan_result = plan_merge(cfgs, cfgs.get_idmap(), self.work_dir)
        self.recids_by_source = dict(self.plan_result["internal"])
        return self.plan_result

    # the snapshot the workers will read, set by prepare_snapshot
    snapshot_file = None

    def prepare_snapshot(self):
        """Make the idmap's snapshot when it is missing or stale, and note
        it (``snapshot_file``) for `process` to hold in memory while the
        workers run. Returns what it did: ``"live"`` (asked for, or a map
        with none), ``"skipped"`` (``--recid``, one ``--my-worker`` slice),
        ``"made"``, ``"current"`` or ``"failed"`` (logged; the workers read
        the live map)."""
        self.snapshot_file = None
        if self.live_idmap:
            logger.info("--live-idmap: the workers read the identity map in Postgres")
            return "live"
        if self.recids or self.my_worker > -1:
            return "skipped"
        cfgs = self.configs
        idmap = cfgs.get_idmap()
        if not snapshot.supported(idmap):
            logger.info(f"a {type(idmap).__name__} map has no snapshot: the workers read it live")
            return "live"
        path = snapshot.snapshot_path(cfgs)
        did = "current"
        why = snapshot.problem(cfgs, idmap, path)
        if why is not None:
            logger.info(f"Making the idmap snapshot first: {why}")
            try:
                snapshot.build(cfgs, idmap, path)
                did = "made"
            except Exception as e:
                logger.error(f"idmap snapshot not made ({type(e).__name__}: {e}); "
                             f"the workers read the live map")
                return "failed"
        self.snapshot_file = path
        return did

    # ----------------------------------------------------------- workers

    def slice_for(self, n):
        """``(my_slice, max_slice)`` for worker `n`: its share of every
        recordcache and of ``reference_uris.txt``, or ``(-1, -1)`` --
        unsliced, as the script ran it -- for a record list."""
        if self.unsliced:
            return -1, -1
        return n, self.max_workers

    def _distributed(self, n, cfgs, progress):
        """Worker `n`'s slice of every selected source, then its share of
        the references. Returns the phase's ``{"records", "references"}``
        summaries."""
        idmap = cfgs.get_idmap()
        if self.work_dir is not None:
            return self._update_worker(n, cfgs, idmap, progress)
        to_do = select_sources(cfgs, names=self.names, only_refs=self.only_refs,
                               recids=self.recids)
        my_slice, max_slice = self.slice_for(n)
        return merge_slice(cfgs, idmap, to_do, my_slice=my_slice, max_slice=max_slice,
                           recids=self.recids, do_references=self.do_references,
                           resume=self.resume, progress=progress,
                           use_snapshot=not self.live_idmap)

    def _update_worker(self, n, cfgs, idmap, progress):
        """Worker `n` of an update's merge: its share of each source's
        record list, one `merge_slice` call a source as ``--recid`` makes
        one (the phase walks an explicit list for the first source it is
        given only), the last call also running the references pass over
        its share of the work directory's ``reference_uris.txt`` (a call
        with no source when it has no records). Returns ``{"records":
        [summaries], "references": summary}``."""
        calls = []
        for name in self.recids_by_source:
            mine = self.recids_by_source[name][n::self.max_workers]
            if mine:
                calls.append((select_sources(cfgs, names=[name], recids=mine), mine))
        if not calls:
            calls.append(([], []))
        records, references = [], None
        for i, (to_do, mine) in enumerate(calls):
            last = i == len(calls) - 1
            result = merge_slice(cfgs, idmap, to_do, my_slice=n, max_slice=self.max_workers,
                                 recids=mine, do_references=last, progress=progress,
                                 use_snapshot=False, work_dir=self.work_dir)
            if to_do:
                records.append(result.get("records"))
            if last:
                references = result.get("references")
        return {"records": records, "references": references}

    # ----------------------------------------------------------- driver

    def process(self, engine="mp", prefix=None, view=None):
        """Check the run, then run every worker. Returns the workers'
        results. An update's merge (`work_dir`) works out its clusters
        first (`plan`)."""
        self.check()
        if self.work_dir is not None:
            self.plan()
            self.check()
            logger.info(f"--work-dir: {len(self.plan_result['yuids'])} cluster(s) to build over "
                        f"{self.max_workers} worker(s), the live idmap; files in {self.work_dir}")
        self.prepare_snapshot()
        files = [self.snapshot_file] if self.snapshot_file else []
        with pinned(files, "merge: the idmap snapshot"):
            self.results = super().process(engine, prefix, view)
        return self.results
