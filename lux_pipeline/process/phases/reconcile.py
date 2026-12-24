"""The reconcile phase: run-reconcile.py's body as two functions.

`select_sources` is the script's argument handling: which sources, which
records, in what order. `reconcile_slice` is everything after it: build the
reconciler, the reference manager and the assertion log, walk this slice of
each source's datacache, then claim and process references from the shared
queue, and tidy up. `ReconcileManager` (`process/tasks/reconcile_task.py`)
calls them from each worker.

The per-record loops are run-reconcile.py's, moved and not changed: nothing
inside a ``with timer.stage(...)`` block may be edited here. Identity is not
decided in this phase -- each record's equivalents are logged as assertions
and resolved afterwards by the identify step (`phases/identify.py`) -- but
what gets logged is exactly
what these loops produce, so the loops are the phase.
"""

import datetime
import logging

from lux_pipeline.process.identity_resolver import IdentityResolver
from lux_pipeline.process.phases.merge import read_update_token
from lux_pipeline.storage.idmap.abstract import AbstractIdmap
from lux_pipeline.process.reconciler import Reconciler
from lux_pipeline.process.reference_manager import ReferenceManager
from lux_pipeline.process.work_files import WorkFiles
from lux_pipeline.process.utils.timing import PhaseTimer, timing_out_dir
from lux_pipeline.progress import ensure_run_dir, null_progress
from lux_pipeline.storage.cache.postgres import PoolManager

logger = logging.getLogger("lux_pipeline")


def select_sources(cfgs, names=(), all_internal=False, baseline=False, recids=()):
    """``[[name, cfg, recids], ...]`` in the order the phase processes them.

    ``all_internal`` is every internal source (no command passes it:
    ``lux reconcile --source all`` names them); otherwise `names` are
    internal or external sources (``--source``), and an
    unknown name raises ``ValueError``. The list is sorted smallest datacache
    first (``len_estimate()``). `recids` restricts the run to those records,
    which needs exactly one selected source.

    ``baseline`` is ``lux reconcile --baseline``: only the global terms a new
    idmap needs -- the aat globals and language concepts, then the wikidata
    globals -- as an explicit record list per source. That list is not
    sorted and `recids` is ignored.
    """
    # NOTE: This implies the existence and use of AAT
    if baseline:
        # Only do global terms. Only needed with a new idmap
        recids = [x for x in list(cfgs.globals_cfg.values()) if x.startswith("3")]
        lngs = cfgs.external["aat"]["mapper"].process_langs.values()
        recids.extend([l.id.replace("http://vocab.getty.edu/aat/", "") for l in lngs])
        to_do = [["aat", cfgs.external["aat"], recids]]

        recids = [x for x in list(cfgs.globals_cfg.values()) if x.startswith("Q")]
        if recids:
            to_do.append(["wikidata", cfgs.external['wikidata'], recids])

        # TODO And now bring in world, continents, countries and states
        # TODO bring in major world eras?
        return to_do

    recids = list(recids)
    if all_internal:
        to_do = list([x,y,[]] for (x,y) in cfgs.internal.items())
    else:
        unknown = [n for n in names if n not in cfgs.internal and n not in cfgs.external]
        if unknown:
            raise ValueError(f"Unknown source: {', '.join(unknown)}")
        to_do = []
        for src, cfg in cfgs.internal.items():
            if src in names:
                to_do.append([src, cfg, []])
        for src, cfg in cfgs.external.items():
            if src in names:
                to_do.append([src, cfg, []])

    if not to_do:
        raise ValueError("No source selected")
    if recids and len(to_do) > 1:
        raise ValueError("Can only build individual records from a single source")
    to_do[0][2] = recids

    # order to_do from smallest to biggest datacache
    s_to_do = [(x, x[1]["datacache"].len_estimate()) for x in to_do]
    s_to_do.sort(key=lambda x: x[1])
    to_do = [x[0] for x in s_to_do]
    return to_do


def next_update_token(current, now=None):
    """The token after `current` (``None`` when there is none): ``__YYYYMMDD__``
    for the first build of the day, then ``__YYYYMMDDa__``, ``b``, ... --
    the letter after `current`'s when `current` is today's. `now` (a
    ``datetime``) defaults to now. manage-data.py ``--new-token``'s rule."""
    now = now or datetime.datetime.now()
    current = current or ""
    mm = f"0{now.month}" if now.month < 10 else now.month
    dd = f"0{now.day}" if now.day < 10 else now.day
    stok = f"__{now.year}{mm}{dd}"
    if current.startswith(stok):
        if current[-3].isalpha():
            letter = chr(ord(current[-3]) + 1)
        else:
            letter = "a"
        return f"{stok}{letter}__"
    return f"{stok}__"


def new_update_token(cfgs, idmap=None):
    """Mint the build token for a rebuild (`next_update_token`) and write it
    to ``<data_dir>/idmap_update_token.txt``, where every idmap reads it
    when built. Returns the token.

    The current token is `idmap`'s when one is given, and it is set on
    `idmap` too: it was built before this and would otherwise stamp the
    rest of this process's work -- the identity resolution in the driver, a
    worker under the null engine -- with the old token. Without an idmap
    (``lux new-token``, which must work when the file is missing or broken,
    and the idmap cannot be built at all) it is read from the file, and a
    missing or malformed file counts as no token: the first of today.

    manage-data.py ``--new-token``, ``lux reconcile --new-token`` and
    ``lux new-token`` all call this.
    """
    if idmap is not None:
        current = idmap.update_token
    else:
        try:
            current = read_update_token(cfgs)
        except (OSError, ValueError) as e:
            logger.warning(f"No usable update token ({type(e).__name__}: {e}); "
                           f"starting from today's first")
            current = None
    tok = next_update_token(current)
    with open(AbstractIdmap.update_token_path(cfgs), "w") as fh:
        fh.write(f"{tok}\n")
    if idmap is not None:
        idmap.update_token = tok
    logger.info(f"New update token: {tok}")
    return tok


def write_refs(cfgs, idmap, ref_mgr=None, work_dir=None):
    """Write the done-refs queue to ``<temp_dir>/reference_uris.txt`` and
    clear the queue: manage-data.py ``--write-refs`` as a function. Needs
    identity to have been resolved first, since each line carries its
    URI's YUID.

    The file goes under the configuration's ``temp_dir``
    (`WorkFiles.references`), where merge (`iter_done_refs`)
    reads it, so the phases need not share a working directory. `ref_mgr`
    is a `ReferenceManager` to use instead of building one. `work_dir` (an
    update's ``P/work``) is where the file goes instead of ``temp_dir``.
    Returns the file's path.
    """
    if ref_mgr is None:
        ref_mgr = (ReferenceManager(cfgs, idmap, work_dir=work_dir) if work_dir
                   else ReferenceManager(cfgs, idmap))
    ref_mgr.write_done_refs()
    ref_mgr.done_refs.clear()
    return WorkFiles.for_run(cfgs, work_dir or getattr(ref_mgr, "work_dir", None)).references()


class DistanceLog:
    """The references this worker dropped for being beyond ``max_distance``:
    one ``dist<TAB>uri##qua<Class>`` line each in `path`, so a URI with no
    identity can be checked afterwards (grep the run's ``*.distance``
    files). Not the log: a build can drop millions. The file is opened on
    the first line, so a worker that dropped nothing leaves none; `path`
    None counts without writing."""

    def __init__(self, path=None):
        self.path = path
        self.fh = None
        self.count = 0

    def write(self, uri, distance):
        self.count += 1
        if self.path is None:
            return
        if self.fh is None:
            self.fh = open(ensure_run_dir(self.path), "a", buffering=1024 * 1024)
        self.fh.write(f"{distance}\t{uri}\n")

    def close(self, max_distance=None):
        if self.fh is not None:
            self.fh.close()
            self.fh = None
        if self.count:
            where = f": {self.path}" if self.path else ""
            logger.info(f"{self.count} references beyond max_distance {max_distance} "
                        f"not reconciled{where}")


def _count_requeued(timer, ref_mgr):
    """Put the references the phase sent back to the queue, found again at
    a shorter distance than they were done at, into its timing as a count
    (``requeued_shorter``, no time of its own): each is processed again,
    so the refs phase's records less the distinct references done less
    this is what was done twice for being claimed twice."""
    n = getattr(ref_mgr, "requeued_shorter", 0)
    if n:
        timer.add("requeued_shorter", 0.0, calls=n)
        logger.info(f"{n:,} references re-queued at a shorter distance")
    ref_mgr.requeued_shorter = 0


def reconcile_slice(cfgs, idmap, networkmap, to_do, my_slice=-1, max_slice=-1,
                    do_references=True, progress=null_progress,
                    distance_log=None, skip_missing_indexes=False, fresh=False,
                    work_dir=None):
    """Reconcile this slice of every source in `to_do` (from
    `select_sources`), then the references those records led to, and tidy
    up.

    ``my_slice`` / ``max_slice`` are this worker's share of each datacache
    (``-1``: everything, unsliced, in this process). ``do_references=False``
    is ``--no-refs``. `progress` is a ``lux_pipeline.progress`` callable. `distance_log` is a
    file for the references dropped for being beyond ``max_distance``
    (`DistanceLog`; None: counted only). `fresh` (``--fresh``) says the
    sources' recordcaches were cleared for this run: each record is mapped
    from its datacache row without first looking for it in the recordcache,
    a lookup that could only miss (performance-backlog §4.4). The
    references pass still looks: there the recordcache is what makes it
    fast. `work_dir` (an update's ``P/work``, `lux update`) is where the
    assertion log and the metatypes slice go instead of ``temp_dir``, so a
    build's files and an update's never meet; None, a build's, as before.

    Returns ``{"records": <PhaseTimer summary>, "references": <summary, or
    None without the references pass>}``.
    """
    # --- set up environment ---
    reconciler = Reconciler(cfgs, idmap, networkmap, skip_missing_indexes=skip_missing_indexes)
    # workers: how many processes share the reference queue. Lets pop_ref() shrink
    # its claim as the queue drains, so the last references spread over all the
    # workers instead of one worker taking the final batch and expanding it alone.
    # an update's directory only when given: a build calls both as it always did
    in_work_dir = {"work_dir": work_dir} if work_dir else {}
    ref_mgr = ReferenceManager(cfgs, idmap, workers=max_slice if max_slice > 0 else 1,
                               **in_work_dir)
    assertion_log = IdentityResolver(cfgs, idmap, my_slice, **in_work_dir)
    dropped = DistanceLog(distance_log)
    debug = cfgs.debug_reconciliation

    if my_slice > -1:
        # Running in parallel, will cause cross-process errors
        idmap.disable_memory_cache()
    else:
        # Running single, memory cache will remain accurate
        idmap.enable_memory_cache()

    # DO NOT defer commits here, however tempting the fsync saving looks.
    #
    # Deferral is safe in merge and export because each worker owns a disjoint
    # set of keys -- its slice of YUIDs -- so two workers never hold locks on the
    # same row. Reconcile is the opposite: collect() acquires and stores shared
    # external authority records, so every worker upserts into the same bnf/ulan/
    # aat rows. Holding those row locks open across a batch of writes lets two
    # workers each wait on a row the other has already written, and postgres
    # kills one with `deadlock detected`.
    #
    # Committing per write keeps each lock held for microseconds, so contention
    # degrades to a brief wait instead of a deadlock.

    logger.info("Starting...")
    logger.info(f"Update token is: {idmap.update_token}")

    # Where the time goes, and whether the phase is cpu bound or waiting. Writes
    # timing-reconcile-<slice>.json in the run directory so a 24-way run can be added
    # up rather than read across 24 files.
    timer = PhaseTimer("reconcile", slice_n=my_slice, max_slice=max_slice,
                       out_dir=timing_out_dir(cfgs),
                       progress=progress)
    # What this slice expects to see, summed over the sources: a per-source
    # total would read as more than 100% once the second source starts
    running_total = 0
    records_summary = None
    # the main loop's records were just cleared from the recordcache, so
    # there is nothing there to find; a record stored since (reached as a
    # reference by another worker) is only mapped again and stored as it was
    look_in_cache = not fresh
    references_summary = None

    for name, cfg, recids in to_do:
        logger.info(f" *** {name} ***")
        timer.mark(name)
        in_db = cfg["datacache"]
        mapper = cfg["mapper"]
        acquirer = cfg["acquirer"]
        running_total += len(recids) if recids else in_db.len_estimate() // max(max_slice, 1)
        progress(total=running_total)

        # Iterate whole rows rather than keys-then-fetch-each-key: the datacache
        # row comes back in the same server-side cursor that found it, so the
        # acquirer no longer SELECTs the same row straight back. That is one round
        # trip and one large jsonb parse per record removed, across the whole
        # corpus -- the change run-merge already made (iter_records_slice there).
        #
        # The partition is unchanged: iter_records_slice hashes the same key
        # column iter_keys_slice did, so a worker sees exactly the records it saw
        # before.
        #
        # An explicit --recid list has no cursor to stream, so those still let
        # acquire() do the fetch.
        source_name = in_db.config["name"]
        if recids:
            todo = ((r, None) for r in recids)
        elif my_slice > -1:
            todo = ((r[in_db.key], r) for r in in_db.iter_records_slice(my_slice, max_slice))
        else:
            todo = ((r[in_db.key], r) for r in in_db.iter_records())
        # the cursor's fetches, timed: what was most of "(unattributed)"
        todo = timer.timed("read", todo)

        for (recid, row) in todo:
            if row is not None:
                # get() stamps this on every row it returns and the mappers and
                # reconciler read it; the iterators don't, so set it here. Same
                # reason run-merge sets it after switching to an iterator.
                row["source"] = source_name
            # Acquire the record from cache or network
            # XXX acquire_all() to get multiple records from a single one?
            with timer.stage("acquire"):
                if acquirer.returns_multiple():
                    recs = acquirer.acquire_all(recid, data=row)
                else:
                    rec = acquirer.acquire(recid, data=row, cached=look_in_cache)
                    if rec is not None:
                        recs = [rec]
                    else:
                        recs = []
            if not recs:
                logger.warning(f" *** Failed to acquire any record for {name}/{recid} ***")
                timer.skip()
            for rec in recs:
                # Reconcile it
                with timer.stage("reconcile"):
                    rec2 = reconciler.reconcile(rec)
                # Do any post-reconciliation clean up
                with timer.stage("post_reconcile"):
                    mapper.post_reconcile(rec2)
                # XXX Shouldn't this be stored somewhere after reconciliation?

                # Find references from the record
                with timer.stage("walk_refs"):
                    ref_mgr.walk_top_for_refs(rec2["data"], 0)
                # Log equivalence assertions; identity is resolved after all
                # slices complete (run-identify.py)
                with timer.stage("assertions"):
                    assertion_log.write_record(rec2)
                timer.step()
        recids = []

    # now do references

    if do_references:
        logger.info("\nProcessing References...")
        _count_requeued(timer, ref_mgr)
        records_summary = timer.finish()
        # A second phase, not more of the first: it claims from a shared queue
        # rather than walking a slice, so its rate means something different.
        timer = PhaseTimer("reconcile-refs", slice_n=my_slice, max_slice=max_slice,
                           out_dir=timing_out_dir(cfgs),
                           progress=progress)
        # the records timer's finish() has just reported this worker done and a
        # total that no longer applies; the queue has no total
        progress(reset=True, description="references")
        item = 1
        while item:
            # Item is uri, {dist, type} or None. None means the shared queue has
            # been empty for the whole idle timeout, not merely empty right now:
            # processing a reference enqueues the references IT finds, so an
            # empty read while other workers are still going is transient. See
            # ReferenceManager._wait_for_refs.
            with timer.stage("claim"):
                item = ref_mgr.pop_ref()
            try:
                (uri, dct) = item
                distance = dct["dist"]
            except:
                continue
            try:
                maptype = dct["type"]
            except:
                continue
            if distance > cfgs.max_distance:
                dropped.write(uri, distance)
                continue

            # NB: did_ref (marking the reference done) now happens only after a
            # successful acquire below. Marking it done up-front meant a transient
            # fetch failure silently dropped the record AND every concept
            # reachable only through it, for the whole build.
            if cfgs.is_qua(uri):
                quri = uri
                uri, rectype = cfgs.split_qua(uri)
            else:
                raise ValueError(f"No qua in referenced {uri} and needed")
            try:
                (source, recid) = cfgs.split_uri(uri)
            except:
                if debug:
                    logger.debug(f"Not processing: {uri}")
                # permanently unusable URI: mark done so it isn't re-queued
                ref_mgr.did_ref(quri, distance)
                continue
            if not source["type"] == "external":
                # Don't process internal or results
                logger.error(f"Got internal reference! {uri}")
                raise ValueError(uri)

            # put back the qua to the id after splitting/canonicalizing in split_uri
            mapper = source["mapper"]
            acquirer = source["acquirer"]

            # Acquire the record from cache or network
            with timer.stage("acquire"):
                rec = acquirer.acquire(recid, rectype=rectype)
            if rec is not None:
                with timer.stage("did_ref"):
                    ref_mgr.did_ref(quri, distance)
                # Reconcile it
                with timer.stage("reconcile"):
                    rec2 = reconciler.reconcile(rec)
                # Do any post-reconciliation clean up
                with timer.stage("post_reconcile"):
                    mapper.post_reconcile(rec2)
                # XXX Shouldn't this be stored somewhere after reconciliation?

                # Find references from this record
                with timer.stage("walk_refs"):
                    ref_mgr.walk_top_for_refs(rec2["data"], distance)
                # Log equivalence assertions; identity is resolved after all
                # slices complete (run-identify.py)
                with timer.stage("assertions"):
                    assertion_log.write_record(rec2)
                timer.step()
            else:
                logger.warning(f"Failed to acquire {rectype} reference: {source['name']}:{recid}")
                timer.skip()

    _count_requeued(timer, ref_mgr)
    summary = timer.finish()
    if do_references:
        references_summary = summary
    else:
        records_summary = summary

    # final tidy up
    assertion_log.close()
    dropped.close(cfgs.max_distance)
    ref_mgr.write_metatypes(my_slice)
    # force all postgres connections to close
    poolman = PoolManager.get_instance()
    poolman.put_all("localsocket")

    return {"records": records_summary, "references": references_summary}
