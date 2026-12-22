import glob
import logging
import os
import time
import ujson as json

from lux_pipeline.process.utils.ntriples import clean_iri, literal
from lux_pipeline.storage.refgraph import P_INTERNAL, P_MEMBER, P_REFS, P_TYPE

logger = logging.getLogger("lux_pipeline")

# properties whose contents are never followed for references; a frozenset
# rather than a list literal rebuilt on every key of every node
SKIP_PROPS = frozenset(["equivalent", "access_point", "conforms_to"])

# The files the phases hand to each other -- the reconcile slices' metatypes
# and the referenced URIs merge reads -- live under the configuration's
# temp_dir, so every phase finds them whatever directory it was started
# from. (They were written in the working directory until 2026-11.)
METATYPES_SLICE = "metatypes-{}.json"
REFERENCES_FILE = "reference_uris.txt"


def _temp_dir(configs, work_dir=None):
    """``configs.temp_dir``, created if missing. `Config` always sets it
    (``<base_dir>/tmp`` by default). `work_dir`, when given, instead: an
    update's ``P/work`` (`lux update`), so its files never meet a build's."""
    d = work_dir or configs.temp_dir
    os.makedirs(d, exist_ok=True)
    return d


def metatypes_path(configs, my_slice=-1, work_dir=None):
    """Where reconcile slice `my_slice` (``-1``: an unsliced run) writes
    its metatypes: ``<temp_dir>/metatypes-<n>.json`` or ``-single``
    (`work_dir` in place of ``temp_dir`` when given)."""
    tag = my_slice if my_slice > -1 else "single"
    return os.path.join(_temp_dir(configs, work_dir), METATYPES_SLICE.format(tag))


def metatypes_pattern(configs, work_dir=None):
    """The glob matching every slice's metatypes file."""
    return os.path.join(glob.escape(_temp_dir(configs, work_dir)), METATYPES_SLICE.format("*"))


def references_path(configs, work_dir=None):
    """``<temp_dir>/reference_uris.txt``: written by `write_done_refs`
    after reconcile, read by `iter_done_refs` in merge (`work_dir` in place
    of ``temp_dir`` when given)."""
    return os.path.join(_temp_dir(configs, work_dir), REFERENCES_FILE)


class ReferenceManager(object):
    # where the metatypes slices and reference_uris.txt go instead of
    # temp_dir (an update's ``P/work``); None: temp_dir, as a build has them
    work_dir = None

    def __init__(self, configs, idmap, workers=1, work_dir=None):
        self.configs = configs
        self.work_dir = work_dir
        self.metatypes_seen = {}
        self.all_refs = configs.instantiate_map("all_refs")["store"]
        self.done_refs = configs.instantiate_map("done_refs")["store"]
        self.idmap = idmap
        self.debug = configs.debug_reconciliation

        self.internal_uris = [configs.internal_uri]
        for c in configs.internal.values():
            self.internal_uris.append(c["namespace"])
        # str.startswith takes a tuple and tests them all in one C call,
        # instead of a python loop per node
        self.internal_uris_t = tuple(self.internal_uris)

        self.ref_cache = {}

        # pop_ref() hands out one reference at a time, but claims them from
        # the reference store in batches -- popitem() cost four round trips
        # per reference.
        # Keep the batch modest: references claimed but not yet processed
        # when a worker dies are dropped for this build, and that was already
        # true of the one reference popitem() held.
        self.ref_batch = 50
        self._ref_buffer = []
        # How many workers are draining the shared queue, so the claim size
        # can be scaled down as it empties -- see _claim_size().
        self.ref_workers = max(1, int(workers))
        # How long the queue must stay empty before a worker accepts that the
        # phase is over -- see _wait_for_refs().
        self.ref_idle_timeout = getattr(configs, "reference_idle_timeout", 60)
        self.ref_idle_poll = getattr(configs, "reference_idle_poll", 2)
        # The queue's length is read for _claim_size at most this often
        # (seconds): counting reads past every claimed row vacuum has not
        # removed yet, and the answer only matters at the end of the phase.
        self.ref_count_every = 2.0
        self._queue_count = None
        # references found again at a shorter distance than they were done
        # at, so put back on the queue and done again (resolve_refs)
        self.requeued_shorter = 0
        # the claim index, made while the queue is still empty (postgres)
        prepare = getattr(self.all_refs, "prepare_queue", None)
        if callable(prepare):
            prepare()
        # A queue that marks its claims keeps each reference in all_refs
        # until this worker has done it, so nobody queues it again meanwhile
        # (it was deleted when claimed and only in done_refs after acquire:
        # in between, a worker finding it saw it in neither and queued it
        # as new). pop_ref notes what it hands out and did_ref what was
        # done; both go to the store a claim's worth at a time
        # (_finish_claims), in place of one did_ref write per reference.
        self.marking = (getattr(self.all_refs, "marks_claims", False) is True
                        and callable(getattr(self.done_refs, "mark_done", None)))
        self._handed = {}
        self._done = {}

    def write_metatypes(self, my_slice):
        # write out our slice of metatypes, under temp_dir (or work_dir)
        fn = metatypes_path(self.configs, my_slice, self.work_dir)
        # values are sets (membership testing them was a list scan per
        # classification per node); sorted on the way out so the file is
        # also stable between runs
        out = {k: sorted(v) for (k, v) in self.metatypes_seen.items()}
        with open(fn, "w") as fh:
            fh.write(json.dumps(out))

    def merge_metatypes(self, into_existing=False):
        """Merge the slices' ``metatypes-*.json`` -- written by
        `write_metatypes` under ``temp_dir`` -- into
        ``<data_dir>/metatypes.json``, where the final mapper reads it, and
        delete the slice files. merge-metatypes.py plus run-all.sh's ``rm``
        and ``mv`` as a method: the files in sorted order, so a key's list
        does not depend on filesystem order; the first file's lists are
        kept and the others' entries appended when new. Returns the merged
        map; an empty one when there are no slice files.

        `into_existing` (an update's identify step, `lux update`): start
        from the ``metatypes.json`` there is, if any, and fold the slices
        into it the same way (keys added, a key's list extended with the
        entries it lacks, order kept), so the build's entries stay; the
        file is written whole and renamed into place, and the slice files
        (the update's, in its work directory) are kept, so a rerun folds
        them again to the same result."""
        files = sorted(glob.glob(metatypes_pattern(self.configs, self.work_dir)))
        mt = {}
        target = os.path.join(self.configs.data_dir, "metatypes.json")
        if into_existing and os.path.exists(target):
            with open(target) as fh:
                mt = json.loads(fh.read())
        for f in files:
            with open(f) as fh:
                data = fh.read()
            js = json.loads(data)
            if not mt:
                mt = js
            else:
                for k, v in js.items():
                    if not k in mt:
                        mt[k] = v
                    else:
                        for i in v:
                            if not i in mt[k]:
                                mt[k].append(i)
        if into_existing:
            tmp = f"{target}.{os.getpid()}.tmp"
            with open(tmp, "w") as fh:
                fh.write(json.dumps(mt))
            os.replace(tmp, target)
            logger.info(f"metatypes.json: {len(mt)} keys after folding in {len(files)} slice "
                        f"file(s) (kept)")
            return mt
        with open(target, "w") as fh:
            fh.write(json.dumps(mt))
        for f in files:
            os.remove(f)
        logger.info(f"metatypes.json: {len(mt)} keys from {len(files)} slice file(s)")
        return mt

    @staticmethod
    def _batched(itr, size):
        batch = []
        for item in itr:
            batch.append(item)
            if len(batch) >= size:
                yield batch
                batch = []
        if batch:
            yield batch

    @staticmethod
    def _yuid_token(yuid):
        """Compact stand-in for a YUID, for the dedupe set in
        write_done_refs(). Tens of millions of these are held at once and a
        128 bit int is about a third of the memory the 36 character string
        costs. Anything that isn't uuid-shaped falls back to the string."""
        tail = yuid.rsplit("/", 1)[-1]
        try:
            return int(tail.replace("-", ""), 16)
        except ValueError:
            return yuid

    def write_done_refs(self):
        # step through all entries in done_refs and write URI
        # to a file, if distance <= MAX_DISTANCE
        # iter_items() fetches a chunk per round trip; iter_keys() handed back
        # a live reference into redis, and reading k['dist'] off it -- which
        # this loop did three times per key -- was a round trip each time.
        #
        # One line per YUID, not one per URI. Several external URIs in the
        # same identity cluster resolve to the same YUID, and iter_done_refs()
        # slices this file by line number, so those siblings land in different
        # merge workers. Each then builds the SAME merged record and upserts
        # the same row in merged_merged_record_cache --
        # duplicated work, and with commits deferred two workers hold those row
        # locks across a whole batch until postgres kills one with `deadlock
        # detected`. Resolving the YUID once here, in the single process that
        # writes the file, is what makes the merge workers key-disjoint.
        #
        # Which sibling URI survives doesn't affect the merged output: merge
        # only uses the line to look up the YUID, and picks the base record
        # from the whole cluster by PREF_ORDER.
        #
        # Format is `dist|yuid|uri`. The YUID is written out rather than left
        # for each merge worker to look up again -- 24 workers resolving the
        # same reference is 24 redis round trips for one answer -- and it
        # makes the file self-describing, so a merge run against a file left
        # over from before the dedupe fails immediately and loudly instead of
        # deadlocking an hour in. The yuid field is empty for references the
        # idmap doesn't know.
        maxd = self.configs.max_distance
        seen = set()
        x = kept = deduped = unresolved = reported = 0
        path = references_path(self.configs, self.work_dir)
        with open(path, "w") as fh:
            for chunk in self._batched(self.done_refs.iter_items(), 10000):
                wanted = []
                for (key, vals) in chunk:
                    x += 1
                    dist = vals.get("dist")
                    if dist is None:
                        logger.warning("Got distance of 'None' from done_refs")
                        continue
                    if dist <= maxd:
                        wanted.append((key, dist))
                if x - reported >= 100000:
                    reported = x
                    fh.flush()
                    logger.info(x)
                if not wanted:
                    continue
                # get_multi rejects unqua'd keys; those can't be looked up at
                # all, so treat them as unresolved rather than failing the run
                yuids = self.idmap.get_multi([k for (k, d) in wanted if self.configs.is_qua(k)])
                for (key, dist) in wanted:
                    yuid = yuids.get(key)
                    if yuid is None:
                        # No YUID: nothing to collide with, and merge_slice
                        # warns about it. Keep the line so the gap stays visible.
                        unresolved += 1
                    else:
                        token = self._yuid_token(yuid)
                        if token in seen:
                            deduped += 1
                            continue
                        seen.add(token)
                    kept += 1
                    fh.write(f"{dist}|{yuid or ''}|{key}\n")
        logger.info(f"{path}: {kept} lines from {x} done refs "
                    f"({deduped} duplicate YUIDs dropped, {unresolved} with no YUID)")
        return path

    @staticmethod
    def _split_done_ref(line):
        """`dist|yuid|uri` -> (dist, yuid, uri).

        A two-field line is the pre-dedupe format, which has one line per URI
        instead of per YUID -- so sibling URIs in one cluster go to different
        merge workers, which then upsert the same rows and deadlock. That is
        not something to limp along with, so say what to do about it."""
        parts = line.split("|", 2)
        if len(parts) != 3:
            raise ValueError(
                f"reference_uris.txt is in the old dist|uri format ({line!r}). "
                f"It is stale: regenerate it with "
                f"`lux write-refs` before merging, or "
                f"parallel merge workers will contend for the same rows.")
        return parts

    def iter_done_refs(self, my_slice, max_slice):
        with open(references_path(self.configs, self.work_dir), "r") as fh:
            if my_slice < 0 or max_slice < 0:
                # just read the whole file
                # (previously an empty/blank first line yielded a bogus [""]
                # item because "".split("|") is a truthy [""])
                line = fh.readline()
                while line:
                    stripped = line.strip()
                    if stripped:
                        yield self._split_done_ref(stripped)
                    line = fh.readline()
            else:
                okay = True
                while okay:
                    uri = [fh.readline() for x in range(max_slice)][my_slice]
                    uri = uri.strip()
                    if not uri:
                        okay = False
                    else:
                        yield self._split_done_ref(uri)

    def _claim_size(self):
        """How many references to claim in one go.

        A flat batch is right through the bulk of the phase and wrong at the
        end of it: one worker claiming the last 50 leaves the other 23 with
        nothing, and each of those 50 expands into more references that the
        one worker then owns alone. Scale the claim to what is left so the
        tail spreads across the workers instead of landing on whoever asked
        first.

        Asked with a ceiling, because the exact queue length only matters
        while it is small -- above ref_batch * ref_workers this returns
        ref_batch whatever the true number is. On redis that ceiling is free
        (DBSIZE is exact and O(1)); on postgres it is the difference between
        an index-only scan of a few thousand rows and a full count of the
        whole queue on every claim."""
        if self.ref_workers <= 1:
            return self.ref_batch
        ceiling = self.ref_batch * self.ref_workers
        now = time.monotonic()
        cached = getattr(self, "_queue_count", None)
        if cached is not None and now - cached[0] < getattr(self, "ref_count_every", 0):
            remaining = cached[1]
        else:
            try:
                if hasattr(self.all_refs, "queue_length"):
                    remaining = self.all_refs.queue_length(ceiling)
                else:
                    remaining = len(self.all_refs)
            except Exception:
                # never let a bookkeeping query stop the phase
                return self.ref_batch
            self._queue_count = (now, remaining)
        return max(1, min(self.ref_batch, remaining // self.ref_workers))

    def _wait_for_refs(self):
        """Poll for more work rather than accepting the first empty read.

        The queue going empty does NOT mean the phase is over. Processing a
        reference discovers more references and pushes them straight back
        onto the same shared queue (walk_top_for_refs -> resolve_refs ->
        all_refs.merge_refs), so empty is routinely a transient state while
        other workers are still expanding what they claimed.

        Treating it as termination meant whichever worker claimed the last
        batch inherited the entire remaining expansion by itself: in a 24-way
        build the other 23 exited within the same minute and the survivor ran
        on for another 21, with nobody left to steal from it.

        So give up only once the queue has stayed empty for the whole idle
        timeout. This needs no shared state and cannot hang -- the worst case
        is ref_idle_timeout seconds of waiting per worker at the end of the
        phase, and the deadline restarts whenever work does turn up."""
        if self.ref_workers <= 1:
            # nobody else can be producing, so empty really does mean done
            return []
        deadline = time.time() + self.ref_idle_timeout
        while time.time() < deadline:
            time.sleep(self.ref_idle_poll)
            items = self.all_refs.popitems(self._claim_size())
            if items:
                return items
        return []

    def pop_ref(self):
        if not self._ref_buffer:
            self._finish_claims()
            self._ref_buffer = self.all_refs.popitems(self._claim_size())
            if not self._ref_buffer:
                self._ref_buffer = self._wait_for_refs()
            if not self._ref_buffer:
                return None
        item = self._ref_buffer.pop()
        if getattr(self, "marking", False):
            self._handed[item[0]] = item[1].get("dist")
        return item

    def _finish_claims(self):
        """Done with every reference pop_ref has handed out: write the ones
        did_ref was told of to done_refs, then take them all out of the
        queue, done or not (a reference beyond max_distance, or one that
        could not be acquired, goes as it did when the claim deleted it).
        In that order: a crash between the two does a reference twice
        rather than losing it."""
        if not getattr(self, "_handed", None):
            return
        if self._done:
            self.done_refs.mark_done(list(self._done.items()))
        self.all_refs.finish_claims(list(self._handed.items()))
        self._handed = {}
        self._done = {}

    def pop_done_ref(self):
        return self.done_refs.popitem()

    def did_ref(self, uri, distance):
        handed = getattr(self, "_handed", None)
        if handed and uri in handed:
            # written with the rest of the claim (_finish_claims)
            prev = self._done.get(uri)
            self._done[uri] = distance if prev is None else min(prev, distance)
            return
        self.done_refs[uri] = {"dist": distance}

    def delete_done_ref(self, eq):
        try:
            del self.done_refs[eq]
        except:
            # didn't exist anyway
            pass

    # type is needed for Concepts, as the qua is Type but the type is Material (etc)
    # a ref is {'dist': int, 'type': str}

    def collect_ref(self, ref, pending, distance, ctype):
        """Record a reference for the batched resolve at the end of the
        record. Pure bookkeeping -- no store access. Keeps the shortest distance
        seen, and the first non-empty ctype (matching the HSETNX the merge
        does, where the first writer sets the type)."""
        if ref in self.ref_cache:
            return None
        cur = pending.get(ref)
        if cur is None:
            pending[ref] = [distance, ctype]
        else:
            if distance < cur[0]:
                cur[0] = distance
            if not cur[1] and ctype:
                cur[1] = ctype

    def resolve_refs(self, pending):
        """Resolve one record's collected references in at most four round
        trips -- one paired lookup against both maps (two lookups where the
        backend has no paired form), one merge, one delete -- instead of the
        7 to 11 per reference that the old per-reference path cost.

        Returns the refs newly added to all_refs, as add_ref always did."""
        refs = {}
        if not pending:
            return refs

        keys = list(pending)
        # One statement against both maps where the backend can do it. These
        # two lookups were 26.6% of all postgres activity in a sampled
        # reconcile -- and done_refs is empty for the whole of the main loop,
        # so half of that was a round trip to a table that cannot answer.
        # Backends without the paired form (redis) fall back to two calls.
        pair = getattr(self.all_refs, "get_multi_pair", None)
        if pair is not None:
            xrs, drefs = pair(self.done_refs, keys)
        else:
            xrs = self.all_refs.get_multi(keys)
            drefs = self.done_refs.get_multi(keys)

        to_merge = []
        to_undone = []
        for ref in keys:
            distance, ctype = pending[ref]
            xr = xrs.get(ref)
            dref = drefs.get(ref)
            ddist = dref.get("dist") if dref is not None else None

            if xr is not None:
                # In all, and in done at a greater distance: re-add to all
                # with the new distance. Re-add BEFORE removing from done: a
                # crash between the two duplicates work rather than losing
                # the reference, so the merge batch is executed first below.
                #
                # Only if it would actually change the stored record, though.
                # References converge -- everything cites the same few thousand
                # concepts -- so this branch is the common one, and re-merging
                # an unchanged reference was free on redis (one HSET, no MVCC)
                # but on postgres takes a row lock, writes a new tuple version
                # and blocks every other worker wanting that row. Measured
                # mid-phase: 7,882 live rows against 173,981 dead, with 78.7%
                # of all backend time waiting on transactionid locks.
                #
                # Safe to skip on a possibly-stale read because both fields
                # move one way only: dist is minimised, so a stale value can
                # only be higher than the truth, and ctype is set once. If the
                # read says no change is needed, the fresher value says so too.
                xdist = xr.get("dist")
                xtype = xr.get("type")
                if (xdist is None or distance < xdist) or (not xtype and ctype):
                    to_merge.append((ref, distance, ctype))
                if ddist is not None and ddist > distance:
                    to_undone.append(ref)
            elif dref is not None:
                if ddist is not None and ddist > distance:
                    to_merge.append((ref, distance, ctype))
                    to_undone.append(ref)
            else:
                refs[ref] = {"dist": distance, "type": ctype}
                to_merge.append((ref, distance, ctype))
                if distance == 1 and "vocab.getty.edu/aat" in ref:
                    self.ref_cache[ref] = distance

        if to_merge:
            self.all_refs.merge_refs(to_merge)
        if to_undone:
            self.done_refs.delete_multi(to_undone)
            self.requeued_shorter = getattr(self, "requeued_shorter", 0) + len(to_undone)
        return refs

    def add_ref(self, ref, refs, distance, ctype):
        """Collect and resolve a single reference immediately. The record
        walk uses collect_ref/resolve_refs so a whole record's references
        cost at most four round trips rather than four per reference."""
        if ref in refs:
            return None
        refs.update(self.resolve_refs({ref: [distance, ctype]}))

    def walk_for_refs(self, node, pending, distance, top=False):
        # Test if we need to record the node

        if not top and "id" in node and not node["id"].startswith("_"):
            # a replaced Getty id was rewritten as the record was mapped
            # (entity judgments, Mapper.apply_judgments)
            val = self.configs.make_qua(node["id"], node["type"])
            # internal ones get built at distance 0 regardless, so aren't
            # recorded as references
            if not val.startswith(self.internal_uris_t):
                t = node.get("type", "")
                ct = t if t in self.configs.parent_record_types else ""
                self.collect_ref(val, pending, distance, ct)

            # but still want to save meta-types
            if (node["type"] in self.configs.parent_record_types or node["type"] == "Type") and "classified_as" in node:
                seen = self.metatypes_seen.get(node["id"])
                if seen is None:
                    seen = self.metatypes_seen[node["id"]] = set()
                for x in node["classified_as"]:
                    if "id" in x:
                        seen.add(x["id"])

        for k, v in node.items():
            if k in SKIP_PROPS:
                continue
            if type(v) is list:
                for vi in v:
                    if type(vi) is dict:
                        self.walk_for_refs(vi, pending, distance)
            elif type(v) is dict:
                self.walk_for_refs(v, pending, distance)

    def walk_top_for_refs(self, rec, distance):
        if rec is None:
            return {}
        if "data" in rec:
            rec = rec["data"]
        if not "id" in rec:
            return {}

        # Collect the whole record's references first, then hit the reference
        # store once for all of them: this walk used to issue 7-11 round trips per
        # reference node inline.
        pending = {}
        try:
            self.walk_for_refs(rec, pending, distance + 1, top=True)
        except ValueError as e:
            logger.error(f"ERROR: Reference walk error in {rec['id']}: {e}")
            raise

        if "equivalent" in rec:
            for eq in rec["equivalent"]:
                k = self.configs.make_qua(eq["id"], rec["type"])
                if not k.startswith(self.internal_uris_t):
                    t = rec.get("type", "")
                    ct = t if t in self.configs.parent_record_types else ""
                    # note: equivalents are recorded at `distance`, the walk
                    # above at `distance + 1`; collect_ref keeps the smaller
                    self.collect_ref(k, pending, distance, ct)

        return self.resolve_refs(pending)

    def manage_identifiers(self, rec):
        """Superseded by the assertion log and identify (`IdentityResolver`);
        not called by the pipeline, only by scripts under experiments/.
        Reconcile must not write the idmap: identify's output is a pure
        function of the assertions only because nothing else writes it."""
        if not rec or not "data" in rec or not "id" in rec["data"]:
            return
        recid = rec["data"]["id"]
        typ = rec["data"]["type"]
        equivs = [x["id"] for x in rec["data"].get("equivalent", [])]
        qequivs = [self.configs.make_qua(x, typ) for x in equivs]

        # This should be called after ALL reconciliation processing has happened
        # including id->id, name->id and id collection to minimize duplicate records
        qrecid = self.configs.make_qua(recid, typ)
        qequivs.append(qrecid)

        equiv_map = {}
        existing = []

        uu = self.idmap[qrecid]
        if uu is not None:
            # We know about this entity/record already
            if self.debug:
                logger.debug(f"Found {uu} for {qrecid}")
            equiv_map[qrecid] = uu
            uuset = self.idmap[uu]
            if uuset:
                existing = list(uuset)
                if self.debug:
                    logger.debug(f"Found existing: {existing}")
        else:
            if self.debug:
                logger.debug(f"Got None for {qrecid}, will mint or find")

        updated_token = False
        # if we have the current update token, then we've already been touched
        # so rebuild from scratch is == has_update
        if uu is not None:
            has_update = self.idmap.has_update_token(uu)
        else:
            has_update = False
        rebuild = not has_update

        # Ensure that previous bad reconciliations are undone
        # But only the first time we see this uuid
        if uu and rebuild:
            if self.debug:
                logger.debug("No update token!")
            self.idmap.add_update_token(uu)
            updated_token = True
            if existing:
                # replace existing with equivs if no or old update token
                to_delete = []
                for x in existing.copy():
                    if not x in qequivs:
                        if self.debug:
                            logger.debug(f"Removing {x} not in new equivs")
                        existing.remove(x)
                        if not x.startswith("__"):
                            try:
                                del self.idmap[x]
                                if self.debug:
                                    logger.debug(f"deleted {x}")
                            except:
                                logger.error(f"While processing {recid} found {equivs} in record")
                                logger.error(f"Tried to delete {x} for {uu}")
                    else:
                        if self.debug:
                            logger.debug(f"Found {x} in existing and new")

        # Build map of equivalent ids given in current record
        if equivs:
            for eq in equivs.copy():
                qeq = self.configs.make_qua(eq, typ)
                if qeq not in existing:
                    myqeq = self.idmap[qeq]
                    if myqeq is not None:
                        equiv_map[eq] = myqeq
                    if self.debug:
                        logger.debug(f"qeq: {qeq} / {myqeq}")

        # Ensure existing from idmap are in equivalent map
        # This will only make changes on second and subsequent times
        # we encounter the YUID
        if existing:
            for xq in existing.copy():
                if not xq.startswith("__"):
                    equiv_map[xq] = uu

        # It is possible that equiv_map contains multiple YUIDS
        # And we will need to merge
        if not equiv_map:
            # Don't know anything at all, ask for a new yuid
            slug = self.configs.ok_record_types.get(typ, None)
            if not slug:
                # This will never resolve so raise an error
                raise ValueError(f"Unknown type: {typ} for generating slug")
            uu = self.idmap.mint(qrecid, slug)
            self.idmap.add_update_token(uu)
            updated_token = True
            if self.debug:
                logger.debug(f"Minted {slug}/{uu} for {qrecid} ")

            for eq in equivs:
                qeq = self.configs.make_qua(eq, typ)
                try:
                    self.idmap[qeq] = uu
                except:
                    logger.error(f"ERROR: Failed to set {qeq} as yuid: {uu} for {qrecid} having just minted it?")

        else:
            # We have something from the data and/or previous build
            uul = list(equiv_map.values())
            uus = set(uul)
            if len(uus) == 1:
                uu = uus.pop()
                if not updated_token:
                    self.idmap.add_update_token(uu)
                    updated_token = True
                if not qrecid in equiv_map:
                    # e.g. second occurence of Wiley painting
                    try:
                        if self.debug:
                            logger.debug(f"Setting {qrecid} to {uu} as uus=1")
                        self.idmap[qrecid] = uu
                    except:
                        logger.error(f"Failed to set {qrecid} to {uu} from {equiv_map} / {uus}")
                        raise
            else:
                # Merge the yuids together
                logger.info(f"--- Merging {uus}")

                # Pick internal then external, and within pick the one with the most references
                internals = []
                externals = []
                for u in uus:
                    ids = self.idmap[u]
                    if ids:
                        for i in ids:
                            try:
                                src, recid = self.configs.split_uri(i)
                            except:
                                continue
                            if src["type"] == "internal":
                                internals.append([u, uul.count(u)])
                            else:
                                externals.append([u, uul.count(u)])
                if internals:
                    internals.sort(key=lambda x: x[1], reverse=True)
                    uu = internals[0][0]
                    uus.remove(uu)
                elif externals:
                    externals.sort(key=lambda x: x[1], reverse=True)
                    uu = externals[0][0]
                    uus.remove(uu)
                else:
                    # ? Just pick one at random
                    uu = uus.pop()

                if not updated_token:
                    self.idmap.add_update_token(uu)
                    updated_token = True
                # Delete the others and set new uu
                for ud in uus:
                    existing_ud = self.idmap[ud]
                    if existing_ud:
                        for eqd in existing_ud:
                            if not eqd.startswith("__"):
                                try:
                                    self.idmap.delete(eqd)
                                except:
                                    logger.error(f"Failed to delete {eqd} from idmap; ref_mgr")
                                try:
                                    self.idmap[eqd] = uu
                                except:
                                    logger.error(f"Failed to set {eqd} to {uu} in idmap; ref_mgr")

        # Ensure we touch the token
        if not updated_token and not has_update:
            logger.error(f"Fell through to final touch! {uu} in {qrecid}")
            self.idmap.add_update_token(uu)

        # Ensure all equivs match to the yuid
        for eq in equiv_map.keys():
            if not eq.startswith("__") and not eq in existing:
                if not self.configs.is_qua(eq):
                    qeq = self.configs.make_qua(eq, typ)
                else:
                    qeq = eq
                if self.debug:
                    logger.debug(f"Setting {qeq} to {uu} in idmap")
                try:
                    self.idmap[qeq] = uu
                except Exception as e:
                    logger.error(f"Failed to set {qeq} to {uu}?: {e}")
            else:
                if self.debug:
                    logger.debug(f"Saw {eq} in existing, not setting")


# The merged records' namespace when the configuration names none
# (``internal_uri``)
LUX_DATA = "https://lux.collections.yale.edu/data/"

# the reference graph's predicates (`lux_pipeline.storage.refgraph`), as
# N-Triples has them
RECORD_TYPE, REFS, MEMBER, INTERNAL = (f"<{p}>" for p in (P_TYPE, P_REFS, P_MEMBER, P_INTERNAL))
TRUE = '"true"^^<http://www.w3.org/2001/XMLSchema#boolean>'


class RecordGraph:
    """What a merged record says in the reference graph, as N-Triples.

    ``lux export --type refs`` writes these for every merged record and
    ``lux update`` for each it built. They are the working data for
    incremental updates: a QLever index of them alone (no labels, no text;
    `lux_pipeline.storage.refgraph`) answers which merged records are still
    reachable from an internal record once a source record is deleted. For
    a merged record ``<y>`` (its ``id``, the YUID URI), in this order:

    * ``<y> <L recordType> "Person" .``: the record's ``type`` as a plain
      literal;
    * ``<y> <L refs> <y2> .``: each merged record it references, every
      ``id`` below the top level under the internal URI (``internal_uri``),
      not inside `SKIP_PROPS`, not itself, each once;
    * ``<y> <L member> <uri> .``: each ``id`` of its top-level
      ``equivalent`` list, the cluster's source URIs, each once;
    * ``<y> <L internal> "true"^^xsd:boolean .`` when a member is in an
      internal source's ``namespace``; nothing when none is.

    ``L`` is ``https://lux.collections.yale.edu/ns/``. An IRI `clean_iri`
    cannot make usable is left out and counted. Reads the configuration's
    settings only: unlike `ReferenceManager` it opens no store, so any
    worker can have one.
    """

    def __init__(self, configs):
        self.prefix = getattr(configs, "internal_uri", None) or LUX_DATA
        self.namespaces = tuple(src["namespace"]
                                for src in (getattr(configs, "internal", None) or {}).values()
                                if src.get("namespace"))

    def _references(self, node, found):
        """Add to `found` (a dict, for its order) every merged record's
        ``id`` below `node`'s top level."""
        for k, v in node.items():
            if k in SKIP_PROPS:
                continue
            for vi in v if type(v) is list else (v,):
                if type(vi) is dict:
                    ident = vi.get("id")
                    if type(ident) is str and ident.startswith(self.prefix):
                        found[ident] = None
                    self._references(vi, found)

    def triples(self, data):
        """``(lines, skipped)`` for merged record `data`: its triples, and
        how many IRIs were left out as unusable. A record whose own ``id``
        is not a usable IRI gives no lines."""
        me = clean_iri(data.get("id"))
        if me is None:
            logger.debug(f"refs: {data.get('id')!r} is not a usable IRI; record left out")
            return [], 1
        skipped = 0
        subj = f"<{me}>"
        lines = []
        rectype = data.get("type")
        if type(rectype) is str and rectype:
            lines.append(f"{subj} {RECORD_TYPE} {literal(rectype)} .")

        found = {}
        self._references(data, found)
        found.pop(data.get("id"), None)
        members = {eq["id"]: None for eq in data.get("equivalent") or ()
                   if type(eq) is dict and type(eq.get("id")) is str}
        for predicate, uris, written in ((REFS, found, {me}), (MEMBER, members, set())):
            for uri in uris:
                iri = clean_iri(uri)
                if iri is None:
                    skipped += 1
                elif iri not in written:
                    written.add(iri)
                    lines.append(f"{subj} {predicate} <{iri}> .")
        if self.namespaces and any(uri.startswith(self.namespaces) for uri in members):
            lines.append(f"{subj} {INTERNAL} {TRUE} .")

        if skipped:
            logger.debug(f"refs: {me}: {skipped} IRI(s) not usable, left out")
        return lines, skipped
