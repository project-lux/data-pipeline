"""The post-build portal step: post-build-portal.py's body as one class,
`PortalTagger`.

Which sources get a portal is configuration: an internal source whose
record has ``"portal": true`` is one, tagged with its own name, and
``"portal": "<tag>"`` names the tag instead (so a renamed source can keep
the tag the exports already know, e.g. ``"ypm"``). Every merged record a
portal source's records lead to, within a few hops, gets the tag in the
merged recordcache's ``change`` metadata, so the export can mark the
records the portal needs. A record within reach of several portals gets
their tags joined with ``|``, which is how the MarkLogic and QLever
mappers read ``change`` (`PortalTagger.tags`). Runs after merge, before
export.

A portal source's records are distance 0: the YUIDs the idmap gives the
records in its recordcache, found in parallel (`source_roots`), from the
map's snapshot, which the driver holds in memory meanwhile
(`IdmapSnapshot.usable_path`). Their
merged records are walked in parallel for the records they reference
(distance 1); from those the walk carries on in this process, to
distance 5. ``equivalent``, ``access_point`` and ``conforms_to`` are
not followed. Finally the metadata is set, in parallel again.

The three worker entry points (`source_roots`, `process_recids`,
`set_portal`) are module functions, since a spawned process imports them
by name; each builds a `PortalTagger` from the worker's configuration and
calls a method. The loops were moved verbatim from the functions they
were: the names they read are bound at the top of each method.

Called by ``lux portal`` (and so ``lux build``'s ``portal`` phase).
"""

import logging
import multiprocessing
from concurrent.futures import ProcessPoolExecutor, as_completed

from lux_pipeline import runtime
from lux_pipeline.config_schema import SOURCE_TYPES
from lux_pipeline.process.utils.batches import in_batches
from lux_pipeline.storage.idmap.snapshot import IdmapSnapshot
from lux_pipeline.storage.lmdb.pinned import pinned

logger = logging.getLogger("lux_pipeline")


class PortalTagger:
    """The portal step over `cfgs`, with `workers` processes in each of its
    three pools (default: two thirds of the cpus)."""

    KEY = "portal"  # the source configuration key
    MAX_DISTANCE = 4  # a reference found from a record at this distance is the last one walked
    SKIP_KEYS = ("equivalent", "access_point", "conforms_to")

    def __init__(self, cfgs, workers=None):
        self.cfgs = cfgs
        self.workers = workers or max(1, multiprocessing.cpu_count() * 2 // 3)

    @classmethod
    def sources(cls, cfgs):
        """``{source name: tag}`` for every source configured with ``portal``.

        ``true`` tags with the source's name, a string with that string. Only
        internal sources' records start a walk (an external record is only
        ever reached); the key on any other source is reported and ignored."""
        PORTAL_KEY = cls.KEY
        out = {}
        for kind in SOURCE_TYPES:
            for name, src in (getattr(cfgs, kind, None) or {}).items():
                value = src.get(PORTAL_KEY) if hasattr(src, "get") else None
                if not value:
                    continue
                if kind != "internal":
                    logger.warning(f"{name}: '{PORTAL_KEY}' is only read on internal sources; "
                                   f"this one is {kind}")
                    continue
                if isinstance(value, str):
                    out[name] = value
                else:
                    if value is not True:
                        logger.warning(f"{name}: '{PORTAL_KEY}' should be true or a tag, "
                                       f"not {value!r}; using the source's name")
                    out[name] = name
        return out

    @classmethod
    def tags(cls, cfgs):
        """The tags the portal step can write, for the exporters' allowed lists."""
        return set(cls.sources(cfgs).values())

    @classmethod
    def walk(cls, node, distance, distances, added, top=False):
        """Record every referenced yuid in `node` at `distance` in `distances`
        (keeping the shortest), and those not seen before in `added`."""
        walk_for_refs, SKIP_KEYS = cls.walk, cls.SKIP_KEYS
        if not top and "id" in node and node["id"] and not node["id"].startswith("_"):
            yuid = node["id"].rsplit("/", 1)[-1]
            dist = distances.get(yuid, 100)
            if distance < dist:
                distances[yuid] = distance
            if dist == 100:
                added[yuid] = distance

        for k, v in node.items():
            if k in SKIP_KEYS:
                continue
            if type(v) == list:
                for vi in v:
                    if type(vi) == dict:
                        walk_for_refs(vi, distance, distances, added)
            elif type(v) == dict:
                walk_for_refs(v, distance, distances, added)

    @property
    def merged(self):
        """The merged recordcache, walked and tagged."""
        return self.cfgs.results["merged"]["recordcache"]

    def roots(self, source, my_slice=-1, max_slice=-1, batch=1000):
        """``(uuids, unplaced)``: the YUIDs (bare UUIDs, the merged cache's
        keys) of `source`'s records, slice `my_slice` of `max_slice` (-1: all),
        and how many records have none. Each record is looked up as merge looks
        it up, ``<namespace><identifier>##qua<type>``, from its identifier and
        type alone (`iter_keys_with_type`), `batch` keys per idmap
        query, from the map's snapshot when identify or merge made one
        (`storage/idmap/snapshot`)."""
        cfgs = self.cfgs
        src = cfgs.internal[source]
        rc = src["recordcache"]
        live = cfgs.get_idmap()
        idmap = IdmapSnapshot(cfgs, live).reader("portal", quiet=True)
        # the identifier and type are all the key needs: reading the records
        # whole (and parsing them) was most of this step's time
        rows = rc.iter_keys_with_type(my_slice, max_slice)
        uuids, unplaced = set(), 0
        for chunk in in_batches(rows, batch):
            keys = []
            for identifier, typ in chunk:
                if typ not in cfgs.ok_record_types:
                    unplaced += 1
                    continue
                keys.append(cfgs.make_qua(f"{src['namespace']}{identifier}", typ))
            found = idmap.get_multi(keys) if keys else {}
            for k in keys:
                full = found.get(k)
                if full:
                    uuids.add(full.rsplit("/", 1)[-1])
                else:
                    unplaced += 1
        if idmap is not live:
            idmap.shutdown()
        return uuids, unplaced

    def references(self, recids):
        """``(distances, added)``: the references (distance 1) of these
        distance-0 records. The script's KeyError handler referred to names
        only its main process had; a missing record is logged here instead."""
        merged, walk_for_refs = self.merged, self.walk
        local_dists, local_added = {}, {}
        for recid in recids:
            try:
                rec = merged[recid]
            except KeyError:
                logger.warning(f"missing: {recid}")
                continue
            if not rec:
                continue
            walk_for_refs(rec["data"], 1, local_dists, local_added, top=True)
        return local_dists, local_added

    def set_tags(self, tagged):
        """Set ``change`` on these ``(recid, tags)`` merged records; returns
        how many were set."""
        merged = self.merged
        done = 0
        for recid, tags in tagged:
            try:
                merged.set_metadata(recid, "change", tags)
                done += 1
            except Exception:
                logger.warning(f"Failed to set metadata on {recid}")
        return done

    def parallel(self, fn, slices, *extra):
        """``fn(slice, *extra)`` for each non-empty slice in a spawn process
        pool of `workers`, the results as they finish."""
        workers = self.workers
        ctx = multiprocessing.get_context("spawn")
        with ProcessPoolExecutor(max_workers=workers, mp_context=ctx) as executor:
            futures = [executor.submit(fn, s, *extra) for s in slices if s]
            for future in as_completed(futures):
                yield future.result()

    def distances(self, source):
        """``{yuid: distance}`` for every record within reach of `source`'s."""
        cfgs, workers = self.cfgs, self.workers
        walk_for_refs, MAX_DISTANCE = self.walk, self.MAX_DISTANCE
        roots, unplaced = set(), 0
        jobs = [(n, workers) for n in range(workers)]
        for uuids, missing in self.parallel(source_roots, jobs, source):
            roots |= uuids
            unplaced += missing
        if unplaced:
            logger.warning(f"{source}: {unplaced:,} record(s) with no YUID are not portal records")
        all_distances = {k: 0 for k in sorted(roots)}
        recids = list(all_distances.keys())
        logger.info(f"{source}: dist=0, {workers} processes, {len(recids)} keys")

        added_refs = {}
        for local_dists, local_added in self.parallel(process_recids, chunks(recids, workers)):
            all_distances.update(local_dists)
            added_refs.update(local_added)

        logger.info(f"{source}: added refs: {len(added_refs)} base")
        merged = cfgs.results["merged"]["recordcache"]
        while added_refs:
            (k, d) = added_refs.popitem()
            if d > MAX_DISTANCE:
                continue
            rec = merged[k]
            if not rec:
                continue
            walk_for_refs(rec["data"], d + 1, all_distances, added_refs, top=True)
        return all_distances

    def run(self, sources=None):
        """The whole step, for `sources` (``{source: tag}``; default: every
        source configured with ``portal``). Returns ``(records in reach,
        records tagged)``; ``(0, 0)`` when no source is a portal. The
        idmap's snapshot is held in memory while the workers read it, when
        there is one they will use (`IdmapSnapshot.usable_path`)."""
        cfgs, workers = self.cfgs, self.workers
        sources = self.sources(cfgs) if sources is None else sources
        if not sources:
            logger.warning(f"No source has '{self.KEY}' set; nothing to tag")
            return 0, 0
        try:
            path = IdmapSnapshot(cfgs, cfgs.get_idmap()).usable_path()
        except Exception as e:
            logger.info(f"portal: not holding the idmap snapshot in memory ({type(e).__name__}: {e})")
            path = None
        tags = {}
        with pinned([path] if path else [], "portal: the idmap snapshot"):
            for source, tag in sorted(sources.items()):
                logger.info(f"Portal {tag!r} from source {source}")
                for yuid in self.distances(source):
                    tags.setdefault(yuid, set()).add(tag)
        tagged = [(yuid, "|".join(sorted(t))) for yuid, t in tags.items()]
        logger.info(f"Setting metadata: {workers} processes, {len(tagged)}")
        done = sum(self.parallel(set_portal, chunks(tagged, workers)))
        return len(tagged), done


def chunks(items, n):
    """`items` in `n` slices, the last taking the remainder."""
    size = len(items) // n
    return [items[x * size:(x + 1) * size if x < n - 1 else len(items)] for x in range(n)]


# --- the workers: a spawned process imports these by name ---------------------

def source_roots(job, source):
    """Worker: `PortalTagger.roots`, slice ``job = (n, workers)`` of `source`."""
    n, workers = job
    return PortalTagger(runtime.get_configs()).roots(source, n, workers)


def process_recids(recids):
    """Worker: `PortalTagger.references` of these distance-0 records."""
    return PortalTagger(runtime.get_configs()).references(recids)


def set_portal(tagged):
    """Worker: `PortalTagger.set_tags` on these ``(recid, tags)`` records."""
    return PortalTagger(runtime.get_configs()).set_tags(tagged)
