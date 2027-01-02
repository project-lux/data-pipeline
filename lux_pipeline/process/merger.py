import collections
import logging
import os
from datetime import datetime

import ujson as json
from shapely import wkt
from shapely.geometry import shape

from lux_pipeline.log import about_record, event
from lux_pipeline.process.reidentifier import Reidentifier
from lux_pipeline.process.utils.batches import in_batches

logger = logging.getLogger("lux_pipeline")

# Records `MergeHandler.prefetched` resolves per round trip. The record cursor
# already buffers 1000, so the marginal memory here is small; the marginal
# saving above ~500 is also small, since the round trips are already amortised.
MERGE_BATCH = int(os.getenv("LUX_MERGE_BATCH", "500"))


def _merged_record(record):
    """``("merged", YUID)`` of the record being merged into, for its events."""
    return ("merged", record.get("yuid") or record["data"]["id"].rsplit("/", 1)[-1])


def _short(value, limit=500):
    """`value` as text for an event, cut to `limit` characters."""
    text = str(value)
    return text if len(text) <= limit else text[:limit] + "..."


class ClusterClaims(object):
    """Which internal record builds a cluster's merged record (`claim_member`),
    the same answer in every worker without asking any of them.

    Every write a merged record makes -- the merged row and the rewritten row
    in each contributing source's cache -- is keyed by the cluster's YUID, so
    two workers may only build the same cluster if they are prepared to
    deadlock over those rows. This is the single rule that decides which one
    does it: the lexicographically smallest internal member that still exists
    in its recordcache.

    One per `merge_slice` call, so the answers it keeps are that call's own;
    an update's `MergeStep` asks it which record to build each cluster from.

    A cluster with no internal member is the references pass's, built from
    an external member: `pref_order` is the order their namespaces are tried
    in (the external sources with a ``merge_order``, by it), the one list
    `merge_slice` and `MergeStep` both read.
    """

    # Candidates per existence query. Small because the walk almost always
    # stops in the first few; large enough that an ordinary cluster is one
    # round trip.
    CHUNK = 100

    # Answers kept, by YUID. A cluster with N internal members produces N
    # calls, and every one of them sorts all N -- 101ms per call and 52% of
    # the phase on the 88,447-member cluster, once the query was chunked and
    # the sort was what was left. Bounded, and small: the clusters worth
    # remembering are the ones that repeat, and a cluster of three sorts in
    # microseconds anyway.
    CACHE_SIZE = 20000

    def __init__(self, config, chunk_size=CHUNK, cache_size=CACHE_SIZE):
        self.config = config
        # the internal sources': only their records are candidates
        self.namespaces = tuple(c["namespace"] for c in config.internal.values())
        # the external sources' namespaces with a merge_order (0 or more), by
        # it; a tie keeps the configuration's order
        order = sorted([(x["namespace"], x.get("merge_order", -1)) for x in config.external.values()],
                       key=lambda x: x[1])
        self.pref_order = [x[0] for x in order if x[1] >= 0]
        self.chunk_size = chunk_size
        self.cache_size = cache_size
        self.cache = collections.OrderedDict()

    def claim_member(self, cluster, present=(), key=None):
        """``(member_uri, source_config)`` of the record that builds
        `cluster`, or ``(None, None)`` when it has no internal member left --
        those clusters belong to the references pass. Members in `present`
        are known to exist and skip the lookup.

        `key` is the cluster's YUID: with it the answer is kept. Safe to keep
        on that alone: the answer is a pure function of the cluster's
        membership, which is what the YUID names. `present` does not enter
        into it -- it only skips a lookup that would have returned True,
        because the caller is holding the record it names. Both loops of
        `merge_slice` pass the same internal candidate set for a given YUID:
        the merge loop builds it from the cluster it just read, and the
        reference loop from idmap[uri], which is the same member set.
        """
        if key is None:
            return self._smallest_present(cluster, present)
        hit = self.cache.get(key)
        if hit is not None:
            self.cache.move_to_end(key)
            return hit
        ans = self._smallest_present(cluster, present)
        self.cache[key] = ans
        if len(self.cache) > self.cache_size:
            self.cache.popitem(last=False)
        return ans

    def _smallest_present(self, cluster, present=()):
        """`claim_member`'s answer, worked out."""
        # The answer has to be the *smallest* surviving member, so the sorted
        # walk is the rule and cannot be reordered. What can change is how many
        # candidates are asked about at a time.
        #
        # `crecid in csrc["recordcache"]` inside the loop was a round trip per
        # candidate -- 1.2M calls at 28ms, the worst per-call cost in the phase.
        # Asking about *every* candidate at once is worse: the walk almost
        # always stops in the first handful, so on the 88,447-member cluster
        # that is one ANY() over 88,447 keys, per member, for an answer that was
        # three candidates in. Measured at 2.12 SECONDS per call, 94.6% of the
        # phase.
        #
        # So: a chunk at a time. One query per source per chunk, and the walk
        # still stops at the first member that exists. Every candidate in an
        # earlier chunk sorts before every candidate in a later one, so stopping
        # inside a chunk gives the same answer as walking them all.
        cands = sorted(m for m in cluster
                       if not m.startswith("__") and m.startswith(self.namespaces))
        for part in in_batches(cands, self.chunk_size):
            # parsed per chunk, not up front: on a huge cluster the candidates
            # past the first chunk are never looked at
            chunk = []
            for cand in part:
                try:
                    (csrc, crecid) = self.config.split_uri(self.config.split_qua(cand)[0])
                except Exception:
                    continue
                chunk.append((cand, csrc, crecid))

            asked = {}
            for cand, csrc, crecid in chunk:
                if cand in present:
                    return (cand, csrc)
                name = csrc["name"]
                if name not in asked:
                    mine = [c for (_u, s, c) in chunk if s["name"] == name]
                    asked[name] = csrc["recordcache"].has_multi(mine)
                if crecid in asked[name]:
                    return (cand, csrc)
        return (None, None)


class MergeHandler(object):
    # How many of a cluster's members actually get merged. A cluster this
    # large is a reconciliation failure rather than a record: the biggest
    # legitimate one seen is a few dozen. Measured on a europeana build,
    # `yuid:person/bcd070a7-...` -- labelled "anonymous" -- had 88,447
    # members, every unattributed creator in the corpus resolved to one
    # person. Merging that means 88,447 record fetches, 88,447 reidentify
    # calls (each of which walks the whole cluster), and a merged record
    # carrying 88,447 equivalents.
    #
    # The members that lose the cut are not silently dropped: every one of
    # them still has its reference-queue entry cleared, and still resolves
    # to this YUID everywhere it is referenced. What they lose is the
    # chance to contribute content.
    MAX_CLUSTER_MEMBERS = 100

    def __init__(self, config, idmap, ref_mgr=None):
        self.config = config
        self.idmap = idmap
        self.merger = RecordMerger(config, idmap)
        self.reference_manager = ref_mgr
        self.reidentifier = Reidentifier(config, idmap)
        self.MAX_CLUSTER_MEMBERS = getattr(config, "max_cluster_members", self.MAX_CLUSTER_MEMBERS)

    def prefetched(self, records, src, timer, resume, batch_size=MERGE_BATCH):
        """`records` of source `src` with their idmap lookups already
        answered, a batch at a time.

        Yields `(rec, recid, recuri, qrecid, full_yuid, already_built)` in
        the order the records arrived, one tuple per record. `full_yuid` is
        None when the record is not in the map at all; `already_built` is
        only looked up with `resume`.

        `merge_slice` asks the idmap two questions about every record: what
        YUID is it in, and has that YUID already been built. Asked one
        record at a time, on a map whose working set does not fit in memory,
        that is the phase. Measured on a resumed run of 20.7M records:

            idmap_cluster   22.64 worker-hours   72.6%   3,930 us/call
            resume_check     3.98 worker-hours   12.8%     690 us/call

        97.4% of those records were already built, so nearly all of that was
        a cluster scan and a metadata lookup whose answers were discarded.
        Batched, the same walk is two statements per 500 records.

        Three things make it safe to hoist the lookups out of the loop:

        *   The prefetches land in the idmap's memory cache under exactly
            the keys `get_cluster()` reads -- the forward pointer under the
            member uri, the member set under the YUID -- so the loop's call
            is a memory hit, not a second statement, and a miss still works.
        *   Which worker builds which cluster is decided by `claim_member()`,
            not by the resume check. Two records of one cluster landing in
            the same batch therefore still produce one merged record: the
            second is dropped by the claim, where before it was dropped by
            the check. The resume check has only ever been an optimisation
            -- see the note on the claim in `merge_slice` and
            `ClusterClaims`.
        *   A key the batch cannot resolve is asked for directly, so a failed
            batch degrades to the per-record behaviour rather than writing
            off 500 records.
        """
        merged_cache = self.config.results["merged"]["recordcache"]
        for chunk in in_batches(records, batch_size):
            pending = []
            for rec in chunk:
                timer.step()
                recid = rec["identifier"]
                # get() stamps this on every row it returns and merger.merge()
                # needs it; the iterators don't, so set it here for all 3 paths
                rec["source"] = src["name"]
                recuri = f"{src['namespace']}{recid}"
                pending.append((rec, recid, recuri,
                                self.config.make_qua(recuri, rec["data"]["type"])))

            with timer.stage("prefetch_yuid"):
                fwd = self.idmap.get_multi([p[3] for p in pending])

            # Costs one round trip per record that is genuinely absent -- one
            # that is about to be reported missing anyway -- and keeps a failed
            # batch from silently skipping the whole chunk.
            missing = [p[3] for p in pending if fwd.get(p[3]) is None]
            if missing:
                with timer.stage("idmap_single"):
                    for qrecid in missing:
                        fwd[qrecid] = self.idmap[qrecid]

            built = set()
            if resume:
                with timer.stage("resume_check"):
                    built = merged_cache.has_multi(
                        [f.rsplit("/", 1)[1] for f in fwd.values() if f])

            # Member sets only for the records that will actually be built. On a
            # resumed run that is a few percent of the batch, which is the whole
            # reason the resume check comes first: the member scan is the
            # expensive half, and on a skipped record it is pure waste.
            wanted = []
            seen = set()
            for (_rec, _recid, _recuri, qrecid) in pending:
                full = fwd.get(qrecid)
                # deduped: several records of one cluster share a YUID, and an
                # oversized cluster would otherwise send the same key hundreds
                # of times in one ANY()
                if full and full not in seen and full.rsplit("/", 1)[1] not in built:
                    seen.add(full)
                    wanted.append(full)
            if wanted:
                with timer.stage("prefetch_cluster"):
                    self.idmap.get_multi(wanted)

            for (rec, recid, recuri, qrecid) in pending:
                full = fwd.get(qrecid)
                yield (rec, recid, recuri, qrecid, full,
                       bool(full) and full.rsplit("/", 1)[1] in built)

    @staticmethod
    def _fetch_members(cache, idents):
        """A cluster's member rows by identifier, raw where the cache can:
        `get_multi` (`AbstractCache`: one query on postgres, a loop on
        FsCache). The raw path is an optimisation -- a cache that cannot
        hand the data over unparsed returns parsed rows and _data_size
        handles both."""
        return cache.get_multi(idents, raw=True)

    @staticmethod
    def _data_size(rec):
        """Bytes of the record's document. Free on the raw path, where it is
        still the text postgres stored; paid for on the fallback."""
        data = rec.get("data")
        if data is None:
            return 0
        return len(data) if isinstance(data, str) else len(json.dumps(data))

    def pre_merge_fixes(self, record, to_do):
        # Trash part_of from internal places if there's a part_of from an
        # external, except from a source with trust_place_hierarchy (YPM,
        # #394): its hierarchy is kept beside the external one

        if record["data"]["type"] == "Place":
            # does any external have part_of?
            trash = False
            for s, r in to_do:
                if s["type"] == "external" and "part_of" in r["data"]:
                    trash = True
                    break
            if trash:
                own = self.config.internal.get(record["source"])
                if own is not None and not own.get("trust_place_hierarchy") \
                        and "part_of" in record["data"]:
                    del record["data"]["part_of"]
                for s, r in to_do:
                    if s["type"] == "internal" and not s.get("trust_place_hierarchy") \
                            and "part_of" in r["data"]:
                        del r["data"]["part_of"]

        return to_do

    @about_record(lambda self, record, to_merge: _merged_record(record))
    def merge(self, record, to_merge):
        record["sources"] = [record["source"]]

        # Every row this merge writes must be keyed by the YUID of the
        # cluster being built. That is what makes it safe for 24 workers to
        # merge in parallel with commits deferred: they own disjoint YUIDs,
        # so they never touch the same row. A write that escapes the cluster
        # lands in a table another worker owns, and the two deadlock over it.
        my_yuid = record["data"]["id"].rsplit("/", 1)[-1]

        # Identify the members first, fetch them second. One round trip per
        # member was fine at a few dozen; at 88,447 it is the phase.
        by_src = {}
        for eq in to_merge:
            if eq.startswith("__"):
                # This is the idmap's update token
                continue

            # Delete via Reference Manager. Every member, including the ones
            # the cap below drops: the queue records what has been dealt
            # with, not what contributed content.
            self.reference_manager.delete_done_ref(eq)

            try:
                (ext_src, ident) = self.config.split_uri(eq)
            except:
                logger.error(f"--- Failed to split uri: {eq}")
                continue
            if ext_src["type"] == "internal":
                ident = ident.split("#")[0]
            by_src.setdefault(ext_src["name"], (ext_src, []))[1].append(ident)

        # raw=True, so the jsonb comes back as the text postgres stores and
        # nothing is parsed on the way in. len() of that text is the size to
        # rank by, and only the records that survive the cap are parsed --
        # measured 7.4x faster than fetching 60k records parsed. Asking
        # postgres for the sizes instead (octet_length(data::text)) was
        # measured 4.5x *slower* than just fetching them: it detoasts and
        # serialises every row server-side and then sorts, which is more
        # work than streaming the rows out.
        rows = []
        for (ext_src, idents) in by_src.values():
            got = self._fetch_members(ext_src["recordcache"], idents)
            for ident in idents:
                ext_rec = got.get(ident)
                if not ext_rec:
                    logger.warning(f"Reference to non-existent record {ident} in {ext_src['name']}")
                    continue
                rows.append((ext_src, ext_rec))

        if len(rows) > self.MAX_CLUSTER_MEMBERS:
            event("identity", f"OVERSIZED-CLUSTER: {my_yuid} has {len(rows):,} members; "
                  f"merging the {self.MAX_CLUSTER_MEMBERS} largest",
                  failure="oversized_cluster", yuid=my_yuid, members=len(rows),
                  merged=self.MAX_CLUSTER_MEMBERS)
            # Biggest first -- a longer record carries more information --
            # and then the same key the merge order below uses, so records
            # of equal size break the tie identically in every worker.
            rows.sort(key=lambda x: (-self._data_size(x[1]),
                                     x[0]["merge_order"], x[0].get("name", ""),
                                     str(x[1].get("identifier", ""))))
            rows = rows[: self.MAX_CLUSTER_MEMBERS]

        to_do = []
        for ext_src, ext_rec in rows:
            if isinstance(ext_rec.get("data"), str):
                ext_rec["data"] = json.loads(ext_rec["data"])
            to_do.append((ext_src, ext_rec))

        # Find best order to merge in. to_merge comes from the idmap's member
        # set (unordered on every backend), so
        # tie-break equal merge_orders on source name + record identifier
        # (records share the same yuid id at this point) to keep the merge
        # order -- and thus first-wins field selection -- deterministic.
        to_do.sort(key=lambda x: (x[0]["merge_order"], x[0].get("name", ""),
                                  str(x[1].get("identifier", ""))))

        to_do = self.pre_merge_fixes(record, to_do)

        # Now Merge
        for ext_src, ext_rec in to_do:
            if ext_rec:
                ext_rec2 = self.reidentifier.reidentify(ext_rec, record["data"]["type"])
                if ext_rec2:
                    if ext_rec2["yuid"] != my_yuid:
                        # The idmap says this member belongs to a different
                        # cluster than the one it was handed to us from.
                        # Merge the content -- the data is still ours to use
                        # -- but say so: the idmap disagrees with itself.
                        event("identity", f"CLUSTER-ESCAPE: {ext_src['name']} "
                              f"{ext_rec.get('identifier', '?')} is in "
                              f"{my_yuid} but reidentifies to "
                              f"{ext_rec2['yuid']}",
                              failure="cluster_escape", member_source=ext_src["name"],
                              member=ext_rec.get("identifier"), yuid=my_yuid,
                              reidentified_as=ext_rec2["yuid"],
                              outcome="merged")
                    try:
                        # This returns record, but it's mutated directly so no need to assign it
                        self.merger.merge(record, ext_rec2)
                    except:
                        raise
                        try:
                            logger.error(f"****** Failed to merge {record['data']['id']}")
                        except:
                            logger.error(f"****** Failed to merge {to_do}")

        return record


class RecordMerger(object):
    def __init__(self, configs, idmap):
        # Alias class dependent functions
        self.merge_event = self.merge_activity
        self.merge_period = self.merge_activity
        self.merge_birth = self.merge_activity
        self.merge_death = self.merge_activity
        self.merge_formation = self.merge_activity
        self.merge_dissolution = self.merge_activity
        self.merge_production = self.merge_activity
        self.merge_creation = self.merge_activity
        self.merge_currency = self.merge_type
        self.merge_material = self.merge_type
        self.merge_language = self.merge_type
        self.merge_measurementunit = self.merge_type

        self.configs = configs
        self.idmap = idmap
        self.globals = configs.globals
        self.internal_sources = list(configs.internal.keys())

    def merge_type(self, rec, merge, msource, skip):
        ### This is LUX specific to manage LC types
        if "created_by" in merge and not "created_by" in skip:
            if "influenced_by" in merge["created_by"]:
                mc = merge["created_by"]["influenced_by"]
                try:
                    rc = rec["created_by"]["influenced_by"]
                except KeyError:
                    rc = mc  # avoid triggering next line
                if len(mc) != len(rc):
                    logger.warning(f"In {rec['id']} - Strange creation influences - different counts!")
                    logger.warning(f"{mc}\n    {rc}")
                else:
                    infs = []
                    for i in range(len(mc)):
                        if mc[i] != rc[i]:
                            if not "id" in mc[i] or not "id" in rc[i]:
                                # uh-oh!
                                logger.warning(
                                    f"Missing URI for concept components in {rec.get('id', '-')} / {merge.get('id', '-')}"
                                )
                            elif mc[i]["id"] == rc[i]["id"]:
                                # Label is thus difference - select uppercased version
                                if mc[i]["_label"][0].isupper():
                                    mc[i]["_label"] = mc[i]["_label"].strip()
                                    infs.append(mc[i])
                                else:
                                    rc[i]["_label"] = rc[i]["_label"].strip()
                                    infs.append(rc[i])
                            elif (
                                mc[i].get("_label", "_A") == rc[i].get("_label", "_B")
                                and mc[i]["type"] != rc[i]["type"]
                            ):
                                # Label can be the same with different class
                                # select more specific over Type
                                if mc[i]["type"] == "Type" and rc[i]["type"] != "Type":
                                    infs.append(rc[i])
                                elif rc[i]["type"] == "Type" and mc[i]["type"] != "Type":
                                    infs.append(mc[i])
                                else:
                                    # Arbitrarily keep the largest record definition
                                    # XXX This should try to check consensus upstream:
                                    #    if there's 100 records for Person, and 1 for Group, then use Person
                                    #    but that means a second sweep over all the data
                                    infs.append(rc[i])
                            else:
                                pass

                        else:
                            infs.append(rc[i])
                    rec["created_by"]["influenced_by"] = infs
            else:
                logger.warning("--- merge of Type creation needs work")
                # One example -- sets created by a group that isn't apparently reconciled
                # for now just keep the record

        if "broader" in merge and not "broader" in skip:
            # Allow multiple broaders, from different hierarchies
            # will have re-identified the URIs by now
            ids = {x.get("id", None) for x in rec["broader"] if x}
            ids.add(rec["id"])
            for i in merge["broader"]:
                iid = i.get("id", None)
                if iid and not iid in ids:
                    rec["broader"].append(i)
                    ids.add(i["id"])

    # GeoJSON geometry types `shape` reads from a bare geometry
    GEOJSON_GEOMETRIES = ("Point", "MultiPoint", "LineString", "MultiLineString",
                          "Polygon", "MultiPolygon", "GeometryCollection")

    def _parse_shapes(self, rec, a, b):
        """`a` and `b` (two `defined_by` values) as shapely geometries, one
        entry each: None for a value that does not parse."""
        return [self._parse_shape(rec, x) for x in (a, b)]

    def _parse_shape(self, rec, x):
        if x.startswith("{") and x.endswith("}"):
            geo = json.loads(x)
            if "type" in geo and geo["type"] == "FeatureCollection" and "features" in geo:
                ftrs = geo["features"]
                if len(ftrs) == 1:
                    ftr = ftrs[0]
                else:
                    # Multiple features in the collection?
                    logger.warning(f"Found multiple features: {ftrs}")
                    ftr = ftrs[0]
                return shape(ftr["geometry"])
            if geo.get("type") == "Feature" and geo.get("geometry"):
                return shape(geo["geometry"])
            if geo.get("type") in self.GEOJSON_GEOMETRIES:
                return shape(geo)
        elif x.startswith(("POINT", "POLYGON", "MULTIPOLYGON")):
            try:
                return wkt.loads(x)
            except:
                event("merges", f"Invalid WKT in {rec['id']}: {x}",
                      level=logging.ERROR, failure="invalid_wkt",
                      uri=rec.get("id"), value=_short(x))
                return None
        logger.warning(f"Unknown place.defined_by value: {x}")
        return None

    @staticmethod
    def _shape_kind(geom):
        """"point", "area" (a Polygon or MultiPolygon), or None."""
        if geom.geom_type == "Point":
            return "point"
        if geom.geom_type in ("Polygon", "MultiPolygon"):
            return "area"
        return None

    @staticmethod
    def _polygons(geom):
        return list(geom.geoms) if geom.geom_type == "MultiPolygon" else [geom]

    def _vertex_count(self, geom):
        """The vertices of an area's outer rings, in all its parts."""
        return sum(len(p.exterior.coords) for p in self._polygons(geom))

    def _first_coord(self, geom):
        if geom.geom_type == "Point":
            return geom.coords[0]
        return self._polygons(geom)[0].exterior.coords[0]

    def _pick_geometry(self, rec, shapes):
        """Set `rec`'s `defined_by` to the better of `shapes` (its own and
        the merged record's): one that parses, an area over a point, the
        area with more vertices, else the more precise first coordinate."""
        awkt = shapes[0].wkt if shapes[0] else None
        bwkt = shapes[1].wkt if shapes[1] else None

        if not shapes[0] and bwkt is not None:
            # replace with parseable!
            rec["defined_by"] = bwkt
            return
        if awkt is not None and bwkt is None:
            rec["defined_by"] = awkt
            return
        if awkt is None and bwkt is None:
            # uhh oh oh...
            del rec["defined_by"]
            return

        akind, bkind = self._shape_kind(shapes[0]), self._shape_kind(shapes[1])
        if akind == "point" and bkind == "area":
            # replace a point with an area
            rec["defined_by"] = bwkt
        elif akind == "area" and bkind == "area":
            if self._vertex_count(shapes[1]) > self._vertex_count(shapes[0]):
                # polygon rather than box
                rec["defined_by"] = bwkt
            else:
                # Check precision of coords?
                p1a = self._first_coord(shapes[0])
                p1b = self._first_coord(shapes[1])
                # assuming that the non decimal is the same, just compare str len
                if len(str(p1b[0])) > len(str(p1a[0])) or len(str(p1b[1])) > len(str(p1a[1])):
                    rec["defined_by"] = bwkt
        elif akind == "point" and bkind == "point":
            p1a = self._first_coord(shapes[0])
            p1b = self._first_coord(shapes[1])
            if len(str(p1b[0])) > len(str(p1a[0])) or len(str(p1b[1])) > len(str(p1a[1])):
                rec["defined_by"] = bwkt
        elif akind == "area" and bkind == "point":
            # Nope
            pass
        else:
            event("merges", f"Failed to compare {awkt} and {bwkt}",
                  level=logging.ERROR, failure="geometry_compare",
                  uri=rec.get("id"), values=[_short(awkt), _short(bwkt)])

    def merge_place(self, rec, merge, msource, skip):
        if "defined_by" in merge and not "defined_by" in skip:
            # Different shapes: keep the more useful one (one that parses, an
            # area over a point, the more detailed area)
            if rec["defined_by"] != merge["defined_by"]:
                shapes = self._parse_shapes(rec, rec["defined_by"].strip(),
                                            merge["defined_by"].strip())
                self._pick_geometry(rec, shapes)

        for rp in ["part_of", "approximated_by"]:
            if rp in merge and not rp in skip:
                # Assume that reconciliation has worked, so same related entities have same id.
                ids = {x.get("id", None) for x in rec[rp] if x}
                ids.add(rec["id"])
                for i in merge[rp]:
                    if "id" in i and i["id"] and not i["id"] in ids:
                        rec[rp].append(i)
                        ids.add(i["id"])

    def merge_actor(self, rec, merge, msource, skip):
        if "carried_out" in merge and not "carried_out" in skip:
            # These carried_outs should only be professional activities according to the spec,
            # otherwise they're somewhere else in the model on the affected entity, rather than
            # on the actor
            amerge = None
            arec = None
            for a in merge["carried_out"]:
                ids = [x.get("id", None) for x in a["classified_as"] if x]
                if "http://vocab.getty.edu/aat/300393177" in ids:
                    amerge = a
                    break
            for b in rec["carried_out"]:
                ids = [x.get("id", None) for x in b["classified_as"] if x]
                if "http://vocab.getty.edu/aat/300393177" in ids:
                    arec = b
                    break
            if amerge and arec:
                self.merge_common(arec, amerge, msource)

        if "residence" in merge and not "residence" in skip:
            # Can live in two places. Trust reconciliation to have already merged identical
            ids = {x.get("id", None) for x in rec["residence"] if x}
            for i in merge["residence"]:
                iid = i.get("id", None)
                if iid and not iid in ids:
                    rec["residence"].append(i)
                    ids.add(iid)

        if "contact_point" in merge and not "contact_point" in skip:
            # Can have diff contacts of same type (two email addresses)
            # contacts are Identifiers, so merge on content
            # unlikely to have two contact points with same content and meaningfully different types
            conts = {x["content"].strip() for x in rec["contact_point"]}
            for i in merge["contact_point"]:
                cont = i["content"].strip()
                if not cont in conts:
                    rec["contact_point"].append(i)
                    conts.add(cont)

    def merge_person(self, rec, merge, msource, skip):
        # born, died, carried_out, contact_point, residence
        if "born" in merge and not "born" in skip:
            if type(rec["born"]) is not dict or type(merge["born"]) is not dict:
                event("merges", f"Can't merge born on {rec['id']} / {merge['id']}; not dicts",
                      level=logging.ERROR, failure="born_not_dicts", uri=rec.get("id"),
                      merging=merge.get("id"))
            self.merge_common(rec["born"], merge["born"], msource)

        if "died" in merge and not "died" in skip:
            self.merge_common(rec["died"], merge["died"], msource)
        self.merge_actor(rec, merge, msource, skip)

    def merge_group(self, rec, merge, msource, skip):
        # formed_by, dissolved_by, carried_out, contact_point, residence
        if "formed_by" in merge and not "formed_by" in skip:
            self.merge_common(rec["formed_by"], merge["formed_by"], msource)

        if "dissolved_by" in merge and not "dissolved_by" in skip:
            self.merge_common(rec["dissolved_by"], merge["dissolved_by"], msource)

        self.merge_actor(rec, merge, msource, skip)

    def merge_humanmadeobject(self, rec, merge, msource, skip):
        # dimension, part_of, made_of, current_owner, current_custodian,
        # current_location, current_permanent_location, carries,
        # shows, produced_by, destroyed_by, removed_by
        # LUX: encountered_by

        # references
        refs = [
            "part_of",
            "made_of",
            "current_owner",
            "current_custodian",
            "current_location",
            "current_permanent_location",
            "carries",
            "shows",
        ]
        for rp in refs:
            if rp in merge and not rp in skip:
                # Assume that reconciliation has worked, so same related entities have same id.
                try:
                    ids = {x["id"] for x in rec[rp] if "id" in x}
                except:
                    continue
                for i in merge[rp]:
                    if "id" in i and not i["id"] in ids:
                        rec[rp].append(i)
                        ids.add(i["id"])
        # Events
        evts = ["produced_by", "destroyed_by"]
        part_skips = ["carried_out_by", "took_place_at", "influenced_by", "caused_by"]
        for ep in evts:
            if ep in merge and not ep in skip:
                self.merge_common(rec[ep], merge[ep], msource, part_skips)
        setevts = ["removed_by", "encountered_by"]
        # Can be multiple, so need to somehow determine identity :(
        # FIXME: for now assume only one
        for sep in setevts:
            if sep in merge and not sep in skip:
                self.merge_common(rec[sep][0], merge[sep][0], msource)

        # Dimensions only match if type, value and unit are identical
        if "dimension" in merge and not "dimension" in skip:
            for dm in merge["dimension"]:
                found = False
                for dr in rec["dimension"]:
                    if "unit" in dr and "unit" in dm:
                        try:
                            if (
                                dm["unit"]["id"] == dr["unit"]["id"]
                                and dm["value"] == dr["value"]
                                and dm["classified_as"][0]["id"] == dr["classified_as"][0]["id"]
                            ):
                                # These are the same
                                found = True
                                break
                        except:
                            # probably broken id so don't merge anyway
                            found = True
                            break
                if not found:
                    rec["dimension"].append(dm)

    def merge_linguisticobject(self, rec, merge, msource, skip):
        # language, dimension, part_of, content, format, digitally_carried_by,
        # carried_by, about, refers_to, created_by, used_for

        # references
        refs = [
            "part_of",
            "language",
            "carried_by",
            "digitally_carried_by",
            "about",
            "refers_to",
        ]
        for rp in refs:
            if rp in merge and not rp in skip:
                # Assume that reconciliation has worked, so same related entities have same id.
                ids = {x["id"] for x in rec[rp] if "id" in x}
                for i in merge[rp]:
                    if "id" in i and not i["id"] in ids:
                        rec[rp].append(i)
                        ids.add(i["id"])

        # FIXME: what to do with these if different
        values = ["content", "format"]
        for vp in values:
            if vp in merge and not vp in skip and rec[vp].strip() != merge[vp].strip():
                event("merges", f"Can't merge {rec[vp]} and {merge[vp]} in {rec['id']}",
                      level=logging.ERROR, failure="conflicting_value", property=vp,
                      uri=rec.get("id"), values=[_short(rec[vp]), _short(merge[vp])])

        # Single Event - created_by
        part_skips = ["carried_out_by", "took_place_at", "influenced_by", "caused_by"]
        if "created_by" in merge and not "created_by" in skip:
            self.merge_common(rec["created_by"], merge["created_by"], msource, part_skips)

        # Multi Event - used_for
        # Process publishing event
        # FIXME: Other events this was used_for

        # Dimensions only match if type, value and unit are identical
        if "dimension" in merge and not "dimension" in skip:
            if "dimension" not in rec:
                rec["dimension"] = []
            for dm in merge["dimension"]:
                found = False
                for dr in rec["dimension"]:
                    if (
                        dm["unit"]["id"] == dr["unit"]["id"]
                        and dm["value"] == dr["value"]
                        and dm["classified_as"][0]["id"] == dr["classified_as"][0]["id"]
                    ):
                        # These are the same
                        found = True
                        break
                if not found:
                    # dr.append(dm) appended to the loop-local dict (or raised
                    # NameError on an empty list) instead of the record's list
                    rec["dimension"].append(dm)

    def merge_set(self, rec, merge, msource, skip):
        # dimension, created_by,
        # LUX: about, members_exemplified_by, used_for, subject_to

        # references
        refs = ["about"]
        for rp in refs:
            if rp in merge and not rp in skip:
                # Assume that reconciliation has worked, so same related entities have same id.
                ids = {x["id"] for x in rec[rp]}
                for i in merge[rp]:
                    if not i["id"] in ids:
                        rec[rp].append(i)
                        ids.add(i["id"])

        # FIXME: members_exemplified_by

        # Single Event - created_by
        if "created_by" in merge and not "created_by" in skip:
            self.merge_common(rec["created_by"], merge["created_by"], msource)

        # FIXME: Multi Event - used_for

        # Dimensions only match if type, value and unit are identical
        if "dimension" in merge and not "dimension" in skip:
            if "dimension" not in rec:
                rec["dimension"] = []
            for dm in merge["dimension"]:
                found = False
                for dr in rec["dimension"]:
                    if (
                        dm["unit"]["id"] == dr["unit"]["id"]
                        and dm["value"] == dr["value"]
                        and dm["classified_as"][0]["id"] == dr["classified_as"][0]["id"]
                    ):
                        # These are the same
                        found = True
                        break
                if not found:
                    # dr.append(dm) appended to the loop-local dict (or raised
                    # NameError on an empty list) instead of the record's list
                    rec["dimension"].append(dm)

    def merge_visualitem(self, rec, merge, msource, skip):
        # dimension, part_of, digitally_shown_by, shown_by, about, represents,
        # represents_entity_of_type, created_by, used_for

        # references
        refs = [
            "about",
            "part_of",
            "digitally_shown_by",
            "shown_by",
            "represents",
            "represents_entity_of_type",
        ]
        for rp in refs:
            if rp in merge and not rp in skip:
                # Assume that reconciliation has worked, so same related entities have same id.
                ids = {x.get("id", None) for x in rec[rp] if x}
                for i in merge[rp]:
                    if "id" in i and i["id"] and not i["id"] in ids:
                        rec[rp].append(i)
                        ids.add(i["id"])

        # Single Event - created_by
        if "created_by" in merge and not "created_by" in skip:
            self.merge_common(rec["created_by"], merge["created_by"], msource)

        # FIXME: Multi Event - used_for

        # Dimensions only match if type, value and unit are identical
        if "dimension" in merge and not "dimension" in skip:
            if "dimension" not in rec:
                rec["dimension"] = []
            for dm in merge["dimension"]:
                found = False
                for dr in rec["dimension"]:
                    if (
                        dm["unit"]["id"] == dr["unit"]["id"]
                        and dm["value"] == dr["value"]
                        and dm["classified_as"][0]["id"] == dr["classified_as"][0]["id"]
                    ):
                        # These are the same
                        found = True
                        break
                if not found:
                    # dr.append(dm) appended to the loop-local dict (or raised
                    # NameError on an empty list) instead of the record's list
                    rec["dimension"].append(dm)

    def merge_digitalobject(self, rec, merge, msource, skip):
        # dimension, part_of, format, conforms_to, digitally_carries, digitally_shows,
        # digitally_available_via, access_point created_by, used_for

        # FIXME: ...

        # Dimensions only match if type, value and unit are identical
        if "dimension" in merge and not "dimension" in skip:
            if "dimension" not in rec:
                rec["dimension"] = []
            for dm in merge["dimension"]:
                found = False
                for dr in rec["dimension"]:
                    if (
                        dm["unit"]["id"] == dr["unit"]["id"]
                        and dm["value"] == dr["value"]
                        and dm["classified_as"][0]["id"] == dr["classified_as"][0]["id"]
                    ):
                        # These are the same
                        found = True
                        break
                if not found:
                    # dr.append(dm) appended to the loop-local dict (or raised
                    # NameError on an empty list) instead of the record's list
                    rec["dimension"].append(dm)

    TIMESTAMP = "%Y-%m-%dT%H:%M:%S"
    # the width, in seconds, of a record's timespan without both ends or
    # with an end that does not parse: 100,000 days
    UNMEASURED_WIDTH = 100000 * 86400

    def _timespan_width(self, begin, end):
        """``end - begin`` in seconds (a number, so deep time is measured:
        a timedelta stops at 999,999,999 days), or None if either does not
        parse (a number, year 0000, a five-digit AD year).

        Two AD timestamps are subtracted exactly, as before: a reversed AD
        span has a negative width, as it had. When either end is BC
        (``-0500-01-01T00:00:00``) its year counts back from year 1 in
        average years of 365.2425 days, the rest of the date read in a leap
        year, so a BC and an AD span of the same nominal length differ by
        hours; ``-0001`` is the year before ``0001`` (no year zero, so a
        span across the era is a year short). Such a span that is reversed
        is None: it is never narrower than another."""
        try:
            b, e = begin.removesuffix("Z"), end.removesuffix("Z")
            if not b.startswith("-") and not e.startswith("-"):
                return (datetime.strptime(e, self.TIMESTAMP)
                        - datetime.strptime(b, self.TIMESTAMP)).total_seconds()
            width = self._signed_seconds(e) - self._signed_seconds(b)
        except Exception:
            return None
        return width if width >= 0 else None

    def _signed_seconds(self, value):
        """Seconds from 0001-01-01T00:00:00 to `value`, negative for BC."""
        if not value.startswith("-"):
            return (datetime.strptime(value, self.TIMESTAMP) - datetime(1, 1, 1)).total_seconds()
        year, rest = value[1:].split("-", 1)
        within = datetime.strptime(f"0004-{rest}", self.TIMESTAMP) - datetime(4, 1, 1)
        return -int(year) * 365.2425 * 86400 + within.total_seconds()

    def merge_activity(self, rec, merge, msource, skip):
        # part_of, timespan, took_place_at, caused_by, influenced_by, carried_out_by,
        # used_specific_object, part

        if "timespan" in merge and not "timespan" in skip:
            # Can only have one timespan, so have to pick
            # Can't actually merge field by field, as the display label matches the data
            # and hard to manage the set of fields independently
            rts = rec["timespan"]
            mts = merge["timespan"]
            if type(rts) == list:
                rts = rts[0]
            if type(mts) == list:
                mts = mts[0]
            rb = rts.get("begin_of_the_begin", "")
            re = rts.get("end_of_the_end", "")
            mb = mts.get("begin_of_the_begin", "")
            me = mts.get("end_of_the_end", "")

            # Fix end of the end seconds :P
            try:
                if re and int(rb[:4]) == int(re[:4]) - 1 and re[5:10] == "01-01" and rb[5:10] == "01-01":
                    rts["end_of_the_end"] = f"{int(re[:4]) - 1}-12-31T23:59:59Z"
                    re = rts["end_of_the_end"]
                if me and int(mb[:4]) == int(me[:4]) - 1 and me[5:10] == "01-01" and mb[5:10] == "01-01":
                    mts["end_of_the_end"] = f"{int(me[:4]) - 1}-12-31T23:59:59Z"
                    me = mts["end_of_the_end"]
            except Exception:
                logger.debug(rec)
                logger.debug(rb)
                logger.debug(re)

            # Throw out estimated
            done = False
            if "classified_as" in rts:
                # FIXME: Use real identifier
                for c in rts["classified_as"]:
                    if c["_label"].lower() in ["estimated", "possibly"]:
                        rec["timespan"] = mts
                        done = True
                        break
            if not done:
                # Use most specific dates: each side's width, from signed
                # years, so a BC timespan is measured as an AD one is
                if rb and re:
                    rdelta = self._timespan_width(rb, re)
                    if rdelta is None:
                        rdelta = self.UNMEASURED_WIDTH
                else:
                    logger.warning(f"Record's timespan: {rts}")
                    rdelta = self.UNMEASURED_WIDTH

                if mb and me:
                    mdelta = self._timespan_width(mb, me)
                else:
                    mdelta = None

                if mdelta and mdelta < rdelta:
                    rec["timespan"] = mts

        for rp in [
            "took_place_at",
            "caused_by",
            "influenced_by",
            "carried_out_by",
            "used_specific_object",
        ]:
            if rp in merge and not rp in skip:
                # Assume that reconciliation has worked, so same related entities have same id.
                if rp in rec:
                    ids = {x["id"] for x in rec[rp] if "id" in x}
                else:
                    ids = set()
                if "part" in rec:
                    for p in rec["part"]:
                        if rp in p:
                            for x in p[rp]:
                                if "id" in x:
                                    ids.add(x["id"])
                for i in merge[rp]:
                    # FIXME: if haven't reconciled string places, they won't have ids :(
                    if "id" in i and not i["id"] in ids:
                        if not rp in rec:
                            rec[rp] = []
                        rec[rp].append(i)
                        ids.add(i["id"])

        # further process Provenance and Exhibition top level for embedded parts
        if "@context" in rec and "classified_as" in rec and "part" in merge and not "part" in skip:
            cids = [x["id"] for x in rec["classified_as"]]
            if "http://vocab.getty.edu/aat/300055863" in cids:
                self.merge_provenance_parts(rec, merge, msource, skip)
            elif "http://vocab.getty.edu/aat/300054766" in cids:
                self.merge_exhibition_parts(rec, merge, msource, skip)
            else:
                # FIXME: WTF is this record?
                logger.warning(f"Unknown activity record type with parts: {rec['id']}")

    def merge_provenance_parts(self, rec, merge, msource, skip):
        # FIXME: do something with parts
        pass

    def merge_exhibition_parts(self, rec, merge, msource, skip):
        # FIXME: do something with parts
        pass

    def merge_common(self, rec, merge, msource="", myskip=None):
        if "id" in merge:
            del merge["id"]

        if type(rec) is not dict or type(merge) is not dict:
            event("merges", f"FAILED to merge {rec} and {merge}, not actual records",
                  level=logging.ERROR, failure="not_records",
                  types=[type(rec).__name__, type(merge).__name__])
            if type(rec) is dict:
                return rec
            elif type(merge) is dict:
                return merge
            else:
                return []

        # Check if type is the same, if not, log an issue
        if rec["type"] != merge["type"]:
            # FIXME: make this log somewhere sensible
            # Prefer Language (etc) over Type
            if rec["type"] in ["Language", "Material", "MeasurementUnit", "Currency"] and merge["type"] == "Type":
                pass
            elif merge["type"] in ["Language", "Material", "MeasurementUnit", "Currency"] and rec["type"] == "Type":
                rec["type"] = merge["type"]
            else:
                # Different classes: don't merge
                return []
        del merge["type"]

        # Do common fields here

        skip = []
        if myskip is None:
            myskip = []

        # Copy if doesn't exist, and aren't in myskip
        for k in merge.keys():
            if not k in rec and not k in myskip:
                rec[k] = merge[k]
                skip.append(k)

        primaryName = self.globals["primaryName"]
        alternateName = self.globals["alternateName"]
        sortName = self.globals["sortName"]

        primaryType = {
            "id": primaryName,
            "type": "Type",
            "_label": "Primary Name",
            "equivalent": [
                {
                    "id": "http://vocab.getty.edu/aat/300404670",
                    "type": "Type",
                    "_label": "Merge: Primary Name",
                }
            ],
        }
        sortType = {
            "id": sortName,
            "type": "Type",
            "_label": "Sort Name",
            "equivalent": [
                {
                    "id": "http://vocab.getty.edu/aat/300451544",
                    "type": "Type",
                    "_label": "Merge: Sort Name",
                }
            ],
        }
        alternateType = {
            "id": alternateName,
            "type": "Type",
            "_label": "Alternate Name",
            "equivalent": [
                {
                    "id": "http://vocab.getty.edu/aat/300264273",
                    "type": "Type",
                    "_label": "Merge: Alternate Name",
                }
            ],
        }

        if "identified_by" in merge and "identified_by" not in skip:
            # FIXME: check part: merge may have the same name split up into parts
            nm_conts = {
                x["content"].strip().lower(): x
                for x in rec["identified_by"]
                if x["type"] == "Name" and "content" in x and x["content"]
            }
            id_conts = {
                str(x["content"]).strip().lower(): x
                for x in rec["identified_by"]
                if x["type"] == "Identifier" and "content" in x and x["content"]
            }

            has_primary = False
            for nm in rec["identified_by"]:
                for cx in nm.get("classified_as", []):
                    if "id" in cx and cx["id"] == primaryName:
                        has_primary = True
                        break
                if has_primary:
                    break

            is_internal = msource in self.internal_sources

            for i in merge["identified_by"]:
                try:
                    cont = i["content"].strip()
                except:
                    # no content, no need to add
                    continue
                which = nm_conts if i["type"] == "Name" else id_conts

                if not cont.lower() in which:
                    # if we have a primary name already, then strip primary name from others
                    remove = []
                    for cx in i.get("classified_as", []):
                        if "id" in cx and cx["id"] == primaryName:
                            remove.append(cx)
                    if has_primary:
                        # Don't trash primary from any internal record
                        # final mapper will select one
                        if not is_internal:
                            for r in remove:
                                i["classified_as"].remove(r)
                    else:
                        has_primary = True
                    rec["identified_by"].append(i)
                    which[cont.lower()] = i
                elif i["type"] == "Name":
                    # test if it's primary in b and set in a
                    main = nm_conts[cont.lower()]
                    if "classified_as" in i:
                        mcxns = {x.get("id", None) for x in main.get("classified_as", [])}
                        for icxn in i["classified_as"]:
                            if "id" in icxn:
                                ic = icxn["id"]
                            else:
                                continue
                            if ic == primaryName:
                                if not has_primary and not alternateName in mcxns:
                                    if not "classified_as" in main:
                                        main["classified_as"] = []
                                    main["classified_as"].append(primaryType)
                                    has_primary = True
                                else:
                                    # do nothing
                                    pass
                            elif ic == alternateName:
                                if primaryName not in mcxns and alternateName not in mcxns:
                                    if "classified_as" not in main:
                                        main["classified_as"] = []
                                    main["classified_as"].append(alternateType)
                            elif ic == sortName:
                                if "classified_as" not in main:
                                    main["classified_as"] = []
                                main["classified_as"].append(sortType)
                            elif ic not in mcxns:
                                if "classified_as" not in main:
                                    main["classified_as"] = []
                                main["classified_as"].append(icxn)
                            else:
                                # already have it or otherwise don't want it
                                pass

                    if "language" in i:
                        if "language" not in main:
                            main["language"] = i["language"]
                        else:
                            mlangs = {x.get("id", None) for x in main["language"]}
                            mlangs.add(None)  # so no language in i won't match
                            for lang in i["language"]:
                                if lang.get("id", None) not in mlangs:
                                    main["language"].append(lang)

        # Sets, not lists, here and wherever a membership test scans the
        # merged record (merge_actor's `ids`, one activity's classifications,
        # stay lists).
        # merge_common() runs once per cluster member and these hold
        # everything accumulated so far, so `cont in conts` scans the
        # whole merged record -- quadratic in the size of the cluster.
        # On a europeana cluster that is where the hours went: py-spy
        # put 92% of a worker's OwnTime in this function, in the scans
        # rather than in anything it calls, with the process pegged at
        # 100% cpu for five hours. Membership moves to the set; the
        # appends still write the same list in the same order, so the
        # merged record is unchanged.
        if "referred_to_by" in merge and not "referred_to_by" in skip:
            try:
                conts = {x.get("content", "").strip() for x in rec["referred_to_by"]}
            except:
                # if this breaks, everything else will too
                logger.error(f"Broken ref_to_by in {rec}")
                conts = set()
            if conts:
                has_ai = any("AI generated" in x for x in conts)
                ids = {x.get("id", "") for x in rec["referred_to_by"]}
                for i in merge["referred_to_by"]:
                    if "content" in i:
                        if type(i["content"]) == list:
                            if not i["content"]:
                                i["content"] = ""
                            else:
                                i["content"] = i["content"][0]
                        cont = i["content"].strip()
                        if not cont in conts:
                            if has_ai and "AI generated" in cont:
                                # don't add multiple
                                pass
                            else:
                                rec["referred_to_by"].append(i)
                                conts.add(cont)
                    elif "id" in i:
                        if not i["id"] in ids:
                            rec["referred_to_by"].append(i)
                            ids.add(i["id"])

        if "subject_of" in merge and not "subject_of" in skip:
            # filter by access_point
            rec_aps = set()
            for s in rec["subject_of"]:
                if "digitally_carried_by" in s:
                    for do in s["digitally_carried_by"]:
                        if "access_point" in do and "id" in do["access_point"][0]:
                            rec_aps.add(do["access_point"][0]["id"])
            for s2 in merge["subject_of"]:
                if "digitally_carried_by" in s2:
                    for do in s2["digitally_carried_by"]:
                        if (
                            "access_point" in do
                            and "id" in do["access_point"][0]
                            and not do["access_point"][0]["id"] in rec_aps
                        ):
                            rec["subject_of"].append(s2)

        for rp in ["classified_as", "equivalent", "member_of"]:
            if rp in merge and not rp in skip:
                ids = {x["id"] for x in rec[rp] if "id" in x}
                for i in merge[rp]:
                    if "id" in i and not i["id"] in ids:
                        rec[rp].append(i)
                        ids.add(i["id"])

        if "representation" in merge and not "representation" in skip:
            # Simple apid equality merge
            # and let final mapper deal with filtering
            curr = set()
            for ap in rec["representation"]:
                try:
                    curr.add(ap["digitally_shown_by"][0]["access_point"][0]["id"])
                except:
                    pass
            for rep in merge["representation"]:
                try:
                    rap = rep["digitally_shown_by"][0]["access_point"][0]["id"]
                except:
                    logger.warning(f"-- no dsb or access_point in {rep}")
                    continue
                if rap and not rap in curr:
                    rec["representation"].append(rep)

        # Now do class dependent
        # Note that this could be during recursion
        #  (person:  common -> person; birth: common -> activity)
        t = rec["type"].lower()
        if hasattr(self, f"merge_{t}"):
            fn = getattr(self, f"merge_{t}")
            fn(rec, merge, msource, skip)

    def should_merge(self, base, to_merge):
        base_src = base["source"]
        merge_src = to_merge["source"]
        if base_src in self.configs.internal:
            base_config = self.configs.internal[base_src]
        elif base_src in self.configs.external:
            base_config = self.configs.external[base_src]
        else:
            logger.warning(f"Unknown base source in merge: {base_src}")
            return True

        if merge_src in self.configs.internal:
            merge_config = self.configs.internal[merge_src]
        elif merge_src in self.configs.external:
            merge_config = self.configs.external[merge_src]
        else:
            logger.warning(f"Unknown merge source in merge: {merge_src}")
            return True

        if "mapper" in base_config:
            bmap = base_config["mapper"]
            bokay = bmap.should_merge_into(base, to_merge)
        else:
            # No mapper?? Assume okay
            bokay = True

        if "mapper" in merge_config:
            mmap = merge_config["mapper"]
            mokay = mmap.should_merge_from(base, to_merge)
        else:
            mokay = True

        return bokay and mokay

    ### API ###

    @about_record(lambda self, base, to_merge: _merged_record(base))
    def merge(self, base, to_merge):
        # Merge data from `to_merge` into `base`

        # rec, merge are wrapped with meta-metadata, to enable source dependent processing
        # We need this for tracking sources, so fail if not present

        if "data" in base:
            rec = base["data"]
        else:
            logger.debug(base)
            raise ValueError("Passed in a non-record as base")

        if "data" in to_merge and "source" in to_merge:
            merge = to_merge["data"]
            msource = to_merge["source"]
        else:
            raise ValueError("Passed in a non-record as merge")

        if rec["id"] != merge["id"]:
            # Test if we're merging records after merged identifiers
            if "equivalent" in merge:
                try:
                    eqid = merge["equivalent"][0]["id"]
                except:
                    logger.warning(f"No id in equivalent[0]: {merge['equivalent']}")
                    return rec
                if "equivalent" in rec:
                    reqs = [x["id"] for x in rec["equivalent"]]
                else:
                    reqs = []
                if eqid in reqs:
                    # Yup, we're good
                    merge["id"] = rec["id"]
                elif eqid.endswith("/") and eqid[:-1] in reqs:
                    # Still good
                    merge["id"] = rec["id"]
                else:
                    event("merges", f"Failed to detect identifier merge: main record "
                          f"{rec['id']} = {reqs}; merging {merge['id']} = {eqid}",
                          level=logging.ERROR, failure="identifier_merge", uri=rec["id"],
                          equivalents=reqs, merging=merge["id"], merging_equivalent=eqid)
                    return rec

        if self.should_merge(base, to_merge):
            # delete context
            try:
                del merge["@context"]
            except KeyError:
                pass
            self.merge_common(rec, merge, msource)
            base["sources"].append(to_merge["source"])
        else:
            pass
        return base
