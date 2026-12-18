import logging

from lux_pipeline import events
from lux_pipeline.process.utils import timing


logger = logging.getLogger("lux_pipeline")

class Reidentifier(object):
    # Prefetched {qua_key: yuid_or_None} for the record currently being
    # processed, populated by prefetch() at the top of each record tree.
    # Class-level defaults so partially-built instances (tests construct via
    # object.__new__) still work; batch is always rebound, never mutated.
    batch = {}
    # Count of lookups that missed the batch and had to go to the idmap. A
    # non-zero value means _node_keys has drifted out of step with
    # process_entity: still correct, but a round trip per miss.
    batch_misses = 0

    # How many *internal* equivalents a record may advertise; see _cap_equivs.
    MAX_CLUSTER_EQUIVS = 100

    def __init__(self, configs, idmap):
        self.configs = configs
        self.ignore_ns = []
        self.collector = None
        self.reconciler = None
        for cfg in configs.internal.values():
            self.ignore_ns.append(cfg["namespace"])
        self.idmap = idmap
        self.debug = configs.debug_reconciliation

        self.do_not_reidentify = configs.do_not_reidentify
        self.ignore_props = ["access_point", "conforms_to"]
        self.use_slug = True
        self.equivalent_refs = True

        # startswith() wants a tuple, and this is tested once per cluster
        # member per record
        self.internal_ns = tuple(self.ignore_ns)
        self.MAX_CLUSTER_EQUIVS = getattr(configs, "max_cluster_equivs", self.MAX_CLUSTER_EQUIVS)

        self.preserve_equivalents = {}
        for g in configs.globals:
            aat = configs.globals_cfg[g]
            uu = configs.globals[g]
            if aat[0] == "3":
                self.preserve_equivalents[uu] = f"http://vocab.getty.edu/aat/{aat}"
            elif aat[0] == "Q":
                self.preserve_equivalents[uu] = f"http://www.wikidata.org/entity/{aat}"
            elif aat.startswith("http"):
                self.preserve_equivalents[uu] = aat

    def should_process_uri(self, uri):
        if uri.startswith("_") or not uri:
            # Don't process bnodes
            return False
        return True

    def find_slug(self, record):
        slug = ""
        if self.use_slug:
            t = record.get("type", "")
            slug = self.configs.ok_record_types.get(t, "unknown")
        return slug

    ### Batched idmap lookups ###
    # process_entity used to issue one blocking idmap lookup per node, so a
    # record with ~100 references cost ~100 sequential round trips. Instead
    # walk the record first to collect every key it will need, resolve them
    # in one pipelined request, and have process_entity read the answers
    # from that batch. Two round trips per record instead of ~100.
    #
    # Only sound because nothing writes the idmap during merge (identify
    # writes it; harvest deletes in UpdateManager.process_change remove
    # members) -- see the note in process_entity. Do not reuse the batch in
    # a phase that mints.

    def _node_keys(self, node, qcls, top=False):
        """The idmap keys process_entity will look up for THIS node alone.

        Returns (keys, recurse). keys is empty wherever process_entity
        short-circuits before any lookup; recurse is False only in the one
        case where it returns None, which stops _reidentify descending.
        MUST stay in step with process_entity."""
        recid = node.get("id", "")
        if not recid:
            # bnode-with-equivalents (early return) or nothing to do: no
            # lookups either way, but _reidentify still descends
            return (), True
        for dnri in self.do_not_reidentify:
            if dnri in recid:
                return (), True
        if not top or not qcls:
            qcls = node.get("type", None)
            if not qcls:
                # process_entity returns None
                return (), False
        try:
            keys = [self.configs.make_qua(recid, qcls)]
            for eq in node.get("equivalent", []):
                if type(eq) == dict and "id" in eq:
                    keys.append(self.configs.make_qua(eq["id"], qcls))
        except ValueError:
            # unknown type: let the real pass raise where it does today
            return (), True
        return keys, True

    def _collect_keys(self, node, qcls, keys, top=False):
        node_keys, recurse = self._node_keys(node, qcls, top)
        keys.update(node_keys)
        if not recurse:
            return keys
        # recurse exactly as _reidentify does
        for k, v in node.items():
            if k in ("id", "equivalent") or k in self.ignore_props:
                continue
            if type(v) == dict:
                v = [v]
            elif type(v) != list:
                continue
            for i in v:
                if type(i) == dict:
                    self._collect_keys(i, i.get("type", None), keys)
        return keys

    def prefetch(self, record, rectype=None):
        """Every idmap key this record needs, in two round trips. Returns
        {key: value_or_None}; {} means batching is off for this record and
        every lookup falls back to the live idmap."""
        mget = getattr(self.idmap, "get_multi", None)
        if mget is None:
            # filesystem IdMap, test stubs
            return {}
        try:
            # merge's "reidentify" in three (timing.stage: none outside a
            # timed phase): collect the keys, look them up, walk the tree
            # (_reidentify); a miss that falls back to the live map is its own
            with timing.stage("reidentify.collect"):
                keys = self._collect_keys(record, rectype, set(), top=True)
            if not keys:
                return {}
            with timing.stage("reidentify.lookup"):
                batch = mget(keys)
            # The top-level branch of process_entity also reads the member
            # set of the resolved YUID. That key isn't known until the
            # strings above resolve, so it needs a second hop; mirror the
            # same choice the real pass makes -- the record's own key first
            # (_node_keys puts it at index 0), equivalents only as fallback.
            # A mismatch here is only a wasted round trip, but keeping the
            # two rules written the same way is what stops it drifting.
            top_keys, _ = self._node_keys(record, rectype, top=True)
            uu = batch.get(top_keys[0]) if top_keys else None
            if uu is None:
                uus = {batch[k] for k in top_keys if batch.get(k)}
                uu = min(uus) if uus else None
            if uu is not None:
                with timing.stage("reidentify.lookup"):
                    batch.update(mget([uu]))
            return batch
        except Exception as e:
            logger.error(f"reidentifier prefetch failed ({e}); using per-node lookups")
            return {}

    def _cap_equivs(self, all_equivs):
        """Cap the internal members a record advertises as equivalent.

        External equivalents are never capped: a hundred wikidata or aat
        equivalents would be a different problem, and they are the ones
        worth having. Internal members of an oversized cluster are not --
        `yuid:person/bcd070a7-...` had 88,447, so every member record was
        being handed an `equivalent` array of 88,447 entries.

        Sorting also makes the result deterministic, which the uncapped
        list was not: _lookup() returns the idmap's member *set*, and set
        iteration order varies between processes."""
        if len(all_equivs) <= self.MAX_CLUSTER_EQUIVS:
            return all_equivs
        internal = sorted(x for x in all_equivs if x.startswith(self.internal_ns))
        if len(internal) <= self.MAX_CLUSTER_EQUIVS:
            return all_equivs
        external = [x for x in all_equivs if not x.startswith(self.internal_ns)]
        return external + internal[: self.MAX_CLUSTER_EQUIVS]

    def _lookup(self, key):
        """Prefetched value if this record's batch has it, else a live
        lookup. A miss is correct but costs a round trip, so count it."""
        try:
            return self.batch[key]
        except KeyError:
            self.batch_misses += 1
            with timing.stage("reidentify.miss"):
                return self.idmap[key]

    def process_entity(self, record, qcls=None, top=False):
        result = {}
        recid = record.get("id", "")
        equivs = record.get("equivalent", [])
        uu = None
        qrecid = None

        if recid:
            # Don't rewrite some URIs like creativecommons
            for dnri in self.do_not_reidentify:
                if dnri in recid:
                    # Don't try to rewrite them
                    return {"id": recid}
            # replaced ids were rewritten as the record was mapped (entity
            # judgments, Mapper.apply_judgments)

            if not top or not qcls:
                qcls = record.get("type", None)
                if not qcls:
                    return None
            qrecid = self.configs.make_qua(recid, qcls)

            if not self.should_process_uri(recid):
                # do nothing for this one, but recurse down
                # strip explicit bnode identifiers (_:)
                if not recid.startswith("_:"):
                    result["id"] = recid
        elif equivs:
            # not recid, but yes equivalents
            # So a bnode for us, but one with external URIs.
            # just preserve the equivalents and move on
            return {"equivalent": equivs}

        if recid or equivs:
            # get equivalents and uri first for this
            equiv_map = {}
            if equivs:
                equivs = [q["id"] for q in equivs if "id" in q]
                uu = None
                for eq in equivs:
                    qeq = self.configs.make_qua(eq, qcls)
                    myqeq = self._lookup(qeq)
                    if myqeq is not None:
                        equiv_map[eq] = myqeq
                    else:
                        # print(f"{qeq} not in idmap, but in equivs of {recid}")
                        # ISNI, FAST, WC Entities etc
                        pass

            if recid:
                uu = self._lookup(qrecid)
                if uu is not None:
                    # We know about this entity/record already
                    equiv_map[recid] = uu

            if not equiv_map:
                # Don't know anything at all, ask for a new yuid??
                # This shouldn't happen if previous phases have worked
                # The key looked up, not the bare URI: the class is part of
                # it, and a reference typed differently from the record
                # identify registered misses even though the URI has a YUID.
                # The equivalents were looked up with the same class.
                events.event("identity", f"!!! reidentifier couldn't find YUID for {qrecid} --> {equivs}",
                             level=logging.ERROR, failure="no_yuid", key=qrecid,
                             equivalents=sorted(equivs) if equivs else None)
                return result
            else:
                # The record's OWN assignment wins. min() over the whole
                # equiv_map -- the record's YUID plus one per equivalent --
                # let an equivalent outvote the record itself whenever the
                # two disagreed, which handed back a YUID this record is not
                # a member of. That is not just a wrong id: merge writes the
                # rewritten row under it, so a worker building cluster X
                # would write a row keyed Y, in a table another worker owns.
                # Two workers then upsert the same primary key and postgres
                # kills one with `deadlock detected` -- and no amount of
                # partitioning by YUID upstream can prevent it, because the
                # write has left the cluster it belongs to.
                #
                # The disagreement is not exotic: identify
                # (IdentityResolver._build_clusters) refuses assertions that
                # violate a differentFrom (resolve_identity logs them to
                # identity_conflicts.jsonl in the working directory), so a record's equivalents
                # spanning two clusters is a designed-for outcome.
                uus = set(equiv_map.values())
                uu = equiv_map.get(recid)
                if uu is None:
                    # not in the idmap under its own id: fall back to the
                    # equivalents, deterministically
                    uu = min(uus)
                if len(uus) > 1:
                    # This also shouldn't happen
                    if self.debug:
                        logger.debug(f"Found more than one YUID for {recid} / {equivs}")
                elif not recid in equiv_map:
                    # recid not in idmap but its equivalents are: a gap in
                    # the identify phase. Nothing writes the idmap during
                    # merge (identify writes it; harvest deletes in
                    # UpdateManager.process_change remove members) --
                    # writing here from 24 racing merge workers would
                    # reintroduce nondeterministic identity mutations. Use the resolved YUID for output and log
                    # the gap durably so identify can be fixed instead.
                    events.event("identity", f"IDMAP-GAP: {qrecid} resolved to {uu} only via "
                                 f"equivalents; identify phase did not register it",
                                 failure="idmap_gap", key=qrecid, yuid=uu)

            # And set up the URI on the way out
            result["id"] = uu

            if top:
                all_equivs = self._lookup(uu)
                if not all_equivs:
                    events.event("identity", f"!!! Found missing yuid: {uu} from: {recid} / {equivs}",
                                 level=logging.ERROR, failure="yuid_without_members", yuid=uu,
                                 uri=recid, equivalents=sorted(equivs) if equivs else None)
                    all_equivs = []
                    return result
                # all_equivs is the whole cluster, which for the largest
                # of them is 122,058 members -- so everything here is once
                # per member per record, and none of it can afford a scan.
                #
                # One pass, not two: filtering before the split is the same
                # answer, because splitting at ##qua cannot change whether a
                # string starts with __. And the split is inlined -- with
                # split_qua() a method call per member, py-spy had that
                # one-line helper at 17% of the whole process.
                all_equivs = [x.split("##qua", 1)[0] for x in all_equivs
                              if not x.startswith("__")]
                all_equivs = self._cap_equivs(all_equivs)
                # A set, because the membership test below runs once per
                # member against it: as a list that is the same quadratic
                # scan merge_common had, and on the big clusters it was 33%
                # of cpu billed to this frame.
                my_equivs = {x["id"] for x in record.get("equivalent", [])}
                if set(all_equivs) != my_equivs:
                    lbl = record.get("_label", "")
                    for eq in all_equivs:
                        if not eq in my_equivs:
                            try:
                                result["equivalent"].append({"id": eq, "type": record["type"], "_label": lbl})
                            except:
                                result["equivalent"] = [{"id": eq, "type": record["type"], "_label": lbl}]
                else:
                    result["equivalent"] = record.get("equivalent", [])
            elif recid and ("/aat/" in recid or uu in self.preserve_equivalents):
                # we're embedded reference, if external, put into equivalent
                # AAT ids and the configured globals (preserve_equivalents)
                # keep their external URI
                if uu in self.preserve_equivalents:
                    recid = self.preserve_equivalents[uu]

                result["equivalent"] = [
                    {"id": recid, "type": record["type"], "_label": record.get("_label", "External Reference")}
                ]

        return result

    def _reidentify(self, record, rectype=None, top=False):
        if top:
            # single entry point for a whole record tree: batch every idmap
            # lookup the walk below will need
            self.batch = self.prefetch(record, rectype)
            with timing.stage("reidentify.walk"):
                return self._walk(record, rectype, top)
        return self._walk(record, rectype, top)

    def _walk(self, record, rectype=None, top=False):
        """`_reidentify` after the prefetch: this node, then its children."""
        result = self.process_entity(record, rectype, top)
        if result is None:
            return result

        # and recurse to process other fields
        for k, v in record.items():
            if k in ["id", "equivalent"]:
                # already processed above
                continue
            elif not type(v) in [list, dict] or k in self.ignore_props:
                # copy across
                result[k] = v
            else:
                # recurse
                orig = type(v)
                if orig == dict:
                    v = [v]
                else:
                    result[k] = []
                for i in v:
                    if type(i) == dict:
                        nres = self._reidentify(i, i.get("type", None))
                        if nres:
                            if orig == dict:
                                result[k] = nres
                            else:
                                result[k].append(nres)
        return result

    ### API ###

    def reidentify(self, record, rectype=None):
        rec = record["data"]
        recid = rec.get("id", "")
        if not recid:
            raise ValueError("broken record structure, no id")
        if not rectype:
            rectype = rec["type"]

        try:
            res = self._reidentify(rec, rectype, top=True)
        except:
            logger.error(f"Reidentifier Broke processing rec: {recid}")
            raise

        try:
            new_id = res["id"]
        except:
            events.event("identity", f"Couldn't find YUID for record {recid}",
                         level=logging.ERROR, failure="no_yuid", uri=recid)
            return None
        uu = new_id[new_id.rfind("/") + 1 :]
        record2 = {
            "data": res,
            "yuid": uu,
            "identifier": record["identifier"],
            "record_time": record.get("record_time", ""),
            "change": record.get("change", ""),
            "source": record.get("source", ""),
        }
        return record2
