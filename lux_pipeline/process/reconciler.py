import logging
from lux_pipeline import events
from .collector import Collector

logger = logging.getLogger("lux_pipeline")


def _named(record):
    """``(source, identifier)`` of a record being reconciled, for its events."""
    data = record.get("data") or {}
    return (record.get("source"), record.get("identifier") or data.get("id"))


class Reconciler(object):
    def __init__(self, config, idmap, networkmap, skip_missing_indexes=False):
        self.reconcilers = []
        self.debug = config.debug_reconciliation
        self.reconcileTypes = config.reconcile_record_types
        self.config = config

        for src in config.external.values():
            rlr = src.get("reconciler", None)
            if rlr:
                self.reconcilers.append(rlr)
        for src in config.results.values():
            rlr = src.get("reconciler", None)
            if rlr:
                self.reconcilers.append(rlr)

        self.global_reconciler = config.results["merged"].get("reconciler", None)
        if skip_missing_indexes:
            from lux_pipeline.process.base.reconciler import skip_unusable_indexes as skip
            for name, which, artifact in skip(self.reconcilers, config):
                logger.warning(f"{name}: its {which} index {artifact} is missing or out of date; "
                               f"reconciling without it")
        self.collector = Collector(config, idmap, networkmap)
        try:
            self.min_equivs = config.reconcile_min_equivs
        except Exception:
            self.min_equivs = 3
        try:
            self.filter_internal = config.reconcile_filter_internal_equivs
        except Exception:
            self.filter_internal = False

        # source-rec-uri: [(added-rec-uri, 'eq|uri|nm')]
        self.debug_graph = {}

    def diff_origin(self, a, b):
        """Where the different-from pair `a`, `b` came from (the pairs
        store's origins as text), or None."""
        find = getattr(self.global_reconciler, "diff_origin", None)
        try:
            return find(a, b) if find else None
        except Exception:
            return None

    @events.about_record(lambda self, record: _named(record))
    def reconcile(self, record):
        if self.global_reconciler is None:
            self.global_reconciler = self.config.results["merged"]["reconciler"]

        # We only process these types...
        if not record["data"]["type"] in self.reconcileTypes:
            return record

        # Inject the record's URI into equivalents at this point
        # in order to work through a consistent list
        me = {"id": record["data"]["id"], "type": record["data"]["type"]}
        if "equivalent" in record["data"]:
            record["data"]["equivalent"].append(me)
        else:
            record["data"]["equivalent"] = [me]

        if self.debug:
            for eq in record["data"]["equivalent"]:
                if eq["id"] != record["data"]["id"]:
                    try:
                        self.debug_graph[record["data"]["id"]].append((eq["id"], "eq"))
                    except Exception:
                        self.debug_graph[record["data"]["id"]] = [(eq["id"], "eq")]
            logger.debug(f"--- {record['data']['id']} ---")

        leq = len(record["data"].get("equivalent", []))
        try:
            if self.debug:
                logger.debug("    (uris)")
            self.reconcile_uris(record)
            leqs = record["data"].get("equivalent", [])
            # optional (reconcile_filter_internal_equivs, unset in every
            # config): drop internal records' URIs from the equivalents
            if self.filter_internal:
                to_remove = []
                for e in leqs:
                    for i in self.config.internal.values():
                        if e["id"].startswith(i["namespace"]):
                            to_remove.append(e)
                for tr in to_remove:
                    leqs.remove(tr)

            nleq = len(leqs)
            if nleq == leq and nleq < self.min_equivs:
                # Try and reconcile based on names
                if self.debug:
                    logger.debug("    (names)")
                self.call_reconcilers(record, reconcileType="name")
                n2leq = len(record["data"].get("equivalent", []))
                if n2leq > nleq:
                    if self.debug:
                        logger.debug("    (uris)")
                    self.reconcile_uris(record)
        except Exception:
            logger.error(f"ERROR --- reconciliation errored for {record['identifier']}")
            raise
        return record

    def reconcile_uris(self, record):
        r_equivs = 1
        cr_equivs = 2
        # Check distinct / sameAs now
        try:
            all_seen = set([x["id"] for x in record["data"].get("equivalent", [])])
            # This should exit when after reconciling and collecting there are no new equivalent IDs to process
            while r_equivs == 1 or (not cr_equivs.issubset(all_seen)):
                if r_equivs != 1:
                    all_seen.update(cr_equivs)
                self.call_reconcilers(record, reconcileType="uri")
                r_equivs = set([x["id"] for x in record["data"].get("equivalent", [])])
                if cr_equivs == 2 or (not r_equivs.issubset(all_seen)):
                    self.collector.collect(record)
                    cr_equivs = set(
                        [x["id"] for x in record["data"].get("equivalent", [])]
                    )
                    if self.debug:
                        # the equivalents the collector's crawl found
                        for k, v in self.collector.debug_graph.items():
                            try:
                                self.debug_graph[k].extend(v)
                            except KeyError:
                                self.debug_graph[k] = v
                        self.collector.debug_graph = {}
        except Exception as e:
            logger.error(
                f"ERROR: Reconciling broke for {record['source']}/{record['identifier']}: {e}"
            )
            raise
        return record

    def call_reconcilers(self, record, reconcileType="all"):
        if not "equivalent" in record["data"]:
            record["data"]["equivalent"] = []
        ids = [x["id"] for x in record["data"].get("equivalent", [])]
        new_equivs = True

        # sameAs is just a reconciler
        # Iterate over a snapshot: removing from the live list skipped the
        # element after each removal, so some ids were never diff-checked.
        # When two known-distinct entities are both present, keep the
        # lexicographically smaller one so the outcome is deterministic.
        dropped = []
        for eq in list(ids):
            if eq not in ids:
                continue
            diffs = self.global_reconciler.reconcile(eq, "diffs")
            if diffs:
                for d in sorted(diffs):
                    if d in ids and eq in ids and d != eq:
                        events.event(
                            "diffs",
                            f"UHOH... Found two distinct entities already in equivalents: {d} and {eq} in {record['data']['id']}",
                            conflict="both_equivalent", uri=record["data"].get("id"),
                            equivalents=sorted((d, eq)), dropped=max(d, eq),
                            origin=self.diff_origin(d, eq))
                        loser = max(d, eq)
                        ids.remove(loser)
                        dropped.append(loser)
        if dropped:
            # The old code only removed from the local list, so the distinct
            # entity stayed in the record's own equivalents (the actual
            # output) -- the filter never took effect downstream.
            record["data"]["equivalent"] = [
                x for x in record["data"]["equivalent"] if x["id"] not in dropped
            ]

        reconcilers = self.reconcilers
        # FIXME: Order reconcilers based on source of record if reconcileType == names
        while new_equivs:
            new_equivs = False
            for r in reconcilers:
                try:
                    # Might return a single entry (reconciled to single source)
                    # or a list (if the reconciler knows multiple sources,
                    #   or if there's more than one actual match to add from a single source)
                    newids = r.reconcile(record, reconcileType=reconcileType)
                    if self.debug and r.debug:
                        # fetch link-graph from reconciler
                        lg = r.debug_graph
                        for k, v in lg.items():
                            if k in self.debug_graph:
                                for vi in v:
                                    if not vi in self.debug_graph[k]:
                                        self.debug_graph[k].append(vi)
                            else:
                                self.debug_graph[k] = v
                        r.debug_graph = {}
                except Exception:
                    logger.error(r)
                    raise
                if newids:
                    if not type(newids) in [list, set]:
                        newids = [newids]
                    for nid in newids:
                        if nid not in ids:
                            if self.debug:
                                logger.debug(
                                    f"--- reconciler {r} / {reconcileType} found {nid} for {record['data']['id']}"
                                )
                            # Test distinct to avoid adding bad
                            diffs = self.global_reconciler.reconcile(nid, "diffs")
                            okay_to_add = True
                            for d in diffs:
                                if d in ids:
                                    events.event(
                                        "diffs",
                                        f"Found two distinct entities: {d} and {nid} in {record['data']['id']}",
                                        conflict="blocked", uri=record["data"].get("id"),
                                        reconciler=getattr(r, "name", None) or type(r).__name__,
                                        match_type=reconcileType, predicted=nid, different_from=d,
                                        origin=self.diff_origin(d, nid))
                                    okay_to_add = False
                            if okay_to_add:
                                ids.append(nid)

            if ids:
                t = record["data"]["type"]
                lbl = record["data"].get("_label", "")
                curr = [x["id"] for x in record["data"]["equivalent"]]
                for i in ids:
                    if not i in curr:
                        if self.debug:
                            logger.debug(f"Adding {i} to record")
                        record["data"]["equivalent"].append(
                            {"id": i, "type": t, "_label": lbl}
                        )
                        new_equivs = True
        return record
